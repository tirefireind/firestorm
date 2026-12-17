import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { execFile, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, relative, resolve } from "node:path";
import { promisify } from "node:util";
import { commit, result, snapshot, workspacePath, type Change } from "./file-edits.ts";
import { childEnv, executable } from "./subprocess.ts";

const exec = promisify(execFile);
type Span = { start: number; end: number };
type Match = { file: string; text: string; range: { byteOffset: Span; start: { line: number } }; replacement?: string; replacementOffsets?: Span };

export function rewriteBytes(before: Buffer, edits: { span: Span; old: string; replacement: string }[]) {
	let cursor = 0;
	const chunks: Buffer[] = [];
	for (const { span: { start, end }, old, replacement } of edits.toSorted((a, b) => a.span.start - b.span.start)) {
		if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || start < cursor || end <= start || end > before.length)
			throw new Error("Invalid or overlapping ast-grep ranges");
		if (!before.subarray(start, end).equals(Buffer.from(old))) throw new Error("Match is stale; preview again");
		chunks.push(before.subarray(cursor, start), Buffer.from(replacement));
		cursor = end;
	}
	chunks.push(before.subarray(cursor));
	return Buffer.concat(chunks).toString("utf8");
}

async function runAst(program: string, args: string[], workspace: string, timeout: number, maxBuffer: number, signal?: AbortSignal) {
	const cwd = mkdtempSync(join(tmpdir(), "firestorm-ast-config-"));
	try {
		// ast-grep may load native grammars during startup, even for --version.
		// Use a private cwd and name our own config before any user-controlled args.
		writeFileSync(join(cwd, "sgconfig.yml"), "ruleDirs: []\ncustomLanguages: {}\n", { flag: "wx" });
		const config = "--config=sgconfig.yml";
		// Keep the subcommand first: older CLIs treat a leading flag plus
		// --pattern as an implicit run and reject --config in that mode.
		const isolated = args[0] === "run" ? ["run", config, ...args.slice(1)] : [config, ...args];
		return await exec(program, isolated, {
			cwd, signal, timeout, maxBuffer, env: childEnv(workspace),
		});
	} finally { rmSync(cwd, { recursive: true, force: true }); }
}

function diff(changes: Change[], cwd: string) {
	const program = executable("diff", cwd);
	if (!program) throw new Error("diff is not available on PATH");
	const dir = mkdtempSync(join(tmpdir(), "firestorm-ast-"));
	try {
		const old = join(dir, "old"), next = join(dir, "new");
		let preview = "", complete = true;
		for (const change of changes) {
			if (preview.length >= 28000) { complete = false; break; }
			writeFileSync(old, change.before.bytes);
			writeFileSync(next, change.after);
			const path = JSON.stringify(relative(cwd, change.before.path));
			const patch = spawnSync(program, ["-u", "--label", "old " + path, "--label", "new " + path, "--", old, next],
				{ encoding: "utf8", timeout: 1000, maxBuffer: 30000, env: childEnv(cwd) });
			if (patch.status === 0 || patch.status === 1) preview += patch.stdout;
			else if ((patch.error as NodeJS.ErrnoException)?.code === "ENOBUFS") {
				preview += patch.stdout;
				complete = false;
			}
			else throw new Error("Could not preview diff: " + (patch.error ?? patch.stderr));
		}
		return { preview: preview.slice(0, 28000), complete: complete && preview.length <= 28000 };
	} finally { rmSync(dir, { recursive: true, force: true }); }
}

export default function astGrep(pi: ExtensionAPI, writable = true) {
	type Input = { pattern: string; lang: string; path?: string; rewrite?: string; apply?: boolean };
	let discovery: { cwd: string; binary: Promise<string | undefined> } | undefined;
	const previews = new Map<string, string>();
	async function probe(cwd: string) {
		for (const name of ["ast-grep", "sg"]) {
			const program = executable(name, cwd);
			if (!program) continue;
			try {
				const { stdout } = await runAst(program, ["--version"], cwd, 1000, 4096);
				if (/^ast-grep\s+\d/m.test(stdout)) return program;
			} catch { /* e.g. util-linux sg is not ast-grep */ }
		}
	}
	const props = { pattern: { type: "string", minLength: 1, maxLength: 4096 }, lang: { type: "string", minLength: 1, maxLength: 100 }, path: { type: "string" } };
	for (const edit of writable ? [false, true] : [false]) pi.registerTool({
		name: edit ? "ast_edit" : "ast_grep", label: edit ? "Structural edit" : "Structural search",
		description: edit
			? "Preview structural replacements and a unified diff with ast-grep. Re-run with apply=true to commit the identical preview; changed files must be previewed again."
			: "Find syntax-aware matches via ast-grep; returns file:line and matched text.",
		parameters: { type: "object", required: edit ? ["pattern", "lang", "rewrite"] : ["pattern", "lang"],
			properties: edit ? { ...props, rewrite: { type: "string", maxLength: 8192 }, apply: { type: "boolean", default: false } } : props },
		async execute(_id, raw, signal, _update, ctx) {
			const input = raw as Input;
			if (discovery?.cwd !== ctx.cwd) discovery = { cwd: ctx.cwd, binary: probe(ctx.cwd) };
			const program = await discovery.binary;
			if (!program) return result("ast-grep is not available on PATH.");
			const path = workspacePath(ctx.cwd, input.path ?? ".");
			const args = ["run", "--json=compact", "--lang=" + input.lang, "--pattern=" + input.pattern];
			if (edit) args.push("--rewrite=" + input.rewrite);
			let stdout: string;
			try {
				({ stdout } = await runAst(program, [...args, "--", path], ctx.cwd, 10000, 4 * 1024 * 1024, signal));
			} catch (err) {
				const failure = err as { code?: number; stderr?: string; stdout?: string };
				if (failure.code === 1 && !failure.stderr && (!failure.stdout || failure.stdout.trim() === "[]"))
					return result("No structural matches.");
				throw new Error("ast-grep failed: " + String(failure.stderr || err).slice(0, 1000));
			}
			const matches = JSON.parse(stdout) as Match[];
			if (!edit) return result(matches.slice(0, 100).map(match =>
				`${relative(ctx.cwd, resolve(ctx.cwd, match.file))}:${match.range.start.line + 1}: ${match.text.replace(/\s+/g, " ").slice(0, 200)}`).join("\n")
				+ (matches.length > 100 ? `\n[Showing 100 of ${matches.length} matches]` : "") || "No structural matches.");
			if (!matches.length) return result("No structural matches.");
			if (matches.length > 5000) throw new Error("Too many replacements; narrow the path or pattern");
			const files = new Map<string, Match[]>();
			for (const match of matches) {
				const file = workspacePath(ctx.cwd, match.file);
				const group = files.get(file) ?? [];
				group.push(match);
				files.set(file, group);
			}
			if (files.size > 100) throw new Error("Too many files; narrow the path or pattern");
			let sourceBytes = 0;
			const changes = [...files].sort(([a], [b]) => a.localeCompare(b)).map(([path, group]) => {
				const before = snapshot(path);
				sourceBytes += before.bytes.length;
				if (sourceBytes > 32 * 1024 * 1024) throw new Error("Source exceeds the 32 MiB transaction limit");
				const after = rewriteBytes(before.bytes, group.map(match => {
					if (typeof match.replacement !== "string") throw new Error("ast-grep did not report a replacement");
					const span = match.replacementOffsets ?? match.range.byteOffset;
					if (span.start !== match.range.byteOffset.start || span.end !== match.range.byteOffset.end)
						throw new Error("Unexpected replacement range");
					return { span, old: match.text, replacement: match.replacement };
				}));
				return { before, after };
			});
			const { preview, complete } = diff(changes, ctx.cwd);
			const key = JSON.stringify([ctx.cwd, path, input.lang, input.pattern, input.rewrite]);
			if (!complete) {
				previews.delete(key);
				return result(`Preview incomplete: ${matches.length} replacement(s) in ${files.size} file(s). Narrow the search before applying.\n\n${preview}\n[Diff clipped]`);
			}
			const hash = createHash("sha256");
			for (const { before, after } of changes) {
				hash.update(before.path).update("\0").update(before.bytes).update("\0").update(after).update("\0");
			}
			const fingerprint = hash.digest("hex");
			signal?.throwIfAborted();
			const approved = input.apply && previews.get(key) === fingerprint;
			if (approved) {
				commit(changes);
				previews.delete(key);
			} else {
				previews.set(key, fingerprint);
				while (previews.size > 16) previews.delete(previews.keys().next().value!);
			}
			const note = input.apply && !approved ? "\nNo identical preview was recorded; review this diff before re-running with apply=true." : "";
			return result(`${approved ? "Applied" : "Preview:"} ${matches.length} replacement(s) in ${files.size} file(s).${note}\n\n${preview}`);
		},
	});
}
