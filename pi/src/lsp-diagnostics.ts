import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { basename, extname, relative } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { commit, result, snapshot, verify, workspacePath, type Change, type Snapshot } from "./file-edits.ts";
import { LspClient } from "./lsp-client.ts";
import { executable } from "./subprocess.ts";

type Position = { line: number; character: number };
type Range = { start: Position; end: Position };
type Diagnostic = { range: Range; severity?: number; message: string; code?: string | number };
type TextEdit = { range: Range; newText: string };
type WorkspaceEdit = {
	changes?: Record<string, TextEdit[]>;
	documentChanges?: { textDocument?: { uri: string; version?: number | null }; edits?: TextEdit[] }[];
};
type Document = { before: Snapshot; version: number; report?: Diagnostic[]; seen: Set<string>; wake?: () => void };
type Server = { client: LspClient; ready: Promise<any>; docs: Map<string, Document>; language: string };

function language(path: string) {
	switch (extname(path)) {
		case ".py": case ".pyi": return "python";
		case ".rs": return "rust";
		case ".ts": case ".mts": case ".cts": case ".tsx": case ".js": case ".jsx": case ".mjs": case ".cjs": return "typescript";
		case ".star": case ".bzl": case ".bazel": case ".bazelmod": return "starlark";
		default: return ["BUILD", "WORKSPACE", "Stormfile", "Tillerfile"].includes(basename(path)) ? "starlark" : undefined;
	}
}

function lspLanguage(path: string, server: string) {
	if (server !== "typescript") return server;
	const ext = extname(path);
	return ext === ".tsx" ? "typescriptreact" : ext === ".jsx" ? "javascriptreact" :
		[".js", ".mjs", ".cjs"].includes(ext) ? "javascript" : "typescript";
}

const programs: Record<string, [string, string[]][]> = {
	python: [["pyright-langserver", ["--stdio"]], ["ty", ["server"]]],
	rust: [["rust-analyzer", []]],
	typescript: [["typescript-language-server", ["--stdio"]]],
	starlark: [["starpls", ["server"]]],
};
const rustSettings = { cargo: { buildScripts: { enable: false } }, procMacro: { enable: false }, checkOnSave: false };

export function editText(text: string, edits: TextEdit[]) {
	const starts = [0];
	for (let i = 0; i < text.length; i++) if (text[i] === "\n") starts.push(i + 1);
	const offset = ({ line, character }: Position) => {
		if (!Number.isSafeInteger(line) || !Number.isSafeInteger(character) || line < 0 || character < 0 || line >= starts.length)
			throw new Error("Invalid LSP position");
		let end = (starts[line + 1] ?? text.length + 1) - 1;
		if (text[end - 1] === "\r" && text[end] === "\n") end--;
		const n = starts[line] + character;
		if (n > end || (n < end && /[\uDC00-\uDFFF]/.test(text[n]))) throw new Error("LSP edit splits a character or crosses a line boundary");
		return n;
	};
	const sorted = edits.map(edit => ({ start: offset(edit.range.start), end: offset(edit.range.end), value: edit.newText }))
		.sort((a, b) => a.start - b.start || a.end - b.end);
	const pieces: string[] = [];
	let cursor = 0;
	for (const { start, end, value } of sorted) {
		if (start < cursor || end < start || typeof value !== "string") throw new Error("Overlapping or invalid LSP edits");
		pieces.push(text.slice(cursor, start), value);
		cursor = end;
	}
	return pieces.join("") + text.slice(cursor);
}

function changed(doc: Document, latest: Diagnostic[]) {
	const next = new Set<string>();
	const errors = [];
	for (const diag of latest) {
		if (diag.severity !== undefined && diag.severity !== 1) continue;
		const signature = JSON.stringify([diag.range, diag.message, diag.code]);
		next.add(signature);
		if (!doc.seen.has(signature)) errors.push(diag);
	}
	doc.seen = next;
	return errors.slice(0, 12).map(({ range, message }) =>
		`${range.start.line + 1}:${range.start.character + 1}: ${message.slice(0, 500)}`).join("\n");
}

export default function lspDiagnostics(pi: ExtensionAPI, worker = Boolean(process.env.FIRESTORM_ACTIVATION_ID)) {
	const servers = new Map<string, Server>();
	function close() {
		for (const server of servers.values()) server.client.stop();
		servers.clear();
	}
	pi.on("session_shutdown", close);
	// A language server may run build tooling or read project configuration.
	// On a director's machine, only launch from an explicitly trusted project.
	if (!worker) pi.registerFlag("firestorm-lsp", { type: "boolean", default: false,
		description: "Enable Firestorm language-server subprocesses for this trusted checkout" });
	function serverFor(cwd: string, path: string) {
		if (!worker && !pi.getFlag("firestorm-lsp")) return;
		const lang = language(path);
		if (!lang || !executable("prlimit", cwd)) return;
		const key = cwd + "\0" + lang;
		const existing = servers.get(key);
		if (existing && !existing.client.stopped) return existing;
		for (const [key, server] of servers) if (server.client.stopped) servers.delete(key);
		const command = programs[lang].map(([name, args]) => ({ path: executable(name, cwd), args })).find(cmd => cmd.path);
		if (!command?.path) return;
		if (servers.size >= 3) {
			const oldest = servers.keys().next().value!;
			servers.get(oldest)?.client.stop();
			servers.delete(oldest);
		}
		const docs = new Map<string, Document>();
		const client = new LspClient(command.path, command.args, cwd, (method, params) => {
			if (method !== "textDocument/publishDiagnostics" || !Array.isArray(params?.diagnostics)) return;
			const doc = docs.get(params.uri);
			if (!doc || (typeof params.version === "number" && params.version !== doc.version)) return;
			doc.report = params.diagnostics;
			doc.wake?.();
		});
		const rootUri = pathToFileURL(cwd).href;
		const ready = client.request("initialize", {
			processId: process.pid, rootUri, workspaceFolders: [{ uri: rootUri, name: basename(cwd) }],
			capabilities: { general: { positionEncodings: ["utf-16"] }, textDocument: {
				publishDiagnostics: { versionSupport: true }, diagnostic: { dynamicRegistration: false },
			} },
			initializationOptions: lang === "rust" ? rustSettings : undefined,
		}, 3500).then(init => { client.notify("initialized", {}); return init?.capabilities ?? {}; })
			.catch(error => { client.stop(); throw error; });
		const server = { client, docs, ready, language: lang };
		servers.set(key, server);
		return server;
	}
	function syncDocument(server: Server, before: Snapshot, capabilities: any) {
		const uri = pathToFileURL(before.path).href;
		const previous = server.docs.get(uri);
		if (previous?.before.bytes.equals(before.bytes)) return { uri, doc: previous };
		const doc: Document = { before, version: (previous?.version ?? 0) + 1, seen: previous?.seen ?? new Set() };
		if (!previous && server.docs.size >= 24) {
			const victim = server.docs.keys().next().value!;
			server.client.notify("textDocument/didClose", { textDocument: { uri: victim } });
			server.docs.delete(victim);
		}
		server.docs.delete(uri);
		server.docs.set(uri, doc);
		const kind = capabilities.textDocumentSync?.change ?? capabilities.textDocumentSync;
		if (previous && kind === 1) {
			server.client.notify("textDocument/didChange", {
				textDocument: { uri, version: doc.version }, contentChanges: [{ text: before.text }],
			});
		} else if (previous && kind === 2) {
			const lines = previous.before.text.split("\n");
			server.client.notify("textDocument/didChange", {
				textDocument: { uri, version: doc.version },
				contentChanges: [{ range: { start: {line: 0, character: 0}, end: {
					line: lines.length - 1, character: lines.at(-1)!.length,
				} }, text: before.text }],
			});
		} else {
			if (previous) server.client.notify("textDocument/didClose", { textDocument: { uri } });
			server.client.notify("textDocument/didOpen", {
				textDocument: { uri, version: doc.version, languageId: lspLanguage(before.path, server.language), text: before.text },
			});
		}
		return { uri, doc };
	}
	pi.on("tool_result", async (event, ctx) => {
		if (event.isError || !["write", "edit"].includes(event.toolName) || typeof event.input.path !== "string") return;
		try {
			const path = workspacePath(ctx.cwd, event.input.path);
			const server = serverFor(ctx.cwd, path);
			if (!server) return;
			const caps = await server.ready;
			const { uri, doc } = syncDocument(server, snapshot(path), caps);
			if (caps.diagnosticProvider) {
				try {
					const report = await server.client.request("textDocument/diagnostic", { textDocument: { uri } }, 700);
					if (report?.kind === "full") doc.report = report.items;
				} catch { /* the server may publish instead */ }
			}
			if (!doc.report) await new Promise<void>(resolve => {
				const timer = setTimeout(() => { doc.wake = undefined; resolve(); }, 700);
				doc.wake = () => { clearTimeout(timer); doc.wake = undefined; resolve(); };
			});
			if (server.docs.get(uri) !== doc || !Array.isArray(doc.report)) return;
			const errors = changed(doc, doc.report);
			if (errors) return { content: [...event.content, { type: "text" as const, text: `New LSP errors in ${relative(ctx.cwd, path)}:\n${errors}` }],
				structuredContent: event.structuredContent };
		} catch { /* optional feedback must not obscure a successful edit */ }
	});

	pi.registerTool({
		name: "lsp", label: "Language server",
		description: "Semantic navigation or rename in a file with a supported, installed language server. Line/column are one-based (UTF-16). Rename previews by default; re-run with apply=true after review.",
		parameters: { type: "object", required: ["action", "path"], properties: {
			action: { type: "string", enum: ["definition", "references", "hover", "symbols", "rename"] },
			path: { type: "string" }, line: { type: "integer", minimum: 1 }, column: { type: "integer", minimum: 1 },
			newName: { type: "string", minLength: 1, maxLength: 256 }, apply: { type: "boolean", default: false },
		} },
		async execute(_id, input, signal, _update, ctx) {
			const { action, path, line, column, newName, apply } = input as {
				action: string; path: string; line?: number; column?: number; newName?: string; apply?: boolean;
			};
			const target = workspacePath(ctx.cwd, path);
			const server = serverFor(ctx.cwd, target);
			if (!server) return result("No enabled language server for this file.");
			if (action !== "symbols" && (!line || !column)) throw new Error("Line and column are required");
			if (action === "rename" && !newName?.trim()) throw new Error("Supply the new name");
			const caps = await server.ready;
			if (caps.positionEncoding && caps.positionEncoding !== "utf-16") throw new Error("Unsupported LSP position encoding");
			const { uri } = syncDocument(server, snapshot(target), caps);
			const opened = new Map<string, { doc: Document; before: Snapshot }>();
			if (action === "rename") {
				// Servers resolve references against their open buffers. Edits
				// from AST, bash, etc. need not have run the diagnostic hook.
				for (const previous of [...server.docs.values()]) {
					const before = snapshot(workspacePath(ctx.cwd, previous.before.path));
					const { uri, doc } = syncDocument(server, before, caps);
					opened.set(uri, { doc, before });
				}
			}
			const verifyOpened = () => {
				if (action !== "rename") return;
				if (server.client.stopped || server.docs.size !== opened.size)
					throw new Error("LSP open documents changed during rename; preview again");
				for (const [uri, { doc, before }] of opened) {
					if (server.docs.get(uri) !== doc)
						throw new Error("LSP open document changed during rename; preview again: " + before.path);
					workspacePath(ctx.cwd, before.path);
					verify(before);
				}
			};
			const value = await server.client.request("textDocument/" + (action === "symbols" ? "documentSymbol" : action),
				{ textDocument: { uri }, ...(line && column ? { position: { line: line - 1, character: column - 1 } } : {}),
					...(action === "references" ? { context: { includeDeclaration: true } } : {}),
					...(action === "rename" ? { newName } : {}) }, 4000, signal);
			if (!value || action !== "rename" || !apply) {
				verifyOpened();
				if (!value) return result("No LSP results.");
				const preview = JSON.stringify(value, null, 2);
				return result(preview.length > 24000 ? preview.slice(0, 24000) + "\n[LSP output clipped]" : preview);
			}
			const edit = value as WorkspaceEdit;
			if (edit.changes && edit.documentChanges) throw new Error("Workspace edit is ambiguous");
			const changes: Change[] = [];
			const plan = edit.documentChanges ?? Object.entries(edit.changes ?? {}).map(([uri, edits]) => ({ textDocument: { uri, version: null }, edits }));
			for (const item of plan) {
				if (!item.textDocument || !Array.isArray(item.edits)) throw new Error("Only text edits can be applied");
				const { uri, version } = item.textDocument;
				workspacePath(ctx.cwd, fileURLToPath(uri));
				const old = opened.get(uri);
				if (!old || (version != null && version !== old.doc.version))
					throw new Error("Cannot safely apply an unversioned or stale edit to an unopened file. Review the preview and edit manually.");
				changes.push({ before: old.before, after: editText(old.before.text, item.edits) });
			}
			signal?.throwIfAborted();
			// Verify the whole open set, even files absent from the server's edit.
			commit(changes, verifyOpened);
			return result(`Applied rename to ${changes.length} file(s).`);
		},
	});
}
