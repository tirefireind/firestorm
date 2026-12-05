import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { spawn } from "node:child_process";
import { closeSync, writeFileSync } from "node:fs";
import { constants } from "node:os";
import { excerpt, LOG_LIMIT, newLog, PAGE, page, resolveLog, RESULT_PAGE } from "./tool_logs.ts";

const text = (value: string) => [{ type: "text" as const, text: value }];
const string = { type: "string" } as const;
const number = { type: "number" } as const;
const boolean = { type: "boolean" } as const;
type BashInput = { command: string; timeout?: number; keyword?: string };
// The role's tool timeout policy is the only limit. Without one, a command may run an hour.
const UNCONFIGURED_SECONDS = 3600;

async function shell(ctx: ExtensionContext, input: BashInput, seconds: number,
	signal: AbortSignal | undefined, progress: (bytes: number, log: string) => void) {
	signal?.throwIfAborted();
	const { log, fullOutputPath, fd } = newLog(ctx);
	const start = performance.now();
	let bytes = 0, reason = "", lastProgress = 0;
	const env = { ...process.env, PI_SESSION_ID: ctx.sessionManager.getSessionId?.(),
		PI_SESSION_FILE: ctx.sessionManager.getSessionFile(), PI_MODEL: ctx.model?.id,
		PI_PROVIDER: ctx.model?.provider, PI_REASONING_LEVEL: ctx.thinkingLevel };
	let exitCode: number;
	try {
		// One pipe preserves producer write order. Keep the process group until stdio closes,
		// including when the shell exits before a child which inherited its output.
		const child = spawn("/bin/bash", ["-c", "exec 2>&1\n" + input.command],
			{ cwd: ctx.cwd, env, detached: true, stdio: ["ignore", "pipe", "pipe"] });
		const stop = (why: string) => {
			if (reason) return;
			reason = why;
			try { if (child.pid) process.kill(-child.pid, "SIGKILL"); } catch (err) {
				if ((err as NodeJS.ErrnoException).code !== "ESRCH") throw err;
			}
			child.stdout.destroy();
			child.stderr.destroy();
		};
		const collect = (chunk: Buffer) => {
			if (reason) return;
			const keep = chunk.subarray(0, LOG_LIMIT - bytes);
			try {
				writeFileSync(fd, keep);
				bytes += keep.length;
				if (keep.length !== chunk.length) return stop("log limit");
				if (Date.now() - lastProgress >= 1000) {
					lastProgress = Date.now();
					progress(bytes, log);
				}
			} catch (err) { stop("capture failed: " + String(err)); }
		};
		child.stdout.on("data", collect);
		child.stderr.on("data", collect);
		const timer = setTimeout(() => stop("timeout"), seconds * 1000);
		const abort = () => stop("cancelled");
		const completion = new Promise<number>((resolve, reject) => {
			child.once("error", reject);
			child.once("close", (code, sig) => resolve(code ?? (sig ? 128 + constants.signals[sig] : 1)));
		});
		signal?.addEventListener("abort", abort, {once:true});
		if (signal?.aborted) abort();
		try { exitCode = await completion; }
		finally { clearTimeout(timer); signal?.removeEventListener("abort", abort); }
	} finally { closeSync(fd); }
	const output = await excerpt(fullOutputPath, input.keyword);
	const secondsElapsed = (performance.now() - start) / 1000;
	const status = reason || "exit " + exitCode;
	const fields = { output, exit_code: exitCode, timed_out: reason === "timeout", status, deadline_seconds: seconds,
		truncated: bytes > PAGE || Boolean(input.keyword) || reason === "log limit", log,
		full_output_path: fullOutputPath, bytes, wall_time_seconds: secondsElapsed };
	return { content: text(output + "\n[" + status + ", " + secondsElapsed.toFixed(2) + "s, " + bytes + " bytes, log " + log + "]"),
		details: {log, fullOutputPath}, structuredContent: fields, isError: Boolean(reason) || exitCode !== 0 };
}

function limitBatch(source: string, seconds: number) {
	const first = source.split("\n", 1)[0].trimStart();
	const marker = "// @options:";
	const hasOptions = first.startsWith(marker);
	const opts = hasOptions ? JSON.parse(first.slice(marker.length)) : {};
	if (!opts || typeof opts !== "object" || Array.isArray(opts)) throw new Error("Invalid codemode options");
	for (const [key, ceiling] of Object.entries({ timeout_ms: seconds * 1000, max_output_tokens: 4096 })) {
		const value = opts[key];
		if (value !== undefined && (!Number.isSafeInteger(value) || value < (key === "timeout_ms" ? 1 : 0)))
			throw new Error("Invalid codemode option " + key);
		opts[key] = Math.min(value ?? (key === "max_output_tokens" ? 2048 : ceiling), ceiling);
	}
	return marker + " " + JSON.stringify(opts) + "\n" + (hasOptions ? source.split("\n").slice(1).join("\n") : source);
}

export function registerBounds(pi: ExtensionAPI, policy: Record<string, number>) {
	pi.on("tool_call", event => {
		if (event.toolName === "codemode") {
			const batch = policy.codemode ?? (Math.max(policy.default ?? 0, policy.bash ?? 0) || UNCONFIGURED_SECONDS);
			try { event.input.code = limitBatch(event.input.code as string, batch); }
			catch (err) { return { block: true, reason: String(err) }; }
		}
	});
	pi.registerTool({
		name: "bash", label: "Bash", description: "Run a shell command with a hard deadline (the role's limit, unless you ask for less) and a saved combined log. Returns small output or diagnostic matches and a tail. Use keyword for a literal match and firestorm_log for more.",
		parameters: {type:"object", required:["command"], properties:{command:string, timeout:{type:"number",exclusiveMinimum:0,description:"Seconds"},keyword:{type:"string",minLength:1,maxLength:128}}},
		outputSchema: {type:"object",properties:{output:string, exit_code:number, timed_out:boolean, status:string,
			deadline_seconds:number, truncated:boolean, log:string, full_output_path:string, bytes:number,
			wall_time_seconds:number},
			required:["output","exit_code","timed_out","status","deadline_seconds","truncated","log","full_output_path",
				"bytes","wall_time_seconds"]},
		async execute(_id, params, signal, update, ctx) {
			const input = params as BashInput;
			const max = policy.bash ?? policy.default ?? UNCONFIGURED_SECONDS;
			const seconds = Math.min(input.timeout ?? max, max);
			return shell(ctx, input, seconds, signal, (bytes, log) => update?.({content:[], details:{log,bytes}}));
		},
	});
	pi.registerTool({
		name:"firestorm_log", label:"Inspect invocation log",
		description:"Read a saved result by byte offset (default 0), select the tail, or search line previews by literal keyword. Pages return the next offset.",
		parameters:{type:"object",required:["log"],properties:{log:string,offset:{type:"integer",minimum:0},tail:boolean,keyword:{type:"string",minLength:1,maxLength:128}}},
		async execute(_id, input, _signal, _update, ctx) {
			const {log,keyword,tail,offset} = input as {log:string; keyword?:string; tail?:boolean; offset?:number};
			const path = resolveLog(ctx, log);
			if (keyword || tail) return {content:text(await excerpt(path, keyword, tail)),details:{log}};
			const {output,next} = await page(path, offset ?? 0, RESULT_PAGE);
			return {content:text(output + (next === null ? "" : "\n[Next byte offset " + next + "]")), details:{log,next}};
		},
	});
	pi.on("tool_result", async (event, ctx) => {
		if (!["read","grep","find","ls"].includes(event.toolName) || event.content.some(c => c.type !== "text")) return;
		const original = event.content.map(c => c.type === "text" ? c.text : "").join("\n");
		// Pi's own read window already bounds a read; only a result beyond a large page is paged.
		if (Buffer.byteLength(original) <= RESULT_PAGE) return;
		const {log,fullOutputPath,fd} = newLog(ctx);
		try { writeFileSync(fd, original); } finally { closeSync(fd); }
		const first = await page(fullOutputPath, 0, RESULT_PAGE);
		const output = first.output + "\n[Result continues in firestorm_log " + log + " at byte offset " + first.next + "]";
		return {content:text(output),details:{log,fullOutputPath},structuredContent:output};
	});
}
