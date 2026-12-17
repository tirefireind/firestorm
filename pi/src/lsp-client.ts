import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { childEnv, executable } from "./subprocess.ts";

const MAX_MESSAGE = 4 * 1024 * 1024;
const IDLE_MS = 60000;
type Json = Record<string, unknown>;
type Pending = { resolve: (value: any) => void; reject: (error: Error) => void };

export class LspFrames {
	private bytes = Buffer.alloc(0);
	push(chunk: Buffer): Json[] {
		this.bytes = Buffer.concat([this.bytes, chunk]);
		const messages: Json[] = [];
		while (this.bytes.length) {
			const end = this.bytes.indexOf("\r\n\r\n");
			if (end < 0) {
				if (this.bytes.length > 1024) throw new Error("LSP header too large");
				break;
			}
			const length = Number(/^Content-Length: (\d+)\s*$/im.exec(this.bytes.toString("ascii", 0, end))?.[1]);
			if (!Number.isSafeInteger(length) || length < 1 || length > MAX_MESSAGE || end > 1024)
				throw new Error("Invalid LSP frame length");
			if (this.bytes.length < end + 4 + length) break;
			messages.push(JSON.parse(this.bytes.toString("utf8", end + 4, end + 4 + length)));
			this.bytes = this.bytes.subarray(end + 4 + length);
		}
		return messages;
	}
}

export class LspClient {
	private child: ChildProcessWithoutNullStreams;
	private pending = new Map<number, Pending>();
	private id = 0;
	private idle?: ReturnType<typeof setTimeout>;
	stopped = false;
	private receive: (method: string, params: any) => void;

	constructor(binary: string, args: string[], cwd: string, receive: (method: string, params: any) => void) {
		this.receive = receive;
		// Limit each process's virtual memory (inherited by descendants); never
		// silently start an unbounded project server in the background on a host.
		const limiter = executable("prlimit", cwd);
		if (!limiter) throw new Error("prlimit is unavailable");
		this.child = spawn(limiter, ["--as=8589934592:8589934592", "--", binary, ...args], {
			cwd, detached: true, env: { ...childEnv(), NODE_OPTIONS: "--max-old-space-size=384" }, stdio: ["pipe", "pipe", "pipe"],
		});
		const parser = new LspFrames();
		this.child.stderr.resume();
		this.child.stdin.on("error", () => this.stop());
		this.child.stdout.on("data", (chunk: Buffer) => {
			try { for (const data of parser.push(chunk)) this.dispatch(data); }
			catch { this.stop(); }
		});
		this.child.on("error", () => this.stop());
		this.child.on("exit", () => this.stop());
		this.touch();
	}

	private touch() {
		clearTimeout(this.idle);
		this.idle = setTimeout(() => this.stop(), IDLE_MS);
		this.idle.unref();
	}

	stop() {
		if (this.stopped) return;
		this.stopped = true;
		clearTimeout(this.idle);
		try { if (this.child.pid) process.kill(-this.child.pid, "SIGKILL"); } catch { /* already exited */ }
		this.child.stdin.destroy();
		this.child.stdout.destroy();
		this.child.stderr.destroy();
		for (const call of this.pending.values()) call.reject(new Error("Language server stopped"));
		this.pending.clear();
	}

	private send(data: Json) {
		if (this.stopped) throw new Error("Language server stopped");
		const body = JSON.stringify({ jsonrpc: "2.0", ...data });
		if (Buffer.byteLength(body) > MAX_MESSAGE || this.child.stdin.writableLength > MAX_MESSAGE) {
			this.stop();
			throw new Error("LSP request exceeds the buffer limit");
		}
		this.child.stdin.write(`Content-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}`);
	}

	private dispatch(data: Json) {
		if (typeof data.method === "string") {
			if (data.id === undefined || data.id === null) this.receive(data.method, data.params);
			else if (data.method === "workspace/configuration") {
				const items = (data.params as { items?: unknown[] })?.items;
				this.send({ id: data.id, result: Array.isArray(items) ? items.map(() => null) : [] });
			} else {
				// We never grant a server the ability to mutate the workspace via applyEdit.
				this.send({ id: data.id, error: { code: -32601, message: "Client does not implement " + data.method } });
			}
			return;
		}
		const pending = typeof data.id === "number" ? this.pending.get(data.id) : undefined;
		if (!pending) return;
		if (data.error) pending.reject(new Error("Language server rejected the request: " + JSON.stringify(data.error).slice(0, 512)));
		else pending.resolve(data.result);
	}

	notify(method: string, params: unknown) {
		this.touch();
		this.send({ method, params });
	}

	request(method: string, params: unknown, ms: number, signal?: AbortSignal) {
		signal?.throwIfAborted();
		this.touch();
		const id = ++this.id;
		return new Promise<any>((resolve, reject) => {
			const cleanup = () => {
				clearTimeout(timer);
				signal?.removeEventListener("abort", cancel);
				this.pending.delete(id);
			};
			const cancel = () => {
				cleanup();
				if (!this.stopped) {
					try { this.send({ method: "$/cancelRequest", params: { id } }); } catch { /* closing */ }
				}
				reject(new Error(`LSP request cancelled or timed out: ${method}`));
			};
			const timer = setTimeout(cancel, ms);
			signal?.addEventListener("abort", cancel, { once: true });
			this.pending.set(id, {
				resolve: value => { cleanup(); resolve(value); },
				reject: error => { cleanup(); reject(error); },
			});
			try { this.send({ id, method, params }); } catch (error) { cleanup(); reject(error); }
		});
	}
}
