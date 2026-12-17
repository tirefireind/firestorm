// Loaded only by the manual local Pi smoke test.
import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import type { ExtensionAPI, ExtensionContext, ToolDefinition } from "@earendil-works/pi-coding-agent";

type Item = { source: string; new_head_sha?: string; merge_commit_sha?: string; action_required: boolean };
type Page = { cursor: string; done: boolean; briefing: unknown; interval_seconds: number };

async function checkWatchDelivery(root: string, ctx: ExtensionContext) {
	const { default: watch } = await import(join(root, "package", "extensions", "firestorm-watch.ts"));
	const { briefings: tape, completion } = JSON.parse(readFileSync(join(root, "watch-progress.json"), "utf8")) as {
		briefings: Record<string, { filters: Record<string, string | number | boolean>; pages: Record<string, Page> }>;
		completion: { active: unknown; blocked_idle: unknown };
	};
	const tools = new Map<string, ToolDefinition>();
	const shown: Array<{ customType: string; content: string; details: { items?: Item[]; reason?: string }; wake: boolean }> = [];
	watch({
		on() {},
		registerTool: (tool: ToolDefinition) => tools.set(tool.name, tool),
		sendMessage: (msg: Omit<(typeof shown)[number], "wake">, opts: { triggerTurn: boolean }) => {
			shown.push({ ...msg, wake: opts.triggerTurn });
		},
	});
	const { fetch, setInterval, clearInterval } = globalThis;
	const timers = new Map<ReturnType<typeof setInterval>, () => void>();
	globalThis.setInterval = ((callback: () => void) => {
		const timer = setInterval(() => {}, 60_000);
		timers.set(timer, callback);
		return timer;
	}) as typeof setInterval;
	globalThis.clearInterval = (timer) => {
		if (timer) timers.delete(timer);
		clearInterval(timer);
	};
	let reply: unknown;
	const requests: URL[] = [];
	globalThis.fetch = async (input) => {
		requests.push(new URL(String(input)));
		return Response.json(reply);
	};
	const call = (name: string, args: unknown) => tools.get(name)!.execute(name, args, undefined, undefined, ctx as never);
	const tick = async () => {
		for (const callback of timers.values()) callback();
		await new Promise<void>((resolve) => setImmediate(resolve));
	};
	const watchName = "source-review-progress";
	const arm = (filters: object) => call("firestorm_watch_briefing", { name: watchName, ...filters });
	const stop = () => call("firestorm_unwatch_events", { names: [watchName] });
	try {
		// The explicit debug tool still uses the raw path, exact PR filter and one-shot behavior.
		reply = { events: [] };
		await call("firestorm_watch_events", { name: "debug", sources: ["review_result"], prs: [1139], once: true });
		assert.equal(requests.at(-1)!.pathname, "/api/events");
		reply = { events: [1138, 1139].map(pr => ({ id: `review-${pr}`, source: "review_result", pr, summary: `Review stale · PR #${pr}` })) };
		await tick();
		assert.deepEqual(shown.splice(0).map(msg => msg.wake), [true]);
		assert.equal(timers.size, 0);

		for (const [scenario, { filters, pages }] of Object.entries(tape)) {
			let cursor: string | undefined;
			for (const [stage, page] of Object.entries(pages)) {
				reply = page;
				if (stage === "arm" || stage === "rearm") {
					await arm(filters);
					cursor = undefined;
				} else {
					await tick();
				}
				const request = requests.at(-1)!;
				assert.equal(request.pathname, "/api/watch-briefings");
				assert.deepEqual(Object.fromEntries(request.searchParams), {
					mode: "pr_progress", ...Object.fromEntries(Object.entries(filters).map(([k, v]) => [k, String(v)])),
					...(cursor === undefined ? {} : { cursor }),
				});
				cursor = page.cursor;
				const delivery = shown.splice(0);
				const expected = stage === "merge" || (stage === "other_merge" && scenario === "normal") ? "pr_merged"
					: stage === "push" && scenario === "pushes" ? "pr_head_changed"
					: stage === "blocker" && scenario !== "merge" ? "pr_action_required" : undefined;
				assert.equal(delivery.length, expected ? 1 : 0, `${scenario}: ${stage}`);
				if (expected) {
					const [msg] = delivery;
					assert.equal(msg.wake, true);
					assert.equal(msg.customType, "firestorm_briefing");
					assert.deepEqual(msg.details.items!.map(item => item.source), [expected]);
					const [item] = msg.details.items!;
					if (expected === "pr_merged") assert.equal(item.merge_commit_sha, "c".repeat(40));
					if (expected === "pr_action_required") assert.equal(item.action_required, true);
					if (expected === "pr_head_changed") {
						assert.match(msg.content, /Change pushed/);
						assert.equal(item.new_head_sha, "b".repeat(40));
					}
				}
				assert.equal(timers.size, page.done ? 0 : 1, `${scenario}: ${stage}`);
			}
			await stop();
		}
		reply = { cursor: "armed", interval_seconds: 300, done: false, briefing: null };
		await arm({ mode: "routine_digest", once: true });
		reply = { cursor: "next", interval_seconds: 300, done: false, briefing: { content: "Passive", wake: false, items: [] } };
		await tick();
		assert.deepEqual(shown.map(msg => msg.wake), [false]);
		assert.equal(timers.size, 0);
	} finally {
		await call("firestorm_unwatch_events", {});
		Object.assign(globalThis, { fetch, setInterval, clearInterval });
	}

	// Use real Store frames: a park blocker must not hide turn completion from the shipped watcher.
	const WebSocket = globalThis.WebSocket;
	let deliver!: (packet: unknown) => void;
	globalThis.WebSocket = class {
		onmessage?: (event: { data: string }) => void;
		constructor() { deliver = (packet) => this.onmessage!({ data: JSON.stringify(packet) }); }
		close() {}
	} as unknown as typeof WebSocket;
	shown.length = 0;
	try {
		await call("firestorm_watch", { job_ids: [watchName], base_url: "https://forge.test" });
		deliver(completion.active);
		assert.equal(shown.length, 0);
		deliver(completion.blocked_idle);
		assert.deepEqual(shown.splice(0).map(msg => [msg.wake, msg.details.reason]), [[true, "turn_completed_idle"]]);

		await call("firestorm_watch", { job_ids: [watchName], base_url: "https://forge.test", notify_if_already_idle: true });
		deliver(completion.blocked_idle);
		assert.deepEqual(shown.splice(0).map(msg => [msg.wake, msg.details.reason]), [[true, "turn_completed_idle"]]);
	} finally {
		await call("firestorm_unwatch", {});
		globalThis.WebSocket = WebSocket;
	}
}

export default function smoke(pi: ExtensionAPI) {
	pi.on("session_start", async (_event, ctx) => {
		const root = process.env.FIRESTORM_SMOKE_DIR!;
		const report = join(root, "smoke.result");
		try {
			const loaded = new Map(pi.getAllTools().map(tool => [tool.name, tool]));
			assert.match(loaded.get("read")!.description, /content-hash/);
			for (const name of ["ast_grep", "checkpoint", "rewind"])
				assert.ok(loaded.has(name), `Package did not register ${name}`);
			if (process.env.FIRESTORM_ROLE) {
				assert.ok(loaded.has("firestorm_supervise"), "Worker bridge not loaded");
				assert.ok(!loaded.has("firestorm_watch"), "Worker loaded director tools");
				assert.equal(loaded.has("ast_edit"), process.env.FIRESTORM_ROLE === "mender");
				assert.equal(loaded.has("lsp"), process.env.FIRESTORM_ROLE === "mender");
				writeFileSync(report, "ok\n");
				return;
			}
			assert.ok(!loaded.has("firestorm_supervise"), "Director loaded the authenticated worker bridge");
			for (const name of ["lsp", "ast_edit", "firestorm_watch", "firestorm_unwatch", "firestorm_watches", "firestorm_spawn",
				"firestorm_watch_events", "firestorm_watch_briefing", "firestorm_unwatch_events"])
				assert.ok(loaded.has(name), `Package did not register ${name}`);
			await checkWatchDelivery(root, ctx);
			const tools = new Map<string, ToolDefinition>();
			const { default: hashline } = await import(join(root, "package", "src", "hashline.ts"));
			hashline({ registerTool: (tool: ToolDefinition) => tools.set(tool.name, tool) });
			const path = join(root, "source.txt");
			writeFileSync(path, "hello\nworld\n");
			const read = await tools.get("read")!.execute("r", { path, limit: 1 }, undefined, undefined, ctx as never);
			assert.match(String(read.structuredContent), /^1:2c\| hello\n\n\[.*offset=2/);
			await tools.get("edit")!.execute("e", { path, edits: [{ start: "1:2c", newText: "hi" }] }, undefined, undefined, ctx as never);
			assert.equal(readFileSync(path, "utf-8"), "hi\nworld\n");
			await tools.get("edit")!.execute("e2", { path, edits: [{ oldText: "world", newText: "director" }] }, undefined, undefined, ctx as never);
			assert.equal(readFileSync(path, "utf-8"), "hi\ndirector\n");
			if (process.env.PI_SMOKE_AST_GREP) {
				const { default: astGrep } = await import(join(root, "package", "src", "ast-grep.ts"));
				astGrep({ registerTool: (tool: ToolDefinition) => tools.set(tool.name, tool) });
				const path = join(root, "source.py");
				writeFileSync(path, "print(42)\n");
				// Invalid YAML, not a native payload. Search must ignore it.
				writeFileSync(join(root, "sgconfig.yml"), "ruleDirs: [");
				const args = { path, lang: "python", pattern: "print($VALUE)", rewrite: "log($VALUE)" };
				const search = await tools.get("ast_grep")!.execute("ast", args, undefined, undefined, ctx as never);
				assert.match((search.content[0] as { text: string }).text, /source.py:1: print\(42\)/);
				const preview = await tools.get("ast_edit")!.execute("preview", args, undefined, undefined, ctx as never);
				assert.match((preview.content[0] as { text: string }).text, /\+log\(42\)/);
				await tools.get("ast_edit")!.execute("apply", { ...args, apply: true }, undefined, undefined, ctx as never);
				assert.equal(readFileSync(path, "utf8"), "log(42)\n");
			}
			writeFileSync(report, "ok\n");
		} catch (err) {
			writeFileSync(report, (err as Error).stack ?? String(err));
		}
	});
}
