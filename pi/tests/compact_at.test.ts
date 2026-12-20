import test from "node:test";
import assert from "node:assert/strict";
import compactAt, { COMPACT_AT, parseCompactAt } from "../src/compact-at.ts";

function fake(launched?: string, branch: unknown[] = []) {
	const hooks = new Map<string, Function>(), commands = new Map<string, any>(), entries: Array<[string, unknown]> = [];
	compactAt({
		on(name: string, fn: Function) { hooks.set(name, fn); },
		registerCommand(name: string, options: unknown) { commands.set(name, options); },
		appendEntry(type: string, data: unknown) { entries.push([type, data]); branch.push({ type: "custom", customType: type, data }); },
	} as any, launched);
	let compactions = 0, idle = true, finish: { onComplete: Function; onError: Function } | undefined;
	const ctx = (tokens: number | null) => ({
		getContextUsage: () => ({ tokens, contextWindow: 1_000_000 }),
		isIdle: () => idle,
		sessionManager: { getBranch: () => branch },
		compact(options: any) { compactions++; finish = options; },
	});
	const fire = (name: string, tokens: number | null = null, event = {}) => hooks.get(name)!(event, ctx(tokens));
	return {
		fire, entries, set: (args: string) => commands.get(COMPACT_AT).handler(args, ctx(null)),
		get compactions() { return compactions; }, get finish() { return finish!; }, busy(on: boolean) { idle = !on; },
	};
}

test("thresholds are whole token counts in range, or off", () => {
	assert.equal(parseCompactAt("200000"), 200_000);
	assert.equal(parseCompactAt(" off "), null);
	assert.equal(parseCompactAt(""), null);
	for (const bad of ["9999", "10000001", "2e5", "-5", "200k"]) assert.throws(() => parseCompactAt(bad));
});

test("with no threshold set it never compacts: Pi's own policy is all there is", () => {
	const pi = fake();
	pi.fire("session_start");
	pi.fire("agent_settled", 900_000);
	assert.equal(pi.compactions, 0);
});

test("does not compact a terminal model error, but still compacts after a recovered retry", () => {
	const pi = fake("200000");
	const failure = { message: { role: "assistant", stopReason: "error" } };
	pi.fire("session_start");
	pi.fire("agent_start");
	pi.fire("message_end", null, failure);
	pi.fire("agent_settled", 250_000);
	assert.equal(pi.compactions, 0);
	pi.fire("agent_start");
	pi.fire("message_end", null, failure);
	pi.fire("agent_start");
	pi.fire("message_end", null, { message: { role: "assistant", stopReason: "stop" } });
	pi.fire("agent_settled", 250_000);
	assert.equal(pi.compactions, 1);
});

test("compacts once per crossing, between runs, and rearms when context falls back", () => {
	const pi = fake("200000");
	pi.fire("session_start");
	pi.fire("agent_settled", 150_000);
	assert.equal(pi.compactions, 0);
	pi.busy(true);
	pi.fire("agent_settled", 250_000);
	assert.equal(pi.compactions, 0, "never while Pi is busy");
	pi.busy(false);
	pi.fire("agent_settled", 250_000);
	pi.fire("agent_settled", 250_000);
	assert.equal(pi.compactions, 1, "one compaction in flight at a time");
	pi.finish.onComplete();
	pi.fire("agent_settled", 230_000);
	assert.equal(pi.compactions, 1, "still over after compacting: wait for it to fall back first");
	pi.fire("agent_settled", 120_000);
	pi.fire("agent_settled", 260_000);
	assert.equal(pi.compactions, 2);
});

test("a failed compaction retries; nothing to compact satisfies the crossing", () => {
	const pi = fake("200000");
	pi.fire("session_start");
	pi.fire("agent_settled", 250_000);
	pi.finish.onError(new Error("provider timeout"));
	pi.fire("agent_settled", 250_000);
	assert.equal(pi.compactions, 2);
	pi.finish.onError(new Error("Nothing to compact"));
	pi.fire("agent_settled", 250_000);
	assert.equal(pi.compactions, 2);
});

test("a new run clears a compaction Pi never reported back on", () => {
	const pi = fake("200000");
	pi.fire("session_start");
	pi.fire("agent_settled", 250_000);
	pi.fire("agent_start");
	pi.fire("agent_settled", 250_000);
	assert.equal(pi.compactions, 2);
});

test("the command changes the threshold at once and keeps it in the session for a resume", async () => {
	const branch: unknown[] = [];
	const pi = fake(undefined, branch);
	pi.fire("session_start");
	await pi.set("300000");
	assert.deepEqual(pi.entries, [[COMPACT_AT, { tokens: 300_000 }]]);
	pi.fire("agent_settled", 350_000);
	assert.equal(pi.compactions, 1);
	await assert.rejects(pi.set("lots"));
	// A resumed session restores the latest setting over the launch's.
	const resumed = fake("100000", branch);
	resumed.fire("session_start");
	resumed.fire("agent_settled", 200_000);
	assert.equal(resumed.compactions, 0);
	await pi.set("off");
	const cleared = fake("100000", branch);
	cleared.fire("session_start");
	cleared.fire("agent_settled", 900_000);
	assert.equal(cleared.compactions, 0, "off is a setting too, and it outranks the launch's");
});
