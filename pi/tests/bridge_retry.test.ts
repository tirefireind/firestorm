import test from "node:test";
import assert from "node:assert/strict";

import { postBridge } from "../src/index.ts";

test("retries one idempotent bridge call after a connection loss", async () => {
	const original = globalThis.fetch;
	const bodies: string[] = [];
	globalThis.fetch = async (_url, init) => {
		bodies.push(String(init?.body));
		if (bodies.length === 1) throw new TypeError("connection lost during web restart");
		return new Response(JSON.stringify({ ok: true }), { status: 200 });
	};
	try {
		const response = await postBridge("http://firestorm.invalid/api/agent/consult", "token",
			{ activation_id: "worker-a", idempotency_key: "same-tool-call" });
		assert.equal(response.status, 200);
		assert.equal(bodies.length, 2);
		assert.equal(bodies[0], bodies[1]);
	} finally {
		globalThis.fetch = original;
	}
});

test("retries a transient server response but preserves validation failures", async () => {
	const original = globalThis.fetch;
	let attempts = 0;
	globalThis.fetch = async () => {
		attempts++;
		return new Response("{}", { status: attempts === 1 ? 503 : 200 });
	};
	try {
		assert.equal((await postBridge("http://firestorm.invalid/api/agent/review", "token",
			{ idempotency_key: "review-1" })).status, 200);
		assert.equal(attempts, 2);
		globalThis.fetch = async () => {
			attempts++;
			return new Response("{}", { status: 409 });
		};
		assert.equal((await postBridge("http://firestorm.invalid/api/agent/review", "token",
			{ idempotency_key: "invalid" })).status, 409);
		assert.equal(attempts, 3);
	} finally {
		globalThis.fetch = original;
	}
});

// A fake clock: sleeping advances it, so a minute-long outage takes no real time.
function fakeClock() {
	let at = 0;
	return { now: () => at, sleep: async (ms: number) => { at += ms; } };
}

test("an agent's call outlasts a web restart instead of failing in-flight", async () => {
	const original = globalThis.fetch, clock = fakeClock();
	let attempts = 0;
	// The console is down for a minute while it restarts onto a new release, as a deploy does.
	globalThis.fetch = async () => {
		attempts++;
		if (clock.now() < 60_000) throw new TypeError("fetch failed: connect ECONNREFUSED");
		return new Response(JSON.stringify({ ok: true }), { status: 200 });
	};
	try {
		const response = await postBridge("http://firestorm.invalid/api/agent/supervise", "token",
			{ activation_id: "sv-head", idempotency_key: "grade-1", action: "grade_turn" }, clock);
		assert.equal(response.status, 200);
		assert.ok(attempts > 6, `retried ${attempts} times`);
	} finally {
		globalThis.fetch = original;
	}
});

test("a bridge down past the patience is reported, not retried forever", async () => {
	const original = globalThis.fetch, clock = fakeClock();
	globalThis.fetch = async () => { throw new TypeError("fetch failed: connect ECONNREFUSED"); };
	try {
		await assert.rejects(postBridge("http://firestorm.invalid/api/agent/look", "token", { idempotency_key: "k" }, clock),
			/fetch failed/);
		assert.ok(clock.now() <= 90_000, `gave up at ${clock.now()} ms`);
		assert.ok(clock.now() >= 80_000, `gave up early, at ${clock.now()} ms`);
	} finally {
		globalThis.fetch = original;
	}
});

test("slow bridge attempts have 30 seconds each within the same retry budget", async t => {
	const clock = fakeClock();
	const original = globalThis.fetch;
	const limits: number[] = [];
	t.mock.method(AbortSignal, "timeout", (ms: number) => {
		limits.push(ms);
		return new AbortController().signal;
	});
	globalThis.fetch = async () => {
		await clock.sleep(limits.at(-1)!);
		throw new Error("attempt timed out");
	};
	t.after(() => { globalThis.fetch = original; });
	await assert.rejects(postBridge("http://firestorm.invalid/api/agent/look", "token", {}, clock), /attempt timed out/);
	assert.deepEqual(limits, [30_000, 30_000, 29_250]);
	assert.equal(clock.now(), 90_000);
});
