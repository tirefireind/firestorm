import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { tattle } from "../../../tattle/pi/src/extension.ts";
import { appendEvent } from "../../../tattle/pi/src/ledger.ts";
import { registerCheckoutPin } from "../src/notices.ts";

function hooks() {
	const handlers = new Map<string, Function[]>();
	const ctx = {
		isIdle: () => true,
		abort: () => { throw new Error("unexpected abort"); },
		sessionManager: { getBranch: () => [], getSessionId: () => "checkout-pin-broker" },
		ui: { setStatus() {} },
	};
	const pi = {
		on: (event: string, hook: Function) => handlers.set(event, [...(handlers.get(event) ?? []), hook]),
		getSessionName: () => "broker",
		registerTool() {},
		registerCommand() {},
		appendEntry() {},
		sendUserMessage(_message: string) {},
	};
	return { pi, ctx, fire: (event: string, payload = {}) => Promise.all((handlers.get(event) ?? []).map(h => h(payload, ctx))) };
}

async function waitForSharedWaiter(writerPid: number, signal: AbortSignal) {
	// Linux lists a blocked flock with "->" and the ID of the lock it is
	// waiting behind. Observe the actual reader in the kernel, not just that
	// the extension requested a turn or that its reader process was spawned.
	for (;;) {
		const locks = (await readFile("/proc/locks", { encoding: "utf8", signal })).split("\n").map(line => line.trim().split(/\s+/));
		const writer = locks.find(row => row[1] === "FLOCK" && row[3] === "WRITE" && row[4] === String(writerPid));
		if (writer && locks.some(row =>
			row[0] === writer[0] && row[1] === "->" && row[2] === "FLOCK" && row[4] === "READ" && row[6] === writer[5],
		)) return;
	}
}

test("a broker wake waits for refresh, then starts with the new pin and holds it through settlement", { timeout: 10_000 }, async t => {
	const dir = mkdtempSync(join(tmpdir(), "checkout-pin-"));
	const pin = join(dir, "checkout-pin.json");
	const old = "Checkout: /mounted at trunk " + "a".repeat(40);
	const current = "Checkout: /mounted at trunk " + "b".repeat(40);
	writeFileSync(pin, JSON.stringify(old));
	const writer = spawn("/usr/bin/flock", ["--exclusive", "--no-fork", "--", pin, "/usr/bin/cat"], {
		stdio: ["pipe", "pipe", "inherit"],
	});
	const closed = once(writer, "close");
	const { pi, fire } = hooks();
	registerCheckoutPin(pi as any, pin);
	try {
		const acquired = once(writer.stdout, "data");
		writer.stdin.write("ready\n");
		await acquired;
		writeFileSync(pin, "null"); // The writer has invalidated the receipt and is changing the tree.

		const configPath = join(dir, "tattle.json");
		const ledgerDir = join(dir, "ledgers");
		mkdirSync(ledgerDir);
		writeFileSync(configPath, JSON.stringify({ dir: ledgerDir, brokers: { broker: ["work"] }, pollMs: 60_000 }));
		const ledger = join(ledgerDir, "work.jsonl");
		const row = { v: 1, by: "worker", item: "a", ts: "2026-11-22T12:00:00Z" };
		appendEvent(ledger, { ...row, event: "queued", done: "Check the real broker" }, { create: true });
		const broker = tattle(pi as any, { configPath });
		let turn: Promise<any[]> | undefined;
		pi.sendUserMessage = text => {
			assert.match(text, /^tattle: work /);
			turn = fire("before_agent_start", { messageType: "user", prompt: text });
		};
		await fire("session_start");
		appendEvent(ledger, { ...row, event: "checkpoint", sha: "1234567", evidence: "ok", receipt: "r.log" }, { create: false });
		broker.tick();
		assert.ok(turn, "the real broker requested a direct turn without runner RPC");
		assert.ok(writer.pid);
		const observed = new AbortController();
		try {
			await Promise.race([
				waitForSharedWaiter(writer.pid, AbortSignal.any([t.signal, observed.signal])),
				turn.then(() => assert.fail("the broker started before its checkout reader reached the held writer lock")),
			]);
		} finally {
			observed.abort();
		}
		writeFileSync(pin, JSON.stringify(current));
		writer.stdin.end();
		await closed;
		assert.equal((await turn)[0]?.message.content, current);

		const tryWriter = () => spawnSync("/usr/bin/flock", ["--exclusive", "--nonblock", "--", pin, "/usr/bin/true"]).status;
		assert.equal(tryWriter(), 1, "the turn still owns the shared lock");
		await fire("agent_settled");
		assert.equal(tryWriter(), 0);
	} finally {
		writer.kill();
		await closed;
		await fire("session_shutdown");
		rmSync(dir, { recursive: true, force: true });
	}
});

test("a direct custom wake aborts rather than reading a quarantined worktree", async () => {
	const dir = mkdtempSync(join(tmpdir(), "checkout-pin-"));
	const pin = join(dir, "checkout-pin.json");
	writeFileSync(pin, "null");
	const { pi, ctx, fire } = hooks();
	let aborted = false;
	ctx.abort = () => { aborted = true; };
	registerCheckoutPin(pi as any, pin);
	try {
		await assert.rejects(fire("before_agent_start", { messageType: "custom" }), /checkout pin is unverified/);
		assert.equal(aborted, true);
	} finally {
		await fire("session_shutdown");
		rmSync(dir, { recursive: true, force: true });
	}
});
