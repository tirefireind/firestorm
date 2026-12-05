import test from "node:test";
import assert from "node:assert/strict";
import extension from "../src/index.ts";

test("a prime's /goal and /subgoal read its objective and never restate it", async t => {
	const commands = new Map<string, any>(), sent: string[] = [], posted: unknown[] = [];
	const env = { FIRESTORM_ACTIVATION_ID: "sv-1", FIRESTORM_ACTIVATION_TOKEN: "t", FIRESTORM_BRIDGE_URL: "http://bridge" };
	const before = { ...process.env }, fetched = globalThis.fetch;
	Object.assign(process.env, env);
	globalThis.fetch = (async (url: string, init: RequestInit) => {
		posted.push([url, JSON.parse(String(init.body))]);
		return new Response(JSON.stringify({ ok: true, goal: "Build the branch.", subgoals: ["Merge partial work.", "CI green only."] }));
	}) as typeof fetch;
	t.after(() => { globalThis.fetch = fetched; for (const key of Object.keys(env)) if (!(key in before)) delete process.env[key]; });
	extension({ registerCommand(name: string, command: unknown) { commands.set(name, command); }, registerTool() {}, on() {},
		appendEntry() {}, sendMessage(message: { content: string }) { sent.push(message.content); } } as any);
	await commands.get("goal").handler("");
	await commands.get("subgoal").handler("list");
	assert.deepEqual(sent, ["Build the branch.", "1. Merge partial work.\n2. CI green only."]);
	assert.deepEqual(posted[0], ["http://bridge/api/agent/goal", { activation_id: "sv-1" }]);
	await assert.rejects(commands.get("subgoal").handler("Ship it anyway."), /director's to restate/);
	assert.equal(posted.length, 2);
});
