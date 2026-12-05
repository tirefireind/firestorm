import test from "node:test";
import assert from "node:assert/strict";
import extension from "../src/index.ts";

test("a provider response's quota headers are kept in the session, and nothing else of its headers", async () => {
	const hooks = new Map<string, Function>(), entries: Array<[string, unknown]> = [];
	extension({ registerCommand() {}, registerTool() {}, on(name: string, fn: Function) { hooks.set(name, fn); },
		appendEntry(type: string, data: unknown) { entries.push([type, data]); } } as any);
	const respond = hooks.get("after_provider_response");
	assert.ok(respond, "Firestorm must listen for provider responses");
	await respond!({ type: "after_provider_response", status: 200, headers: {
		"X-Codex-Primary-Used-Percent": "78", "x-codex-primary-window-minutes": "10080",
		"x-codex-credits-balance": "41906.5", "x-ratelimit-remaining-tokens": "123",
		"set-cookie": "session=secret", "authorization": "Bearer secret", "content-type": "text/event-stream" } }, {});
	assert.deepEqual(entries, [["firestorm_rate_limit", { status: 200, headers: {
		"x-codex-primary-used-percent": "78", "x-codex-primary-window-minutes": "10080",
		"x-codex-credits-balance": "41906.5", "x-ratelimit-remaining-tokens": "123" } }]]);
	// A response with no quota headers leaves no entry.
	await respond!({ type: "after_provider_response", status: 200, headers: { "content-type": "application/json" } }, {});
	assert.equal(entries.length, 1);
});
