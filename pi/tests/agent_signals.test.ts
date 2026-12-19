import test from "node:test";
import assert from "node:assert/strict";
import extension from "../src/index.ts";

test("wake and notify tools return their activation bridge receipts", async t => {
	const env = {
		FIRESTORM_ACTIVATION_ID: "session-id",
		FIRESTORM_ACTIVATION_TOKEN: "private-token",
		FIRESTORM_BRIDGE_URL: "http://bridge/",
	};
	const original = Object.fromEntries(Object.keys(env).map(key => [key, process.env[key]]));
	const originalFetch = globalThis.fetch;
	t.after(() => {
		globalThis.fetch = originalFetch;
		for (const [key, value] of Object.entries(original)) {
			if (value === undefined) delete process.env[key];
			else process.env[key] = value;
		}
	});
	Object.assign(process.env, env);
	const tools = new Map<string, any>();
	extension({ registerCommand() {}, registerTool(tool: any) { tools.set(tool.name, tool); }, on() {}, appendEntry() {} } as any);
	const cases = [
		["firestorm_wake_in", "wake-in", { seconds: 120, reason: "Check PR", key: "pr" }, { wake_id: "123", wake_at: "then", key: "pr" }],
		["firestorm_cancel_wake", "cancel-wake", { key: "pr" }, { key: "pr", cancelled: true }],
		[
			"firestorm_notify",
			"notify",
			{ title: "CI pool wedged", body: "bazel-warm queue stalled for 20m.", action_needed: "Restart bazel-warm runner", dedupe_key: "infra:bazel-warm" },
			{ notification_id: "456" },
		],
	] as const;
	assert.deepEqual(tools.get("firestorm_notify").parameters.required, ["title", "body", "action_needed"]);
	for (const [name, operation, params, receipt] of cases) {
		let requests = 0;
		globalThis.fetch = async (url, options) => {
			requests++;
			assert.equal(url, `http://bridge/api/agent/signals/${operation}`);
			assert.equal(new Headers(options?.headers).get("authorization"), "Bearer private-token");
			assert.deepEqual(JSON.parse(String(options?.body)), {
				...params, activation_id: "session-id", idempotency_key: name,
			});
			return Response.json(receipt);
		};
		const result = await tools.get(name).execute(name, params);
		assert.deepEqual(result.details, receipt);
		assert.deepEqual(JSON.parse(result.content[0].text), receipt);
		assert.equal(requests, 1);
	}
});
