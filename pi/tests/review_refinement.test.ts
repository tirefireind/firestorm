import test from "node:test";
import assert from "node:assert/strict";
import extension from "../src/index.ts";

test("a refinement response continues the same critic tool session until the verdict is recorded", async t => {
	const env = {
		FIRESTORM_ACTIVATION_ID: "critic-1",
		FIRESTORM_ACTIVATION_TOKEN: "test-token",
		FIRESTORM_BRIDGE_URL: "http://bridge/",
	};
	const oldEnv = Object.fromEntries(Object.keys(env).map(key => [key, process.env[key]]));
	t.after(() => {
		for (const [key, value] of Object.entries(oldEnv)) {
			if (value === undefined) delete process.env[key];
			else process.env[key] = value;
		}
	});
	Object.assign(process.env, env);
	const tools = new Map<string, any>();
	extension({ registerCommand() {}, registerTool(tool: any) { tools.set(tool.name, tool); }, on() {}, appendEntry() {} } as any);
	const tool = tools.get("firestorm_submit_review");
	const instruction = "Check peer.py at the same head and submit the complete verdict.";
	const draft = { status: "refinement_requested", command_id: "draft", refinement: { instruction } };
	const final = { command_id: "final", verdict: "approve" };
	const keys: string[] = [];
	t.mock.method(globalThis, "fetch", async (url, init) => {
		assert.equal(url, "http://bridge/api/agent/pr-review");
		const payload = JSON.parse(init.body);
		assert.equal(payload.activation_id, "critic-1");
		keys.push(payload.idempotency_key);
		return Response.json(payload.idempotency_key === "draft" ? draft : final);
	});
	const params = { pr: 7, head_sha: "a".repeat(40), verdict: "approve", body: "Reviewed.", summary: "Reviewed." };
	assert.deepEqual(await tool.execute("draft", params), {
		content: [{ type: "text", text: instruction }], details: draft,
	});
	const result = await tool.execute("final", params);
	assert.match(result.content[0].text, /Verdict approve recorded as final/);
	assert.deepEqual(result.details, final);
	assert.deepEqual(keys, ["draft", "final"]);
});
