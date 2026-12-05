import test from "node:test";
import assert from "node:assert/strict";
import extension from "../src/index.ts";

function load(env: Record<string, string | undefined>) {
	const tools = new Set<string>();
	const before = process.env.TATTLE_HOME;
	if (env.TATTLE_HOME === undefined) delete process.env.TATTLE_HOME; else process.env.TATTLE_HOME = env.TATTLE_HOME;
	try {
		extension({ registerCommand() {}, registerTool(tool) { tools.add(tool.name); }, on() {} } as any);
	} finally {
		if (before === undefined) delete process.env.TATTLE_HOME; else process.env.TATTLE_HOME = before;
	}
	return tools;
}

test("a session given a ledger home carries tattle's tools; any other carries none", () => {
	assert.ok(load({ TATTLE_HOME: "/srv/ledgers/sv-x" }).has("ledger_queue"));
	assert.ok(load({ TATTLE_HOME: "/srv/ledgers/sv-x" }).has("ledger_read"));
	assert.ok(![...load({})].some((name) => name.startsWith("ledger_")));
});
