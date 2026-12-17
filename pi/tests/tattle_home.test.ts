import test from "node:test";
import assert from "node:assert/strict";
import extension from "../src/index.ts";

function load(env: Record<string, string | undefined>) {
	const tools = new Set<string>();
	const keys = ["TATTLE_HOME", "FIRESTORM_CI_DIAGNOSTICS"];
	const before = Object.fromEntries(keys.map(key => [key, process.env[key]]));
	for (const key of keys) {
		if (env[key] === undefined) delete process.env[key]; else process.env[key] = env[key];
	}
	try {
		extension({ registerCommand() {}, registerTool(tool) { tools.add(tool.name); }, on() {} } as any);
	} finally {
		for (const key of keys) {
			if (before[key] === undefined) delete process.env[key]; else process.env[key] = before[key];
		}
	}
	return tools;
}

test("a session given a ledger home carries tattle's tools; any other carries none", () => {
	assert.ok(load({ TATTLE_HOME: "/srv/ledgers/sv-x" }).has("ledger_queue"));
	assert.ok(load({ TATTLE_HOME: "/srv/ledgers/sv-x" }).has("ledger_read"));
	assert.ok(![...load({})].some((name) => name.startsWith("ledger_")));
});

test("CI diagnostics is not registered unless the dispatcher enables it for the session", () => {
	assert.ok(!load({}).has("firestorm_ci_diagnostics"));
	assert.ok(!load({ FIRESTORM_CI_DIAGNOSTICS: "0" }).has("firestorm_ci_diagnostics"));
	assert.ok(load({ FIRESTORM_CI_DIAGNOSTICS: "1" }).has("firestorm_ci_diagnostics"));
});
