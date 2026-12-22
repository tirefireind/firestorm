import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import extension from "../src/index.ts";

const manifest = JSON.parse(readFileSync(new URL("../actions.json", import.meta.url), "utf8"));

function registeredTools() {
	const tools = new Map<string, any>();
	extension({ registerCommand() {}, registerTool(tool: any) { tools.set(tool.name, tool); }, on() {}, appendEntry() {},
		sendMessage() {} } as any);
	return tools;
}

function supervise(): any {
	return registeredTools().get("firestorm_supervise");
}

test("the supervise tool is built from the actions declared in Starlark, never written twice", () => {
	const tool = supervise();
	const names = Object.entries(manifest.actions).flatMap(([name, spec]: [string, any]) => [name, ...spec.aliases]);
	assert.deepEqual([...tool.parameters.properties.action.enum].sort(), names.sort());
	// What it says of a field is what the action declares: the 400-character brief, not an older rule.
	assert.match(tool.parameters.properties.brief.description, /spawn_task[^;]*at most 400 characters/);
	assert.match(tool.description, /`close_pull` \{consultation_id\?, pr, reason\}: /);
	assert.equal(tool.parameters.properties.consultation_id.type, "string");
	assert.equal(tool.parameters.properties.pr.type, "integer");
	assert.deepEqual(tool.parameters.properties.grade.enum, manifest.actions.grade_turn.args.grade.values);
});

test("efficacy operations have a separate tool with the same schema and tier help", () => {
	const tools = registeredTools();
	const audit = tools.get("firestorm_watchdog");
	const actions = ["report_finding", "prune_deadlock", "redrive_prime"];
	assert.deepEqual(audit.parameters.properties.action.enum, actions);
	assert.ok(actions.every(action => !tools.get("firestorm_supervise").parameters.properties.action.enum.includes(action)));
	assert.deepEqual(audit.parameters.required, ["action"]);
	assert.equal(audit.parameters.additionalProperties, false);
	assert.deepEqual(audit.parameters.properties.stop_tasks, {
		type: "array", items: { type: "integer", minimum: 1 }, description: "prune_deadlock: tasks to stop",
	});
	assert.match(audit.description, /`prune_deadlock` \{stop_tasks\?, stop_primes\?, release_plan_items\?, note\} \(steer or redrive\):/);
	assert.match(audit.description, /`redrive_prime` \{amendment, reason\} \(redrive\):/);
});

test("a job's own manifest, handed over whole by its runner, adds its custom actions to the tool", t => {
	const custom = { ...manifest, actions: { ...manifest.actions, retire_pull: {
		doc: "close a pull request and stop its task", aliases: [],
		args: { pr: { type: "int", mandatory: true, doc: "the pull request", min: 1 } } } } };
	process.env.FIRESTORM_ACTIONS_MANIFEST = JSON.stringify(custom);
	t.after(() => { delete process.env.FIRESTORM_ACTIONS_MANIFEST; });
	assert.ok(supervise().parameters.properties.action.enum.includes("retire_pull"));
});

test("the supervise tool reminds a prime to grade work in each agent turn", async t => {
	const tools = new Map<string, any>(), handlers = new Map<string, () => void>();
	const originalFetch = globalThis.fetch;
	const env = {
		FIRESTORM_ACTIVATION_ID: "sv-turn",
		FIRESTORM_ACTIVATION_TOKEN: "token",
		FIRESTORM_BRIDGE_URL: "http://bridge",
	};
	const original = Object.fromEntries(Object.keys(env).map(key => [key, process.env[key]]));
	t.after(() => {
		globalThis.fetch = originalFetch;
		for (const [key, value] of Object.entries(original)) {
			if (value === undefined) delete process.env[key];
			else process.env[key] = value;
		}
	});
	Object.assign(process.env, env);
	globalThis.fetch = async () => new Response(JSON.stringify({ ok: true, command_id: "queued" }));
	extension({
		registerCommand() {},
		registerTool(tool: any) { tools.set(tool.name, tool); },
		on(event: string, handler: () => void) { handlers.set(event, handler); },
		appendEntry() {},
		sendMessage() {},
	} as any);
	const tool = tools.get("firestorm_supervise");
	const run = async (action: string, grade?: string) =>
		(await tool.execute("test-call", { action, grade })).content[0].text;
	const reminder = /Call grade_turn before ending this turn/;
	handlers.get("agent_start")?.();
	assert.match(await run("spawn_task"), reminder);
	await run("grade_turn", "verified_wait");
	assert.match(await run("rerun_ci"), reminder);
	await run("grade_turn", "progress");
	handlers.get("turn_start")?.();
	assert.doesNotMatch(await run("close_pull"), reminder);
	handlers.get("agent_start")?.();
	assert.match(await run("spawn_prime"), reminder);
});
