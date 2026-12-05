import test from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";
import extension from "../src/index.ts";
import { registerWorkerChecks, type WorkerChecks } from "../src/worker_checks.ts";

test("worker checks install only configured channels and fire bash_passed once", () => {
	const before: WorkerChecks["rules"][number] = { on: "bash_call", match: ["bazel", "--runs_per_test"], block: "No soak." };
	const after: WorkerChecks["rules"][number] = { on: "bash_passed", match: ["make audit"], steer: "Publish now." };
	for (const use of [[], [before], [after]] as WorkerChecks["rules"][]) {
		const hooks = new Map<string, Function>(), sent: any[] = [];
		registerWorkerChecks({ on(k: string, fn: Function) { hooks.set(k, fn); }, sendMessage(m: any, o: any) { sent.push([m, o]); } } as any, { rules: use });
		assert.deepEqual([...hooks.keys()], use.includes(before) ? ["tool_call"] : use.includes(after) ? ["tool_result"] : []);
		const call = (command: string) => hooks.get("tool_call")?.({ toolName: "bash", input: { command } });
		assert.equal(call("bazel test //a"), undefined);
		assert.deepEqual(call("bazel test --runs_per_test=5 //a"), use.includes(before) ? { block: true, reason: before.block } : undefined);
		const res = (command: string, code: number | undefined, isError: boolean) =>
			hooks.get("tool_result")?.({ toolName: "bash", input: { command }, isError, structuredContent: { exit_code: code } });
		res("make audit --extra", 0, false); res("make audit", undefined, false); res("make audit", 1, false); res("make audit", 0, true);
		assert.equal(sent.length, 0);
		res("make audit", 0, false); res("make audit", 0, false);
		assert.deepEqual(sent, use.includes(after) ? [[{ customType: "firestorm_worker_policy", content: after.steer, display: true }, { deliverAs: "steer" }]] : []);
	}
});

test("added_path blocks matching new paths and fails closed on unreadable repo", async t => {
	const cwd = mkdtempSync(join(process.env.TEST_TMPDIR ?? tmpdir(), "worker-checks-"));
	const git = (...args: string[]) => execFileSync("git", args, { cwd, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] }).trim();
	const commit = () => { git("add", "."); git("-c", "user.email=t@t", "-c", "user.name=T", "commit", "-m", "f"); return git("rev-parse", "HEAD"); };
	git("init", "."); writeFileSync(join(cwd, "README"), "x"); const base = commit();
	mkdirSync(join(cwd, "tests")); writeFileSync(join(cwd, "tests", "upstream.rs"), "1"); const target = commit();
	writeFileSync(join(cwd, "tests", "new.rs"), "2"); commit();
	const vars = ["FIRESTORM_ACTIVATION_ID", "FIRESTORM_ACTIVATION_TOKEN", "FIRESTORM_BRIDGE_URL", "FIRESTORM_WORKER_CHECKS"];
	const saved = vars.map(k => process.env[k]), originalFetch = globalThis.fetch;
	t.after(() => {
		vars.forEach((k, i) => { if (saved[i] === undefined) delete process.env[k]; else process.env[k] = saved[i]; });
		globalThis.fetch = originalFetch; rmSync(cwd, { recursive: true, force: true });
	});
	Object.assign(process.env, { FIRESTORM_ACTIVATION_ID: "w", FIRESTORM_ACTIVATION_TOKEN: "t", FIRESTORM_BRIDGE_URL: "http://b" });
	const posted: string[] = [];
	globalThis.fetch = async (_u, o) => { posted.push(JSON.parse(String(o?.body)).idempotency_key); return new Response(JSON.stringify({ ok: true, outcome: "accepted", command_id: "c" })); };
	const submit = (id: string, outcome: string, plan?: WorkerChecks, dir = cwd) => {
		if (plan) process.env.FIRESTORM_WORKER_CHECKS = JSON.stringify(plan); else delete process.env.FIRESTORM_WORKER_CHECKS;
		const tools = new Map();
		extension({ on() {}, registerCommand() {}, registerTool(tool: any) { tools.set(tool.name, tool); }, sendMessage() {}, appendEntry() {} } as any);
		return tools.get("firestorm_submit_repair").execute(id, { span: 1, pr: 123, outcome, summary: "f", root_cause: "f", evidence: [] }, undefined, undefined, { cwd: dir });
	};
	const paths = (literal: string): WorkerChecks => ({ rules: [{ on: "added_path", match: [literal], block: "Explain first." }], base, target });
	const absent = join(cwd, "missing");
	await submit("absent", "pull_request", undefined, absent);
	await submit("no_fix", "no_fix", paths("/tests/"), absent);
	await assert.rejects(submit("blocked", "pull_request", paths("/tests/")), /tests\/new\.rs: Explain first/);
	await submit("excluded", "pull_request", paths("upstream"));
	await assert.rejects(submit("unavailable", "pull_request", paths("/tests/"), absent));
	assert.deepEqual(posted, ["absent", "no_fix", "excluded"]);
});
