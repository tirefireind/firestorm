import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import extension from "../src/index.ts";

async function fixture(t, policy?: Record<string, number>) {
	const cwd = await mkdtemp(join(process.env.TEST_TMPDIR ?? tmpdir(), "firestorm-bounds-"));
	t.after(() => rm(cwd, { recursive: true, force: true }));
	const tools = new Map(), hooks = new Map();
	const before = process.env.FIRESTORM_TOOL_TIMEOUTS;
	if (policy) process.env.FIRESTORM_TOOL_TIMEOUTS = JSON.stringify(policy);
	try {
		// As Pi does, every handler of an event runs, in order; the first result that blocks stands.
		const on = (name, fn) => {
			const before = hooks.get(name);
			hooks.set(name, before ? async (...args) => (await before(...args)) ?? fn(...args) : fn);
		};
		extension({ registerCommand() {}, registerTool(tool) { tools.set(tool.name, tool); }, on } as any);
	} finally {
		if (before === undefined) delete process.env.FIRESTORM_TOOL_TIMEOUTS; else process.env.FIRESTORM_TOOL_TIMEOUTS = before;
	}
	const ctx = { cwd, sessionManager: { getSessionFile: () => join(cwd, "session.jsonl") } };
	return { tools, hooks, ctx };
}

test("profile tools and a legacy runner's class register exactly the same extensions", () => {
	const extensions = ["ast_edit", "ast_grep", "checkpoint", "edit", "lsp", "read", "rewind"];
	const writers = ["ast_edit", "ast_grep", "checkpoint", "edit", "lsp", "read", "rewind"];
	const cases: Record<string, string[]> = {
		critic: ["ast_grep", "checkpoint", "read", "rewind"],
		mender: writers,
		supervisor: ["checkpoint", "read", "rewind"],
		implementer: writers,
		watchdog: ["read"],
		search: ["read"],
	};
	function check(role: string, tools: string[] | undefined, expected: string[]) {
		const previousRole = process.env.FIRESTORM_ROLE;
		const previousArgv = process.argv;
		process.env.FIRESTORM_ROLE = role;
		process.argv = [...previousArgv.slice(0, 2), "--mode", "rpc", ...(tools ? ["--tools", tools.join(",")] : [])];
		try {
			const registered = new Set<string>();
			extension({ registerCommand() {}, registerTool(tool) { registered.add(tool.name); }, on() {} } as any);
			assert.deepEqual(extensions.filter(name => registered.has(name)), expected, role);
		} finally {
			if (previousRole === undefined) delete process.env.FIRESTORM_ROLE; else process.env.FIRESTORM_ROLE = previousRole;
			process.argv = previousArgv;
		}
	}
	for (const [role, tools] of Object.entries(cases)) {
		check(role, undefined, tools); // Direct invocation without an explicit list.
		check(role, tools, tools); // Both runner releases forward the same --tools packet.
	}
	// When the runner supplies policy, the legacy class cannot restore tools.
	check("implementer", ["read"], ["read"]);
});

test("bash records both streams, preserves the producer exit and returns middle diagnostics", async t => {
	const { tools, ctx } = await fixture(t);
	assert.ok(tools.has("bash"), "Firestorm must wrap bash");
	const command = "seq 1 4000; echo 'error: missing ledger row' >&2; seq 4001 8000; exit 7";
	const r = await tools.get("bash").execute("batch/1", { command }, undefined, undefined, ctx);
	assert.equal(r.isError, true);
	assert.equal(r.structuredContent.exit_code, 7);
	assert.match(r.content[0].text, /error: missing ledger row/);
	assert.match(r.content[0].text, /8000/);
	assert.ok(Buffer.byteLength(r.content[0].text) < 8192);
	const raw = await readFile(r.details.fullOutputPath, "utf8");
	assert.match(raw, /2000\n/);
	assert.match(raw, /error: missing ledger row/);
	const result = await tools.get("firestorm_log").execute("query", { log: r.details.log, keyword: "missing ledger" }, undefined, undefined, ctx);
	assert.match(result.content[0].text, /error: missing ledger row/);
	assert.doesNotMatch(result.content[0].text, /2000\n/);
});

test("deadline kills a child holding stdout after shell exits", {timeout: 5000}, async t => {
	const { tools, ctx } = await fixture(t);
	assert.ok(tools.has("bash"), "Firestorm must wrap bash");
	const start = Date.now();
	const r = await tools.get("bash").execute("call", {command: "sleep 30 & echo $!", timeout: 0.25}, undefined, undefined, ctx);
	assert.equal(r.structuredContent.timed_out, true);
	assert.ok(Date.now() - start < 2500);
	const pid = Number((await readFile(r.details.fullOutputPath, "utf8")).trim());
	assert.ok(pid > 1);
	// Bash can return after sending SIGKILL while the orphan is still exiting.
	const deadline = Date.now() + 1000;
	do {
		const stat = await readFile("/proc/" + pid + "/stat", "utf8").catch(() => "");
		if (!stat || stat.slice(stat.lastIndexOf(")") + 2).startsWith("Z")) return;
		await delay(20);
	} while (Date.now() < deadline);
	assert.fail("child still running after SIGKILL");
});

test("codemode receives a bounded deadline and result budget", async t => {
	const { hooks } = await fixture(t, {default: 600});
	const input = {code: '// @options: {"max_output_tokens":999999,"timeout_ms":99999999}\nreturn 42'};
	await hooks.get("tool_call")({toolName:"codemode",input});
	const opts = JSON.parse(input.code.split("\n")[0].replace("// @options: ", ""));
	assert.ok(opts.max_output_tokens <= 4096 && opts.timeout_ms <= 600000);
	assert.ok(input.code.endsWith("return 42"));
});

test("a read the size of a source file passes through whole", async t => {
	const { hooks, ctx } = await fixture(t);
	const text = "x".repeat(20000);
	const r = await hooks.get("tool_result")({toolName:"read", toolCallId:"r", input:{path:"x"},
		content:[{type:"text",text}]}, ctx);
	assert.equal(r, undefined);
});

test("oversized text results are pageable in large pages, including a single long line", async t => {
	const { hooks, tools, ctx } = await fixture(t);
	const text = "abc".repeat(40000) + "TAIL";
	assert.ok(hooks.has("tool_result"));
	const r = await hooks.get("tool_result")({toolName:"read", toolCallId:"batch/2", parentToolCallId:"batch",
		input:{path:"x"},content:[{type:"text",text}], structuredContent:text}, ctx);
	const first = Buffer.byteLength(r.content[0].text);
	assert.ok(first >= 32 * 1024 && first < 34 * 1024);
	const page = await tools.get("firestorm_log").execute("query", {log:r.details.log, offset:98304}, undefined, undefined, ctx);
	assert.match(page.content[0].text, /TAIL/);
	assert.ok(Buffer.byteLength(page.content[0].text) > 4096);
});

test("keyword search finds a diagnostic beyond the preview of a very long line", async t => {
	const { tools, ctx } = await fixture(t);
	const command = "head -c 80000 /dev/zero | tr '\\0' x; echo ' error: late diagnostic'; seq 1 2000";
	const r = await tools.get("bash").execute("long", {command}, undefined, undefined, ctx);
	assert.match(r.content[0].text, /late diagnostic/);
	const hit = await tools.get("firestorm_log").execute("find", {log:r.details.log, keyword:"late diagnostic"}, undefined, undefined, ctx);
	assert.match(hit.content[0].text, /late diagnostic/);
	assert.ok(Buffer.byteLength(hit.content[0].text) < 8192);
});

test("the default diagnostic view keeps the Python exception at the bottom of a traceback", async t => {
	const { tools, ctx } = await fixture(t);
	const command = "seq 1 2000; echo Traceback; seq 1 20; echo \"ModuleNotFoundError: No module named 'rust_source'\" >&2; seq 1 2000; exit 1";
	const r = await tools.get("bash").execute("probe", {command}, undefined, undefined, ctx);
	assert.match(r.content[0].text, /ModuleNotFoundError: No module named 'rust_source'/);
});

test("a command's deadline is the role's policy, whatever the command, and never more", async t => {
	const { tools, ctx } = await fixture(t, {default: 1800, bash: 7200});
	const bash = tools.get("bash");
	const deadline = async (input) => (await bash.execute("d", {command: "true", ...input}, undefined, undefined, ctx))
		.structuredContent.deadline_seconds;
	// No guessing from the command: a prerun fixer or a cold whole build gets the role's whole allowance.
	assert.equal(await deadline({}), 7200);
	assert.equal(await deadline({command: "CL_PRERUN_ALLOW_DIRTY=1 tools/ci/prerun.sh; true"}), 7200);
	assert.equal(await deadline({timeout: 9000}), 7200);
	assert.equal(await deadline({timeout: 5}), 5);
	const { tools: plain, ctx: other } = await fixture(t, {default: 2400});
	assert.equal((await plain.get("bash").execute("d", {command: "true"}, undefined, undefined, other))
		.structuredContent.deadline_seconds, 2400);
});

test("codemode's batch deadline is the role's policy too", async t => {
	const { hooks } = await fixture(t, {default: 1800, bash: 7200});
	const input = {code: '// @options: {"timeout_ms":99999999}\nreturn 1'};
	await hooks.get("tool_call")({toolName: "codemode", input});
	assert.equal(JSON.parse(input.code.split("\n")[0].replace("// @options: ", "")).timeout_ms, 7200 * 1000);
});
