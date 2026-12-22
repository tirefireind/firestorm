import test from "node:test";
import assert from "node:assert/strict";
import extension from "../src/index.ts";
import { spawnSync } from "node:child_process";
import { chmodSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

// Through the extension as Pi loads it: every session's bash goes through the guard.
function guard() {
	const hooks = new Map<string, Function[]>();
	extension({ registerCommand() {}, registerTool() {}, appendEntry() {}, sendMessage() {},
		on(name: string, fn: Function) { hooks.set(name, [...(hooks.get(name) ?? []), fn]); } } as any);
	return (command: string) => {
		const event = { toolName: "bash", toolCallId: "t", input: { command } };
		for (const hook of hooks.get("tool_call") ?? []) {
			const result = hook(event);
			if (result?.block) return result;
		}
		return event.input.command;
	};
}

const BAKE = "--build_tag_filters=-standalone-concept-bake";

test("applied command guard packet overrides project filters and linear_git", t => {
	const before = process.env.FIRESTORM_COMMAND_GUARD, role = process.env.FIRESTORM_ROLE;
	t.after(() => {
		if (before === undefined) delete process.env.FIRESTORM_COMMAND_GUARD; else process.env.FIRESTORM_COMMAND_GUARD = before;
		if (role === undefined) delete process.env.FIRESTORM_ROLE; else process.env.FIRESTORM_ROLE = role;
	});
	process.env.FIRESTORM_ROLE = "mender";
	process.env.FIRESTORM_COMMAND_GUARD = "{}";
	const bare = guard();
	assert.equal(bare("git merge side"), "git merge side");
	assert.equal(bare("bazel test   --test_arg='x  y' //..."), "bazel test   --test_arg='x  y' //...");
	assert.match(bare("bazel shutdown").reason, /shutdown/);
	process.env.FIRESTORM_COMMAND_GUARD = JSON.stringify({ linear_git: true, exclude_build_tags: ["gpu", "slow"] });
	const custom = guard();
	assert.match(custom("git merge side").reason, /rebase/);
	assert.equal(custom("bazel build //..."), "bazel build --build_tag_filters=-gpu,-slow //...");
});

test("every bazel build and test leaves the opt-in concept bakes out", () => {
	const run = guard();
	assert.equal(run("bazel build //..."), `bazel build ${BAKE} //...`);
	assert.equal(run("cd pkg && bazel test --test_output=errors //a:b"), `cd pkg && bazel test ${BAKE} --test_output=errors //a:b`);
	assert.equal(run("bazel build --build_tag_filters=-manual //..."),
		"bazel build --build_tag_filters=-manual,-standalone-concept-bake //...");
	assert.equal(run(`bazel build ${BAKE} //...`), `bazel build ${BAKE} //...`);
	assert.equal(run("bazel query //..."), "bazel query //...");
	assert.equal(run("bazel build //... 2>&1 | tail -20"), `bazel build ${BAKE} //... 2>&1 | tail -20`);
});

test("read-only Bazel commands are accepted without rewriting", () => {
	const run = guard();
	for (const command of ["bazel --version", "/usr/bin/bazel --version", "bazel version",
		"bazel info", "bazel --version 2>&1 | head -1"]) assert.equal(run(command), command);
	for (const command of ["bazel --noblock_for_lock version", "/usr/bin/bazel --output_base=/x --version",
		"bazel --version --output_base=/x"]) assert.match(run(command).reason, /startup option/, command);
	assert.match(run("bazel info --remote_executor=foo").reason, /execution or caching/i);
});

test("a server JVM of any size and a backgrounded bazel are refused", () => {
	const run = guard();
	assert.match(run("bazel --host_jvm_args=-Xmx12g build //...").reason, /startup option/);
	assert.match(run("bazel --host_jvm_args=-Xmx4g build //a").reason, /startup option/);
	assert.match(run("nohup bazel test //... > log &").reason, /in the background/);
	assert.match(run("bazel build //... > build.log 2>&1 &").reason, /in the background/);
});


test("no agent moves Bazel's server, its cache or its execution, or wipes them", () => {
	const run = guard();
	for (const command of ["bazel --output_user_root=/tmp/x build //a", "bazel --output_base=/x test //a",
		"bazel --batch test //a", "bazel --max_idle_secs=5 build //a", "bazel --bazelrc=/x build //a"]) {
		assert.match(run(command).reason, /startup option/, command);
	}
	for (const command of ["HOME=/tmp/h bazel build //a", "export BAZEL_HOME=/x; bazel build //a",
		"cd a && HOME=/x bazel test //b"]) {
		assert.match(run(command).reason, /HOME or BAZEL_/, command);
	}
	for (const command of ["bazel clean --expunge", "bazel clean", "bazel shutdown"]) {
		assert.match(run(command).reason, /clean and shutdown/, command);
	}
	for (const command of ["bazel test --config=ci //a", "bazel build --strategy=Rustc=local //a",
		"bazel build --spawn_strategy=local //a", "bazel build --jobs=200 //a", "bazel test --nocache_test_results //a",
		"bazel build --local_cpu_resources=64 //a", "bazel test --remote_executor= //a",
		"bazel build --remote_cache= //a", "bazel build --noremote_accept_cached //a",
		"bazel build --remote_upload_local_results //a", "bazel build --remote_instance_name=x //a",
		"bazel build --remote_local_fallback //a", "bazel build --strategy_regexp=.*=local //a",
		"bazel build --genrule_strategy=local //a", "bazel build -j8 //a", "bazel test --local_test_jobs=64 //a",
		"bazel build --local_resources=cpu=64 //a", "bazel build --local_ram_resources=HOST_RAM //a"]) {
		assert.match(run(command).reason, /execution or caching/i, command);
	}
	// Flags that only share a prefix with those choose what comes back to disk, how long to wait, or what
	// to print; they leave execution, capacity and the shared cache alone. A repository's own scripts pass
	// them: contact-light's clock-free prerun needs the aspect outputs it just built on disk.
	for (const flag of ["--remote_download_outputs=toplevel", "--remote_download_minimal",
		"--remote_download_regex=.*\\.json", "--remote_timeout=600", "--remote_retries=3",
		"--remote_print_execution_messages=failure", "--local_termination_grace_seconds=30"]) {
		assert.equal(run(`bazel build ${flag} //a`), `bazel build ${BAKE} ${flag} //a`, flag);
	}
	// Test selection and output stay the agent's; a program's own arguments after -- are its own.
	assert.equal(run("bazel test --test_output=errors --test_filter=walker --test_arg=-k //a:b"),
		`bazel test ${BAKE} --test_output=errors --test_filter=walker --test_arg=-k //a:b`);
	assert.equal(run("bazel run //tools:x -- --jobs=3 --config=y"), "bazel run //tools:x -- --jobs=3 --config=y");
});

test("automated repair sessions keep Git branch history linear", () => {
	const saved = process.env.FIRESTORM_ROLE;
	try {
		for (const role of ["mender", "rebase"]) {
			process.env.FIRESTORM_ROLE = role;
			const run = guard();
			for (const command of ["git merge trunk", "git -C /checkout merge --no-ff trunk",
				"cd pkg && /usr/bin/git -c pull.rebase=true pull origin trunk",
				"git pull --rebase=false", "git pull --rebase --no-rebase origin trunk",
				"git merge -- --abort", "git pull origin trunk; git status"]) {
				assert.match(run(command).reason, /git rebase/, command);
			}
			for (const command of ["git merge --abort", "git merge-base HEAD trunk", "git rebase trunk",
				"git pull --rebase origin trunk", "git pull --rebase=true origin trunk"]) {
				assert.equal(run(command), command);
			}
		}
		process.env.FIRESTORM_ROLE = "supervisor";
		assert.equal(guard()("git merge trunk"), "git merge trunk");
	} finally {
		if (saved === undefined) delete process.env.FIRESTORM_ROLE;
		else process.env.FIRESTORM_ROLE = saved;
	}
});

test("bazel on a sandbox's PATH is the guard, whatever runs it", t => {
	const dir = mkdtempSync(join(process.env.TEST_TMPDIR ?? tmpdir(), "shim-"));
	t.after(() => rmSync(dir, { recursive: true, force: true }));
	const real = join(dir, "real");
	mkdirSync(real);
	writeFileSync(join(real, "bazel"), "#!/bin/sh\necho \"real bazel: $*\"\n");
	chmodSync(join(real, "bazel"), 0o755);
	const shim = new URL("../bin/bazel", import.meta.url).pathname;
	const env = { ...process.env, PATH: `${new URL("../bin", import.meta.url).pathname}:${real}:/usr/bin:/bin`,
		FIRESTORM_NODE: process.execPath };
	const ok = spawnSync(shim, ["build", "//a"], { env, encoding: "utf8" });
	assert.equal(ok.status, 0, ok.stderr);
	assert.equal(ok.stdout.trim(), `real bazel: build ${BAKE} //a`);
	for (const arg of ["--version", "version", "info"]) {
		const result = spawnSync(shim, [arg], { env, encoding: "utf8" });
		assert.equal(result.status, 0, result.stderr);
		assert.equal(result.stdout.trim(), `real bazel: ${arg}`);
	}
	const refused = spawnSync(shim, ["--output_user_root=/x", "build", "//a"], { env, encoding: "utf8" });
	assert.equal(refused.status, 2);
	assert.match(refused.stderr, /startup option/);
	assert.equal(refused.stdout, "");
	// A checked-in script's download policy reaches the real bazel; it is not an execution flag.
	const download = spawnSync(shim, ["build", "--remote_download_outputs=toplevel", "//a"], { env, encoding: "utf8" });
	assert.equal(download.status, 0, download.stderr);
	assert.equal(download.stdout.trim(), `real bazel: build ${BAKE} --remote_download_outputs=toplevel //a`);

	// Simulate the kernel's W_OK failure for a read-only bind on any test runner, including root.
	const preload = join(dir, "readonly.mjs");
	writeFileSync(preload, `
		import fs from 'node:fs';
		import { syncBuiltinESMExports } from 'node:module';
		const access = fs.accessSync;
		fs.accessSync = (path, mode) => {
			if (path === process.cwd() && mode === fs.constants.W_OK) throw new Error('read-only');
			return access(path, mode);
		};
		syncBuiltinESMExports();
	`);
	const readonly = (args: string[]) => {
		const result = spawnSync(shim, args, { env: { ...env, NODE_OPTIONS: `--import=${preload}` }, encoding: "utf8" });
		assert.equal(result.status, 0, result.stderr);
		return result.stdout.trim();
	};
	const flag = "--experimental_convenience_symlinks";
	for (const [verb, tags] of [["build", ` ${BAKE}`], ["test", ` ${BAKE}`], ["run", ""]]) {
		assert.equal(readonly([verb, "//a"]), `real bazel: ${verb} ${flag}=ignore${tags} //a`);
	}
	assert.equal(readonly(["test", `${flag}=log_only`, "//a"]), `real bazel: test ${BAKE} ${flag}=log_only //a`);
	assert.equal(readonly(["build", flag, "log_only", "//a"]), `real bazel: build ${BAKE} ${flag} log_only //a`);
	assert.equal(readonly(["run", "//a", "--", `${flag}=normal`]), `real bazel: run ${flag}=ignore //a -- ${flag}=normal`);
	assert.equal(readonly(["query", "//a"]), "real bazel: query //a");
});
