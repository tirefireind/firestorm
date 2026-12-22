// The `bazel` on a sandbox's PATH: whatever runs it, a script as much as the agent's bash tool, it is
// checked as the agent's own bazel commands are, then handed to the real bazel further down the PATH.
import { spawnSync } from "node:child_process";
import { accessSync, constants, realpathSync } from "node:fs";
import { dirname, join } from "node:path";
import { checkInvocation } from "./bazel_guard.ts";

const argv = process.argv.slice(2);
const verbAt = argv.findIndex(arg => arg === "--version" || !arg.startsWith("-"));
if (verbAt < 0) { console.error("bazel: name a verb: build, test, run, query"); process.exit(2); }
const checked = checkInvocation(argv.slice(0, verbAt), argv[verbAt], argv.slice(verbAt + 1));
if ("refused" in checked) { console.error(`bazel: refused: ${checked.refused}`); process.exit(2); }
const shimDir = realpathSync(join(dirname(new URL(import.meta.url).pathname), "..", "bin"));
const real = (process.env.PATH ?? "").split(":").filter(Boolean).map(dir => join(dir, "bazel")).find(path => {
	try { accessSync(path, constants.X_OK); return realpathSync(dirname(path)) !== shimDir; } catch { return false; }
});
if (!real) { console.error("bazel: no bazel beyond Firestorm's guard on PATH"); process.exit(2); }
const verb = argv[verbAt];
let args = checked.args;
const separator = args.indexOf("--");
const options = separator < 0 ? args : args.slice(0, separator);
const convenience = "--experimental_convenience_symlinks";
if (["build", "test", "run"].includes(verb) && !options.some(arg => arg === convenience || arg.startsWith(convenience + "="))) {
	try { accessSync(process.cwd(), constants.W_OK); }
	catch { args = [convenience + "=ignore", ...args]; }
}
const result = spawnSync(real, [verb, ...args], { stdio: "inherit" });
process.exit(result.status ?? 1);
