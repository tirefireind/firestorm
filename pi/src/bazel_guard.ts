import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";

// Capacity checks protect the shared Bazel server. Project preferences travel separately in the runner packet.
type Preferences = { exclude_build_tags?: string[]; linear_git?: boolean };
function preferences(): Preferences {
	const raw = process.env.FIRESTORM_COMMAND_GUARD;
	if (raw === undefined) {
		return {
			exclude_build_tags: ["standalone-concept-bake"],
			linear_git: ["mender", "rebase"].includes(process.env.FIRESTORM_ROLE ?? ""),
		};
	}
	const p = JSON.parse(raw);
	if (!p || Array.isArray(p) || typeof p !== "object" || Object.keys(p).some(k => !["linear_git", "exclude_build_tags"].includes(k)) ||
		("linear_git" in p && typeof p.linear_git !== "boolean") || ("exclude_build_tags" in p &&
		(!Array.isArray(p.exclude_build_tags) || p.exclude_build_tags.length > 16 ||
		p.exclude_build_tags.some((t: unknown) => typeof t !== "string" || !/^[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}$/.test(t))))) throw new Error("Invalid Firestorm command guard");
	return p;
}
const INVOCATION = /\bbazel(?:isk)?((?:\s+-\S+)*?)\s+(--version(?=\s|[;&|<>]|$)|[a-z][a-z_-]*\b)/g;
const END = /&&|\|\||;|\||\n|(?<![>&<0-9])&(?![&>])/g;
const START = /&&|\|\||;|\||\n/g;
const ENVIRONMENT = /(?:^|\s)(?:export\s+)?(?:HOME|BAZEL_[A-Z0-9_]*)=/;
const FORBIDDEN_VERBS = new Set(["clean", "shutdown"]);
// Named flags, not prefixes: each moves where actions run, how many run at once, or what the shared cache
// holds. Their neighbours (--remote_download_*, --remote_timeout, --local_termination_grace_seconds, ...)
// only choose what lands on disk, how long to wait or what to print, and a repository's own scripts pass them.
const FORBIDDEN_FLAG = new RegExp("^--(?:no)?(?:" + [
	"config",
	"strategy", "strategy_regexp", "spawn_strategy", "genrule_strategy", "dynamic_local_strategy", "dynamic_remote_strategy",
	"jobs", "local_test_jobs", "local_resources", "local_cpu_resources", "local_ram_resources", "local_extra_resources",
	"cache_test_results",
	"remote_executor", "remote_cache", "remote_instance_name", "remote_local_fallback", "remote_accept_cached",
	"remote_upload_local_results", "remote_default_exec_properties",
].join("|") + ")(?:=|$)|^-j\\d*$");

export const STARTUP_REFUSED = "A Bazel startup option (anything between `bazel` and its verb) moves or restarts the server " +
	"other agents share; run bazel with none.";
export const ENVIRONMENT_REFUSED = "Setting HOME or BAZEL_* around bazel moves its server and cache root; leave them as they are.";
export const VERB_REFUSED = "Bazel's clean and shutdown throw away the server and cache every agent shares; build and test instead.";
export const FLAG_REFUSED = "Execution or caching flags (--config, strategies, --jobs and local resource limits, " +
	"--nocache_test_results, and the remote executor, cache and what it accepts or uploads) are the repository's to set, " +
	"not an agent's; choose targets and test selection only.";
export const BACKGROUND_REFUSED = "Bazel run in the background (nohup, setsid or a trailing &) outlives your turn and " +
	"competes with every other agent's build; run it in the foreground.";

/** Check shared-capacity constraints before applying the selected tag exclusions. */
export function checkInvocation(startup: string[], verb: string, args: string[], policy = preferences()): { args: string[] } | { refused: string } {
	// Bazel's standalone version flag exits without starting or moving a server.
	if (startup.length || (verb === "--version" && args.length)) return { refused: STARTUP_REFUSED };
	if (FORBIDDEN_VERBS.has(verb)) return { refused: VERB_REFUSED };
	const end = args.indexOf("--");
	const own = end < 0 ? args : args.slice(0, end), program = end < 0 ? [] : args.slice(end);
	if (own.some(arg => FORBIDDEN_FLAG.test(arg))) return { refused: FLAG_REFUSED };
	const filters = (policy.exclude_build_tags ?? []).map(t => "-" + t);
	if (!filters.length || (verb !== "build" && verb !== "test")) return { args };
	const index = own.findIndex(arg => arg.startsWith("--build_tag_filters="));
	if (index < 0) return { args: [`--build_tag_filters=${filters.join(",")}`, ...own, ...program] };
	const given = own[index].slice("--build_tag_filters=".length);
	const missing = filters.filter(t => !given.split(",").includes(t));
	if (!missing.length) return { args };
	const merged = [...own];
	merged[index] = `--build_tag_filters=${given ? given + "," : ""}${missing.join(",")}`;
	return { args: [...merged, ...program] };
}

/** Check bash tool invocations without changing unrelated shell source. */
export function guardBazel(command: string, policy = preferences()): { command: string } | { refused: string } {
	if (!/\bbazel(?:isk)?\b/.test(command)) return { command };
	if (/\b(?:nohup|setsid|disown)\b/.test(command)) return { refused: BACKGROUND_REFUSED };
	let out = "", from = 0;
	for (const match of command.matchAll(INVOCATION)) {
		const begin = match.index!, verbEnd = begin + match[0].length;
		let simple = 0;
		for (const separator of command.slice(0, begin).matchAll(START)) simple = separator.index! + separator[0].length;
		if (ENVIRONMENT.test(command.slice(simple, begin)) || /\bexport\s+(?:HOME|BAZEL_[A-Z0-9_]*)=/.test(command.slice(0, begin))) {
			return { refused: ENVIRONMENT_REFUSED };
		}
		END.lastIndex = verbEnd;
		const end = END.exec(command);
		const stop = end ? end.index : command.length;
		if (end && end[0] === "&") return { refused: BACKGROUND_REFUSED };
		const segment = command.slice(verbEnd, stop);
		const redirect = segment.search(/\s\d?[<>]/);
		const argText = redirect < 0 ? segment : segment.slice(0, redirect), tail = redirect < 0 ? "" : segment.slice(redirect);
		const args = argText.trim().split(/\s+/).filter(Boolean);
		const checked = checkInvocation(match[1].trim().split(/\s+/).filter(Boolean), match[2], args, policy);
		if ("refused" in checked) return checked;
		if (checked.args === args) continue;
		let rewritten: string;
		if (checked.args.length > args.length) rewritten = " " + checked.args[0] + argText;
		else {
			const i = checked.args.findIndex((arg, i) => arg !== args[i]);
			const token = Array.from(argText.matchAll(/\S+/g))[i];
			rewritten = argText.slice(0, token.index!) + checked.args[i] + argText.slice(token.index! + token[0].length);
		}
		out += command.slice(from, verbEnd) + rewritten + tail;
		from = stop;
	}
	return { command: out + command.slice(from) };
}

const GIT_INTEGRATION = /(?:^|[;&|(\n])\s*(?:(?:command|env)\s+|[A-Za-z_][\w]*=\S+\s+)*(?:[^\s;|&]+\/)?git\s+(?:(?:-C|-c|--config-env|--git-dir|--work-tree|--namespace)\s+(?:"[^"]*"|'[^']*'|\S+)\s+|--[^\s]+\s+)*(['"]?)(merge|pull)\1(?=\s|[;&|)]|$)/g;
const GIT_REFUSED = "Keep the pull request's history linear: use git rebase or git pull --rebase. " +
	"Only git merge --abort is allowed.";

function gitRefused(command: string): boolean {
	for (const match of command.matchAll(GIT_INTEGRATION)) {
		const tail = command.slice(match.index! + match[0].length).split(/[;&|()<>\n]/, 1)[0];
		const args = (tail.match(/(?:[^\s'"]+|'[^']*'|"[^"]*")+/g) ?? []).map(arg => arg.replace(/['"]/g, ""));
		if (match[2] === "merge") {
			if (args.length !== 1 || args[0] !== "--abort") return true;
		} else {
			const flags = args.slice(0, args.includes("--") ? args.indexOf("--") : args.length);
			const mode = flags.findLast(arg => /^(?:-r|--(?:no-)?rebase)(?:=|$)/.test(arg));
			if (!mode || !["-r", "--rebase", "--rebase=true", "--rebase=interactive"].includes(mode)) return true;
		}
	}
	return false;
}

export function registerBazelGuard(pi: ExtensionAPI) {
	const policy = preferences();
	pi.on("tool_call", event => {
		if (event.toolName !== "bash") return;
		const input = event.input as { command?: unknown };
		if (typeof input.command !== "string") return;
		if (policy.linear_git && gitRefused(input.command)) return { block: true, reason: GIT_REFUSED };
		const guarded = guardBazel(input.command, policy);
		if ("refused" in guarded) return { block: true, reason: guarded.refused };
		input.command = guarded.command;
	});
}
