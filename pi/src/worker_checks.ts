import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { execFileSync } from "node:child_process";

// Bounded data-only launch packet validated by the runner before sandbox entry.
type Rule =
	| { on: "bash_call" | "added_path"; match: string[]; block: string }
	| { on: "bash_passed"; match: [string]; steer: string };
export type WorkerChecks = { rules: Rule[]; base?: string; target?: string };

export function registerWorkerChecks(pi: ExtensionAPI, packet: WorkerChecks) {
	const before = packet.rules.filter(r => r.on === "bash_call");
	if (before.length) pi.on("tool_call", event => {
		if (event.toolName !== "bash" || typeof event.input.command !== "string") return;
		const command = event.input.command;
		for (const r of before) if ("block" in r && r.match.every(s => command.includes(s))) return { block: true, reason: r.block };
	});
	const after = packet.rules.filter(r => r.on === "bash_passed");
	const delivered = new Set<number>();
	if (after.length) pi.on("tool_result", event => {
		if (event.toolName !== "bash" || event.isError !== false) return;
		const exit = (event.structuredContent as { exit_code?: unknown } | undefined)?.exit_code;
		if (exit !== 0) return;
		for (const [i, r] of after.entries()) {
			if (delivered.has(i) || event.input.command !== r.match[0]) continue;
			delivered.add(i);
			pi.sendMessage({ customType: "firestorm_worker_policy", content: r.steer, display: true }, { deliverAs: "steer" });
			return;
		}
	});
}

export function addedPathIssue(packet: WorkerChecks, cwd: string): string | undefined {
	const rules = packet.rules.filter(r => r.on === "added_path");
	if (!rules.length) return;
	const sha = /^[a-f0-9]{40}(?:[a-f0-9]{24})?$/;
	if (!packet.base || !sha.test(packet.base) || (packet.target !== undefined && !sha.test(packet.target)))
		throw new Error("Worker path checks require pinned Git objects.");
	const git = (...args: string[]) => execFileSync("git", ["--literal-pathspecs", ...args], {
		cwd, encoding: "utf8", maxBuffer: 8 * 1024 * 1024, timeout: 10000, stdio: ["ignore", "pipe", "pipe"],
	});
	const head = git("rev-parse", "--verify", "HEAD^{commit}").trim();
	const added = (base: string) => git("diff", "--no-ext-diff", "--no-textconv", "--no-renames", "--diff-filter=A", "--name-only", "-z", base, head, "--").split("\0").filter(Boolean);
	const paths = added(packet.base);
	const pull = paths.length && packet.target ? new Set(added(git("merge-base", packet.target, head).trim())) : undefined;
	for (const path of paths) {
		if (pull && !pull.has(path)) continue;
		for (const r of rules) if ("block" in r && r.match.every(s => ("/" + path).includes(s))) return path + ": " + r.block;
	}
}
