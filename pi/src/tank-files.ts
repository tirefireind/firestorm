// Tanks use provider HTTP inside Pi, but never expose a shell or network tool.
// Keep Pi's file tools away from credentials, session files and socket paths even
// though the provider client itself needs them in its mount namespace.
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { lstatSync, realpathSync } from "node:fs";
import { dirname, relative, resolve, sep } from "node:path";

const readTools = new Set(["read", "grep", "find", "ls"]);
const fileTools = new Set([...readTools, "edit", "write"]);
const deny = { block: true, reason: "Tank tools can only access files in this room's checkout." } as const;

function inside(root: string, target: string) {
	const rel = relative(root, target);
	return rel !== ".." && !rel.startsWith(`..${sep}`);
}

// A write may create missing parents, but don't treat a dangling symlink as a
// missing file. No tank tool can create symlinks or launch another process.
function existingParent(path: string): string {
	try { lstatSync(path); }
	catch (error) {
		if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
		return existingParent(dirname(path));
	}
	return realpathSync(path);
}

export default function tankFiles(pi: ExtensionAPI) {
	pi.on("tool_call", (event, ctx) => {
		if (!fileTools.has(event.toolName)) return deny;
		const raw = event.input.path ?? ".";
		// Accept normal on-disk paths only; Pi also accepts shorthand and URL paths.
		if (typeof raw !== "string" || raw.trim() !== raw || /^(?:@|~|file:)|[\u00a0\u2000-\u200a\u202f\u205f\u3000]/u.test(raw)) return deny;
		try {
			const root = realpathSync(ctx.cwd);
			const path = resolve(root, raw);
			const context = process.env.FIRESTORM_TANK_CONTEXT;
			if (event.toolName === "read" && context === path && realpathSync(path) === path) return;
			if (!inside(root, path)) return deny;
			const actual = event.toolName === "write" ? existingParent(path) : realpathSync(path);
			if (!inside(root, actual)) return deny;
		} catch { return deny; }
	});
}
