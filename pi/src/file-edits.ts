import { randomUUID } from "node:crypto";
import { accessSync, constants, lstatSync, readFileSync, realpathSync, renameSync, unlinkSync, writeFileSync, chmodSync } from "node:fs";
import { dirname, isAbsolute, join, relative, resolve, sep } from "node:path";

export const MAX_FILE = 8 * 1024 * 1024;
export const result = (text: string) => ({ content: [{ type: "text" as const, text }] });

/** AST/LSP mutations are confined to regular files in the active worktree. */
export function workspacePath(cwd: string, path: string) {
	const root = realpathSync(cwd);
	const candidate = resolve(root, path);
	const real = realpathSync(candidate);
	const rel = relative(root, real);
	if (candidate !== real || isAbsolute(rel) || rel.split(sep).some(part => part === ".." || part === ".git"))
		throw new Error("Expected a non-symlink path inside the workspace: " + path);
	return real;
}

export function snapshot(path: string) {
	const stat = lstatSync(path);
	if (!stat.isFile() || stat.size > MAX_FILE) throw new Error("Expected a regular file of at most 8 MiB: " + path);
	const bytes = readFileSync(path);
	const text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
	if (bytes.length > MAX_FILE || text.includes("\0")) throw new Error("Expected a UTF-8 text file: " + path);
	return { path, bytes, text, stat };
}
export type Snapshot = ReturnType<typeof snapshot>;
export type Change = { before: Snapshot; after: string };

export function verify(before: Snapshot) {
	const current = snapshot(before.path);
	if (current.stat.ino !== before.stat.ino || current.stat.dev !== before.stat.dev ||
		current.stat.mode !== before.stat.mode || !current.bytes.equals(before.bytes))
		throw new Error("File changed since it was read: " + before.path);
}

/**
 * Validate and stage every file before publishing any. Each rename is atomic;
 * rollback on an ordinary failure. This is not crash-atomic across files.
 */
export function commit(changes: Change[], beforePublish?: () => void) {
	const staged: { change: Change; next: string; backup?: string; installed?: boolean }[] = [];
	const temps = new Set<string>();
	function stage(file: Snapshot, data: Buffer | string) {
		const temp = join(dirname(file.path), ".firestorm-edit-" + randomUUID());
		writeFileSync(temp, data, { flag: "wx", mode: 0o600 });
		temps.add(temp);
		chmodSync(temp, file.stat.mode & 0o777);
		return temp;
	}
	try {
		const paths = new Set<string>();
		for (const change of changes) {
			if (change.before.text === change.after) continue;
			if (paths.has(change.before.path)) throw new Error("Duplicate edit target");
			paths.add(change.before.path);
			verify(change.before);
			accessSync(change.before.path, constants.W_OK);
			if (Buffer.byteLength(change.after) > MAX_FILE) throw new Error("Replacement exceeds 8 MiB");
			staged.push({ change, next: stage(change.before, change.after),
				backup: changes.length > 1 ? stage(change.before, change.before.bytes) : undefined });
		}
		for (const { change } of staged) verify(change.before);
		beforePublish?.();
		for (const file of staged) {
			renameSync(file.next, file.change.before.path);
			temps.delete(file.next);
			file.installed = true;
		}
	} catch (error) {
		const failed: string[] = [];
		for (const file of staged.reverse()) {
			if (!file.installed || !file.backup) continue;
			try { renameSync(file.backup, file.change.before.path); temps.delete(file.backup); }
			catch { failed.push(file.backup); temps.delete(file.backup); }
		}
		if (failed.length) throw new Error(`${error}; rollback failed; backups retained at ${failed.join(", ")}`);
		throw error;
	} finally {
		for (const temp of temps) unlinkSync(temp);
	}
}
