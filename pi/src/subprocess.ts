import { accessSync, constants, realpathSync, statSync } from "node:fs";
import { delimiter, isAbsolute, join, relative, sep } from "node:path";

function inWorkspace(root: string | undefined, path: string) {
	if (!root) return false;
	const rel = relative(root, path);
	return rel !== ".." && !rel.startsWith(".." + sep) && !isAbsolute(rel);
}

function searchPath(root?: string) {
	return (process.env.PATH ?? "").split(delimiter).filter(dir => {
		if (!isAbsolute(dir) || inWorkspace(root, dir)) return false;
		try { return !inWorkspace(root, realpathSync(dir)); }
		catch { return false; }
	});
}

export function executable(name: string, workspace?: string) {
	const root = workspace ? realpathSync(workspace) : undefined;
	for (const dir of searchPath(root)) {
		const path = join(dir, name);
		try {
			if (inWorkspace(root, realpathSync(path))) continue;
			accessSync(path, constants.X_OK);
			if (statSync(path).isFile()) return path;
		} catch { /* try next PATH entry */ }
	}
}

export function childEnv(workspace?: string) {
	const env: NodeJS.ProcessEnv = {};
	for (const key of ["HOME", "USER", "LOGNAME", "PATH", "LANG", "LC_ALL", "TMPDIR", "CARGO_HOME", "RUSTUP_HOME", "SYSTEMROOT"]) {
		if (process.env[key]) env[key] = process.env[key];
	}
	// A trusted CLI wrapper (e.g. /usr/bin/env node) must not resolve its
	// interpreter from a checkout or relative PATH entry either.
	if (workspace) env.PATH = searchPath(realpathSync(workspace)).join(delimiter);
	return env;
}
