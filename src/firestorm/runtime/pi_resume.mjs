// The Pi CLI has no --session cwd override, but SessionManager.open does.
// Use Pi's own CLI startup (settings, project trust, models, extensions and RPC)
// and supply that override only for its first open of the selected transcript.
import { dirname, join } from "node:path";
import { pathToFileURL } from "node:url";

const [cli, transcript, ...args] = process.argv.slice(1);
process.argv = [process.execPath, cli, ...args, "--session", transcript];

// Load the SDK entry beside the actual CLI. The bundled CLI and SDK share a
// SessionManager; importing the unbundled SDK with that CLI would not intercept it.
const { SessionManager, CURRENT_SESSION_VERSION } = await import(pathToFileURL(join(dirname(cli), "index.js")));
const open = SessionManager.open;
if (open.length < 3 || CURRENT_SESSION_VERSION !== 3) {
    throw new Error("Pi does not support an append-only version-3 resume with a cwd override");
}
SessionManager.open = function (path, sessionDir, cwdOverride) {
    if (path !== transcript) return open.call(this, path, sessionDir, cwdOverride);
    SessionManager.open = open;
    const cwd = process.cwd();
    const session = open.call(this, path, sessionDir, cwd);
    if (session.getCwd() !== cwd) throw new Error("Pi did not apply the session cwd override");
    return session;
};
await import(pathToFileURL(cli));
