// Run with the installed Pi SDK, without network or provider credentials:
// node projects/firestorm/pi/tests/preflight_compaction.smoke.mjs /usr/lib/node_modules/pi/packages
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { registerNotices } from "../src/notices.ts";

const sdk = resolve(process.argv[2]);
const { DefaultResourceLoader, createAgentSession, ModelRuntime, SessionManager, SettingsManager } =
	await import(pathToFileURL(join(sdk, "coding-agent/dist/index.js")).href);
const { createAssistantMessageEventStream } = await import(pathToFileURL(join(sdk, "ai/dist/index.js")).href);
const cwd = mkdtempSync(join(tmpdir(), "firestorm-pi-preflight-"));
let session;
try {
	const settingsManager = SettingsManager.inMemory({ compaction: { enabled: true, reserveTokens: 512, keepRecentTokens: 64 } });
	const modelRuntime = await ModelRuntime.create({ authPath: join(cwd, "auth.json"), modelsPath: join(cwd, "models.json") });
	await modelRuntime.setRuntimeApiKey("anthropic", "fixture-only");
	const model = { ...modelRuntime.getModel("anthropic", "claude-opus-4-5"), baseUrl: "http://127.0.0.1:1",
		contextWindow: 8192, maxTokens: 1024 };
	const compactions = [];
	const resourceLoader = new DefaultResourceLoader({ cwd, agentDir: cwd, settingsManager, noExtensions: true,
		extensionFactories: [registerNotices, pi => pi.on("session_before_compact", ({ preparation, reason }) => {
			compactions.push(reason);
			if (compactions.length === 1) return { cancel: true };
			return { compaction: { summary: "Earlier work (no objective here).", firstKeptEntryId: preparation.firstKeptEntryId,
				tokensBefore: preparation.tokensBefore } };
		})],
	});
	await resourceLoader.reload();
	const sessionManager = SessionManager.inMemory(cwd);
	({ session } = await createAgentSession({ cwd, agentDir: cwd, model, modelRuntime, resourceLoader, settingsManager, sessionManager }));
	const modelInputs = [], order = [];
	session.subscribe(e => {
		if (e.type === "compaction_end") order.push(e.result ? "compaction saved" : "compaction aborted");
	});
	session.agent.streamFunction = (_model, ctx) => {
		modelInputs.push(structuredClone(ctx.messages));
		order.push("model call");
		const input = modelInputs.length === 2 ? 7890 : 50;
		const answer = { role: "assistant", content: [{ type: "text", text: "fixture answer" }],
			api: model.api, provider: model.provider, model: model.id, stopReason: "stop", timestamp: Date.now(),
			usage: { input, output: 10, cacheRead: 0, cacheWrite: 0, totalTokens: input + 10,
				cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } } };
		const stream = createAssistantMessageEventStream();
		stream.push({ type: "done", reason: "stop", message: answer });
		return stream;
	};
	await session.prompt("Earlier history ".repeat(400));
	await session.prompt("Next turn crosses threshold . ".repeat(200));
	assert.deepEqual(order, ["model call", "model call", "compaction aborted"]);
	const snapshot = "<objective>Current objective.</objective>\n<subgoals>1. Current subgoal.</subgoals>";
	const wake = (message, compactionContext) => session.prompt("/firestorm-context-notice " + JSON.stringify({ message, compactionContext }));
	await wake("An implementer finished.", snapshot);
	await session.waitForIdle();
	assert.deepEqual(compactions, ["threshold", "threshold"]);
	assert.deepEqual(order, ["model call", "model call", "compaction aborted", "compaction saved", "model call"]);
	const firstNoticeInput = JSON.stringify(modelInputs[2]);
	assert.match(firstNoticeInput, /An implementer finished/);
	assert.match(firstNoticeInput, /<objective>Current objective\.<\/objective>/);
	assert.match(firstNoticeInput, /<subgoals>1\. Current subgoal\.<\/subgoals>/);
	assert.equal(sessionManager.getBranch().filter(e => e.type === "custom_message" && e.customType === "firestorm_wake_snapshot").length, 1);
	await wake("An ordinary follow-up.", "UNUSED SNAPSHOT");
	await session.waitForIdle();
	assert.equal(modelInputs.length, 4);
	assert.doesNotMatch(JSON.stringify(modelInputs[3]), /UNUSED SNAPSHOT/);
	console.log("PASS: Pi retried threshold compaction during wake preflight; the first model call had the notice and current snapshot.");
} finally {
	session?.dispose();
	rmSync(cwd, { recursive: true, force: true });
}
