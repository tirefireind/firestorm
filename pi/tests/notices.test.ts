import assert from "node:assert/strict";
import test from "node:test";
import type { BeforeAgentStartEvent, ExtensionAPI, ExtensionCommandContext } from "@earendil-works/pi-coding-agent";
import { registerNotices } from "../src/notices.ts";

test("the first model turn gets the wake snapshot only if Pi compacted during preflight", () => {
	const commands = new Map<string, { handler: (args: string, ctx: ExtensionCommandContext) => void }>();
	const branch: { type: string; id: string }[] = [{ type: "compaction", id: "old" }];
	let idle = true;
	const ctx = { isIdle: () => idle, sessionManager: { getBranch: () => branch } } as unknown as ExtensionCommandContext;
	let beforeAgentStart!: (event: BeforeAgentStartEvent, ctx: ExtensionCommandContext) =>
		{ message?: { content: string } } | undefined;
	const sent: { customType: string; content: string; details?: unknown }[] = [];
	registerNotices({
		registerCommand: (id: string, cmd: Parameters<typeof commands.set>[1]) => { commands.set(id, cmd); },
		on: (channel: string, handler: typeof beforeAgentStart) => {
			assert.equal(channel, "before_agent_start");
			beforeAgentStart = handler;
		},
		sendMessage: (msg: typeof sent[number], options: unknown) => {
			assert.deepEqual(options, { triggerTurn: true, deliverAs: "followUp" });
			sent.push(msg);
		},
	} as unknown as ExtensionAPI);

	const update = "An implementer finished.";
	const snapshot = "<objective>Current goal</objective>\n<subgoals>1. Current constraint</subgoals>";
	const wake = commands.get("firestorm-context-notice")!;
	const prepare = (msg: typeof sent[number]) => beforeAgentStart({
		type: "before_agent_start", messageType: "custom", message: { role: "custom", ...msg },
	} as BeforeAgentStartEvent, ctx);
	const send = () => {
		wake.handler(JSON.stringify({ message: update, compactionContext: snapshot }), ctx);
		const [delta] = sent.splice(0);
		assert.match(delta.content, /An implementer finished/);
		assert.doesNotMatch(delta.content, /<objective>/);
		return delta;
	};

	assert.equal(prepare(send()), undefined, "an earlier compaction does not expand a delta");
	const delta = send();
	branch.push({ type: "compaction", id: "preflight" }); // Pi compacts after accepting the notice command.
	assert.equal(prepare({ ...delta, details: undefined }), undefined, "unrelated notices cannot consume the snapshot");
	const injected = prepare(delta);
	assert.ok(injected?.message?.content.endsWith(snapshot));
	assert.equal(prepare(delta), undefined, "the same wake does not inject twice");
	assert.equal(prepare(send()), undefined, "the next ordinary notice stays short");

	idle = false;
	wake.handler(JSON.stringify({ message: update, compactionContext: snapshot }), ctx);
	const [queued] = sent;
	assert.ok(queued.content.endsWith(snapshot), "a queued follow-up may not get its own before_agent_start event");
	assert.equal(prepare(queued), undefined);
});
