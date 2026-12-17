import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";

const MARKER = "firestorm-checkpoint";
const SUMMARY = "firestorm-rewind";
type TreeEntry = {
	id: string; type: string; customType?: string; data?: { label?: string }; message?: { role: string };
};

export function rewindPlan(branch: readonly TreeEntry[], label: string) {
	const index = branch.findLastIndex(entry => entry.type === "custom" && entry.customType === MARKER && entry.data?.label === label);
	if (index < 0) throw new Error(`No checkpoint named "${label}" on the current session branch`);
	const tail = branch.slice(index + 1);
	if (tail.some(entry => entry.type === "compaction" || entry.type === "branch_summary"))
		throw new Error("Cannot rewind across an existing Pi compaction or branch summary; checkpoint again first");
	const targets = tail.filter(entry => entry.type === "custom_message" ||
		(entry.type === "message" && ["user", "assistant", "toolResult"].includes(entry.message?.role ?? "")));
	return { marker: branch[index].id, targets: targets.map(entry => entry.id) };
}

export default function checkpointRewind(pi: ExtensionAPI) {
	let pending: { label: string; summary: string } | undefined;
	const label = { type: "string", minLength: 1, maxLength: 80 };
	pi.on("tool_call", (event, ctx) => {
		if (event.toolName !== "rewind") return;
		const message = ctx.sessionManager.getBranch().findLast(entry =>
			entry.type === "message" && entry.message.role === "assistant");
		if (event.parentToolCallId || (message?.type === "message" && message.message.role === "assistant" &&
			message.message.content.filter(part => part.type === "toolCall").length > 1)) {
			return { block: true, reason: "Call rewind as the only tool in its own turn." };
		}
	});
	pi.registerTool({
		name: "checkpoint", label: "Checkpoint",
		description: "Mark the current session branch before exploring. Records context only; does not snapshot files.",
		parameters: { type: "object", required: ["label"], properties: { label } },
		async execute(_id, args) {
			const name = String(args.label).trim();
			if (!name) throw new Error("Checkpoint label must not be blank");
			pi.appendEntry(MARKER, { label: name });
			return { content: [{ type: "text", text: `Checkpoint recorded: ${name}` }] };
		},
	});
	pi.registerTool({
		name: "rewind", label: "Rewind context",
		description: "Replace the model-visible exploratory turns after a checkpoint with your concise summary: findings, changed files, and next step. Does not undo edits or delete transcript history. Call on its own.",
		parameters: { type: "object", required: ["label", "summary"], properties: {
			label, summary: { type: "string", minLength: 1, maxLength: 4000 },
		} },
		async execute(_id, args, _signal, _update, ctx) {
			const name = String(args.label).trim(), summary = String(args.summary).trim();
			if (!summary) throw new Error("Supply a non-blank summary");
			if (pending) throw new Error("Only one rewind is allowed per turn");
			rewindPlan(ctx.sessionManager.getBranch(), name);
			pending = { label: name, summary };
			return { content: [{ type: "text", text: `Queued context rewind to ${name}; working files will remain unchanged.` }] };
		},
	});
	pi.on("turn_end", (event, ctx) => {
		const work = pending;
		pending = undefined;
		if (!work || event.outcome !== "completed") return;
		const { marker, targets } = rewindPlan(ctx.sessionManager.getBranch(), work.label);
		// Mask tool results only with their initiating assistant messages. The marker
		// can be written between the checkpoint call and its tool result: keep the
		// checkpoint result paired with the pre-marker assistant message.
		const branch = ctx.sessionManager.getBranch();
		const hidden = new Set(targets);
		const hiddenCalls = new Set(branch.flatMap(entry => hidden.has(entry.id) && entry.type === "message" && entry.message.role === "assistant"
			? entry.message.content.flatMap(part => part.type === "toolCall" ? [part.id] : []) : []));
		for (const entry of branch) {
			if (entry.type === "message" && entry.message.role === "toolResult" && !hiddenCalls.has(entry.message.toolCallId))
				hidden.delete(entry.id);
		}
		return { entries: [
			...event.entries,
			...Array.from(hidden, targetId => ({ type: "context_edit" as const, targetId, replacement: null })),
			{ type: "custom", customType: SUMMARY, data: { marker, label: work.label, omitted: hidden.size } },
			{ type: "custom_message", customType: SUMMARY, content: `Checkpoint: ${work.label}\nExploration summary (files were not reverted):\n${work.summary}`, display: true },
		] };
	});
}
