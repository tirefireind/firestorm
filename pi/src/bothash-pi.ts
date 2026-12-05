import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { classifyBothash } from "./bothash.ts";

const RETRY_INSTRUCTION = "The previous response was discarded because its text was garbled. Respond again in clear English, with spaces between words and numbers. Preserve exact code and identifiers when needed.";
const RETRY_FAILED = "The model returned unreadable text twice. Please retry the request.";

const PROSE_FIELDS: Readonly<Record<string, readonly string[]>> = {
	firestorm_consult: ["title", "question", "decision_needed", "understanding", "unresolved_reason", "blocked_scope", "options"],
	firestorm_submit_review: ["body", "summary"],
	firestorm_submit_repair: ["summary", "root_cause"],
};

export default function bothash(pi: ExtensionAPI) {
	let retried = false;
	let discarded = false;
	let retryPending = false;

	pi.on("before_agent_start", () => {
		retried = false;
		discarded = false;
		retryPending = false;
	});

	pi.on("message_end", ({ message }) => {
		if (message.role !== "assistant") return;
		retryPending = false;
		if (message.stopReason !== "stop" && message.stopReason !== "toolUse" && message.stopReason !== "length") return;

		const reasons = new Set<string>();
		const locations = new Set<string>();
		let repairedFields = 0;
		let rejectedFields = 0;
		let insertedSpaces = 0;
		function repair(text: string, location: "assistant_text" | "tool_argument") {
			const result = classifyBothash(text);
			if (result.severity === "clean") return text;
			locations.add(location);
			if (result.severity === "extreme") {
				rejectedFields++;
				reasons.add(result.reason);
				return text;
			}
			repairedFields++;
			insertedSpaces += result.spaces.length;
			return result.text;
		}

		const content = message.content.map((part) => {
			if (part.type === "text") {
				const text = repair(part.text, "assistant_text");
				return text === part.text ? part : { ...part, text };
			}
			if (part.type !== "toolCall" || message.stopReason === "length" ||
				!Object.hasOwn(PROSE_FIELDS, part.name) || !part.arguments) return part;
			const fields = PROSE_FIELDS[part.name];
			const args = { ...part.arguments };
			for (const key of fields) {
				const value = args[key];
				if (typeof value === "string") args[key] = repair(value, "tool_argument");
				if (Array.isArray(value) && key === "options") {
					const options = value.map((option) => {
						if (!option || typeof option !== "object" || Array.isArray(option)) return option;
						const copy = { ...option };
						if (typeof copy.label === "string") copy.label = repair(copy.label, "tool_argument");
						if (typeof copy.consequence === "string") copy.consequence = repair(copy.consequence, "tool_argument");
						return copy.label === option.label && copy.consequence === option.consequence ? option : copy;
					});
					if (options.some((option, index) => option !== value[index])) args[key] = options;
				}
			}
			return fields.some((key) => args[key] !== part.arguments[key])
				? { ...part, arguments: args } : part;
		});

		if (!repairedFields && !rejectedFields) return;
		const firestormBothash = {
			action: rejectedFields ? (retried ? "discarded" : "retry_requested") : "repaired",
			repaired_fields: repairedFields,
			rejected_fields: rejectedFields,
			inserted_spaces: insertedSpaces,
			reasons: [...reasons],
			locations: [...locations],
		};
		if (rejectedFields) {
			discarded = true;
			// Pi applies the replacement before persisting the message or executing its tools.
			return {
				message: {
					...message,
					firestormBothash,
					stopReason: "stop",
					content: retried ? [{ type: "text", text: RETRY_FAILED }] : [],
				},
			};
		}
		return { message: { ...message, content, firestormBothash } };
	});

	pi.on("turn_end", (event) => {
		if (!discarded) return;
		discarded = false;
		if (event.outcome !== "completed") return;
		retryPending = !retried;
		retried = true;
		return {
			entries: [...event.entries, { type: "context_edit", targetId: event.messageEntryId, replacement: null }],
			...(retryPending ? { continue: true } : {}),
		};
	});

	pi.on("context_with_system", ({ messages }) => {
		if (!retryPending) return;
		const instruction = { role: "system" as const, content: RETRY_INSTRUCTION, timestamp: Date.now() };
		return { messages: messages[0]?.role === "system" ? [...messages, instruction] : [instruction, ...messages] };
	});
}
