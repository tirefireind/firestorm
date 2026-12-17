import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { readFileSync, statSync } from "node:fs";
import { join } from "node:path";

const HIT = "firestorm-ttsr";
type Target = "assistant_text" | "tool_args";
type Rule = { id: string; pattern: RegExp; target: Target; text: string; maxRetries: number };

export function parseRules(raw: string): Rule[] {
	if (Buffer.byteLength(raw) > 65536) throw new Error("TTSR rules exceed 64 KiB");
	const items = JSON.parse(raw);
	if (!Array.isArray(items) || items.length > 32) throw new Error("TTSR expects an array of at most 32 rules");
	const ids = new Set<string>();
	return items.map(row => {
		if (!row || typeof row.id !== "string" || !/^[a-zA-Z_][\w-]{0,63}$/.test(row.id) || ids.has(row.id) ||
			typeof row.pattern !== "string" || !row.pattern.length || row.pattern.length > 512 ||
			!["assistant_text", "tool_args"].includes(row.target) ||
			typeof row.rule_text !== "string" || !row.rule_text.trim() || row.rule_text.length > 2048 ||
			!Number.isSafeInteger(row.max_retries) || row.max_retries < 0 || row.max_retries > 3)
			throw new Error("Invalid or duplicate TTSR rule");
		ids.add(row.id);
		return { id: row.id, pattern: new RegExp(row.pattern, "u"), target: row.target, text: row.rule_text, maxRetries: row.max_retries };
	});
}

const match = (rules: Rule[], target: Target, text: string) =>
	rules.find(rule => rule.target === target && rule.pattern.test(text));

function matchArgs(rules: Rule[], tool: string, args: unknown) {
	// Stable prefix for tool selectors, plus unescaped strings for code/newlines.
	return match(rules, "tool_args", tool + " " + JSON.stringify(args))
		?? Object.entries((args ?? {}) as Record<string, unknown>).flatMap(([key, value]) =>
			typeof value === "string" ? [match(rules, "tool_args", `${tool} ${key} ${value}`)] : []).find(Boolean);
}

export default function ttsr(pi: ExtensionAPI, worker = Boolean(process.env.FIRESTORM_ACTIVATION_ID)) {
	const trusted = process.env.FIRESTORM_TTSR_RULES;
	// Branch files must never be able to introduce policy into sandboxed actors.
	const local = !worker;
	if (local) pi.registerFlag("firestorm-repo-rules", {
		type: "boolean", default: false, description: "Trust this checkout's .pi/ttsr.json for this Pi invocation",
	});
	let rules = trusted ? parseRules(trusted) : [];
	let fired: Rule | undefined;
	let streamed: Rule | undefined;
	const counts = new Map<string, number>();
	pi.on("session_start", (_event, ctx) => {
		if (!local || !pi.getFlag("firestorm-repo-rules")) return;
		const path = join(ctx.cwd, ".pi", "ttsr.json");
		try {
			if (statSync(path).size > 65536) throw new Error("TTSR rules exceed 64 KiB");
			const known = new Set(rules.map(rule => rule.id));
			rules = [...rules, ...parseRules(readFileSync(path, "utf8")).filter(rule => !known.has(rule.id))];
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
		}
	});
	pi.on("before_agent_start", () => { counts.clear(); });
	pi.on("message_start", ({ message }) => {
		if (message.role === "assistant") { streamed = undefined; fired = undefined; }
	});
	pi.on("message_update", ({ message }) => {
		if (streamed || message.role !== "assistant" || !rules.some(rule => rule.target === "assistant_text")) return;
		streamed = match(rules, "assistant_text", message.content.map(part => part.type === "text" ? part.text : "").join(""));
	});
	pi.on("message_end", ({ message }) => {
		if (!rules.length || message.role !== "assistant" || !["stop", "toolUse", "length"].includes(message.stopReason)) return;
		fired = streamed ?? match(rules, "assistant_text", message.content.map(part => part.type === "text" ? part.text : "").join(""));
		if (!fired) for (const part of message.content) {
			if (part.type === "toolCall") fired = matchArgs(rules, part.name, part.arguments);
			if (fired) break;
		}
		if (!fired) return;
		const retries = counts.get(fired.id) ?? 0;
		return { message: {
			...message, stopReason: "stop",
			content: retries < fired.maxRetries ? [] : [{ type: "text" as const, text: `Stopped by rule ${fired.id} (retry limit reached).` }],
		} };
	});
	pi.on("tool_call", (event) => {
		// In particular, catch actual arguments on nested calls made by codemode.
		if (!rules.length) return;
		const hit = matchArgs(rules, event.toolName, event.input);
		if (!hit) return;
		pi.appendEntry(HIT, { id: hit.id, tool: event.toolName });
		return { block: true, reason: `Stopped by rule ${hit.id}: ${hit.text}` };
	});
	pi.on("turn_end", event => {
		const hit = fired;
		fired = undefined;
		if (!hit || event.outcome !== "completed") return;
		const n = counts.get(hit.id) ?? 0;
		const retry = n < hit.maxRetries;
		counts.set(hit.id, n + 1);
		return {
			entries: [
				...event.entries,
				{ type: "custom", customType: HIT, data: { id: hit.id, retry } },
				...(retry ? [{ type: "context_edit" as const, targetId: event.messageEntryId, replacement: null }] : []),
			],
			...(retry ? { continue: true } : {}),
		};
	});
	pi.on("context_with_system", ({ messages }, ctx) => {
		if (!rules.length) return;
		const seen = new Set(ctx.sessionManager.getBranch().flatMap(entry =>
			entry.type === "custom" && entry.customType === HIT ? [entry.data?.id] : []));
		const active = rules.filter(rule => seen.has(rule.id));
		if (!active.length) return;
		return { messages: [...messages, {
			role: "system" as const, content: active.map(rule => `[${rule.id}] ${rule.text}`).join("\n"), timestamp: 0,
		}] };
	});
}
