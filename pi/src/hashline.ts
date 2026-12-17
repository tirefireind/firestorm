import { createHash } from "node:crypto";
import { realpathSync } from "node:fs";
import { resolve } from "node:path";
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { commit, result, snapshot } from "./file-edits.ts";

export const lineHash = (line: string) => createHash("sha256").update(line).digest("hex").slice(0, 2);
const anchor = (line: string, n: number) => `${n}:${lineHash(line)}| ${line}`;
const MAX_READ = 50 * 1024;

// Delegate to Pi for images, streaming reads, and built-in edit compatibility.
// No runtime Pi dependency at import time (the same helpers run in node:test).
export function annotateRead(text: string, offset: number, truncated?: { content: string; firstLineExceedsLimit: boolean }, limit?: number) {
	if (truncated?.firstLineExceedsLimit) return text;
	const footer = limit === undefined ? undefined : text.match(/\n\n\[\d+ more lines in file\. Use offset=(\d+) to continue\.\]$/);
	const suffix = truncated ? text.slice(truncated.content.length)
		: footer && Number(footer[1]) === offset + limit ? footer[0] : "";
	const body = suffix ? text.slice(0, -suffix.length) : text;
	const lines = body.split("\n");
	const output: string[] = [];
	let bytes = 0;
	for (const line of lines) {
		const n = offset + output.length;
		const annotated = anchor(line.replace(/\r$/, ""), n);
		bytes += Buffer.byteLength(annotated) + 1;
		if (bytes > MAX_READ - 256) {
			if (!output.length) {
				output.push(`[${n}: line too long to display with its anchor]`);
				return output.join("\n") + `\n\n[Use offset=${n + 1} to continue.]`;
			}
			return output.join("\n") + `\n\n[Read byte limit. Use offset=${n} to continue.]`;
		}
		output.push(annotated);
	}
	return output.join("\n") + suffix;
}

export type Hunk = { start: string; end?: string; newText: string };
export function patchLines(text: string, hunks: Hunk[], observed?: ReadonlyMap<number, string>) {
	if (!hunks.length) throw new Error("At least one edit is required");
	const lines = text.split("\n");
	const at = (value: string) => {
		const match = /^([1-9]\d*):([0-9a-f]{2})$/.exec(value);
		if (!match) throw new Error("Invalid line anchor: " + value);
		const n = Number(match[1]);
		if (!Number.isSafeInteger(n) || n > lines.length) throw new Error(`Stale anchor ${value}: file now has ${lines.length} lines`);
		const line = lines[n - 1].replace(/\r$/, "");
		if (lineHash(line) !== match[2] || (observed?.has(n) && observed.get(n) !== line)) stale(n, value);
		return n;
	};
	function stale(n: number, expected: string) {
		const nearby = lines.slice(Math.max(0, n - 3), n + 2)
			.map((s, i) => anchor(s.replace(/\r$/, ""), Math.max(1, n - 2) + i).slice(0, 300));
		throw new Error(`Stale anchor (expected ${expected}); current lines:\n${nearby.join("\n")}\nRe-read before editing.`);
	}
	const spans = hunks.map(hunk => {
		const start = at(hunk.start), end = hunk.end === undefined ? start : at(hunk.end);
		if (end < start) throw new Error("Edit end precedes start");
		for (let n = start + 1; n < end; n++) {
			const old = observed?.get(n);
			if (old !== undefined && old !== lines[n - 1].replace(/\r$/, "")) stale(n, `${n}:${lineHash(old)}`);
		}
		return { start, end, newText: hunk.newText };
	}).sort((a, b) => b.start - a.start);
	let boundary = lines.length + 1;
	for (const { start, end, newText } of spans) {
		if (end >= boundary) throw new Error("Overlapping anchor edits");
		boundary = start;
		const crlf = lines[start - 1].endsWith("\r");
		const trailing = end < lines.length && lines[end - 1].endsWith("\r");
		const replacement = newText === "" ? [] : newText.replace(/\r\n/g, "\n").split("\n")
			.map((line, i, all) => line + ((i < all.length - 1 ? crlf : trailing) ? "\r" : ""));
		// Avoid spreading arbitrary model input into splice's argument list.
		if (replacement.length) lines.splice(start - 1, end - start + 1, replacement.join("\n"));
		else lines.splice(start - 1, end - start + 1);
	}
	return lines.join("\n");
}

export default function hashline(pi: ExtensionAPI, writable = true) {
	type Read = { path: string; offset?: number; limit?: number };
	type Edit = { path: string; edits: (Hunk | { oldText: string; newText: string })[] };
	const observed = new Map<string, Map<number, string>>();
	pi.registerTool({
		name: "read", label: "Read",
		description: "Read a text file with content-hash line anchors, or read an image. Paginate with the 1-indexed offset and limit.",
		parameters: { type: "object", required: ["path"], properties: { path: {type: "string"}, offset: {type: "integer", minimum: 1}, limit: {type: "integer", minimum: 1} } },
		outputSchema: { anyOf: [{ type: "string" }, { type: "object", properties: {
			type: { const: "image", type: "string" }, mimeType: { type: "string" }, data: { type: "string" }, note: { type: "string" },
		}, required: ["type", "mimeType", "data", "note"] }] },
		async execute(id, params, signal, update, ctx) {
			const input = params as Read;
			const { createReadTool } = await import("@earendil-works/pi-coding-agent");
			const read = await createReadTool(ctx.cwd).execute(id, input, signal, update, ctx);
			if (typeof read.structuredContent !== "string" || read.structuredContent.startsWith("Read image file [")) return read;
			const text = annotateRead(read.structuredContent, input.offset ?? 1, read.details?.truncation, input.limit);
			try {
				const path = realpathSync(resolve(ctx.cwd, input.path));
				const recent = observed.get(path) ?? new Map<number, string>();
				for (const line of text.split("\n")) {
					const match = /^(\d+):[a-f0-9]{2}\| (.*)$/.exec(line);
					if (match) recent.set(Number(match[1]), match[2]);
				}
				let bytes = [...recent.values()].reduce((sum, line) => sum + line.length * 2 + 32, 0);
				for (const [n, line] of recent) {
					if (bytes <= 256 * 1024) break;
					bytes -= line.length * 2 + 32;
					recent.delete(n);
				}
				observed.delete(path);
				observed.set(path, recent);
				while (observed.size > 16) observed.delete(observed.keys().next().value!);
			} catch { /* Pi may have resolved a special path alias */ }
			return { ...read, ...result(text), structuredContent: text };
		},
	});
	if (!writable) return;
	pi.registerTool({
		name: "edit", label: "Edit",
		description: "Apply non-overlapping replacements atomically to one file. Read it first; use edits with start (e.g. 42:a7), optional inclusive end, and newText (empty deletes the lines). Exact oldText/newText edits also supported; don't mix forms.",
		parameters: { type: "object", required: ["path", "edits"], properties: { path: { type: "string" }, edits: {
			type: "array", minItems: 1, items: { anyOf: [
				{ type: "object", required: ["start", "newText"], additionalProperties: false, properties: {
					start: { type: "string" }, end: { type: "string" }, newText: { type: "string" },
				} },
				{ type: "object", required: ["oldText", "newText"], additionalProperties: false, properties: {
					oldText: { type: "string" }, newText: { type: "string" },
				} },
			] },
		} } },
		async execute(id, params, signal, update, ctx) {
			const { path, edits } = params as Edit;
			if (edits.every(edit => "oldText" in edit)) {
				const { createEditTool } = await import("@earendil-works/pi-coding-agent");
				return createEditTool(ctx.cwd).execute(id, { path, edits }, signal, update, ctx);
			}
			if (!edits.every(edit => "start" in edit)) throw new Error("Use either anchor edits or exact edits, not both");
			signal?.throwIfAborted();
			const before = snapshot(realpathSync(resolve(ctx.cwd, path)));
			const after = patchLines(before.text, edits, observed.get(before.path));
			commit([{ before, after }]);
			observed.delete(before.path);
			return result(`Applied ${edits.length} anchored edit(s) in ${path}.`);
		},
	});
}
