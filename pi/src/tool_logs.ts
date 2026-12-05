// The bytes are the audit artifact. Direct and nested tools return small views of the same file.
import { randomUUID } from "node:crypto";
import { constants, createReadStream, mkdirSync, openSync } from "node:fs";
import { open, stat } from "node:fs/promises";
import { dirname, join } from "node:path";
import type { ExtensionContext } from "@earendil-works/pi-coding-agent";

export const PAGE = 4096;
// A page of a saved result: large enough that reading a source file or a chapter is a call or two,
// not one per 4 KiB.
export const RESULT_PAGE = 32 * 1024;
export const LOG_LIMIT = 32 * 1024 * 1024;

function directory(ctx: ExtensionContext) {
	const file = ctx.sessionManager.getSessionFile();
	if (!file) throw new Error("Firestorm tools require a persistent activation session");
	return join(dirname(file), "tool-logs");
}

export function newLog(ctx: ExtensionContext) {
	const dir = directory(ctx);
	mkdirSync(dir, { recursive: true, mode: 0o700 });
	const log = randomUUID();
	const fullOutputPath = join(dir, log + ".log");
	return { log, fullOutputPath, fd: openSync(fullOutputPath, "wx", 0o600) };
}

export function resolveLog(ctx: ExtensionContext, id: string) {
	if (!/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(id)) throw new Error("Invalid log handle");
	return join(directory(ctx), id + ".log");
}

// Keep line previews bounded even for a multi-megabyte binary or minified line.
async function* lines(path: string, keyword?: string) {
	const diagnostic = /\b([a-z_][\w.]*(?:Error|Exception)(?=:)|error|fail(?:ed|ure)?|panic(?:ked)?|fatal|traceback|exception|timeout)\b/i;
	const needle = keyword?.toLowerCase();
	const overlap = Math.max(32, Buffer.byteLength(keyword ?? "") + 4);
	let head = Buffer.alloc(0), carry = Buffer.alloc(0), length = 0;
	let match: string | undefined;
	const add = (piece: Buffer) => {
		if (!piece.length) return;
		if (head.length < 320) head = Buffer.concat([head, piece.subarray(0, 320 - head.length)]);
		if (match === undefined) {
			const window = carry.length ? Buffer.concat([carry, piece]) : piece;
			const sample = window.toString("utf8");
			const pos = needle ? sample.toLowerCase().indexOf(needle) : sample.search(diagnostic);
			if (pos >= 0) match = sample.slice(Math.max(0, pos - 80), pos + Math.max(160, needle?.length ?? 0));
			carry = Buffer.from(window.subarray(Math.max(0, window.length - overlap)));
		}
		length += piece.length;
	};
	const finish = () => {
		const clipped = length > head.length;
		const line = clipped && match !== undefined ? "[…] " + match : head.toString("utf8") + (clipped ? " […]" : "");
		const result = { line, hit: match !== undefined };
		head = Buffer.alloc(0);
		carry = Buffer.alloc(0);
		match = undefined;
		length = 0;
		return result;
	};
	for await (const chunk of createReadStream(path, { flags: constants.O_RDONLY | constants.O_NOFOLLOW })) {
		let pos = 0;
		for (let nl = chunk.indexOf(10); nl >= 0; nl = chunk.indexOf(10, pos)) {
			add(chunk.subarray(pos, nl));
			yield finish();
			pos = nl + 1;
		}
		add(chunk.subarray(pos));
	}
	if (length) yield finish();
}

export async function page(path: string, offset: number, pageBytes: number = PAGE) {
	if (!Number.isSafeInteger(offset) || offset < 0) throw new Error("Invalid byte offset");
	const f = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW);
	try {
		const buf = Buffer.alloc(pageBytes);
		const { bytesRead } = await f.read(buf, 0, pageBytes, offset);
		const size = (await f.stat()).size;
		// End at a UTF-8 character boundary for sequential paging of text.
		let end = bytesRead;
		if (end && offset + end < size) {
			let lead = end - 1;
			while (lead > 0 && (buf[lead] & 0xc0) === 0x80) lead--;
			const first = buf[lead];
			const width = first >= 0xf0 ? 4 : first >= 0xe0 ? 3 : first >= 0xc0 ? 2 : 1;
			if (lead + width > end && lead > 0) end = lead;
		}
		return { output: buf.toString("utf8", 0, end), next: offset + end < size ? offset + end : null };
	} finally { await f.close(); }
}

export async function excerpt(path: string, keyword?: string, tailOnly = false) {
	if (!keyword && !tailOnly && (await stat(path)).size <= PAGE) return (await page(path, 0)).output;
	const matches = new Map<number, string>(), tail = new Map<number, string>();

	let count = 0, previous = "", after = false;
	for await (const {line, hit} of lines(path, keyword)) {
		count++;
		if (hit && !tailOnly && matches.size < 8) {
			if (count > 1) matches.set(count - 1, previous);
			matches.set(count, line);
			after = true;
		} else if (after) {
			matches.set(count, line);
			after = false;
		}
		tail.set(count, line);
		if (tail.size > 5) tail.delete(count - 5);
		previous = line;
	}
	if (!keyword || tailOnly) for (const [n, line] of tail) matches.set(n, line);
	const selected = Array.from(matches, ([n, line]) => n + ": " + line);
	return selected.join("\n") + "\n[" + matches.size + " of " + count + " line previews]";
}
