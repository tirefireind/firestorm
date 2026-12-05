// Firestorm's supported Tattle append boundary. Invoke under flock on
// <ledger>.firestorm.lock; the Python adapter owns that lock invocation.
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { appendEvent, derive, discardLines, EVENTS, Ledger, SCHEMA_VERSION, TERMINAL } from "../../../tattle/pi/src/ledger.ts";
import { loadRows, notARow, rowsPathFor } from "../../../tattle/pi/src/rows.ts";
import { lineViolations } from "../../../tattle/pi/src/schema.ts";

type Json = Record<string, unknown>;
type Request = { command_id: string; expected_revision: number; actor: string; operation: Json };

function canonical(value: unknown): unknown {
	if (Array.isArray(value)) return value.map(canonical);
	if (value && typeof value === "object") {
		return Object.fromEntries(Object.entries(value as Json).sort(([a], [b]) => a.localeCompare(b)).map(([key, item]) => [key, canonical(item)]));
	}
	return value;
}

function intentHash(request: Request): string {
	const intent = canonical({ actor: request.actor, expected_revision: request.expected_revision, operation: request.operation });
	return createHash("sha256").update(JSON.stringify(intent)).digest("hex");
}

export function apply(ledgerPath: string, request: Request): Json {
	if (!request || typeof request !== "object") throw new Error("command must be an object");
	if (typeof request.command_id !== "string" || !/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(request.command_id)) throw new Error("invalid command_id");
	if (!Number.isSafeInteger(request.expected_revision) || request.expected_revision < 0) throw new Error("invalid expected_revision");
	if (typeof request.actor !== "string" || !/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(request.actor)) throw new Error("invalid actor");
	const op = request.operation;
	if (!op || typeof op !== "object" || Array.isArray(op)) throw new Error("operation must be an object");
	for (const key of ["v", "ts", "by", "command_id", "payload_hash"]) if (key in op) throw new Error(`operation may not set ${key}`);
	if (typeof op.event !== "string" || !(EVENTS as readonly string[]).includes(op.event)) throw new Error("unsupported Tattle event");
	const hash = intentHash(request);
	const ledger = new Ledger(ledgerPath).refresh();
	const existing = ledger.events.filter((event) => event.command_id === request.command_id);
	if (existing.length > 1) throw new Error("duplicate command provenance in ledger");
	if (existing.length) {
		if (existing[0].payload_hash !== hash) throw new Error("command_id reused with a different intent");
		return { status: "duplicate", command_id: request.command_id, sequence: existing[0].seq, cursor: ledger.lines };
	}
	if (request.expected_revision !== ledger.lines) throw new Error(`revision conflict: expected ${request.expected_revision}, current ${ledger.lines}`);
	if (op.event === "unblocked") {
		const item = typeof op.item === "string" ? derive(ledger.events).get(op.item) : undefined;
		if (item?.status !== "blocked" || typeof op.note !== "string" || !op.note.trim()) {
			throw new Error("unblock needs a blocked item and a reason");
		}
	}
	if (request.actor === "director:apex-mcp" && typeof op.item === "string") {
		const states = derive(ledger.events);
		if (op.event === "queued") {
			const prior = states.get(op.item);
			if (prior && !TERMINAL.includes(prior.status)) throw new Error("the plan item is already open");
		} else if (op.event === "discarded") {
			if (typeof op.note !== "string") throw new Error("discard needs a reason");
			discardLines(states, [op.item], op.note, typeof op.superseded_by === "string" ? op.superseded_by : undefined);
		}
	}
	const rows = loadRows(rowsPathFor(ledgerPath));
	for (const field of ["rows", "closes"] as const) {
		if (!(field in op)) continue;
		if (field === "rows" && !rows) throw new Error("queued rows require a declared acceptance-row file");
		if (!Array.isArray(op[field])) throw new Error(`${field} must be an array`);
		if (rows) for (const label of op[field] as unknown[]) {
			const error = notARow(rows, String(label), field, ledgerPath);
			if (error) throw new Error(error);
		}
	}
	const line = { v: SCHEMA_VERSION, ts: new Date().toISOString(), by: request.actor, ...op, command_id: request.command_id, payload_hash: hash };
	const violations = lineViolations(line);
	if (violations.length) throw new Error(`invalid Tattle event: ${violations.join("; ")}`);
	appendEvent(ledgerPath, line, { create: op.event === "queued", durable: true });
	ledger.refresh();
	const appended = ledger.events.findLast((event) => event.command_id === request.command_id);
	if (!appended) throw new Error("append completed but command provenance was not readable; reconciliation required");
	return { status: "applied", command_id: request.command_id, sequence: appended.seq, cursor: ledger.lines };
}

if (import.meta.main) {
	try {
		if (process.env.FIRESTORM_TATTLE_LOCK_HELD !== "1") throw new Error("writer requires the Firestorm ledger lock");
		const ledgerPath = process.argv[2];
		if (!ledgerPath) throw new Error("usage: writer <ledger.jsonl> < request.json");
		const request = JSON.parse(readFileSync(0, "utf8")) as Request;
		process.stdout.write(JSON.stringify({ ok: true, ...apply(ledgerPath, request) }) + "\n");
	} catch (error) {
		process.stdout.write(JSON.stringify({ ok: false, error: (error as Error).message }) + "\n");
		process.exitCode = 1;
	}
}
