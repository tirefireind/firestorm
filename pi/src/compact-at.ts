// Compact a session once its context passes a token threshold the director chose, between runs.
//
// Vendored from pi-auto-compact-threshold 0.3.0 (https://github.com/xyzprtk/pi-auto-compact,
// npm sha512-P2WQEGPjifRPLkkHlvMQbQaNzzaJOhcf1PuL3LTNfvYCF7Zo6KcqZP7rQ7BumU7yz8CzCq/NNZszUBOjX9Enqg==),
// audited 2026-12-17: no dependencies, install scripts, filesystem, network, process or eval use.
// Changed here: its fixed 40-55%-of-window policy is replaced by a threshold that is off unless set,
// from FIRESTORM_COMPACT_AT_TOKENS at launch or /firestorm-compact-at at any time; the latest setting
// is kept in the Pi session, so a resumed session keeps it. Its status command and UI notices are gone
// (Firestorm's sessions have no Pi UI), and a new run clears a compaction Pi never reported back on.
// Pi's own automatic compaction is untouched and still fires at its window less its reserve.
//
// Copyright (c) 2026 pi-auto-compact contributors
//
// Permission is hereby granted, free of charge, to any person obtaining a copy of this software and
// associated documentation files (the "Software"), to deal in the Software without restriction,
// including without limitation the rights to use, copy, modify, merge, publish, distribute,
// sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all copies or
// substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT
// NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND
// NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM,
// DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT
// OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";

export const COMPACT_AT = "firestorm-compact-at";
export const MIN_COMPACT_AT = 10_000;
export const MAX_COMPACT_AT = 10_000_000;

// Pi has no cut point yet: nothing older than keepRecentTokens to summarize. Expected, not a failure.
const SOFT_COMPACTION_ERRORS = ["Nothing to compact", "Already compacted"];

/** A threshold in tokens, or null for none; "off" (or nothing) clears it. Anything else is refused. */
export function parseCompactAt(text: string | undefined): number | null {
	const value = (text ?? "").trim();
	if (!value || value === "off") return null;
	if (!/^\d+$/.test(value)) throw new Error("A compaction threshold is a whole number of tokens, or off");
	const tokens = Number(value);
	if (tokens < MIN_COMPACT_AT || tokens > MAX_COMPACT_AT)
		throw new Error(`A compaction threshold is between ${MIN_COMPACT_AT} and ${MAX_COMPACT_AT} tokens`);
	return tokens;
}

type Entry = { type: string; customType?: string; data?: { tokens?: unknown } };

export default function compactAt(pi: ExtensionAPI, launched = process.env.FIRESTORM_COMPACT_AT_TOKENS): void {
	const initial = parseCompactAt(launched);
	let threshold = initial;
	let armed = true;
	let compacting = false;
	let modelError = false;

	const rearm = () => { armed = true; };
	const failed = (error: Error) => {
		compacting = false;
		// A soft error satisfies this crossing (Pi already reported the attempt); anything else retries.
		armed = !SOFT_COMPACTION_ERRORS.some(message => error.message.includes(message));
	};

	pi.on("session_start", (_event, ctx) => {
		armed = true;
		compacting = false;
		modelError = false;
		// The latest setting in this session wins over the launch's: a resume keeps what was chosen.
		const saved = (ctx.sessionManager.getBranch() as readonly Entry[])
			.findLast(entry => entry.type === "custom" && entry.customType === COMPACT_AT);
		const tokens = saved?.data?.tokens;
		threshold = saved ? (typeof tokens === "number" ? parseCompactAt(String(tokens)) : null) : initial;
	});
	pi.on("session_shutdown", () => { compacting = false; });
	pi.on("model_select", rearm);
	// Pi starts no run while it compacts, so a run starting means no compaction is still in flight.
	pi.on("agent_start", () => { compacting = false; });
	pi.on("session_compact", () => { compacting = false; armed = false; });
	pi.on("session_compact_failed", () => { compacting = false; armed = true; });

	pi.registerCommand(COMPACT_AT, {
		description: "Compact once context passes this many tokens (or off), between runs",
		handler: async (args) => {
			threshold = parseCompactAt(args);
			armed = true;
			pi.appendEntry(COMPACT_AT, { tokens: threshold });
		},
	});

	pi.on("message_end", ({ message }) => {
		if (message.role === "assistant") modelError = message.stopReason === "error";
	});
	pi.on("agent_settled", (event, ctx) => {
		// A provider error is terminal only once Pi's retry loop settles.
		const failedTurn = modelError && !event.aborted;
		modelError = false;
		if (failedTurn || threshold === null) return;
		const tokens = ctx.getContextUsage()?.tokens;
		if (typeof tokens !== "number") return;
		if (tokens <= threshold) return rearm();
		// isIdle() is false while a run, compaction or branch summary is in progress; a second
		// compaction would abort and orphan the first.
		if (!armed || compacting || !ctx.isIdle()) return;
		compacting = true;
		try {
			ctx.compact({
				onComplete: () => { compacting = false; armed = false; },
				onError: failed,
			});
		} catch (error) {
			failed(error instanceof Error ? error : new Error(String(error)));
		}
	});
}
