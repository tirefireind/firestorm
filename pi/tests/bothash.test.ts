import assert from "node:assert/strict";
import test from "node:test";
import { classifyBothash, tokenizeBothash } from "../src/bothash.ts";
import bothash from "../src/bothash-pi.ts";

test("the tokenizer preserves every source character and offset", () => {
	const text = "**The tested53-row** report uses `foo53` and measures 39/39 runs 🎉.\n";
	const tokens = [...tokenizeBothash(text)];
	assert.equal(tokens.map(({ text }) => text).join(""), text);
	for (const token of tokens) assert.equal(text.slice(token.offset, token.offset + token.text.length), token.text);
	assert.deepEqual(tokens.filter(({ kind }) => kind === "number").map(({ text }) => text), ["53", "39/39"]);
	assert.deepEqual(tokens.filter(({ kind }) => kind === "literal").map(({ text }) => text), ["`foo53`"]);
});

const repairs = [
	["The tested53-row recovery requires `target_tree.json`.", "The tested 53-row recovery requires `target_tree.json`."],
	["The native build passed7 tests and7 on UDP.", "The native build passed 7 tests and 7 on UDP."],
	["Of27retained rows,17have results and10have none.", "Of 27 retained rows, 17 have results and 10 have none."],
	["The final focused39/39 passed and described 1136artifact hashes.", "The final focused 39/39 passed and described 1136 artifact hashes."],
	["See Epic238 and year2024 for the report.", "See Epic 238 and year 2024 for the report."],
	["The receipt09:57:06UTC shows spend$1.33439500.", "The receipt 09:57:06 UTC shows spend $1.33439500."],
	["The next20Hz publication includes generated10-line outputs.", "The next 20Hz publication includes generated 10-line outputs."],
];
for (const [input, expected] of repairs) {
	test(`repairs ${input}`, () => {
		const result = classifyBothash(input);
		assert.equal(result.severity, "mild");
		assert.equal(result.text, expected);
		assert.equal(classifyBothash(expected).severity, "clean");
	});
}

test("preserves literal syntax, project identifiers, and borrowed names", () => {
	const clean = [
		"Source72 owns lane5; use SHA256, IPv6, 2FA, 3500mm, 50MHz, gpt-6-astra and release v1.5.0.",
		"Use passed7_test and ~/fixtures/tested53-row.json with issue #998 and Git ref refs/heads/tested53.",
		"Use `passed7 tests`, [passed7 tests](https://example.com/passed7) and https://example.com/tested53-row.",
		'The output says "passed7 tests".',
		"\`\`\`python\npassed7 tests\n\`\`\`\n    passed7 tests\n> passed7 tests",
		"\`\`\`unclosed\nI tested53-row fixtures.",
		"The café label includes 東京 and the translation “這是一段刻意保留的中文說明文字”.",
		"The ID is lead1011. Keep protected5 and phase1.",
		"That was tested 53-row fixtures, 1136 artifact hashes, and 7 tests.",
	].join("\n\n");
	assert.deepEqual(classifyBothash(clean), { severity: "clean", text: clean });
});

test("recognizes strong garbling signals", () => {
	for (const [input, reason] of [
		["br混oken fi乱nished te段sted", "script"],
		["這是一段有很多中文字並且沒有任何英文內容的完整回覆。", "script"],
		["word ".repeat(12), "repetition"],
		["����", "garbled"],
		["brrrgh crwthrh gmrrk lstrng nthwrd", "garbled"],
	]) assert.deepEqual(classifyBothash(input), { severity: "extreme", reason });
});

const handlers = () => {
	const events = new Map<string, Function>();
	bothash({ on: (name, handler) => events.set(name, handler) } as Parameters<typeof bothash>[0]);
	return (name: string, event = {}) => events.get(name)!(event);
};
const text = (value: string) => ({ type: "text", text: value });
const message = (...content: object[]) => ({
	role: "assistant", stopReason: "stop", content, usage: { output: 10 },
});

test("repairs only assistant prose and selected consultation fields", () => {
	const emit = handlers();
	const bash = { type: "toolCall", name: "bash", arguments: { command: "echo passed7 tests" } };
	const consultation = {
		type: "toolCall", name: "firestorm_consult", arguments: {
			question: repairs[0][0], evidence_refs: ["tested53-row"],
			options: [{ id: "tested53-row", label: "Use the tested53-row method", recommended: true }],
		},
	};
	const input = message(text(repairs[1][0]), bash, consultation);
	const final = emit("message_end", { message: input }).message;
	assert.deepEqual(final.content[0], text(repairs[1][1]));
	assert.equal(final.content[1], bash);
	assert.deepEqual(final.content[2].arguments, {
		question: repairs[0][1], evidence_refs: ["tested53-row"],
		options: [{ id: "tested53-row", label: "Use the tested 53-row method", recommended: true }],
	});
	assert.equal(final.usage, input.usage);
	const prose = classifyBothash(repairs[1][0]);
	const question = classifyBothash(repairs[0][0]);
	assert.equal(prose.severity, "mild");
	assert.equal(question.severity, "mild");
	assert.deepEqual(final.firestormBothash, {
		action: "repaired", repaired_fields: 3, rejected_fields: 0,
		inserted_spaces: prose.spaces.length + question.spaces.length + 1,
		reasons: [], locations: ["assistant_text", "tool_argument"],
	});
	for (const role of ["user", "toolResult"]) assert.equal(emit("message_end", { message: { ...input, role } }), undefined);
	for (const stopReason of ["error", "aborted"]) {
		assert.equal(emit("message_end", { message: { ...input, stopReason } }), undefined);
	}
});

test("discards a garbled reply before tool execution and retries once with a system message", () => {
	const emit = handlers();
	emit("before_agent_start");
	const bad = {
		...message(text("正常文字但這是一段意料之外的模型回答和無關的內容"),
			{ type: "toolCall", name: "bash", arguments: { command: "some-tool" } }),
		stopReason: "toolUse",
	};
	const kept = { type: "custom", customType: "other-extension" };
	const boundary = (id: string) => emit("turn_end", { outcome: "completed", messageEntryId: id, entries: [kept] });
	const context = { messages: [{ role: "system", content: "System", toolsAdded: [{ name: "bash" }] },
		{ role: "user", content: "Continue" }] };
	assert.equal(emit("context_with_system", context), undefined);
	assert.deepEqual(emit("message_end", { message: bad }).message, {
		...bad, content: [], stopReason: "stop",
		firestormBothash: {
			action: "retry_requested", repaired_fields: 0, rejected_fields: 1,
			inserted_spaces: 0, reasons: ["script"], locations: ["assistant_text"],
		},
	});
	assert.deepEqual(boundary("bad-1"), {
		entries: [kept, { type: "context_edit", targetId: "bad-1", replacement: null }], continue: true,
	});
	const { messages } = emit("context_with_system", context);
	assert.deepEqual(messages.slice(0, -1), context.messages);
	assert.equal(messages.at(-1).role, "system");
	assert.match(messages.at(-1).content, /clear English/);
	const exhausted = emit("message_end", { message: bad }).message;
	assert.match(exhausted.content[0].text, /unreadable text twice/);
	assert.equal(exhausted.firestormBothash.action, "discarded");
	assert.deepEqual(boundary("bad-2"), {
		entries: [kept, { type: "context_edit", targetId: "bad-2", replacement: null }],
	});
	assert.equal(emit("context_with_system", context), undefined);
	emit("before_agent_start");
	emit("message_end", { message: bad });
	assert.equal(boundary("bad-3").continue, true);
	assert.equal(emit("message_end", { message: message(text("The recovered reply.")) }), undefined);
	assert.equal(emit("context_with_system", context), undefined);
});

test("handles garbled output that ran into the model's length limit", () => {
	const emit = handlers();
	const truncated = { ...message(text("word ".repeat(14))), stopReason: "length" };
	const final = emit("message_end", { message: truncated }).message;
	assert.equal(final.stopReason, "stop");
	assert.deepEqual(final.content, []);
	assert.equal(final.firestormBothash.action, "retry_requested");
	assert.equal(emit("turn_end", { outcome: "completed", messageEntryId: "truncated", entries: [] }).continue, true);
	const readable = { ...message(text("The completed tests include")), stopReason: "length" };
	assert.equal(emit("message_end", { message: readable }), undefined);
});

test("discards a garbled consultation argument before it reaches the bridge", () => {
	const emit = handlers();
	const consult = { ...message({
		type: "toolCall", name: "firestorm_consult", arguments: { question: "word ".repeat(12) },
	}), stopReason: "toolUse" };
	assert.deepEqual(emit("message_end", { message: consult }).message.content, []);
	assert.equal(emit("turn_end", { outcome: "completed", messageEntryId: "consultation", entries: [] }).continue, true);
	const user = { role: "user", content: "Continue" };
	assert.deepEqual(emit("context_with_system", { messages: [user] }).messages.map(({ role }) => role), ["system", "user"]);
});

test("classifies sustained punctuation as extreme even when it trails readable text", () => {
	for (const output of [
		"!?;.:/".repeat(8),
		"!?\n.\n".repeat(9),
		'".!";<.>'.repeat(5),
		"`".repeat(32),
		"All seven tests passed. " + "?!, ".repeat(20),
	]) assert.deepEqual(classifyBothash(output), { severity: "extreme", reason: "punctuation" });
});

test("classifies capitalization loops and case-scrambled gibberish as extreme", () => {
	for (const output of [
		"A a A a A a A a",
		"echo ECHO eCho ecHO echo ECHO eCho ecHO",
		"AabAaBaAb".repeat(3),
		"Aa".repeat(15),
		"qKxDzTwGbQ mTsLkPsZxW vNmQpLkJnH",
		"STXNKLP BNRGHTW TXZMLDP",
	]) assert.deepEqual(classifyBothash(output), { severity: "extreme", reason: "capitalization" });
});

test("preserves punctuation and capitalization with readable structure", () => {
	const clean = [
		"That passed... really?!",
		"|---|---|---:|---|",
		"| :---------------- | --------------------: |",
		"- - -",
		"=".repeat(60),
		"+-----------------------+-----------------------+",
		"```text\n" + "?!".repeat(45) + "\n```",
		"Quoted literally `" + "?!".repeat(45) + "`.",
		"The adapter calls CanonicalSourceRenderProbe, NoChartCoverage and ReadyActorPins.",
		"CI: REVIEWED PR API XML RPC HTTP UDP, NO STATUS.",
		"tHiS sEnTeNcE uSeS aLtErNaTiNg CaSe AnD iS sTiLl ReAdAbLe.",
		"A1 a2 A3 a4 A5 a6 A7 a8",
	];
	for (const text of clean) assert.deepEqual(classifyBothash(text), { severity: "clean", text });
});

test("discards punctuation and capitalization noise before retries", () => {
	for (const noise of ["?!,.;".repeat(10), "Ab ab aB AB Ab ab aB AB"]) {
		const emit = handlers();
		assert.deepEqual(emit("message_end", { message: message(text(noise)) }).message.content, []);
		assert.equal(emit("turn_end", { outcome: "completed", messageEntryId: "noise", entries: [] }).continue, true);
	}
});
