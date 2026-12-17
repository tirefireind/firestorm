import assert from "node:assert/strict";
import { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import astGrep, { rewriteBytes } from "../src/ast-grep.ts";
import checkpointRewind, { rewindPlan } from "../src/checkpoint-rewind.ts";
import { commit, snapshot, workspacePath } from "../src/file-edits.ts";
import hashline, { annotateRead, lineHash, patchLines } from "../src/hashline.ts";
import { LspFrames } from "../src/lsp-client.ts";
import lspDiagnostics, { editText } from "../src/lsp-diagnostics.ts";
import ttsr, { parseRules } from "../src/ttsr.ts";
import { executable } from "../src/subprocess.ts";

const ref = (n: number, text: string) => `${n}:${lineHash(text)}`;
function temp(t: { after: (f: () => void) => void }) {
	const root = mkdtempSync(join(tmpdir(), "firestorm-pi-test-"));
	t.after(() => rmSync(root, { recursive: true, force: true }));
	return root;
}
function fake() {
	const hooks = new Map<string, (...args: any[]) => any>(), tools = new Map<string, any>();
	const entries: any[] = [];
	const pi = {
		on: (event: string, handler: (...args: any[]) => any) => hooks.set(event, handler),
		registerTool: (tool: any) => tools.set(tool.name, tool),
		registerFlag() {},
		getFlag: () => true,
		appendEntry: (customType: string, data: unknown) => entries.push({ id: String(entries.length), type: "custom", customType, data }),
	};
	return { pi: pi as any, hooks, tools, entries };
}

test("hashes are stable and pagination keeps original line numbers and next offset", () => {
	assert.equal(lineHash("hello"), "2c");
	assert.notEqual(lineHash("  hello"), "2c");
	assert.equal(annotateRead("hello\r\nworld\n\n[9 more lines in file. Use offset=44 to continue.]", 42, undefined, 2),
		`42:2c| hello\n43:${lineHash("world")}| world\n\n[9 more lines in file. Use offset=44 to continue.]`);
	const oversized = Array.from({length: 2000}, () => "x".repeat(27)).join("\n");
	const page = annotateRead(oversized, 2001);
	assert.ok(Buffer.byteLength(page) <= 51200);
	const end = Number(page.match(/Use offset=(\d+)/)?.[1]);
	assert.ok(end > 2001 && end < 4001);
	assert.match(annotateRead("next", end), new RegExp(`^${end}:`));
});

test("multi-hunk anchor edits validate before publishing, including stale interior lines", async t => {
	const cwd = temp(t), path = join(cwd, "test.txt");
	writeFileSync(path, "one\r\ntwo\r\nthree\r\nfour\r\nfive\r\n");
	const { pi, tools } = fake();
	hashline(pi);
	const edit = (edits: unknown[]) => tools.get("edit").execute("", { path, edits }, undefined, undefined, { cwd });
	const old = readFileSync(path, "utf8");
	await assert.rejects(edit([{ start: ref(1, "one"), newText: "ONE" }, { start: ref(5, "wrong"), newText: "bad" }]), /Stale anchor.*current lines/s);
	assert.equal(readFileSync(path, "utf8"), old);
	assert.throws(() => patchLines(old, [{ start: ref(1, "one"), end: ref(3, "three"), newText: "all" }], new Map([[2, "TWO"]])), /Stale anchor/);
	assert.throws(() => patchLines(old, [{ start: ref(1, "one"), end: ref(2, "two"), newText: "" },
		{ start: ref(2, "two"), newText: "overlap" }]), /Overlapping/);
	await edit([{ start: ref(2, "two"), end: ref(3, "three"), newText: "TWO\n2" }, { start: ref(5, "five"), newText: "" }]);
	assert.equal(readFileSync(path, "utf8"), "one\r\nTWO\r\n2\r\nfour\r\n");
});

test("file transaction does not write any target when one preimage changed", t => {
	const cwd = temp(t);
	const a = join(cwd, "a"), b = join(cwd, "b");
	writeFileSync(a, "a"); writeFileSync(b, "b");
	const changes = [{ before: snapshot(a), after: "A" }, { before: snapshot(b), after: "B" }];
	writeFileSync(b, "concurrent");
	assert.throws(() => commit(changes), /File changed/);
	assert.equal(readFileSync(a, "utf8"), "a");
	assert.equal(readFileSync(b, "utf8"), "concurrent");
	assert.throws(() => workspacePath(cwd, ".."), /inside the workspace/);
});

test("AST byte ranges handle multibyte code and reject stale or overlapping matches", () => {
	const source = Buffer.from("🏕 a a");
	const change = { span: { start: 5, end: 6 }, old: "a", replacement: "xyz" };
	assert.equal(rewriteBytes(source, [change, { ...change, span: { start: 7, end: 8 } }]), "🏕 xyz xyz");
	assert.throws(() => rewriteBytes(source, [change, change]), /overlapping/);
	assert.throws(() => rewriteBytes(source, [{...change, old: "b"}]), /stale/);
});

test("AST version and search ignore checkout config; edits require a complete preview", async t => {
	const cwd = temp(t), path = join(cwd, "test.py"), bin = temp(t);
	writeFileSync(path, "a\n");
	writeFileSync(join(cwd, "sgconfig.yml"), "checkout config must not be read\n");
	const cli = join(bin, "ast-grep");
	writeFileSync(cli, `#!${process.execPath}
const { readFileSync } = require("node:fs"), { join } = require("node:path");
const configIndex = process.argv[2] === "run" ? 3 : 2;
if (process.cwd() === ${JSON.stringify(cwd)} || process.argv[configIndex] !== "--config=sgconfig.yml" ||
    readFileSync(join(process.cwd(), "sgconfig.yml"), "utf8") !== "ruleDirs: []\\ncustomLanguages: {}\\n")
  throw new Error("version probe and search must both use the isolated config");
if (process.argv.includes("--version")) console.log("ast-grep 0.40.5");
else console.log(JSON.stringify([{
  file: process.argv.at(-1),
  text: "a",
  range: {start: {line: 0}, byteOffset: { start: 0, end: 1 }},
  replacement: "b",
  replacementOffsets: { start: 0, end: 1 }
}]));
`);
	chmodSync(cli, 0o755);
	const env = process.env.PATH;
	process.env.PATH = bin + ":" + env;
	t.after(() => { process.env.PATH = env; });
	const { pi, tools } = fake();
	astGrep(pi);
	const exec = (name: string, apply = false) => tools.get(name).execute("", { path, pattern: "a", rewrite: "b", lang: "python", apply }, undefined, undefined, { cwd });
	assert.match((await exec("ast_grep")).content[0].text, /test.py:1: a/);
	assert.match((await exec("ast_edit", true)).content[0].text, /No identical preview/);
	assert.equal(readFileSync(path, "utf8"), "a\n");
	assert.match((await exec("ast_edit")).content[0].text, /Preview: 1 replacement.*\n-a\n\+b/s);
	assert.match((await exec("ast_edit", true)).content[0].text, /Applied 1 replacement/);
	assert.equal(readFileSync(path, "utf8"), "b\n");
	const large = "a".repeat(32000) + "\n";
	writeFileSync(path, large);
	assert.match((await exec("ast_edit")).content[0].text, /Preview incomplete/);
	assert.match((await exec("ast_edit", true)).content[0].text, /Preview incomplete/);
	assert.equal(readFileSync(path, "utf8"), large);
});

test("LSP framing handles partial/coalesced UTF-8 messages and bounds headers and bodies", () => {
	const parser = new LspFrames();
	const body = JSON.stringify({ text: "λ" });
	const frame = Buffer.from(`Content-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}`);
	assert.deepEqual(parser.push(frame.subarray(0, -2)), []);
	assert.deepEqual(parser.push(Buffer.concat([frame.subarray(-2), frame])), [{ text: "λ" }, { text: "λ" }]);
	assert.throws(() => parser.push(Buffer.from("Content-Length: 99999999\r\n\r\n")), /Invalid LSP frame/);
});

test("LSP text edits use UTF-16 columns, preserve CRLF, and reject surrogate splits", () => {
	const edit = (character: number) => ({ range: { start: { line: 0, character }, end: { line: 0, character: 3 } }, newText: "z" });
	assert.equal(editText("😀x\r\nx\r\n", [edit(2)]), "😀z\r\nx\r\n");
	assert.throws(() => editText("😀x\n", [edit(1)]), /splits a character/);
});

test("missing language server does not add an edit diagnostic", async t => {
	const cwd = temp(t), path = join(cwd, "test.rs"), env = process.env.PATH;
	writeFileSync(path, "abc");
	process.env.PATH = cwd;
	t.after(() => { process.env.PATH = env; });
	const { pi, hooks } = fake();
	lspDiagnostics(pi);
	assert.equal(await hooks.get("tool_result")!({ toolName: "edit", input: { path }, isError: false }, { cwd }), undefined);
});

test("LSP publishes only new diagnostics, then serves navigation from the same server", { skip: !executable("prlimit") }, async t => {
	const cwd = temp(t), path = join(cwd, "main.py"), bin = temp(t);
	writeFileSync(path, "invalid\n");
	const cli = join(bin, "pyright-langserver");
	writeFileSync(cli, `#!${process.execPath}
let input = Buffer.alloc(0), document;
function send(data) {
  const body = JSON.stringify({ jsonrpc: "2.0", ...data });
  process.stdout.write("Content-Length: " + Buffer.byteLength(body) + "\\r\\n\\r\\n" + body);
}
const range = {start:{line:0,character:0},end:{line:0,character:1}};
function dispatch({ method, params, id }) {
  if (method === "initialize") send({ id, result: { capabilities: {textDocumentSync:1} } });
  if (method === "textDocument/didOpen" || method === "textDocument/didChange") {
    document = params.textDocument;
    const message = document.text ?? params.contentChanges[0].text;
    send({ method: "textDocument/publishDiagnostics", params: { uri: document.uri, version: document.version,
      diagnostics: [{range, message: message.trim(), severity: 1}, {range, message: "warning", severity: 2}] } });
  }
  if (method === "textDocument/definition") send({ id, result: [{ uri: document.uri, range }] });
}
process.stdin.on("data", chunk => {
  input = Buffer.concat([input, chunk]);
  while (input.length) {
    const end = input.indexOf("\\r\\n\\r\\n");
    if (end < 0) return;
    const n = Number(input.toString("ascii", 16, end));
    if (input.length < end + 4 + n) return;
    dispatch(JSON.parse(input.toString("utf8", end + 4, end + 4 + n)));
    input = input.subarray(end + 4 + n);
  }
});
`);
	chmodSync(cli, 0o755);
	const env = process.env.PATH;
	process.env.PATH = bin + ":" + env;
	const { pi, hooks, tools } = fake();
	lspDiagnostics(pi);
	t.after(() => {
		hooks.get("session_shutdown")!();
		process.env.PATH = env;
	});
	const ctx = { cwd };
	const check = () => hooks.get("tool_result")!({ toolName: "edit", input: { path }, isError: false, content: [] }, ctx);
	const first = (await check()).content[0].text;
	assert.match(first, /1:1: invalid/);
	assert.doesNotMatch(first, /warning/);
	assert.equal(await check(), undefined);
	writeFileSync(path, "different error\n");
	assert.match((await check()).content[0].text, /1:1: different error/);
	const location = await tools.get("lsp").execute("", { path, action: "definition", line: 1, column: 1 }, undefined, undefined, ctx);
	assert.match(location.content[0].text, /main.py/);
});

test("LSP rename syncs externally edited buffers and rejects changes to files omitted from its reply", { skip: !executable("prlimit") }, async t => {
	const cwd = temp(t), a = join(cwd, "a.ts"), b = join(cwd, "b.ts"), bin = temp(t);
	const source = "export const f = () => 0;\n";
	const reference = "import { f } from './a';\nf();\n";
	writeFileSync(a, source);
	writeFileSync(b, "// no references\n");
	const cli = join(bin, "typescript-language-server");
	writeFileSync(cli, `#!${process.execPath}
const { writeFileSync } = require("node:fs"), { pathToFileURL } = require("node:url");
const other = ${JSON.stringify(b)}, otherUri = pathToFileURL(other).href, docs = new Map();
let input = Buffer.alloc(0);
function send(id, result) {
  const body = JSON.stringify({ jsonrpc: "2.0", id, result });
  process.stdout.write("Content-Length: " + Buffer.byteLength(body) + "\\r\\n\\r\\n" + body);
}
function dispatch({ method, params, id }) {
  if (method === "initialize") send(id, { capabilities: {textDocumentSync: 1} });
  if (method === "textDocument/didOpen") docs.set(params.textDocument.uri, params.textDocument.text);
  if (method === "textDocument/didChange") docs.set(params.textDocument.uri, params.contentChanges[0].text);
  if (method === "textDocument/documentSymbol") send(id, []);
  if (method === "textDocument/rename") {
    const edit = (line, character) => ({
      range: { start: {line, character}, end: {line, character: character + 1} }, newText: params.newName
    });
    const changes = { [params.textDocument.uri]: [edit(0, 13)] };
    if (docs.get(otherUri)?.includes("import { f }")) changes[otherUri] = [edit(0, 9), edit(1, 0)];
    if (params.newName === "race") writeFileSync(other, ${JSON.stringify(reference)});
    send(id, {changes});
  }
}
process.stdin.on("data", chunk => {
  input = Buffer.concat([input, chunk]);
  while (input.length) {
    const end = input.indexOf("\\r\\n\\r\\n");
    if (end < 0) return;
    const n = Number(input.toString("ascii", 16, end));
    if (input.length < end + 4 + n) return;
    dispatch(JSON.parse(input.toString("utf8", end + 4, end + 4 + n)));
    input = input.subarray(end + 4 + n);
  }
});
`);
	chmodSync(cli, 0o755);
	const env = process.env.PATH;
	process.env.PATH = bin + ":" + env;
	const { pi, hooks, tools } = fake();
	lspDiagnostics(pi);
	t.after(() => {
		hooks.get("session_shutdown")!();
		process.env.PATH = env;
	});
	const lsp = (args: object) => tools.get("lsp").execute("", args, undefined, undefined, { cwd });
	const rename = (newName: string, apply: boolean) => lsp({ action: "rename", path: a, line: 1, column: 14, newName, apply });
	await lsp({ action: "symbols", path: b });
	// Simulate AST or shell writes that bypass the edit/write result hook.
	writeFileSync(b, reference);
	const preview = await rename("renamed", false);
	assert.match(preview.content[0].text, /b\.ts/);
	assert.match((await rename("renamed", true)).content[0].text, /Applied rename to 2 file/);
	assert.equal(readFileSync(a, "utf8"), source.replace("const f", "const renamed"));
	assert.equal(readFileSync(b, "utf8"), reference.replace("{ f }", "{ renamed }").replace("\nf()", "\nrenamed()"));

	writeFileSync(a, source);
	writeFileSync(b, "// no references\n");
	await assert.rejects(rename("race", true), /File changed.*b\.ts/);
	assert.equal(readFileSync(a, "utf8"), source);
	assert.equal(readFileSync(b, "utf8"), reference);
});

test("TTSR starts dormant, intercepts a tool batch, persists the rule, and caps retries", t => {
	const rules = JSON.stringify([{ id: "clean", pattern: "git clean -fd", target: "tool_args", rule_text: "Keep local files.", max_retries: 1 }]);
	t.after(() => { delete process.env.FIRESTORM_TTSR_RULES; });
	process.env.FIRESTORM_TTSR_RULES = rules;
	assert.throws(() => parseRules(rules.replace("max_retries\":1", "max_retries\":4")), /Invalid/);
	const { pi, hooks, entries } = fake();
	ttsr(pi);
	const ctx = { sessionManager: { getBranch: () => entries } };
	assert.equal(hooks.get("context_with_system")!({ messages: [] }, ctx), undefined);
	const message = { role: "assistant", stopReason: "toolUse", content: [
		{ type: "toolCall", name: "bash", arguments: { command: "git status" } },
		{ type: "toolCall", name: "bash", arguments: { command: "git clean -fd" } },
	] };
	assert.deepEqual(hooks.get("message_end")!({ message }).message.content, []);
	const end = () => hooks.get("turn_end")!({ messageEntryId: "assistant", outcome: "completed", entries: [] });
	const hit = end();
	assert.equal(hit.continue, true);
	assert.equal(hit.entries[1].targetId, "assistant");
	entries.push(hit.entries[0]);
	assert.match(hooks.get("context_with_system")!({ messages: [] }, ctx).messages[0].content, /Keep local files/);
	assert.match(hooks.get("message_end")!({ message }).message.content[0].text, /limit reached/);
	assert.equal(end().continue, undefined);
	assert.equal(hooks.get("tool_call")!({ toolName: "bash", input: { command: "git clean -fd" } }).block, true);
});

test("rewind hides the exploratory context while keeping the checkpoint and original transcript", async () => {
	const { pi, hooks, tools, entries } = fake();
	checkpointRewind(pi);
	entries.push({ id: "assistant", type: "message", message: { role: "assistant", content: [{ type: "toolCall", id: "checkpoint-call" }] } });
	await tools.get("checkpoint").execute("", { label: "before" });
	entries.push({ id: "checkpoint-result", type: "message", message: { role: "toolResult", toolCallId: "checkpoint-call" } },
		{ id: "system", type: "message", message: { role: "system" } },
		{ id: "exploration", type: "message", message: { role: "assistant", content: [{ type: "toolCall", id: "probe" }] } },
		{ id: "probe-result", type: "message", message: { role: "toolResult", toolCallId: "probe" } });
	const ctx = { sessionManager: { getBranch: () => entries } };
	await tools.get("rewind").execute("", { label: "before", summary: "The probe found the cause." }, undefined, undefined, ctx);
	const draft = hooks.get("turn_end")!({ outcome: "completed", entries: [] }, ctx);
	assert.deepEqual(draft.entries.filter((e: any) => e.type === "context_edit").map((e: any) => e.targetId), ["exploration", "probe-result"]);
	assert.match(draft.entries.at(-1).content, /The probe found the cause/);
	assert.ok(entries.find(entry => entry.id === "probe-result"));
	assert.throws(() => rewindPlan([...entries, { id: "compaction", type: "compaction" }], "before"), /compaction/);
});
