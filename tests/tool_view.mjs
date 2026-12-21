// What a command row shows of a tool call (static/tool_view.js), over calls shaped as agents really make them:
// trimmed from a Firestorm instance's own transcripts.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const root = {};
for (const file of ['vendor/prism.js', 'code_highlight.js', 'tool_view.js'])
  new Function('window', readFileSync(new URL(`../src/firestorm/static/${file}`, import.meta.url), 'utf8'))(root);
const {commandView, highlight, lineDiff} = root.FirestormToolView;
const view = (name, args) => commandView(name, JSON.stringify(args));
const kinds = blocks => blocks.map(block => block.kind);

// A short command is one line after its prompt; its timeout is a field of its own.
assert.deepEqual(view('bash', {command: 'git status --short', timeout: 60}), [
  {kind: 'line', text: '$ git status --short'},
  {kind: 'field', label: 'timeout', text: '60'},
]);

// A review rig: a temporary file written by a heredoc, then the test run. The script's own lines are shell; the heredoc
// body is Python (its tag says so), set apart under a label; its closing tag is the shell's again.
const rig = [
  'd=$(mktemp -d /tmp/firestorm-review-1082.XXXXXX)',
  `trap 'rm -rf "$d"' EXIT`,
  `python3 - "$d/test_review.py" <<'PY'`,
  'import pathlib, sys',
  "pathlib.Path(sys.argv[1]).write_text('import pytest\\n')",
  'PY',
  'bazel test //projects/firestorm:test_supervise --test_output=errors',
].join('\n');
const blocks = view('bash', {command: rig, timeout: 900});
assert.deepEqual(kinds(blocks), ['code', 'code', 'code', 'field']);
assert.deepEqual(blocks[0], {kind: 'code', lang: 'bash', text: rig.split('\n').slice(0, 3).join('\n'), prompt: true});
assert.equal(blocks[1].lang, 'python');
assert.equal(blocks[1].label, '<<PY · python · 2 lines');
assert.equal(blocks[1].nested, true);
assert.equal(blocks[1].text, rig.split('\n').slice(3, 5).join('\n'));
assert.deepEqual([blocks[2].text, blocks[2].prompt], ['PY\nbazel test //projects/firestorm:test_supervise --test_output=errors', false]);
// An EOF heredoc takes its language from the command it feeds; an indented one (<<-) closes on its tabbed tag.
assert.equal(view('bash', {command: "uv run python - <<'EOF'\nprint(1)\nEOF"})[1].lang, 'python');
assert.equal(view('bash', {command: 'cat <<-END\n\thello\n\tEND\necho done'})[1].label, '<<END · 1 line');
// One long line is a script too, not a line running off the row.
assert.equal(view('bash', {command: `rg -n ${'x'.repeat(200)}`})[0].kind, 'code');

// Pi's JS API: highlighted JavaScript, its whole files in template literals.
const pi = 'await tools.write({path:"projects/firestorm/pi/src/lsp-client.ts",content:`import { spawn } from "node:child_process";\nconst MAX_MESSAGE = 4 * 1024 * 1024;\n`});';
assert.deepEqual(view('codemode', {code: pi}), [{kind: 'code', lang: 'javascript', text: pi, label: 'Pi JS · 3 lines'}]);
// A Starlark file is highlighted as Python, by its extension or its name.
assert.equal(view('write', {path: 'projects/firestorm/BUILD.bazel', content: 'py_library(name = "lib")'})[1].lang, 'starlark');
assert.equal(view('write', {path: 'Stormfile', content: 'storm()'})[1].lang, 'starlark');
assert.equal(view('write', {path: 'tools/python/defs.bzl', content: 'def f(): pass'})[1].lang, 'starlark');

// An edit is its file and a diff per change: removed lines, added lines, and those both share.
const edit = view('edit', {path: 'projects/firestorm/src/firestorm/bundles/binding.py', edits: [
  {oldText: 'from dataclasses import dataclass, replace', newText: 'from dataclasses import dataclass, field, replace'},
  {oldText: '    triggers: list[dict[str, Any]]\n\n    def param_states', newText: '    triggers: list[dict[str, Any]]\n    param_values: dict[str, Any] = field(default_factory=dict)\n\n    def param_states'},
]});
assert.deepEqual(edit[0], {kind: 'path', text: 'projects/firestorm/src/firestorm/bundles/binding.py', note: '2 edits'});
assert.deepEqual(edit[1].hunks, [
  {ops: [{op: '-', text: 'from dataclasses import dataclass, replace'}, {op: '+', text: 'from dataclasses import dataclass, field, replace'}]},
  {ops: [{op: ' ', text: '    triggers: list[dict[str, Any]]'}, {op: '+', text: '    param_values: dict[str, Any] = field(default_factory=dict)'},
    {op: ' ', text: ''}, {op: ' ', text: '    def param_states'}]},
]);
// An edit by its lines' anchors (the edit tool's preferred form) has no old text: it says which lines it replaced or
// deleted, and shows only what replaces them, inventing no old side.
assert.deepEqual(view('edit', {path: 'store.py', edits: [
  {start: '42:a7', end: '48:c3', newText: ''},
  {start: '60:b2', newText: '    return console_message_event(payload)\n'},
]})[1].hunks, [
  {label: 'deletes lines 42–48', ops: []},
  {label: 'replaces line 60', ops: [{op: '+', text: '    return console_message_event(payload)'}]},
]);
// A call whose edits are not of either shape (a rejected call's) is shown as it was given, not as a diff.
const rejected = view('edit', {path: 'store.py', edits: [{oldText: 'return 1', newText: 2}]});
assert.deepEqual(rejected.map(block => [block.kind, block.label]), [['field', 'path'], ['field', 'edits']]);
assert.equal(rejected[1].text, JSON.stringify([{oldText: 'return 1', newText: 2}]));

// A whole-file write: its path and size, then its content highlighted by its extension.
assert.deepEqual(view('write', {path: 'projects/firestorm/src/firestorm/directions.py', content: '"""Directions."""\n\ndef route():\n    return 1\n'}), [
  {kind: 'path', text: 'projects/firestorm/src/firestorm/directions.py', note: 'writes 5 lines'},
  {kind: 'code', lang: 'python', text: '"""Directions."""\n\ndef route():\n    return 1\n'},
]);
assert.deepEqual(view('read', {path: 'projects/firestorm/src/firestorm/store.py', offset: 1480, limit: 120}),
  [{kind: 'path', text: 'projects/firestorm/src/firestorm/store.py', note: 'lines 1480–1599'}]);
assert.deepEqual(view('read', {path: 'README.md'}), [{kind: 'path', text: 'README.md', note: ''}]);
assert.deepEqual(view('grep', {pattern: 'def _project', path: 'projects/firestorm/src', glob: '*.py', limit: 20}),
  [{kind: 'line', text: '/def _project/ in projects/firestorm/src (*.py)'}]);

// Firestorm's own tools carry briefs: those are Markdown, lists are lists, the rest short fields.
// As the real calls do, the brief comes first among the arguments; the short fields are shown ahead of it.
const review = view('firestorm_submit_review', {body: '- **P1** `store.py:1557`: native sessions bypass the projection.\n- **P2** the fold.',
  pr: 1090, verdict: 'REQUEST_CHANGES', summary: 'Two blockers.',
  checks: ['git diff --check passed.', 'bazel test //projects/firestorm/...: 62 passed.']});
assert.deepEqual(review.slice(0, 3).map(block => block.label), ['pr', 'verdict', 'summary']);
assert.deepEqual(kinds(review), ['field', 'field', 'field', 'prose', 'list']);
assert.deepEqual(review[3], {kind: 'prose', label: 'body', text: '- **P1** `store.py:1557`: native sessions bypass the projection.\n- **P2** the fold.'});
assert.deepEqual(review[4].items, ['git diff --check passed.', 'bazel test //projects/firestorm/...: 62 passed.']);
assert.deepEqual(commandView('bash', 'not json'), [{kind: 'line', text: 'not json'}], 'arguments that are not JSON show as they are');

// Highlighting (Prism's, through code_highlight.js) marks keywords, strings, numbers and comments, and together its
// pieces are the text exactly. Starlark is Python's grammar.
const python = "def route(x):  # pick one\n    return 'left' if x > 1 else None\n";
const pieces = highlight(python, 'python');
assert.equal(pieces.map(([, text]) => text).join(''), python);
const marks = new Map(pieces.filter(([cls]) => cls).map(([cls, text]) => [text, cls]));
assert.equal(marks.get('def'), 'token keyword');
assert.equal(marks.get('# pick one'), 'token comment');
assert.equal(marks.get("'left'"), 'token string');
assert.equal(marks.get('1'), 'token number');
assert.deepEqual(highlight('load("//x.bzl", "y")', 'starlark'), highlight('load("//x.bzl", "y")', 'python'));
const shell = `trap 'rm -rf "$d"' EXIT\nfor f in $files; do echo "$f"; done  # each`;
assert.equal(highlight(shell, 'bash').map(([, text]) => text).join(''), shell);
assert.ok(highlight(shell, 'bash').some(([cls, text]) => cls === 'token variable' && text === '$files'));
assert.deepEqual(highlight('plain words', null), [[null, 'plain words']]);
assert.deepEqual(highlight('fn main() {}', 'rust'), [[null, 'fn main() {}']], 'a language Prism does not know stays as it is');

// A reply's fenced blocks are highlighted in place, by their language-* class; others are left alone. The block is
// rebuilt from its pieces as text nodes and spans, so what it says, and what copying it gives, is unchanged: a
// non-breaking space stays one, and markup in the code stays text.
const doc = {
  createTextNode: text => ({text}),
  createElement: () => ({className: '', textContent: ''}),
};
const block = (className, text) => ({className, textContent: text, ownerDocument: doc, parts: null, replaceChildren(...parts) { this.parts = parts; }});
const shownOf = code => code.parts.map(part => part.text ?? part.textContent).join('');
const blocks2 = [block('language-js', 'const weight = "10\u00a0kg";'), block('language-starlark', 'def f(): pass'), block('language-rust', 'fn x() {}')];
root.FirestormHighlight.codeBlocks({querySelectorAll: () => blocks2});
assert.ok(blocks2[0].parts.some(part => part.className === 'token keyword' && part.textContent === 'const'));
assert.equal(shownOf(blocks2[0]), 'const weight = "10\u00a0kg";', 'the text is unchanged, its non-breaking space too');
assert.ok(blocks2[1].parts.some(part => part.className === 'token keyword' && part.textContent === 'def'), 'Starlark as Python');
assert.equal(blocks2[2].parts, null, 'a language Prism does not know is left alone');
const hostile = block('language-js', 'const s = "<img src=x onerror=alert(1)>";');
root.FirestormHighlight.codeBlocks({querySelectorAll: () => [hostile]});
assert.equal(shownOf(hostile), 'const s = "<img src=x onerror=alert(1)>";', 'markup in the code stays text');
// Names that are an object's own properties are not languages: they stay plain rather than throw.
assert.deepEqual(highlight('x', 'constructor'), [[null, 'x']]);
assert.deepEqual(view('write', {path: 'fixtures/constructor', content: 'x'})[1], {kind: 'code', lang: null, text: 'x'});
const unlabelled = block('language-constructor', 'x');
root.FirestormHighlight.codeBlocks({querySelectorAll: () => [unlabelled]});
assert.equal(unlabelled.parts, null);
// The vendored bundle carries Prism's MIT notice, as its terms require of every copy served.
const bundle = readFileSync(new URL('../src/firestorm/static/vendor/prism.js', import.meta.url), 'utf8');
assert.match(bundle.slice(0, 2000), /Copyright \(c\) 2012 Lea Verou[\s\S]*Permission is hereby granted, free of charge[\s\S]*THE SOFTWARE IS PROVIDED "AS IS"/);

// A diff too large to align line by line still shows every line: the old ones go, the new ones come.
const big = Array.from({length: 600}, (_, i) => `line ${i}`).join('\n');
const swapped = lineDiff(big, big.replace('line 1\n', 'line one\n'));
assert.equal(swapped.filter(op => op.op === '-').length, 600);
assert.deepEqual(lineDiff('    return payload\n', '    return wrapped(payload)\n'),
  [{op: '-', text: '    return payload'}, {op: '+', text: '    return wrapped(payload)'}], 'no empty line for the newline both end with');
assert.deepEqual(lineDiff('a\nb\nc', 'a\nc\nd'), [{op: ' ', text: 'a'}, {op: '-', text: 'b'}, {op: ' ', text: 'c'}, {op: '+', text: 'd'}]);
