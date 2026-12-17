// Run the rendered pane and storm overview scripts with a small DOM surface.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
const marked = {};
new Function('exports', 'module', readFileSync(process.argv[2], 'utf8'))(marked, {exports: marked});

class Element {
  children = [];
  dataset = {};
  listeners = {};
  className = '';
  textContent = '';
  hidden = false;
  attributes = {};
  constructor(tagName) { this.tagName = tagName; }

  get innerHTML() { return this.markup; }
  set innerHTML(html) {
    this.markup = html;
    // The harness only needs the anchor nodes from the parsed Markdown.
    this.replaceChildren();
    for (const [, href] of html.matchAll(/<a href="([^"]+)">/g)) {
      const a = new Element('a');
      a.href = new URL(href, location.href).href;
      this.append(a);
    }
  }
  get classList() {
    const classes = new Set(this.className.split(/\s+/));
    return {
      contains: name => classes.has(name),
      add: name => this.classList.toggle(name, true),
      remove: name => this.classList.toggle(name, false),
      toggle: (name, on) => {
        if (on) classes.add(name); else classes.delete(name);
        this.className = [...classes].join(' ');
      },
    };
  }
  get previousElementSibling() {
    return this.parent.children[this.parent.children.indexOf(this) - 1];
  }
  get nextElementSibling() {
    return this.parent.children[this.parent.children.indexOf(this) + 1];
  }
  insertBefore(child, before) {
    const index = before === null ? this.children.length : this.children.indexOf(before);
    assert.notEqual(index, -1, 'insertion anchor must be a child of the log');
    child.parent = this;
    this.children.splice(index, 0, child);
  }
  append(...children) { for (const child of children) this.insertBefore(child, null); }
  remove() { this.parent.children.splice(this.parent.children.indexOf(this), 1); }
  replaceChildren() { this.children = []; }
  addEventListener(name, listener) { this.listeners[name] = listener; }
  setAttribute(name, value) { this.attributes[name] = value; }
  getAttribute(name) { return this.attributes[name]; }
  querySelectorAll(selector) {
    const matches = child => selector === 'a[href]' ? child.tagName === 'a' && child.href
      : selector.startsWith('.') ? child.classList.contains(selector.slice(1)) : child.tagName === selector;
    return this.children.flatMap(child => [...(matches(child) ? [child] : []), ...child.querySelectorAll(selector)]);
  }
  querySelector(selector) {
    const [head, ...tail] = selector.split(' ');
    const children = this.querySelectorAll(head);
    return tail.length ? children.map(child => child.querySelector(tail.join(' '))).find(Boolean) : children[0];
  }
  focus() {}
}

const {html, tool_start} = JSON.parse(readFileSync(0, 'utf8'));
assert.match(html, /src="\/app\/vendor\/marked\.js(?:\?[^"]*)?"[\s\S]*src="\/app\/vendor\/dompurify\.js(?:\?[^"]*)?"[\s\S]*<script id="session-pane-script">/);
const elements = new Map([...html.matchAll(/<[^>]*\sid="([\w-]+)"[^>]*>/g)].map(([tag, id]) => {
  const el = new Element();
  el.hidden = /\shidden(?=[\s>])/.test(tag);
  el.className = tag.match(/\sclass="([^"]+)"/)?.[1] ?? '';
  return [id, el];
}));
const get = id => elements.get(id);
for (const [, id, data] of html.matchAll(/<script id="([\w-]+)" type="application\/json">(.*?)<\/script>/gs)) {
  get(id).textContent = data;
}
const log = get('events');
const count = get('tool-count');
const pending = get('pending-tools');
const mode = get('tools-mode');
get('session-pane').querySelector = selector => get(selector.slice(1));
assert.match(
  html,
  /<div id="events"[^>]*>(?:(?!<\/div>).)*<p id="tool-count"[^>]*>[^<]*<\/p>\s*<div id="pending-tools"[^>]* hidden><\/div>\s*<\/div>/s,
  'the count and hidden pending calls belong at the end of the chat log',
);
log.append(get('load-earlier'), count, pending);
assert.match(html, /<form id="composer" class="chat-input composer-box drop-zone">\s*<div id="attachment-tray"[^>]* hidden><\/div>\s*<div class="slash-composer">\s*<textarea id="reply"/);
assert.doesNotMatch(html, /id="drop-zone"/);
const composer = get('composer');
const tray = get('attachment-tray');
composer.append(tray, get('reply'));
mode.value = html.match(/<option value="([^"]+)" selected>/)[1];
let receive;
const liveFeed = (url, callbacks) => { if (typeof url === 'function') receive = callbacks.message; };
const document = {
  createElement: tag => new Element(tag),
  createTextNode: value => Object.assign(new Element(), {textContent: value}),
  querySelector: selector => get(selector.slice(1)),
  querySelectorAll: () => [],
  // Avoid the unrelated context-usage request.
  hidden: true,
  addEventListener() {},
};
const sanitizerCalls = [];
const window = {
  marked,
  DOMPurify: {
    isSupported: true,
    // The test DOM has no HTML parser. Record what reaches DOMPurify and let
    // the test check that the card receives only the sanitizer's output.
    sanitize(html, options) {
      sanitizerCalls.push({html, options});
      return html.includes('Proceed</strong>') ? '<p>Sanitized output</p>' : html;
    },
  },
  addEventListener() {},
};
const location = {origin: 'https://firestorm.test', href: 'https://firestorm.test/jobs/demo-job?session=tool-count-session'};
const preferences = new Map([['firestorm.toolsMode', 'shown']]);
const localStorage = {getItem: key => preferences.get(key), setItem: (key, value) => preferences.set(key, value)};
const idle = () => {};
const script = html.match(/<script id="session-pane-script">([\s\S]*?)<\/script>/)[1];
let historyResponse;
const cursors = [];
const requests = [], intervals = [];
const fetch = async url => {
  requests.push(url);
  const expected = `/api/sessions/tool-count-session/events/${tool_start.seq}`;
  if (url === expected) return {ok: true, json: async () => tool_start};
  if (url === `/api/sessions/tool-count-session/events/${tool_start.seq + 1}`) {
    return {ok: true, json: async () => ({args: {path: 'live.txt'}})};
  }
  const before = Number(new URL(url, location.origin).searchParams.get('before'));
  assert.ok(before > 0, `Unexpected request: ${url}`);
  cursors.push(before);
  return {ok: true, json: async () => historyResponse(before)};
};
new Function(
  'document', 'window', 'location', 'liveFeed', 'requestAnimationFrame', 'setTimeout', 'setInterval', 'fetch', 'localStorage', script,
)(document, window, location, liveFeed, idle, idle, callback => intervals.push(callback), fetch, localStorage);

function expectCount(expected) {
  assert.equal(count.hidden, expected === null);
  if (expected !== null) assert.equal(count.textContent, expected);
  assert.equal(log.children.at(-2), count);
  assert.equal(log.children.filter(el => el === count || el.id === 'tool-count').length, 1);
}
function expectPending(...ids) {
  assert.equal(log.children.at(-1), pending, 'pending calls remain after new log entries');
  assert.equal(pending.hidden, ids.length === 0);
  assert.deepEqual(pending.children.map(line => line.dataset.toolCallId), ids);
}
const changeMode = value => { mode.value = value; mode.listeners.change(); };
let seq = JSON.parse(get('initial-events').textContent).at(-1).seq;
const send = event => receive({seq: ++seq, ...event});

assert.equal(mode.value, 'shown');
assert.ok(log.classList.contains('show-technical'), 'the chat-head preference controls the inline log');
changeMode('count');
assert.equal(preferences.get('firestorm.toolsMode'), 'count');
const assistantLink = log.children.find(el => el.classList.contains('msg-assistant')).querySelector('.content').children[0];
assert.equal(assistantLink.href, 'https://firestorm.test/conversations/other');
assert.equal(assistantLink.target, undefined, 'internal links navigate in the same document');
assert.equal(assistantLink.listeners.click, undefined);
expectCount('2 tool calls'); // Replay counts both normal and compacted starts, but not the one before the reply.
expectPending('large');
const [fold, cancel] = pending.children[0].children;
assert.equal(fold.tagName, 'details');
assert.equal(fold.children[0].tagName, 'summary');
assert.match(fold.children[0].textContent, /^Waiting on bash/);
assert.equal(cancel.tagName, 'button');
assert.equal(cancel.textContent, 'Cancel');
assert.equal(requests.length, 0, 'arguments are not loaded until expansion');
fold.open = true;
await fold.listeners.toggle();
assert.deepEqual(JSON.parse(fold.children[1].textContent), tool_start.args);
for (const tick of intervals) tick();
assert.deepEqual(pending.children[0].children, [fold, cancel]);
assert.equal(fold.open, true);
send({type: 'tool_execution_start', toolName: 'read', toolCallId: 'live'});
expectCount('3 tool calls');
expectPending('large', 'live');
assert.deepEqual(pending.children[0].children, [fold, cancel]);
const liveFold = pending.children[1].children[0];
liveFold.open = true;
await liveFold.listeners.toggle();
assert.deepEqual(JSON.parse(liveFold.children[1].textContent), {path: 'live.txt'});
receive({seq, type: 'tool_execution_start', toolCallId: 'live'}); // Reconnect replay is deduplicated.
send({type: 'tool_execution_end', toolCallId: 'live'});
expectPending('large');
send({type: 'large_event', original_type: 'tool_execution_end', toolCallId: 'large', body_bytes: 70000, preview: 'output'});
expectPending();
send({type: 'message_end', message: {role: 'assistant', content: [{type: 'toolCall', name: 'read'}]}});
expectCount('3 tool calls'); // Neither tool ends nor tool-only assistant messages reset the count.
changeMode('shown');
assert.ok(log.classList.contains('show-technical'));
expectCount(null);
send({type: 'tool_execution_start', toolCallId: 'shown'});
send({type: 'tool_execution_update', toolCallId: 'shown'});
expectPending('shown');
changeMode('hidden');
assert.ok(!log.classList.contains('show-technical'));
expectCount(null);
assert.ok(pending.hidden);
changeMode('count');
expectCount('4 tool calls');
expectPending('shown');
send({type: 'tool_execution_end', toolCallId: 'shown'});
send({type: 'delivery', status: 'accepted'});
expectCount(null);
send({type: 'tool_execution_start', toolCallId: 'new-group'});
expectCount('1 tool call');
send({type: 'message_update', assistantMessageEvent: {type: 'text_delta', delta: 'Live reply'}});
assert.ok(count.previousElementSibling.classList.contains('msg-streaming'));
expectCount(null);
expectPending('new-group');
send({type: 'message_end', message: {role: 'assistant', content: 'Live reply'}});
expectCount(null);
expectPending('new-group');
send({type: 'agent_settled'});
expectPending();
changeMode('shown');
send({type: 'tool_execution_start', toolCallId: 'hidden-by-message'});
send({type: 'message_end', message: {role: 'user', content:
  '[storm](/jobs/other) [this console](https://firestorm.test/jobs/other) [docs](https://docs.example.com/) [example](http://example.com/)'
}});
const links = log.children.find(el => el.classList.contains('msg-user')).querySelector('.content').children;
assert.deepEqual(links.map(a => [a.href, a.target, a.rel]), [
  ['https://firestorm.test/jobs/other', undefined, undefined],
  ['https://firestorm.test/jobs/other', undefined, undefined],
  ['https://docs.example.com/', '_blank', 'noreferrer'],
  ['http://example.com/', '_blank', 'noreferrer'],
]);
assert.ok(links.every(link => link.listeners.click === undefined));
changeMode('count');
expectCount(null);

const earlier = get('load-earlier');
assert.equal(earlier.hidden, false);
Object.defineProperty(log, 'scrollHeight', {get: () => log.children.filter(node => !node.hidden).length * 20});
log.clientHeight = 80;
log.scrollTop = 50;
const anchor = earlier.nextElementSibling;
historyResponse = before => ({items: [], next_before: before, has_earlier: true});
await earlier.listeners.click();
assert.match(earlier.textContent, /history cursor did not advance/);
assert.equal(cursors.length, 1, 'a non-advancing cursor stops instead of looping');

const first = cursors[0];
const item = {type: 'delivery', status: 'older', seq: first - 3};
historyResponse = before => before === first
  ? {items: [], next_before: first - 2, has_earlier: true}
  : {items: [item], next_before: first - 4, has_earlier: true};
await earlier.listeners.click();
assert.deepEqual(cursors, [first, first, first - 2], 'a click crosses an empty window with the server cursor');
assert.equal(earlier.nextElementSibling.id, `event-${item.seq}`);
assert.equal(earlier.nextElementSibling.nextElementSibling, anchor);
assert.equal(log.scrollTop, 70, 'prepending preserves the visible scroll position');

historyResponse = () => ({items: [], next_before: null, has_earlier: false});
await earlier.listeners.click();
assert.equal(cursors.at(-1), first - 4, 'the next click uses next_before, not the first returned item');
assert.equal(earlier.hidden, true);

// A live consultation card uses the same sanitized Markdown path as chat.
const question = [
  '**Proceed** with `plan`?',
  '1. Review the [docs](https://example.org/).',
  '2. Confirm the result.',
  '```sh\nrun plan\n```',
  '<style>body { display: none }</style>',
  '<a href="javascript:void(0)" style="color: red" onclick="void(0)">unsafe</a>',
].join('\n\n');
const previousCalls = sanitizerCalls.length;
send({type: 'consultation', consultation_id: 'markdown-question', revision: 1, state: 'awaiting_owner', question});
const card = log.children.find(el => el.dataset.consultationId === 'markdown-question');
const quote = card.querySelector('.consultation-body');
assert.equal(quote.tagName, 'blockquote');
assert.ok(quote.classList.contains('markdown'));
assert.equal(sanitizerCalls.length, previousCalls + 1);
const {html: parsed, options} = sanitizerCalls.at(-1);
assert.match(parsed, /<strong>Proceed<\/strong> with <code>plan<\/code>/);
assert.match(parsed, /<ol>\s*<li>[\s\S]*<a href="https:\/\/example\.org\/">docs<\/a>[\s\S]*<\/ol>/);
assert.match(parsed, /<pre><code class="language-sh">run plan\n<\/code><\/pre>/);
assert.match(parsed, /<style>/);
assert.match(parsed, /href="javascript:void\(0\)"/);
assert.deepEqual(options, {
  USE_PROFILES: {html: true},
  ALLOW_DATA_ATTR: false,
  FORBID_TAGS: ['style', 'link'],
  FORBID_ATTR: ['id', 'name', 'target', 'style'],
});
assert.equal(quote.innerHTML, '<p>Sanitized output</p>');

// Model lookalike nodes already rendered in the transcript before the overview script runs.
// Give them inert values: this tests the binding boundary independently of the sanitizer.
const overview = get('overview');
const overviewControl = new Element();
overviewControl.dataset = {lifecycle: 'test-control', confirm: 'Confirm the overview control?'};
const transcriptControl = new Element();
transcriptControl.dataset.lifecycle = 'test-control';
const goal = new Element();
goal.textContent = '[Goal reference](/jobs/other)';
const transcriptMarkdown = new Element();
transcriptMarkdown.textContent = '[Transcript reference](/jobs/other)';
log.children.find(el => el.classList.contains('msg-assistant')).querySelector('.content')
  .append(transcriptControl, transcriptMarkdown);

overview.querySelector = selector => {
  switch (selector) {
    case ':scope > .flow-goal-section > [data-markdown]': return goal;
    case '#storm-status': return get('storm-status');
    default: assert.fail(`Unexpected overview selector: ${selector}`);
  }
};
overview.querySelectorAll = selector => {
  assert.equal(selector, ':scope > .storm-controls > button[data-lifecycle]');
  return [overviewControl];
};
document.querySelectorAll = selector => {
  if (selector.includes('[data-lifecycle]')) return [overviewControl, transcriptControl];
  if (selector.includes('[data-markdown]')) return [goal, transcriptMarkdown];
  assert.fail(`Unexpected document selector: ${selector}`);
};
const overviewScript = html.match(/<script id="storm-overview-script">([\s\S]*?)<\/script>/)[1];
const prompts = [];
const confirm = prompt => { prompts.push(prompt); return false; };
const lifecycleFetch = () => assert.fail('a declined confirmation must not make a lifecycle request');
new Function('document', 'window', 'confirm', 'fetch', overviewScript)(document, window, confirm, lifecycleFetch);
assert.equal(typeof overviewControl.listeners.click, 'function');
assert.equal(transcriptControl.listeners.click, undefined, 'transcript contents are never wired as lifecycle controls');
await overviewControl.listeners.click();
assert.deepEqual(prompts, [overviewControl.dataset.confirm]);
assert.equal(goal.children[0].href, 'https://firestorm.test/jobs/other');
assert.deepEqual(transcriptMarkdown.children, [], 'the overview Markdown pass leaves the transcript alone');

const png = new Blob(['fixture'], {type: 'image/png'});
png.name = 'example.png';
assert.ok(tray.hidden);
const drag = {dataTransfer: {types: ['Files'], files: [png]}, preventDefault() {}};
composer.listeners.dragover(drag);
assert.ok(composer.classList.contains('dragging'));
composer.listeners.drop(drag);
assert.ok(!composer.classList.contains('dragging'));
assert.ok(!tray.hidden);
const [chip] = tray.children;
assert.equal(chip.children[1].textContent, png.name);
assert.equal(chip.children[2].textContent, '×');
assert.equal(chip.children[2].attributes['aria-label'], `Remove ${png.name}`);
chip.children[2].onclick();
assert.equal(tray.children.length, 0);
assert.ok(tray.hidden);

// The shared picker, paste, and drop affordances also accept text without a browser MIME type.
const notes = {name: 'notes.md', size: 12, type: ''};
const input = get('attachment-files');
assert.match(html, /<input id="attachment-files"[^>]*accept="[^"]*\.md/);
let pickerOpened = false;
input.click = () => { pickerOpened = true; };
get('choose-files').listeners.click();
assert.ok(pickerOpened);
input.files = [notes];
input.listeners.change();
assert.ok(!tray.hidden);
const [textChip] = tray.children;
assert.ok(textChip.classList.contains('file-chip'));
assert.equal(textChip.children[0].textContent, notes.name);
textChip.children[1].onclick();
assert.ok(tray.hidden);

let pasteHandled = false;
composer.listeners.paste({clipboardData: {files: [notes]}, preventDefault() { pasteHandled = true; }});
assert.ok(pasteHandled);
composer.listeners.drop({dataTransfer: {files: [png]}, preventDefault() {}});
assert.deepEqual(tray.children.map(el => el.className), ['file-chip', 'selected-image']);
