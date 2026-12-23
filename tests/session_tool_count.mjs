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
  get firstElementChild() { return this.children[0]; }
  get previousElementSibling() {
    return this.parent.children[this.parent.children.indexOf(this) - 1];
  }
  get nextElementSibling() {
    return this.parent.children[this.parent.children.indexOf(this) + 1];
  }
  get parentNode() { return this.parent; }
  insertBefore(child, before) {
    // As in a browser, inserting a node already in the tree moves it (and a focused control in it loses focus).
    if (child.parent) { child.parent.children.splice(child.parent.children.indexOf(child), 1); child.moves = (child.moves ?? 0) + 1; }
    const index = before === null ? this.children.length : this.children.indexOf(before);
    assert.notEqual(index, -1, 'insertion anchor must be a child of the log');
    child.parent = this;
    this.children.splice(index, 0, child);
  }
  append(...children) { for (const child of children) this.insertBefore(child, null); }
  // As the DOM's: removing a node already out of the tree does nothing.
  remove() { if (!this.parent) return; this.parent.children.splice(this.parent.children.indexOf(this), 1); this.parent = undefined; }
  replaceChildren() { for (const child of this.children) child.parent = undefined; this.children = []; }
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
const mode = get('tools-mode');
get('session-pane').querySelector = selector => get(selector.slice(1));
assert.match(
  html,
  /<div id="events"[^>]*>(?:(?!<\/div>).)*<details id="tool-count"[^>]*><\/details>\s*<div id="live-calls"[^>]*><\/div>\s*<div id="pending-sends"[^>]*><\/div>\s*<p id="composer-status"[^>]*><\/p>\s*<\/div>/s,
  'the run going on and its running calls, ghosted sends and notices belong at the end of the chat log',
);
assert.doesNotMatch(html, /id="pending-tools"/, 'running calls are rows of the run going on, not a list of their own');
const live = get('live-calls');
log.append(get('load-earlier'), count, live, get('pending-sends'), get('composer-status'));
assert.match(html, /<form id="composer" class="chat-input composer-box drop-zone">\s*<div id="attachment-tray"[^>]* hidden><\/div>\s*<div class="slash-composer">\s*<textarea id="reply"/);
assert.doesNotMatch(html, /id="drop-zone"/);
const composer = get('composer');
const tray = get('attachment-tray');
composer.append(tray, get('reply'));
mode.value = html.match(/data-mode="([^"]+)" aria-pressed="true"/)[1];
let receive, feedPath;
const liveFeed = (url, callbacks) => { if (typeof url === 'function') { feedPath = url; receive = callbacks.message; } };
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
const posted = [];
let nextSendStatus = 'accepted', failingSends = 0;
const fetch = async (url, options = {}) => {
  if (url === '/api/sessions/tool-count-session/messages') {
    posted.push(JSON.parse(options.body));
    if (failingSends > 0) { failingSends--; return {ok: false, status: 503, text: async () => JSON.stringify({error: 'busy'})}; }
    return {ok: true, text: async () => JSON.stringify({status: nextSendStatus})};
  }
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
// The composer's files are the shared composer_files.js, run for real on the pane's parts; its model
// chip (chat_settings.js) needs sheets.js and the model catalog, so it is not under test here.
const input = get('attachment-files');
input.accept = html.match(/<input id="attachment-files"[^>]*accept="([^"]*)"/)[1];
const composerParts = {'.attachment-tray': tray, 'input[type=file]': input, textarea: get('reply'), '.composer-attach': get('choose-files')};
composer.querySelector = selector => composerParts[selector];
const staticDir = new URL('../', `file://${process.argv[2]}`);
// Node has no FileReader; this one reads what a Blob holds, and nothing for a bare file record.
class FileReader {
  readAsDataURL(file) {
    Promise.resolve(file.arrayBuffer ? file.arrayBuffer() : new ArrayBuffer(0)).then(bytes => {
      this.result = `data:${file.type};base64,${Buffer.from(bytes).toString('base64')}`;
      this.onload();
    });
  }
}
new Function('window', 'document', 'FileReader', readFileSync(new URL('composer_files.js', staticDir), 'utf8'))(
  window, document, FileReader);
const {FirestormFiles} = window;
const FirestormChatSettings = {attach: () => ({show() {}, choice: () => ({}), close() {}})};
// The pane sends through slash_complete.js's sendSessionMessage, which it imports by URL. Hand it the
// real module's helper, bound to this harness's fetch.
const slashComplete = await import(new URL('slash_complete.js', staticDir));
// Its backoff waits run whatever the test hands betweenSends (the director's typing while a send retries).
let betweenSends = null;
const sendThroughHost = {
  sendSessionMessage: (id, message, attachments, key, _request, options) =>
    slashComplete.sendSessionMessage(id, message, attachments, key, fetch, {
      ...options, sleep: async () => { const edit = betweenSends; betweenSends = null; edit?.(); },
    }),
};
new Function('window', readFileSync(new URL('tool_view.js', staticDir), 'utf8'))(window);
// Where the transcript ended as the page read Pi's queue: the harness moves it, as a page opened at an earlier entry
// would have it, to replay messages logged before it.
window.heldAfterForTest = {};
const paneScript = script.replace(/await import\('\/app\/slash_complete\.js\?v=[^']*'\)/, 'sendThroughHost')
  .replace(/const heldAfter=(\{[^;]*\});/, 'const heldAfter=Object.assign(window.heldAfterForTest,$1);');
assert.notEqual(paneScript, script, 'the pane sends through slash_complete.js');
new Function(
  'document', 'window', 'location', 'liveFeed', 'requestAnimationFrame', 'setTimeout', 'setInterval', 'fetch', 'localStorage',
  'FirestormFiles', 'FirestormChatSettings', 'sendThroughHost', paneScript,
)(document, window, location, liveFeed, idle, idle, callback => intervals.push(callback), fetch, localStorage,
  FirestormFiles, FirestormChatSettings, sendThroughHost);

function expectCount(expected) {
  assert.equal(count.hidden, expected === null);
  if (expected instanceof RegExp) assert.match(count.children[0].textContent, expected);
  else if (expected !== null) assert.equal(count.children[0].textContent, expected);
  assert.equal(log.children.at(-4), count, 'the run going on stays after new log entries');
  assert.equal(log.children.at(-3), live, 'its running calls right under it');
  assert.equal(log.children.filter(el => el === count || el.id === 'tool-count').length, 1);
}
// The open line's list: the run's finished calls. Under the line, open or closed, its running ones, oldest first.
const countList = () => count.children[1]?.children ?? [];
// A command's row: what it ran, formatted, and what came back, in its box.
// The text a node shows: the fake DOM keeps a text node's text, so a built node's is its children's.
const shownText = node => node.children.length ? node.children.map(shownText).join('') : node.textContent ?? '';
const commandOf = row => shownText(row.querySelector('.call-command'));
const outputOf = row => row.querySelector('.call-output').textContent;
// How it came out, beside its name: a tick or a cross, not words.
const statusOf = row => row.children[0].querySelector('.call-status')?.dataset.status;
const liveRows = () => live.children;
function expectPending(...ids) {
  assert.deepEqual(liveRows().map(row => row.dataset.toolCallId), ids);
  assert.ok(liveRows().every(row => row.classList.contains('live-call')));
  assert.equal(live.hidden, ids.length === 0, 'the running calls show while any runs, whether the line is open or not');
  assert.equal(count.classList.contains('live'), ids.length > 0, 'the line flashes while a call runs');
  assert.ok(countList().every(row => !row.classList.contains('live-call')), 'the line\'s own list is the finished calls');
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
// Replay counts both normal and compacted starts, but not the one before the reply; the one still running is named.
expectCount(/^Ran 1 command · running bash \d+s$/);
// That one keeps its own count where it ran, between its call and the reply that ended the run.
const runs = () => log.children.filter(el => el.classList.contains('tool-run'));
// A run's line stands at the start of its run; the entry that ended the run follows the run's calls.
const afterRun = marker => { let node = marker.nextElementSibling; while (node?.classList.contains('event-status')) node = node.nextElementSibling; return node; };
const runLabels = () => runs().map(el => el.children[0].textContent);
// Messages Pi held when the page opened (sent before it, for the agent's next turn) are drawn as sent: a long paste as
// its start and an ellipsis.
const pendingSends = get('pending-sends');
const [paste, held] = pendingSends.children;
assert.equal(pendingSends.children.length, 2);
assert.equal(held.querySelector('.pending-label').textContent, 'Sent');
assert.equal(held.children[1].textContent, 'Held from before the reload.');
assert.equal(paste.children[1].textContent, 'E   assert response.status == 200…');
assert.deepEqual(runLabels(), ['Ran 1 command']);
assert.ok(afterRun(runs()[0]).classList.contains('msg-assistant'));
assert.ok(log.classList.contains('count-tools'), 'only Count mode shows the runs');
// The line closed, its running call shows under it all the same, unfurled, flashing its status dot.
assert.ok(!count.open, "the line starts closed");
expectPending('large');
assert.equal(countList().length, 0, 'closed, the line lists none of its finished calls');
count.open = true;
count.listeners.toggle();
expectPending('large');
assert.equal(countList().length, 1, 'opened, it lists the finished call; the running one stays under it');
assert.equal(countList()[0].children[0].textContent, 'tool');
const [fold, cancel] = liveRows()[0].children;
assert.equal(fold.tagName, 'details');
assert.equal(fold.children[0].tagName, 'summary');
assert.match(fold.children[0].textContent, /^bash · running /);
assert.equal(cancel.tagName, 'button');
assert.equal(cancel.textContent, '×', 'each running row has its stop button, an × on its right');
assert.equal(cancel.getAttribute('aria-label'), 'Stop bash');
assert.equal(requests.length, 0, 'arguments are not loaded until expansion');
fold.open = true;
await fold.listeners.toggle();
assert.equal(commandOf(fold), tool_start.args.command, 'a command too long for a line is a script, not its JSON');
assert.ok(fold.querySelector('.cmd-prompt'), 'after its prompt');
for (const tick of intervals) tick();
assert.deepEqual(liveRows()[0].children, [fold, cancel]);
assert.equal(fold.open, true);
const largeRow = liveRows()[0], largeMoves = largeRow.moves ?? 0;
send({type: 'tool_execution_start', toolName: 'read', toolCallId: 'live'});
assert.equal(largeRow.moves ?? 0, largeMoves, 'a call that starts joins below without moving the others');
expectCount(/^Ran 1 command · running bash \+1 \d+s$/);
expectPending('large', 'live');
assert.deepEqual(liveRows()[0].children, [fold, cancel]);
const liveFold = liveRows()[1].children[0];
liveFold.open = true;
await liveFold.listeners.toggle();
assert.equal(commandOf(liveFold), 'live.txt', 'a read is its path');
// Progress on a running call moves no row: a Cancel button focused in it keeps its focus.
send({type: 'tool_execution_update', toolCallId: 'large'});
assert.equal(largeRow.moves ?? 0, largeMoves, 'a progress event leaves the running rows where they are');
receive({seq, type: 'tool_execution_start', toolCallId: 'live'}); // Reconnect replay is deduplicated.
send({type: 'tool_execution_end', toolCallId: 'live'});
expectPending('large');
// The call that ended joins the finished rows, above the one still running; the open running row stays open.
assert.equal(countList().length, 2);
assert.equal(countList()[1].children[0].textContent, 'read');
assert.equal(liveRows()[0].children[0], fold);
assert.equal(fold.open, true);
assert.equal(largeRow.moves ?? 0, largeMoves, 'the finished row goes in above the running one, which stays put');
send({type: 'large_event', original_type: 'tool_execution_end', toolCallId: 'large', body_bytes: 70000, preview: 'output'});
expectPending();
expectCount('Ran 3 commands');
assert.deepEqual(countList().map(row => row.children[0].textContent), ['tool', 'read', 'bash']);
send({type: 'message_end', message: {role: 'assistant', content: [{type: 'toolCall', name: 'read'}]}});
expectCount('Ran 3 commands'); // Neither tool ends nor tool-only assistant messages reset the count.
changeMode('shown');
assert.ok(log.classList.contains('show-technical'));
expectCount(null);
send({type: 'tool_execution_start', toolCallId: 'shown'});
send({type: 'tool_execution_update', toolCallId: 'shown'});
// Shown has the calls inline: its line is only the running ones, for their time and Cancel.
expectCount(/^Running Tool · \d+s$/);
expectPending('shown');
assert.equal(countList().length, 0, 'Shown has the finished calls inline; its line lists none');
changeMode('hidden');
assert.ok(!log.classList.contains('show-technical'));
expectCount(null);
expectPending();
changeMode('count');
expectCount(/^Ran 3 commands · running Tool \d+s$/);
expectPending('shown');
send({type: 'tool_execution_end', toolCallId: 'shown'});
send({type: 'delivery', status: 'accepted'}); // Delivery progress draws nothing, so it ends no run.
expectCount('Ran 4 commands');
send({type: 'delivery', status: 'rejected', detail: 'runner refused'});
expectCount(null);
assert.deepEqual(runLabels(), ['Ran 1 command', 'Ran 4 commands']);
assert.equal(afterRun(runs()[1]).textContent, 'Reply rejected: runner refused');
send({type: 'tool_execution_start', toolCallId: 'new-group'});
expectCount(/^Running Tool · \d+s$/);
assert.equal(count.open, false, 'a new run starts closed');
count.open = true;
count.listeners.toggle();
expectPending('new-group');
send({type: 'message_update', assistantMessageEvent: {type: 'text_delta', delta: 'Live reply'}});
assert.ok(count.previousElementSibling.classList.contains('msg-streaming'));
// The reply ends the run, but the call still running stays on the line at the foot.
expectCount(/^Running Tool · \d+s$/);
assert.equal(runs().at(-1).children[0].textContent, 'Ran 1 command');
assert.ok(afterRun(runs().at(-1)).classList.contains('msg-streaming'));
expectPending('new-group');
const boundFold = liveRows()[0].children[0];
boundFold.open = true;
send({type: 'message_end', message: {role: 'assistant', content: 'Live reply'}});
expectCount(/^Running Tool · \d+s$/);
assert.ok(afterRun(runs().at(-1)).classList.contains('msg-assistant'), 'the reply takes the stream\'s place');
expectPending('new-group');
assert.equal(liveRows()[0].children[0], boundFold, 'the reply leaves the open running row where it is');
// It ends after the reply closed the run it started in: the open row takes its result here, and the line stays,
// until the director closes it.
send({type: 'tool_execution_end', toolCallId: 'new-group', toolName: 'bash',
  result: {content: [{type: 'text', text: 'built after the reply'}]}});
expectPending();
expectCount('Ran 1 command');
assert.deepEqual(countList(), [boundFold], 'the same row, now finished');
assert.equal(boundFold.open, true);
assert.equal(outputOf(boundFold), 'built after the reply');
send({type: 'agent_settled'});
expectCount('Ran 1 command');
count.open = false;
count.listeners.toggle();
expectCount(null);
// Two calls run across a reply and one ends: its row is held. Closing the line lets that row go, so the call still
// running is all the line counts, and reopening it lists only that one.
send({type: 'tool_execution_start', toolCallId: 'held-a'});
send({type: 'tool_execution_start', toolCallId: 'held-b'});
count.open = true;
count.listeners.toggle();
expectPending('held-a', 'held-b');
send({type: 'message_end', message: {role: 'assistant', content: 'Another reply'}});
assert.equal(runLabels().at(-1), 'Ran 2 commands', 'both calls started in the run the reply ended');
send({type: 'tool_execution_end', toolCallId: 'held-a', toolName: 'bash'});
expectPending('held-b');
expectCount(/^Ran 1 command · running Tool \d+s$/);
count.open = false;
count.listeners.toggle();
expectCount(/^Running Tool · \d+s$/);
count.open = true;
count.listeners.toggle();
assert.deepEqual(countList(), [], 'the held row went when the line closed');
expectPending('held-b');
send({type: 'tool_execution_end', toolCallId: 'held-b'});
count.open = false;
count.listeners.toggle();
expectCount(null);
changeMode('shown');
send({type: 'tool_execution_start', toolCallId: 'hidden-by-message'});
// A send from another tab, prompted now, and a user message that is not the held message's echo: the held ghost stays,
// and that message settles the other tab's prompt, not the held message's.
send({type: 'owner_message', command_id: 'other-tab', role: 'user', message: 'From another tab.'});
send({type: 'message_end', message: {role: 'user', content:
  '[storm](/jobs/other) [this console](https://firestorm.test/jobs/other) [docs](https://docs.example.com/) [example](http://example.com/)'
}});
assert.equal(pendingSends.children.length, 2, 'a message that is not their echo leaves the held ghosts');
const links = log.children.find(el => el.classList.contains('msg-user')).querySelector('.content').children;
assert.deepEqual(links.map(a => [a.href, a.target, a.rel]), [
  ['https://firestorm.test/jobs/other', undefined, undefined],
  ['https://firestorm.test/jobs/other', undefined, undefined],
  ['https://docs.example.com/', '_blank', 'noreferrer'],
  ['http://example.com/', '_blank', 'noreferrer'],
]);
assert.ok(links.every(link => link.listeners.click === undefined));
changeMode('count');
expectCount(/^Running Tool · \d+s$/); // Its run ended at the message; the call still runs.
assert.deepEqual(runLabels(), ['Ran 1 command', 'Ran 4 commands', 'Ran 1 command', 'Ran 2 commands', 'Ran 1 command'], 'every mode counts runs');
// The paste, held with its send's key, follows Pi's queue alone. An echo that merely starts like it is not its receipt;
// a queue change older than the snapshot (a page opened at an earlier entry replays it) does not touch it; while a newer
// one still lists its key it stays, and when one does not, it is taken up, whatever its own echo looks like.
send({type: 'message_end', message: {role: 'user', content: 'E   assert response.status == 200 was the only failure'}});
assert.ok(pendingSends.children.includes(paste), 'an echo that only starts like it leaves it');
send({type: 'pi_queue', command_ids: [], runner_sequence: 99});
assert.ok(pendingSends.children.includes(paste), 'an older queue change leaves it');
send({type: 'pi_queue', command_ids: ['held-paste'], runner_sequence: 101});
assert.ok(pendingSends.children.includes(paste), 'still held');
send({type: 'pi_queue', command_ids: [], runner_sequence: 102});
assert.deepEqual(pendingSends.children, [held], 'taken up: its key left the queue');
// A page opened at an earlier entry catches up through messages logged before it read Pi's queue: one with the held
// message's text is an older send, not its echo, and leaves the ghost. Its own echo, logged after, settles it.
window.heldAfterForTest.seq = seq + 1;
send({type: 'message_end', message: {role: 'user', content: 'Held from before the reload.'}});
assert.equal(pendingSends.children.length, 1, 'catching up from before the queue was read leaves the held ghost');
send({type: 'message_end', message: {role: 'user', content: 'Held from before the reload.'}});
assert.equal(pendingSends.children.length, 0, 'its own echo, logged after, settles it');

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
assert.deepEqual(runLabels(), ['Ran 1 command', 'Ran 4 commands', 'Ran 1 command', 'Ran 2 commands', 'Ran 1 command'], 'a history page redraws the same runs');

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

// What the director typed is shown as typed: a raw tag in it is escaped, not parsed and dropped.
send({type: 'message_end', message: {role: 'user', content: 'set the <proxy> header'}});
assert.match(sanitizerCalls.at(-1).html, /set the &lt;proxy&gt; header/);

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

// A message's files together come to at most 16 MiB, as the server takes them (attachments.py MAX_BATCH_BYTES):
// base64 in one request, they fit its size cap and the ingress's.
const MiB = 1024 * 1024;
input.files = [{name: 'a.log', size: 8 * MiB, type: ''}, {name: 'b.log', size: 8 * MiB, type: ''}, {name: 'c.log', size: 1, type: ''}];
input.listeners.change();
assert.deepEqual(tray.children.map(chip => chip.children[0].textContent), ['a.log', 'b.log'], '16 MiB, not a byte more');
tray.children[1].children[1].onclick();
tray.children[0].children[1].onclick();
assert.ok(tray.hidden);

let pasteHandled = false;
composer.listeners.paste({clipboardData: {files: [notes]}, preventDefault() { pasteHandled = true; }});
assert.ok(pasteHandled);
composer.listeners.drop({dataTransfer: {files: [png]}, preventDefault() {}});
assert.deepEqual(tray.children.map(el => el.className), ['file-chip', 'selected-image']);

// An attachment-only send: its ghost is keyed by the send's idempotency key, and Pi's copy of that
// prompt settles it though it has no text to match. A prompt Pi refused holds no message's place.
get('reply').value = '';
await composer.listeners.submit({preventDefault() {}});
assert.equal(posted.length, 1);
const {idempotency_key: sendKey, message: sentText, attachments: sentFiles} = posted[0];
assert.equal(sentText, '');
assert.deepEqual(sentFiles.map(file => file.name), ['notes.md', 'example.png']);
const [ghost] = pendingSends.children;
assert.ok(ghost.classList.contains('msg-pending'));
assert.equal(ghost.dataset.key, sendKey);
send({type: 'owner_message', command_id: 'refused', role: 'user', message: 'never logged'});
send({type: 'command_result', command_id: 'refused', status: 'rejected'});
send({type: 'owner_message', command_id: sendKey, role: 'user', message: '', attachments: []});
assert.equal(pendingSends.children.length, 1, 'a ghost waits for Pi to log its message');
send({type: 'message_end', message: {role: 'user', content: []}});
assert.equal(pendingSends.children.length, 0, 'Pi\'s copy of the prompt replaces its ghost');

// A slash command Pi handles itself logs no user message: its result retires it, ghost and place, so
// the next message's copy settles that message's own ghost.
get('reply').value = '/compact';
await composer.listeners.submit({preventDefault() {}});
const commandKey = posted.at(-1).idempotency_key;
assert.equal(posted.at(-1).message, '/compact');
send({type: 'owner_message', command_id: commandKey, role: 'user', message: '/compact'});
send({type: 'command_result', command_id: commandKey, status: 'accepted', result: {disposition: 'handled'}});
assert.equal(pendingSends.children.length, 0, 'a handled command leaves no ghost');
get('reply').value = 'carry on';
await composer.listeners.submit({preventDefault() {}});
const nextKey = posted.at(-1).idempotency_key;
send({type: 'owner_message', command_id: nextKey, role: 'user', message: 'carry on'});
send({type: 'message_end', message: {role: 'user', content: 'carry on'}});
assert.equal(pendingSends.children.length, 0, 'the next message settles its own ghost, not a duplicate');

// A send that retries owns what it took, not the box: a draft edited and a file attached while it waited survive.
get('reply').value = 'first draft';
failingSends = 1;
betweenSends = () => {
  get('reply').value = 'second draft';
  composer.listeners.drop({dataTransfer: {files: [notes]}, preventDefault() {}});
};
await composer.listeners.submit({preventDefault() {}});
assert.deepEqual(posted.slice(-2).map(send => [send.message, send.idempotency_key === posted.at(-1).idempotency_key]),
  [['first draft', true], ['first draft', true]], 'the retry resends the first draft with its own key');
assert.equal(get('reply').value, 'second draft', 'the draft written meanwhile stays');
assert.deepEqual(tray.children.map(el => el.children.at(-2)?.textContent ?? el.children[0].textContent), [notes.name], 'so does the file attached meanwhile');
send({type: 'message_end', message: {role: 'user', content: 'first draft'}});
assert.equal(pendingSends.children.length, 0, 'Pi\'s copy settles the retried send\'s ghost');
tray.children[0].children.at(-1).onclick();
get('reply').value = '';

// A send queued while the storm is paused, then refused when it is delivered: the delivery update
// names the send, and its ghost says it was not sent instead of waiting on as queued.
nextSendStatus = 'queued';
get('reply').value = 'when you resume';
await composer.listeners.submit({preventDefault() {}});
const queuedKey = posted.at(-1).idempotency_key;
const [queuedGhost] = pendingSends.children;
assert.equal(queuedGhost.querySelector('.pending-label').textContent, 'Queued until the storm resumes');
send({type: 'delivery', status: 'rejected', detail: 'Pi RPC command result recorded by the activation runner', command_id: queuedKey});
assert.equal(queuedGhost.querySelector('.pending-label').textContent, 'Not sent · refused at delivery');
assert.ok(queuedGhost.classList.contains('msg-error'));

// A live run opened before its command finishes: the command's row, opened while it runs, becomes its finished row
// in place when it ends, still open, and takes the output without being redrawn (and closed) or a close and reopen.
send({type: 'tool_execution_end', toolCallId: 'hidden-by-message'});
send({type: 'message_end', message: {role: 'assistant', content: 'Next.'}});
changeMode('count');
send({type: 'tool_execution_start', toolCallId: 'live-output', toolName: 'bash', args: {command: 'ls'}});
count.open = true;
count.listeners.toggle();
expectPending('live-output');
const liveRow = liveRows()[0].children[0];
assert.match(liveRow.children[0].textContent, /^bash · running /);
liveRow.open = true;
send({type: 'tool_execution_end', toolCallId: 'live-output', toolName: 'bash', isError: true,
  result: {content: [{type: 'text', text: 'ls: cannot open directory'}]}});
expectPending();
assert.deepEqual(countList(), [liveRow], 'the same row stays, now among the finished');
assert.equal(liveRow.open, true);
assert.equal(liveRow.children[0].textContent, 'bash', 'its name, not "· failed"');
assert.equal(statusOf(liveRow), 'failed', 'a red cross beside it');
assert.equal(liveRow.children[0].querySelector('.call-status').textContent, '✗');
assert.equal(commandOf(liveRow), '$ ls', 'what it ran, formatted');
assert.equal(outputOf(liveRow), 'ls: cannot open directory', 'then what came back, in its box');
assert.ok(liveRow.children.indexOf(liveRow.querySelector('.call-command')) < liveRow.children.indexOf(liveRow.querySelector('.call-output')));

// Closing and reopening the live run's line keeps its list (no second set of rows); when the run ends, its rows are
// let go, so a late result for one of its calls no longer reaches a row nobody can see.
const lineList = () => count.children.find(el => el.className === 'log-summary-list');
count.open = false;
count.listeners.toggle();
count.open = true;
count.listeners.toggle();
assert.deepEqual(lineList().children, [liveRow], 'reopening shows the same rows, not a second set');
send({type: 'message_end', message: {role: 'assistant', content: 'Done looking.'}});
assert.equal(count.open, false, 'the foot\'s line closes when its run ends');
assert.equal(lineList(), undefined, 'and lets its rows go');
send({type: 'tool_execution_end', toolCallId: 'live-output', toolName: 'bash', isError: false,
  result: {content: [{type: 'text', text: 'late'}]}});
assert.equal(outputOf(liveRow), 'ls: cannot open directory', 'a let-go row is no longer registered');

// A call ends while the line is closed. One the director had unfurled under it: the line opens, so the row finishes
// where they were reading it, still open, with its output. One they had not: its row leaves the running calls, the
// closed line counts it, and opening the line lists it among the finished.
send({type: 'tool_execution_start', toolCallId: 'read-me', toolName: 'bash', args: {command: 'make'}});
assert.ok(!count.open);
expectPending('read-me');
const reading = liveRows()[0].children[0];
reading.open = true;
send({type: 'tool_execution_end', toolCallId: 'read-me', toolName: 'bash',
  result: {content: [{type: 'text', text: 'built'}]}});
expectPending();
assert.equal(count.open, true, 'the line opened for the row being read');
assert.deepEqual(countList(), [reading], 'the same row, finished in place');
assert.equal(reading.open, true);
assert.match(outputOf(reading), /built/);
count.open = false;
count.listeners.toggle();
send({type: 'tool_execution_start', toolCallId: 'quiet', toolName: 'read', args: {path: 'notes.md'}});
expectPending('quiet');
send({type: 'tool_execution_end', toolCallId: 'quiet', toolName: 'read', result: {content: [{type: 'text', text: 'notes'}]}});
expectPending();
assert.ok(!count.open, 'a row nobody had unfurled leaves without opening the line');
expectCount('Ran 2 commands');
count.open = true;
count.listeners.toggle();
assert.deepEqual(countList().map(row => row.children[0].textContent), ['bash', 'read']);

// A run with one command finished and one running; the line opened once and closed again. The director unfurls the
// running one, and an entry (a reply, a settings notice) ends the run before the command does. When it ends, the line
// opens and the same row stays, finished, open, with its output: the new run's list takes it, held there.
send({type: 'message_end', message: {role: 'assistant', content: 'Next run.'}});
send({type: 'tool_execution_start', toolCallId: 'first', toolName: 'read', args: {path: 'a.md'}});
send({type: 'tool_execution_end', toolCallId: 'first', toolName: 'read', result: {content: [{type: 'text', text: 'a'}]}});
send({type: 'tool_execution_start', toolCallId: 'long', toolName: 'bash', args: {command: 'make check'}});
count.open = true;
count.listeners.toggle();
assert.equal(countList().length, 1, 'the finished one is listed');
count.open = false;
count.listeners.toggle();
expectPending('long');
const unfurled = liveRows()[0].children[0];
unfurled.open = true;
send({type: 'message_end', message: {role: 'assistant', content: 'A reply while it runs.'}});
expectPending('long');
send({type: 'tool_execution_end', toolCallId: 'long', toolName: 'bash',
  result: {content: [{type: 'text', text: 'checked at last'}]}});
expectPending();
assert.equal(count.open, true, 'the line opened for the row being read');
assert.equal(count.hidden, false, 'and shows, holding it');
assert.deepEqual(countList(), [unfurled], 'the same row, finished in place; the old run\'s row is gone');
assert.equal(unfurled.open, true);
assert.equal(outputOf(unfurled), 'checked at last');

// The agent's narration shows ahead of what it led to, and like any entry it ends the run before it. A short thought
// shows whole; a long one is its first paragraph, opening to the rest; a block with no narration leaves nothing.
count.open = false;
count.listeners.toggle();
// A thought is a message of the agent's, ghosted; its bubble is a fold when it is long.
const thoughts = () => log.children.filter(el => el.className === 'msg msg-thought');
const bubbleOf = thought => thought.children[0];
send({type: 'tool_execution_start', toolCallId: 'before-thought', toolName: 'read'});
send({type: 'tool_execution_end', toolCallId: 'before-thought', toolName: 'read'});
const runsBefore = runLabels().length;
send({type: 'message_end', message: {role: 'assistant', content: [
  {type: 'thinking', thinking: '**Checking the fixtures**'},
  {type: 'thinking', thinking: '  '},
  {type: 'thinking', thinking: '[Reasoning redacted]', redacted: true},
  {type: 'toolCall', id: 'after-thought', name: 'bash'},
]}});
assert.equal(thoughts().length, 1, 'one thought; the blank and the redacted ones leave no entry');
assert.equal(thoughts()[0].tagName, 'article');
assert.equal(bubbleOf(thoughts()[0]).className, 'content', 'in a message\'s bubble');
assert.equal(bubbleOf(thoughts()[0]).tagName, 'div', 'a short thought shows whole');
assert.equal(bubbleOf(thoughts()[0]).children[0].textContent, '**Checking the fixtures**');
assert.equal(runLabels().length, runsBefore + 1, 'the thought ends the run before it');
assert.equal(afterRun(runs().at(-1)), thoughts()[0]);
send({type: 'message_end', message: {role: 'assistant', content: [
  {type: 'thinking', thinking: `**Weighing the retry**\n\n${'The flake recurs on the second shard. '.repeat(12)}`},
  {type: 'text', text: 'Retrying the shard.'},
]}});
const longThought = thoughts().at(-1), long = bubbleOf(longThought);
assert.equal(long.tagName, 'details', 'a long thought folds');
assert.equal(long.children[0].textContent, 'Weighing the retry', 'its first paragraph is the line, unbolded');
assert.match(long.children[1].textContent, /^The flake recurs/);
assert.ok(longThought.nextElementSibling.classList.contains('msg-assistant'), 'the reply follows the thought that led to it');
// A long thought in one paragraph: the line is its opening words, cut at a word; open, the whole thought is below.
const ramble = 'The second shard runs the watch service tests, which spin up a sweep loop per case and wait on its timer, so a slow runner stretches every one of them at once, and the file as a whole crosses its budget. Nothing in the logs points at one case: each run times out somewhere else, and the slowest single test takes forty seconds, well inside its own limit, so the budget is spent by the file and not by any test in it.';
send({type: 'message_end', message: {role: 'assistant', content: [{type: 'thinking', thinking: ramble}]}});
const single = bubbleOf(thoughts().at(-1));
assert.equal(single.tagName, 'details');
assert.match(single.children[0].textContent, /^The second shard .*\S…$/);
assert.ok(single.children[0].textContent.length <= 101, 'one line, not the whole paragraph');
assert.equal(single.children[1].textContent, ramble, 'the whole thought is kept for when it opens');
single.open = true;
single.listeners.toggle();
assert.equal(single.children[0].textContent, 'Thought', 'open, the line no longer repeats the opening words');
single.open = false;
single.listeners.toggle();
assert.match(single.children[0].textContent, /…$/);

// An agent's reply has a copy button that puts the reply on the clipboard as the agent wrote it, Markdown and all,
// not as the page renders it. A failed turn and your own messages have none.
const clipboard = [];
Object.defineProperty(globalThis.navigator, 'clipboard', {
  configurable: true, value: {writeText: async text => { clipboard.push(text); }},
});
const copyOf = node => node.children.find(el => el.className === 'msg-foot')?.children.find(el => el.className === 'msg-copy');
const written = 'Split **shard 3** across two shards:\n\n- `test_watch_service` runs near 300s\n- [run 67581](https://ci.example/67581)';
send({type: 'message_end', message: {role: 'assistant', content: [{type: 'text', text: written}]}});
const copying = log.children.filter(el => el.classList.contains('msg-assistant')).at(-1);
const copy = copyOf(copying);
assert.ok(copy, 'a reply has a copy button');
assert.equal(copying.children.at(-1).className, 'msg-foot', 'under the reply, not in its header');
assert.ok(!copying.children[0].children.some(el => el.className === 'msg-copy'));
assert.equal(copy.title, 'Copy as Markdown');
await copy.listeners.click();
assert.deepEqual(clipboard, [written], 'the Markdown as written, not the rendered text');
assert.equal(copy.title, 'Copied');
assert.ok('copied' in copy.dataset, 'the icon turns to a tick');
send({type: 'message_end', message: {role: 'assistant', stopReason: 'error', errorMessage: 'model overloaded', content: []}});
assert.equal(copyOf(log.children.filter(el => el.classList.contains('msg-error')).at(-1)), undefined, 'a failed turn has none');
send({type: 'message_end', message: {role: 'user', content: 'thanks'}});
assert.equal(copyOf(log.children.filter(el => el.classList.contains('msg-user')).at(-1)), undefined, 'your own message has none');
// Where the clipboard API refuses (an embedded view, a browser policy), the copy command still copies it, from a
// hidden field that is gone afterwards.
Object.defineProperty(globalThis.navigator, 'clipboard', {
  configurable: true, value: {writeText: async () => { throw new Error('denied'); }},
});
let selected = null;
Element.prototype.select = function () { selected = this; };
document.body = new Element('body');
document.execCommand = command => { if (command !== 'copy' || !selected) return false; clipboard.push(selected.value); return true; };
const viaCommand = 'Fallback: **still Markdown**.';
send({type: 'message_end', message: {role: 'assistant', content: viaCommand}});
const fallback = copyOf(log.children.filter(el => el.classList.contains('msg-assistant')).at(-1));
await fallback.listeners.click();
assert.equal(clipboard.at(-1), viaCommand);
assert.equal(fallback.title, 'Copied');
assert.equal(document.body.children.length, 0, 'the hidden field is removed');
// Where both refuse, the button says so rather than claiming the copy.
document.execCommand = () => false;
send({type: 'message_end', message: {role: 'assistant', content: 'Another reply.'}});
const refused = copyOf(log.children.filter(el => el.classList.contains('msg-assistant')).at(-1));
await refused.listeners.click();
assert.equal(refused.title, 'Copy failed');
assert.ok(!('copied' in refused.dataset));
assert.ok('failed' in refused.dataset, 'a red cross shows it failed, without a tooltip to read');
// A failed copy right after one that worked: the tick goes and the cross shows.
await fallback.listeners.click();
assert.deepEqual(['copied' in fallback.dataset, 'failed' in fallback.dataset], [false, true]);
// A command's row shows what was run and what came back, both, once both are known. A start can carry no arguments
// (a native session's start is a summary, a large one a placeholder): the row takes them from the agent's message
// that made the call, whether that came before the start or after the row was drawn.
const rowOf = name => countList().filter(row => row.children[0].textContent === name).at(-1);
send({type: 'message_end', message: {role: 'assistant', content: [
  {type: 'toolCall', id: 'summarised', name: 'bash', arguments: {command: 'make check'}},
]}});
send({type: 'tool_execution_start', toolCallId: 'summarised', toolName: 'bash'});
send({type: 'tool_execution_end', toolCallId: 'summarised', toolName: 'bash', result: {content: [{type: 'text', text: 'all green'}]}});
count.open = true;
count.listeners.toggle();
assert.deepEqual([commandOf(rowOf('bash')), outputOf(rowOf('bash'))], ['$ make check', 'all green'], 'what was run, then what came back');
send({type: 'tool_execution_start', toolCallId: 'early', toolName: 'read'});
send({type: 'tool_execution_end', toolCallId: 'early', toolName: 'read', result: {content: [{type: 'text', text: 'notes'}]}});
assert.deepEqual([rowOf('read').querySelector('.call-command').hidden, outputOf(rowOf('read'))], [true, 'notes'], 'drawn before its arguments are known');
send({type: 'message_end', message: {role: 'assistant', content: [
  {type: 'toolCall', id: 'early', name: 'read', arguments: {path: 'notes.md'}},
]}});
assert.deepEqual([commandOf(rowOf('read')), outputOf(rowOf('read'))], ['notes.md', 'notes'], 'the drawn row takes them when they come');

// An edit's row is its file and a diff: the removed line red, the added green.
send({type: 'message_end', message: {role: 'assistant', content: [{type: 'toolCall', id: 'edit-1', name: 'edit',
  arguments: {path: 'store.py', edits: [{oldText: 'return 1', newText: 'return 2'}]}}]}});
send({type: 'tool_execution_start', toolCallId: 'edit-1', toolName: 'edit'});
send({type: 'tool_execution_end', toolCallId: 'edit-1', toolName: 'edit', result: {content: [{type: 'text', text: 'Edited store.py'}]}});
const editRow = rowOf('edit');
assert.equal(shownText(editRow.querySelector('.cmd-path')), 'store.py1 edit');
assert.deepEqual([editRow.querySelector('.cmd-path-name').dataset.path, editRow.querySelector('.cmd-path-name').classList.contains('file-ref')],
  ['store.py', true], 'the file it edited opens in the file viewer');
assert.deepEqual(editRow.querySelector('.cmd-hunk').children.map(line => [line.className, line.textContent]),
  [['diff-del', '- return 1\n'], ['diff-add', '+ return 2\n']]);
assert.equal(outputOf(editRow), 'Edited store.py');
assert.equal(statusOf(editRow), 'ok', 'a green tick beside its name');
assert.deepEqual([editRow.querySelector('.call-output').hidden, editRow.querySelector('.call-output').classList.contains('call-output-brief')],
  [false, true], 'a short success is a quiet line when the row is opened, not a box');
// Output worth reading, and a failure, keep the box.
send({type: 'tool_execution_start', toolCallId: 'listing', toolName: 'bash', args: {command: 'ls'}});
send({type: 'tool_execution_end', toolCallId: 'listing', toolName: 'bash', result: {content: [{type: 'text', text: 'a.py\nb.py'}]}});
assert.deepEqual([statusOf(rowOf('bash')), rowOf('bash').querySelector('.call-output').classList.contains('call-output-brief')], ['ok', false], 'many lines keep the box');
send({type: 'tool_execution_start', toolCallId: 'refused', toolName: 'write', args: {path: 'x.py', content: 'x'}});
send({type: 'tool_execution_end', toolCallId: 'refused', toolName: 'write', isError: true, result: {content: [{type: 'text', text: 'Permission denied'}]}});
assert.deepEqual([statusOf(rowOf('write')), rowOf('write').querySelector('.call-output').classList.contains('call-output-brief')], ['failed', false], 'a failure keeps the box');

// A native start can carry a summary of its arguments (Prime's grading call reports only its action): the agent's
// message that made the call has them all, and they are what the row shows once it comes.
send({type: 'tool_execution_start', toolCallId: 'grade', toolName: 'firestorm_supervise', args: {action: 'grade_turn'}});
send({type: 'tool_execution_end', toolCallId: 'grade', toolName: 'firestorm_supervise', result: {content: [{type: 'text', text: 'Graded.'}]}});
assert.equal(commandOf(rowOf('firestorm_supervise')), 'action: grade_turn', 'the summary, while it is all there is');
send({type: 'message_end', message: {role: 'assistant', content: [{type: 'toolCall', id: 'grade', name: 'firestorm_supervise',
  arguments: {action: 'grade_turn', grade: 'B', summary: 'Split the shard; tests pass.'}}]}});
assert.match(commandOf(rowOf('firestorm_supervise')), /grade: B.*summary: Split the shard; tests pass\./, 'then everything the call was given');

// A rejected edit whose arguments no view can read, beside a valid call, in a run an entry has closed: opening the run
// draws both rows, the rejected one's arguments as they were with its error, and the other as usual.
send({type: 'message_end', message: {role: 'assistant', content: [
  {type: 'toolCall', id: 'bad-edit', name: 'edit', arguments: {path: 'store.py', edits: [{oldText: 'return 1', newText: 2}]}},
  {type: 'toolCall', id: 'good-ls', name: 'bash', arguments: {command: 'ls projects'}},
]}});
send({type: 'tool_execution_start', toolCallId: 'bad-edit', toolName: 'edit'});
send({type: 'tool_execution_end', toolCallId: 'bad-edit', toolName: 'edit', isError: true, result: {content: [{type: 'text', text: 'Validation failed: newText must be a string'}]}});
send({type: 'tool_execution_start', toolCallId: 'good-ls', toolName: 'bash'});
send({type: 'tool_execution_end', toolCallId: 'good-ls', toolName: 'bash', result: {content: [{type: 'text', text: 'firestorm\ntattle'}]}});
send({type: 'message_end', message: {role: 'assistant', content: 'One edit was refused.'}});
const closedRun = runs().at(-1);
closedRun.open = true;
closedRun.listeners.toggle();
const [badRow, goodRow] = closedRun.children[1].children.slice(-2);  // the run's last two calls
assert.match(shownText(badRow.querySelector('.call-command')), /newText.*2/, 'the rejected call as it was given');
assert.equal(outputOf(badRow), 'Validation failed: newText must be a string');
assert.equal(shownText(goodRow.querySelector('.call-command')), '$ ls projects', 'its sibling as usual');

// A native session's running call: Pi commits the message that asked for it only as its turn ends, so a long command's
// row takes what it runs from the runner's live frame for the call, rather than waiting minutes on the commit.
receive({type: 'transcript_cursor', native_after: 'pi:planner:0', committed_offset: 0});
send({type: 'tool_execution_start', toolCallId: 'long-native', toolName: 'bash'});
const [nativeFold, nativeStop] = liveRows().find(row => row.dataset.toolCallId === 'long-native').children;
nativeFold.open = true;
await nativeFold.listeners.toggle();
assert.equal(commandOf(nativeFold), 'Waiting for committed tool arguments…');
const running = {command: 'bazel test //projects/firestorm/...'};
receive({type: 'live_transcript', frames: [{key: 'call:long-native', base_committed_offset: 0, text: JSON.stringify(running, null, 2)}]});
assert.equal(commandOf(nativeFold), '$ bazel test //projects/firestorm/...', 'what it runs, before the commit');
assert.equal(nativeStop.textContent, '×');

// The next child can start from row 1 of an unrelated transcript. A lower
// row within that file is accepted once, and its full key drives reconnect.
const plannerReply = {type: 'message_end', seq: 'pi:planner:12', message: {role: 'assistant', content: 'Planner output.'}};
const executorReply = {type: 'message_end', seq: 'pi:executor:1', message: {role: 'assistant', content: 'Executor output.'}};
const assistants = () => log.children.filter(el => el.classList.contains('msg-assistant')).length;
const beforeHandoff = assistants();
receive(plannerReply);
receive({type: 'transcript_cursor', native_after: 'pi:planner:14', committed_offset: 4000});
receive(executorReply);
receive({type: 'transcript_cursor', native_after: 'pi:planner:14', committed_offset: 4000}); // an overlapping fetch
receive(executorReply);
assert.equal(assistants(), beforeHandoff + 2, 'show the lower executor row without replaying it');
assert.equal(new URL(feedPath(), 'https://firestorm.test').searchParams.get('native_after'), executorReply.seq);
