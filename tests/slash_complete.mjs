import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {test} from 'node:test';

// Browser ES module, loaded without a package.json or npm dependencies in the test runfiles.
const js = await readFile(new URL('../src/firestorm/static/slash_complete.js', import.meta.url));
const {RETRY_DELAYS, attachSlashComplete, filterCommands, sendSessionMessage, slashToken} = await import(`data:text/javascript;base64,${js.toString('base64')}`);
const catalog = [
  {name: '/clear', insert: '/clear ', kind: 'command', description: 'Clear the conversation'},
  {name: '/compact', insert: '/compact ', kind: 'command', description: 'Compress context history'},
  {name: '/skill:triage', insert: '/skill:triage ', kind: 'skill', description: 'Triage incoming reports'},
];

class Element {
  constructor(doc) {
    this.ownerDocument = doc;
    this.children = [];
    this.attrs = new Map();
    this.listeners = new Map();
  }
  addEventListener(name, listener, {capture = false} = {}) {
    const listeners = this.listeners.get(name) ?? [];
    listeners[capture ? 'unshift' : 'push'](listener);
    this.listeners.set(name, listeners);
  }
  dispatchEvent(event) { for (const listener of this.listeners.get(event.type) ?? []) listener(event); }
  setAttribute(name, value) { this.attrs.set(name, value); }
  removeAttribute(name) { this.attrs.delete(name); }
  append(...nodes) { this.children.push(...nodes); }
  replaceChildren(...nodes) { this.children = nodes; }
  focus() { this.ownerDocument.activeElement = this; }
  setRangeText(text, start, end) {
    this.value = this.value.slice(0, start) + text + this.value.slice(end);
    this.selectionStart = this.selectionEnd = start + text.length;
  }
  scrollIntoView() { this.scrolled = true; }
}

function composer() {
  const doc = {createElement: () => new Element(doc)};
  const menu = new Element(doc), field = new Element(doc);
  menu.id = 'slash-menu';
  menu.hidden = true;
  field.form = new Element(doc);
  field.value = '';
  field.selectionStart = field.selectionEnd = 0;
  field.focus();
  let submits = 0;
  field.addEventListener('keydown', event => {
    if (!event.defaultPrevented && event.key === 'Enter' && (event.ctrlKey || event.metaKey)) {
      event.preventDefault();
      submits++;
    }
  });
  const completion = attachSlashComplete(field, menu);
  completion.setCatalog(catalog);
  return {
    menu, field, completion, submits: () => submits,
    selected: () => menu.children.find(option => option.attrs.get('aria-selected') === 'true'),
    type(value, cursor = value.length) {
      field.value = value;
      field.selectionStart = field.selectionEnd = cursor;
      field.dispatchEvent(new Event('input'));
    },
    key(key, options = {}) {
      const event = Object.assign(new Event('keydown', {cancelable: true}), {key, ...options});
      field.dispatchEvent(event);
      return event.defaultPrevented;
    },
  };
}

test('slash only triggers at a token boundary; prefixes rank ahead of description matches', () => {
  assert.equal(slashToken('foo/bar', 7, 7), null);
  assert.equal(slashToken('//', 2, 2), null);
  assert.equal(slashToken('/com', 2, 4), null);
  assert.equal(slashToken('look\n/CoMPact later', 10, 10), null);
  assert.deepEqual(slashToken('  /CoMPact later', 7, 7), {start: 2, end: 10, query: 'comp'});
  assert.deepEqual(filterCommands(catalog, 'compress'), [catalog[1]]);
  assert.deepEqual(filterCommands(catalog, 'tri'), [catalog[2]]);
  assert.deepEqual(filterCommands(catalog, 'cont'), [catalog[1]]);
  assert.deepEqual(filterCommands(catalog, 'impossible'), []);
});

test('reload completes from the available live-session catalog', () => {
  const c = composer();
  c.completion.setCatalog([...catalog, {name: '/reload', insert: '/reload ', kind: 'command', description: 'Reload the runner'}]);
  c.type('/rel');
  assert.equal(c.selected().children[0].textContent, '/reload');
  assert.equal(c.key('Tab'), true);
  assert.equal(c.field.value, '/reload ');
});

test('arrows wrap and Tab inserts the active option without losing surrounding text', () => {
  const c = composer();
  c.type('  / leftover', 3);
  assert.equal(c.menu.hidden, false);
  assert.equal(c.selected().children[0].textContent, '/clear');
  assert.equal(c.key('ArrowUp'), true);
  assert.equal(c.selected().children[1].textContent, 'skill');
  assert.equal(c.selected().scrolled, true);
  assert.equal(c.field.attrs.get('aria-activedescendant'), c.selected().id);
  assert.equal(c.key('ArrowDown'), true);
  assert.equal(c.key('ArrowDown'), true);
  assert.equal(c.selected().children[0].textContent, '/compact');
  assert.equal(c.key('Tab'), true);
  assert.equal(c.field.value, '  /compact leftover');
  assert.equal(c.field.selectionStart, '  /compact '.length);
  assert.equal(c.menu.hidden, true);
  assert.equal(c.field.attrs.has('aria-activedescendant'), false);
});

test('Enter completes without submitting; Escape lets normal typing and submit shortcuts resume', () => {
  const c = composer();
  c.type('/tri');
  assert.equal(c.key('Enter'), true);
  assert.equal(c.field.value, '/skill:triage ');
  c.type('/cl');
  assert.equal(c.key('Enter', {ctrlKey: true}), true);
  assert.equal(c.field.value, '/clear ');
  assert.equal(c.submits(), 0);
  c.type('/comp');
  assert.equal(c.key('Escape'), true);
  assert.equal(c.menu.hidden, true);
  assert.equal(c.key('Enter'), false); // Native textarea newline.
  assert.equal(c.key('Tab'), false);
  assert.equal(c.key('Enter', {metaKey: true}), true);
  assert.equal(c.submits(), 1);
  c.type('/nope');
  assert.equal(c.menu.hidden, true);
});

test('click accepts, and a refreshed catalog displays the newly scoped skills', () => {
  const c = composer();
  c.type('/clear after', 3);
  const replacement = {name: '/cleanup', insert: '/cleanup ', kind: 'command', description: 'Clean up'};
  c.completion.setCatalog([replacement]);
  assert.equal(c.menu.children.length, 1);
  const option = c.menu.children[0];
  assert.equal(option.type, 'button');
  option.dispatchEvent(new Event('click'));
  assert.equal(c.field.value, '/cleanup after');
  assert.equal(c.menu.hidden, true);
});

test('the composer sends every command unchanged to one host endpoint and preserves its feedback', async () => {
  const attempts = [];
  const request = async (url, init) => {
    attempts.push([url, init]);
    return {ok: false, text: async () => JSON.stringify({error: 'Pi is busy', chat_model: {model: 'old'}})};
  };
  for (const message of ['/reload', '/compact', '/clear', '/model openai/new', '/status', '/help', '/goal new',
    '/subgoal list', '/inspect', '/skill:triage', '//model literal', 'ordinary chat']) {
    const result = await sendSessionMessage('sess/id', message, [], 'key', request);
    const [url, init] = attempts.pop();
    assert.equal(url, '/api/sessions/sess%2Fid/messages');
    assert.equal(init.method, 'POST');
    assert.deepEqual(JSON.parse(init.body), {message, idempotency_key: 'key', attachments: []});
    assert.deepEqual(result, {ok: false, body: {error: 'Pi is busy', chat_model: {model: 'old'}}});
    assert.equal(attempts.length, 0); // No fallback after rejection.
  }
});

test('a failure that is not JSON reports its status and first line, not a parse error', async () => {
  const page = '<html><head><title>502 Bad Gateway</title></head><body><h1>502 Bad Gateway</h1></body></html>';
  const proxy = async () => ({ok: false, status: 502, statusText: 'Bad Gateway', text: async () => page});
  const result = await sendSessionMessage('sess', 'can `$(op)` for these', [], 'key', proxy);
  assert.equal(result.ok, false);
  assert.match(result.body.error, /^HTTP 502: 502 Bad Gateway/);
  const bare = async () => ({ok: false, status: 500, statusText: 'Internal Server Error', text: async () => ''});
  assert.deepEqual((await sendSessionMessage('sess', 'x', [], 'key', bare)).body, {error: 'HTTP 500 Internal Server Error'});
});

test('a message the backend blips on is sent again with the same key until it lands', async () => {
  const replies = [
    () => { throw new TypeError('Failed to fetch'); },
    () => ({ok: false, status: 503, text: async () => JSON.stringify({error: 'Could not record the message, try again'})}),
    () => ({ok: false, status: 502, statusText: 'Bad Gateway', text: async () => '<h1>502 Bad Gateway</h1>'}),
    () => ({ok: true, status: 200, text: async () => JSON.stringify({status: 'queued', duplicate: false})}),
  ];
  const keys = [], retries = [], waits = [];
  const request = async (_url, init) => { keys.push(JSON.parse(init.body).idempotency_key); return replies.shift()(); };
  const result = await sendSessionMessage('sess', 'can `$(op)`', [], 'k1', request, {
    onRetry: (n, of, error) => retries.push([n, of, error]),
    sleep: async ms => { waits.push(ms); },
  });
  assert.deepEqual(result, {ok: true, body: {status: 'queued', duplicate: false}});
  assert.deepEqual(keys, ['k1', 'k1', 'k1', 'k1']);
  assert.deepEqual(waits, RETRY_DELAYS.slice(0, 3));
  assert.deepEqual(retries, [
    [1, 4, 'Network error: Failed to fetch'],
    [2, 4, 'Could not record the message, try again'],
    [3, 4, 'HTTP 502: 502 Bad Gateway'],
  ]);
});

test('a refusal is final, retries run out, and slash commands are never sent twice', async () => {
  let calls = 0;
  const refuse = async () => { calls++; return {ok: false, status: 409, text: async () => JSON.stringify({error: 'conversation is closed'})}; };
  assert.deepEqual(await sendSessionMessage('sess', 'hello', [], 'k', refuse, {sleep: async () => {}}),
    {ok: false, body: {error: 'conversation is closed'}});
  assert.equal(calls, 1);
  calls = 0;
  const down = async () => { calls++; return {ok: false, status: 503, text: async () => JSON.stringify({error: 'down'})}; };
  assert.deepEqual(await sendSessionMessage('sess', 'hello', [], 'k', down, {sleep: async () => {}}),
    {ok: false, body: {error: 'down'}});
  assert.equal(calls, RETRY_DELAYS.length + 1);
  calls = 0;
  await sendSessionMessage('sess', '/clear', [], 'k', down, {sleep: async () => {}});
  assert.equal(calls, 1);
});

test('a reply whose body is cut off is resent with the same key; a refusal that is not JSON stays final', async () => {
  const keys = [];
  const replies = [
    () => ({ok: true, status: 200, text: async () => { throw new TypeError('network connection was lost'); }}),
    () => ({ok: true, status: 200, text: async () => JSON.stringify({status: 'queued', duplicate: true})}),
  ];
  const request = async (_url, init) => { keys.push(JSON.parse(init.body).idempotency_key); return replies.shift()(); };
  const result = await sendSessionMessage('sess', 'hello', [], 'k9', request, {sleep: async () => {}});
  assert.deepEqual(result, {ok: true, body: {status: 'queued', duplicate: true}});
  assert.deepEqual(keys, ['k9', 'k9']);

  let calls = 0;
  const tooLarge = async () => { calls++; return {ok: false, status: 413, statusText: 'Payload Too Large', text: async () => '<h1>413 Request Entity Too Large</h1>'}; };
  const refused = await sendSessionMessage('sess', 'hello', [], 'k', tooLarge, {sleep: async () => {}});
  assert.equal(calls, 1);
  assert.deepEqual(refused, {ok: false, body: {error: 'HTTP 413: 413 Request Entity Too Large'}});
});
