import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {test} from 'node:test';

// Browser ES module, loaded without a package.json or npm dependencies in the test runfiles.
const js = await readFile(new URL('../src/firestorm/static/slash_complete.js', import.meta.url));
const {attachSlashComplete, filterCommands, slashToken} = await import(`data:text/javascript;base64,${js.toString('base64')}`);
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
  assert.deepEqual(slashToken('look\n/CoMPact later', 10, 10), {start: 5, end: 13, query: 'comp'});
  assert.deepEqual(filterCommands(catalog, 'compress'), [catalog[1]]);
  assert.deepEqual(filterCommands(catalog, 'tri'), [catalog[2]]);
  assert.deepEqual(filterCommands(catalog, 'cont'), [catalog[1]]);
  assert.deepEqual(filterCommands(catalog, 'impossible'), []);
});

test('arrows wrap and Tab inserts the active option without losing surrounding text', () => {
  const c = composer();
  c.type('See / leftover', 5);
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
  assert.equal(c.field.value, 'See /compact leftover');
  assert.equal(c.field.selectionStart, 'See /compact '.length);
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
