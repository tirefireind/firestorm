// Run the shipped sidebar script against a parsed server-rendered fragment.
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';

class Element {
  constructor({tag, attrs = {}, children = []}, parentElement = null) {
    this.tag = tag;
    this.attrs = attrs;
    this.parentElement = parentElement;
    this.children = children.map(child => new Element(child, this));
    this.hidden = 'hidden' in attrs;
    this.disabled = false;
    this.dataset = {search: attrs['data-search'], flowId: attrs['data-flow-id'], project: attrs['data-project']};
    const classes = new Set(attrs.class?.split(/\s+/));
    this.classList = {
      contains: name => classes.has(name),
      toggle: (name, show) => show ? classes.add(name) : classes.delete(name),
    };
    this.listeners = {};
  }
  get outerHTML() { return `<${this.tag}>`; }
  get href() { return this.attrs.href; }
  getAttribute(name) { return this.attrs[name]; }
  setAttribute(name, value) { this.attrs[name] = value; }
  addEventListener(name, listener) { this.listeners[name] = listener; }
  matches(selector) {
    if (selector.startsWith('.')) return this.classList.contains(selector.slice(1));
    if (selector === '[data-search]') return 'data-search' in this.attrs;
    if (selector === '[aria-current=page]') return this.attrs['aria-current'] === 'page';
    return this.tag === selector;
  }
  closest(selector) {
    return this.matches(selector) ? this : this.parentElement?.closest(selector);
  }
  *descendants() {
    for (const child of this.children) {
      yield child;
      yield* child.descendants();
    }
  }
  querySelectorAll(selector) { return [...this.descendants()].filter(child => child.matches(selector)); }
  querySelector(selector) {
    if (selector === ':scope > ul > .sidebar-entry:not([hidden])') {
      return this.children.filter(child => child.tag === 'ul').flatMap(list => list.children)
        .find(row => row.matches('.sidebar-entry') && !row.hidden);
    }
    return this.querySelectorAll(selector)[0];
  }
}

const sidebar = new Element(JSON.parse(readFileSync(0, 'utf8')));
const search = new Element({tag: 'input'});
search.value = '';
const document = {
  querySelector: selector => ({'.sidebar-projects': sidebar, '.sidebar-search': search})[selector],
  getElementById: id => [...sidebar.descendants()].find(element => element.attrs.id === id),
  addEventListener() {},  // The gear's star listens on the page; this fixture never clicks it.
};
const window = {addEventListener() {}};
const storage = new Map();
const localStorage = {getItem: key => storage.get(key) ?? null, setItem: (key, value) => storage.set(key, value)};
const script = readFileSync(new URL('../src/firestorm/static/sidebar.js', import.meta.url), 'utf8');
new Function('document', 'window', 'localStorage', script)(document, window, localStorage);

const [apex, child, leaf, sibling] = process.argv.slice(2);
const entry = id => sidebar.querySelectorAll('.sidebar-entry').find(row => row.dataset.flowId === id);
const expander = id => entry(id).children.find(button => button.matches('.sidebar-expander'));
const fold = (id, open) => {
  assert.equal(document.getElementById(`agents-${id}`).hidden, !open);
  assert.equal(expander(id).getAttribute('aria-expanded'), String(open));
};
const type = value => { search.value = value; search.listeners.input(); };
const project = entry(apex).closest('.sidebar-project');
const unrelated = sidebar.querySelectorAll('.sidebar-project').find(section => section !== project);

fold(apex, false);
fold(child, false);
type('  NEEDLE GRAND  ');
assert.equal(project.hidden, false);
assert.equal(unrelated.hidden, true);
for (const id of [apex, child, leaf]) assert.equal(entry(id).hidden, false);
assert.equal(entry(sibling).hidden, true);
fold(apex, true);
fold(child, true);
assert.equal(storage.size, 0);
type('no such descendant');
assert.equal(project.hidden, true);
type('');
assert.equal(project.hidden, false);
assert.equal(entry(sibling).hidden, false);
fold(apex, false);
fold(child, false);

// A user-controlled fold is restored rather than overwritten by the temporary search state.
await sidebar.listeners.click({target: expander(apex)});
fold(apex, true);
type('needle grandchild');
fold(child, true);
type('');
fold(apex, true);
fold(child, false);
assert.equal(storage.get(`firestorm.sidebar.folded.${apex}`), '0');
