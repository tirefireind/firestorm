// A page left open across a deploy reloads when the console's feed reports another version (static/version.js),
// unless it holds unsent work: then it says so, and reloads once the work is sent or cleared. The last part runs the
// shipped notifications.js too, and delivers the feed's frames through the callback it registers.
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';

const versionSource = readFileSync(process.argv[2], 'utf8');
const notificationsSource = readFileSync(process.argv[3], 'utf8');
const homeSource = readFileSync(process.argv[4], 'utf8');  // home.html's own script: its role picker.

class Element {
  constructor(tag, attrs = {}) {
    this.tagName = tag;
    this.attrs = {...attrs};
    this.children = [];
    this.parent = null;
    this.listeners = {};
    this.textContent = '';
    this.className = attrs.class ?? '';
    this.dataset = {};
    this.connected = true;
  }
  get isConnected() { return this.connected; }
  getAttribute(name) { return this.attrs[name] ?? null; }
  setAttribute(name, value) { this.attrs[name] = value; }
  hasAttribute(name) { return name in this.attrs; }
  addEventListener(name, listener) { this.listeners[name] = listener; }
  append(...nodes) { for (const node of nodes) { node.parent = this; this.children.push(node); } }
  replaceChildren(...nodes) { this.children = []; this.append(...nodes); }
  after(node) { this.parent.append(node); }
  insertBefore(node) { this.append(node); }
  remove() { if (this.parent) this.parent.children.splice(this.parent.children.indexOf(this), 1); this.parent = null; }
  querySelector() { return null; }
  // Enough selector for version.js: tags, [attr], dialog's open state, and the choice controls.
  matches(selector) {
    return selector.split(',').map(part => part.trim()).some(part => {
      if (part === 'dialog:not([open])') return this.tagName === 'dialog' && !('open' in this.attrs);
      const attr = part.match(/^\[([\w-]+)\]$/);
      if (attr) return attr[1] in this.attrs;
      const typed = part.match(/^input\[type="(\w+)"\]$/);
      if (typed) return this.tagName === 'input' && this.type === typed[1];
      return this.tagName === part;
    });
  }
  closest(selector) { return this.matches(selector) ? this : this.parent?.closest(selector) ?? null; }
}

// A control inside `within` (a form, a dialog, a group), as the page drew it.
function control(tag, {type = tag, value = '', defaultValue = value, within = null} = {}) {
  const node = new Element(tag);
  Object.assign(node, {type, value, defaultValue});
  if (within) within.append(node);
  node.form = node.closest('form');
  return node;
}

// One page: its version, its controls, and what else holds work. Each page runs its own copy of the scripts.
function page({version = 'v1', fields = [], holding = null, storage = new Map(), masthead = false} = {}) {
  const body = new Element('body');
  const listeners = {}, timers = [];
  let reloads = 0, feed = null;
  const head = masthead ? new Element('header', {class: 'masthead'}) : null;
  const document = {
    body,
    title: 'Firestorm',
    createElement: tag => new Element(tag),
    createTextNode: text => ({textContent: text}),
    addEventListener: (name, listener) => { (listeners[name] ??= []).push(listener); },
    querySelector(selector) {
      if (selector === 'meta[name="firestorm-version"]') return version ? {content: version} : null;
      if (selector === '.masthead') return head;
      if (['.needs-attention', '.page-sheet', '.sidebar-projects[data-refresh]'].includes(selector)) return null;
      assert.equal(selector, '.attachment-tray > *, #pending-sends > *, dialog[open], [data-unsaved]');
      return holding?.() ?? null;
    },
    querySelectorAll(selector) {
      assert.equal(selector, 'textarea, input');
      return fields;
    },
  };
  const window = {
    FirestormSheet: {attach() {}},
    dispatchEvent() {},
    liveFeed: (path, {message}) => { feed = {path, message}; },
  };
  const sessionStorage = {
    getItem: key => storage.get(key) ?? null,
    setItem: (key, value) => storage.set(key, String(value)),
    removeItem: key => storage.delete(key),
  };
  const location = {reload: () => { reloads += 1; }};
  const run = source => new Function(
    'window', 'document', 'sessionStorage', 'location', 'setInterval', 'setTimeout', 'CustomEvent', source,
  )(window, document, sessionStorage, location, callback => timers.push(callback), callback => callback(), class {});
  // The order the page loads them in (both deferred): the version script, then the feed that reports versions.
  run(versionSource);
  if (masthead) run(notificationsSource);
  const notice = () => body.children.find(node => node.className === 'update-notice') ?? null;
  return {
    heard: next => window.FirestormVersion.heard(next),
    frame: packet => feed.message(packet),
    feed: () => feed,
    reloads: () => reloads,
    notice,
    words: () => notice()?.children[0].textContent,
    tick: () => timers.forEach(callback => callback()),
    // What the browser would send the document's listeners: a change the director made, a form sent or reset.
    fire: (name, target = null, trusted = true) => (listeners[name] ?? []).forEach(listener => listener({target, isTrusted: trusted})),
    storage,
  };
}

// The console it was made by: nothing to do, on connect or on every later frame.
let tab = page();
tab.heard('v1');
tab.heard('v1');
assert.equal(tab.reloads(), 0);
assert.equal(tab.notice(), null);
// A frame from a console that predates the version, or a page without one: nothing either.
tab.heard(undefined);
page({version: null}).heard('v2');
assert.equal(tab.reloads(), 0);

// Another version, nothing unsent: it reloads at once, and remembers which version it reloaded for.
tab = page({fields: [
  control('input', {type: 'search', value: 'filter', defaultValue: ''}),
  control('input', {type: 'text', value: 'Ship it'}),
  control('input', {type: 'checkbox', value: 'on'}),
]});
tab.heard('v2');
assert.equal(tab.reloads(), 1, 'a search, an untouched field and an untouched checkbox hold no work');
assert.equal(tab.storage.get('firestorm.reloadedFor'), 'v2');
assert.equal(tab.notice(), null);

// Reloaded for that version, and still made by another (a cached or mixed page): it asks, and does not loop.
tab = page({storage: new Map([['firestorm.reloadedFor', 'v2']])});
tab.heard('v2');
assert.equal(tab.reloads(), 0);
assert.match(tab.words(), /still the old one/);
tab.notice().children[1].listeners.click();
assert.equal(tab.reloads(), 1, 'its Reload button still reloads');
// Made by the console it reports, after all: it forgets the reload.
tab = page({version: 'v2', storage: new Map([['firestorm.reloadedFor', 'v2']])});
tab.heard('v2');
assert.equal(tab.storage.has('firestorm.reloadedFor'), false);

// A draft in the composer: it says so and keeps the page; frames that report the version again change nothing.
const draft = control('textarea', {value: 'Half a thought', defaultValue: ''});
tab = page({fields: [draft]});
tab.heard('v2');
tab.heard('v2');
assert.equal(tab.reloads(), 0);
assert.match(tab.words(), /reloads once your unsent work is sent or cleared/);
assert.equal(tab.notice().attrs.role, 'status');
assert.equal(tab.notice().children[1].textContent, 'Reload');
tab.tick();
tab.fire('input');
assert.equal(tab.reloads(), 0, 'still a draft');
// Sent: the box empties, and the next send or the next check reloads, once.
draft.value = '';
tab.fire('submit');
assert.equal(tab.reloads(), 1);
assert.equal(tab.storage.get('firestorm.reloadedFor'), 'v2');

// An attached file, a send still on its way, an open dialog: each holds the page until it is gone.
let held = true;
tab = page({holding: () => (held ? {} : null)});
tab.heard('v2');
assert.equal(tab.reloads(), 0);
held = false;
tab.tick();
assert.equal(tab.reloads(), 1);
const picked = control('input', {type: 'file'});
picked.files = [{}];
tab = page({fields: [picked]});
tab.heard('v2');
assert.equal(tab.reloads(), 0, 'a chosen file holds the page');

// A setting picked in a form and not saved (a job's Thinking): it holds the page, though the select's value is no
// text field's. Each kind of choice control counts.
for (const type of ['select', 'checkbox', 'radio']) {
  const form = new Element('form');
  const thinking = type === 'select' ? control('select', {within: form, value: 'high', defaultValue: undefined})
    : control('input', {type, within: form});
  tab = page({fields: type === 'select' ? [] : [thinking]});
  tab.fire('change', thinking);
  tab.heard('v2');
  assert.equal(tab.reloads(), 0, `an unsaved ${type} holds the page`);
  assert.match(tab.words(), /reloads once your unsent work is sent or cleared/);
}
// Saving it: the page's script sends the form and waits (job_params.js). Sent is not saved: while the save is on its
// way the page stays, and a refused save (its error beside the edit) still holds it. A save that lands reloads the
// page itself, or redraws the form; dropping the edit resets it. Either lets the page go.
const saving = new Element('form');
const thinking = control('select', {within: saving, value: 'low'});
tab = page();
tab.fire('change', thinking);
tab.heard('v2');
tab.fire('submit', saving);
tab.tick();
assert.equal(tab.reloads(), 0, 'a save on its way holds the page');
tab.fire('click');
tab.tick();
assert.equal(tab.reloads(), 0, 'a refused save keeps the edit, and the page');
saving.connected = false;
tab.tick();
assert.equal(tab.reloads(), 1, 'a saved form redrawn lets the page go');
// Reset, or the form gone from the page (its section redrawn): nothing left to keep.
let form = new Element('form');
let choice = control('select', {within: form});
tab = page();
tab.fire('change', choice);
tab.heard('v2');
tab.fire('reset', form);
assert.equal(tab.reloads(), 1, 'a reset form holds nothing');
form = new Element('form');
choice = control('select', {within: form});
tab = page();
tab.fire('change', choice);
tab.heard('v2');
form.connected = false;
tab.tick();
assert.equal(tab.reloads(), 1, 'a form no longer on the page holds nothing');
// Choices that are not work: a running chat's settings (applied at once), a choice outside any form (the subject
// being graded), a filter in a form that only looks things up, a change no one made (a script's).
const running = new Element('form');
const applied = new Element('div', {'data-applies-at-once': ''});
running.append(applied);
const filters = new Element('form', {method: 'GET'});
const filterText = control('input', {type: 'text', within: filters, value: 'bash', defaultValue: ''});
const views = [
  control('select', {within: applied}),
  control('select'),
  control('select', {within: filters}),
];
tab = page({fields: [filterText]});
for (const view of views) tab.fire('change', view);
tab.fire('change', control('select', {within: new Element('form')}), false);
tab.heard('v2');
assert.equal(tab.reloads(), 1, 'none of those, nor a filter typed into, holds the page');

// A rename edited while the version arrived: the open dialog holds the page. Closing it, whether the name was saved
// or the edit dropped, leaves the field changed but nothing to keep, and the page reloads.
for (const exit of ['saved', 'cancelled']) {
  const dialog = new Element('dialog', {open: ''});
  const named = new Element('form');
  dialog.append(named);
  const rename = control('input', {type: 'text', within: named, value: 'Adapter rollout', defaultValue: 'Ship the adapter'});
  let open = true;
  tab = page({fields: [rename], holding: () => (open ? dialog : null)});
  tab.heard('v2');
  assert.equal(tab.reloads(), 0, 'an open rename holds the page');
  open = false;
  delete dialog.attrs.open;
  if (exit === 'saved') tab.fire('submit', named);
  else tab.fire('click');
  assert.equal(tab.reloads(), 1, `a rename ${exit} lets the page reload`);
}

// Rolled back to the page's own version while it waited: the notice goes, and clearing the work reloads nothing.
const note = control('input', {type: 'text', value: 'A grade note', defaultValue: ''});
tab = page({fields: [note]});
tab.heard('v2');
assert.ok(tab.notice());
tab.heard('v1');
assert.equal(tab.notice(), null);
note.value = '';
tab.tick();
assert.equal(tab.reloads(), 0);

// The wiring: notifications.js opens the notifications feed, and its frames carry the console's version to
// version.js. A frame from the page's own version reloads nothing; one from another reloads a clean page...
tab = page({masthead: true});
assert.equal(tab.feed().path, '/ws/notifications');
tab.frame({type: 'notifications', items: [], version: 'v1'});
tab.frame({type: 'sidebar_changed'});
assert.equal(tab.reloads(), 0);
tab.frame({type: 'notifications', items: [], version: 'v2'});
assert.equal(tab.reloads(), 1);
// ...and a page with a draft keeps it and says so.
const kept = control('textarea', {value: 'Half a thought', defaultValue: ''});
tab = page({masthead: true, fields: [kept]});
tab.frame({type: 'notifications', items: [], version: 'v2'});
assert.equal(tab.reloads(), 0);
assert.match(tab.words(), /reloads once your unsent work is sent or cleared/);

// Home's role picker: "Works as" keeps the role in the composer's hidden field, which no field check can see change.
// The update arrives while the picker is open; the director picks a role. The page keeps it, and reloads only once
// the role is back to the one drawn (nothing left to lose), never to a role the director did not pick.
function home() {
  const listeners = {}, timers = [];
  let reloads = 0;
  const on = () => ({listeners: {}, addEventListener(name, listener) { this.listeners[name] = listener; }});
  const dialog = () => ({...on(), open: false, showModal() { this.open = true; }, close() { this.open = false; }});
  const form = {...on(), dataset: {}, elements: {mode: {value: 'implementer'}}};
  const label = {textContent: 'Implementer'};
  const roleChip = {...on(), querySelector: () => label};
  const mode = (name, words) => ({...on(), dataset: {mode: name}, attrs: {}, setAttribute(key, value) { this.attrs[key] = value; },
    querySelector: () => ({textContent: words})});
  const modes = [mode('implementer', 'Implementer'), mode('prime', 'Drive a goal (a new storm)')];
  const roles = {...dialog(), querySelectorAll: selector => (selector === '[data-mode]' ? modes : [])};
  const picker = {...dialog(), querySelectorAll: () => [], querySelector: () => on()};
  const adding = {...on(), elements: {path: {focus() {}}}, querySelector: () => ({})};
  const adder = {...dialog(), querySelectorAll: () => [], querySelector: () => adding};
  const templateRow = {hidden: true};
  const found = {
    '#cold-boot-project-form': null, '#composer': form, '.project-pick': picker, '.project-add': adder,
    '.role-pick-open': roleChip, '.role-pick': roles, '#template-row': templateRow,
    'meta[name="firestorm-version"]': {content: 'v1'},
  };
  const document = {
    body: new Element('body'),
    createElement: tag => new Element(tag),
    addEventListener: (name, listener) => { (listeners[name] ??= []).push(listener); },
    querySelector(selector) {
      if (selector in found) return found[selector];
      assert.equal(selector, '.attachment-tray > *, #pending-sends > *, dialog[open], [data-unsaved]');
      return roles.open ? roles : 'unsaved' in form.dataset ? form : null;
    },
    querySelectorAll: selector => (selector === 'textarea, input' ? [] : []),
  };
  const window = {FirestormSheet: {close() {}}};
  const storage = new Map();
  const sessionStorage = {getItem: key => storage.get(key) ?? null, setItem: (key, value) => storage.set(key, value), removeItem: key => storage.delete(key)};
  const location = {reload: () => { reloads += 1; }};
  for (const source of [homeSource, versionSource]) {
    new Function('window', 'document', 'sessionStorage', 'location', 'setInterval', 'setTimeout', source)(
      window, document, sessionStorage, location, callback => timers.push(callback), callback => callback(),
    );
  }
  // A tap: the element's own handler, then the document's (version.js checks after, as its deferred check would).
  const tap = target => { target.listeners.click({preventDefault() {}, target}); (listeners.click ?? []).forEach(l => l({target, isTrusted: true})); };
  return {window, form, roles, roleChip, modes, tap, tick: () => timers.forEach(callback => callback()), reloads: () => reloads};
}
const homeTab = home();
homeTab.tap(homeTab.roleChip);
assert.equal(homeTab.roles.open, true);
homeTab.window.FirestormVersion.heard('v2');
assert.equal(homeTab.reloads(), 0, 'the open picker holds the page');
homeTab.tap(homeTab.modes[1]);
assert.equal(homeTab.form.elements.mode.value, 'prime');
assert.equal(homeTab.roles.open, false);
homeTab.tick();
assert.equal(homeTab.reloads(), 0, 'the role picked is kept, though the picker closed');
homeTab.tap(homeTab.roleChip);
homeTab.tap(homeTab.modes[0]);
homeTab.tick();
assert.equal(homeTab.reloads(), 1, 'back on the drawn role, there is nothing to lose');
