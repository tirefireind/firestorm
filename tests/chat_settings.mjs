// The model chip's sheet (chat_settings.js): its model list leads with the models lately chosen, then a divider,
// then everything else by provider, and keeps the session's own model selected.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

class Element {
  constructor(tagName, props = {}) { Object.assign(this, { tagName, children: [], className: '', listeners: {}, hidden: false }, props); }
  append(...nodes) { this.children.push(...nodes); }
  replaceChildren(...nodes) { this.children = nodes; }
  addEventListener(name, listener) { this.listeners[name] = listener; }
  get classList() { return { add: name => { this.className = `${this.className} ${name}`.trim(); } }; }
}
class Select extends Element {
  constructor(value = '') { super('select'); this.chosen = value; }
  get options() { return this.children.flatMap(node => node.tagName === 'optgroup' ? node.children : node.tagName === 'option' ? [node] : []); }
  get value() { return this.chosen; }
  set value(value) { this.chosen = value; }
  add(option, index) { this.children.splice(index ?? this.children.length, 0, option); }
}
class Option extends Element { constructor(text, value) { super('option', { text, value }); } }

const model = new Select('openai/gpt-6.2-sol');
model.append(new Option('openai/gpt-6.2-sol', 'openai/gpt-6.2-sol'));
const parts = {
  '.chat-settings-open': new Element('button', { querySelector: () => new Element('span') }),
  '.chat-settings': new Element('div', {
    querySelector: selector => ({ '.chat-settings-note': new Element('p'), '[name=model]': model,
      '[name=thinking]': new Select('high'), '[name=compact_at_tokens]': new Select('') })[selector],
  }),
};
const root = { querySelector: selector => parts[selector] };
const document = { createElement: tag => new Element(tag) };
const sheetListeners = [];
const window = {
  FirestormSheet: { attach: () => ({ close() {} }) },
  addEventListener: (name, listener) => { if (name === 'firestorm:sheet') sheetListeners.push(listener); },
};
const openSheet = sheet => sheetListeners.forEach(listener => listener({ detail: { open: sheet } }));
const reply = {
  models: [
    { provider: 'google', model: 'gemini-4-neon' },
    { provider: 'openai', model: 'gpt-6.2-sol' },
    { provider: 'openai', model: 'gpt-6.3-astra' },
  ],
  recent: [{ provider: 'openai', model: 'gpt-6.3-astra' }, { provider: 'google', model: 'gemini-4-neon' }],
};
const fetch = async () => ({ ok: true, json: async () => reply });
const script = readFileSync(new URL('../src/firestorm/static/chat_settings.js', import.meta.url), 'utf8');
new Function('window', 'document', 'Option', 'fetch', script)(window, document, Option, fetch);
// A running chat's chip: a change is applied at once, and the server notes it as the newest choice.
const apply = async change => {
  const chosen = change.model;
  reply.recent = [chosen, ...reply.recent.filter(entry => entry.provider !== chosen.provider || entry.model !== chosen.model)];
  return { chat_model: { ...chosen, thinking: 'high' }, compact_at_tokens: null };
};
window.FirestormChatSettings.attach(root, { apply });
const settle = () => new Promise(resolve => setTimeout(resolve, 0));
await settle();

const shape = model.children.map(node => node.tagName === 'optgroup'
  ? [node.label, node.children.map(option => option.value)] : node.tagName);
assert.deepEqual(shape, [
  ['Recently used', ['openai/gpt-6.3-astra', 'google/gemini-4-neon']],
  'hr',
  ['openai', ['openai/gpt-6.2-sol']],
], 'recent first, newest first, a divider, then the rest by provider without repeating them');
assert.equal(model.value, 'openai/gpt-6.2-sol', 'the session\'s own model stays selected');

// Switch live to neon, close and reopen the same sheet: neon now leads, without reloading the page.
model.value = 'google/gemini-4-neon';
await model.listeners.change({ target: model });
openSheet(parts['.chat-settings']);
await settle();
assert.deepEqual(model.children[0].children.map(option => option.value), ['google/gemini-4-neon', 'openai/gpt-6.3-astra'],
  'reopening the picker shows the model just chosen first');
assert.equal(model.value, 'google/gemini-4-neon');
// Another sheet opening (the bell's, say) leaves the list alone.
reply.recent = [];
openSheet(new Element('div'));
await settle();
assert.equal(model.children[0].label, 'Recently used');
console.log('ok');
