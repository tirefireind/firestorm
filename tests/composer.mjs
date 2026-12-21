// Drive the new-session script with the hooks rendered by home and project home.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { runInNewContext } from 'node:vm';

const source = readFileSync(process.argv[2], 'utf8');
const element = (props = {}) => Object.assign(new EventTarget(), props);
const event = type => new Event(type, { cancelable: true });

async function compose(projectBound) {
  const form = element({ elements: { mode: { value: 'chat-id' }, task: element() }, dataset: {} });
  const submit = { disabled: false };
  form.querySelector = () => submit;
  const row = { hidden: true };
  const mode = (id, kind) => element({
    dataset: { mode: id, modeKind: kind },
    querySelector: () => ({ textContent: id }),
    setAttribute() {},
  });
  const chat = mode('chat-id', 'conversation');
  const storm = mode('synthetic-storm-id', 'storm');
  const picker = { querySelectorAll: () => [chat, storm], close() {} };
  const chip = element({ querySelector: () => ({}) });
  const elements = { '#composer': form, '.composer-status': {} };
  if (!projectBound) Object.assign(elements, { '.role-pick': picker, '.role-pick-open': chip, '#template-row': row });
  const payloads = [];
  runInNewContext(source, {
    document: { querySelector: selector => elements[selector] ?? null },
    window: {
      FirestormFiles: { attach: () => ({ count: 0 }) },
      FirestormChatSettings: { attach: () => ({ choice: () => ({}) }) },
    },
    FormData: class {
      get(key) {
        return {
          task: 'Start work', project: 'o/r', readable: '', mode: form.elements.mode.value,
          template: projectBound ? null : 'chosen-template',
        }[key];
      }
    },
    fetch: async (url, options) => {
      assert.equal(url, '/api/agents');
      payloads.push(JSON.parse(options.body));
      return { ok: true, json: async () => ({ url: '/next' }) };
    },
    location: { assign() {} },
  });
  async function send() {
    form.dispatchEvent(event('submit'));
    await new Promise(resolve => setImmediate(resolve));
    submit.disabled = false;
    return payloads.pop();
  }

  const conversation = { task: 'Start work', project: 'o/r', mode: 'chat-id', readable: [] };
  assert.equal(row.hidden, true);
  assert.deepEqual(await send(), conversation);
  if (projectBound) return;
  storm.dispatchEvent(event('click'));
  assert.equal(row.hidden, false);
  assert.deepEqual(await send(), { ...conversation, mode: 'synthetic-storm-id', template: 'chosen-template' });
  chat.dispatchEvent(event('click'));
  assert.equal(row.hidden, true);
  assert.deepEqual(await send(), conversation);
}

await compose(false);
await compose(true);
