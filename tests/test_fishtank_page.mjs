// Open the fish tank as a browser would, with every request sent to the console over this process's own pipes.
import { readSync, writeSync } from 'node:fs';
import { registerHooks } from 'node:module';

const PAGE = 'http://console/public/fishtank';

/* One line out, one line back. Nothing here can reach a file or a network except by asking the test. */
let held = '';
function ask(url) {
  writeSync(1, JSON.stringify(String(new URL(url, PAGE))) + '\n');
  const chunk = Buffer.alloc(65536);
  while (!held.includes('\n')) {
    const n = readSync(0, chunk);
    if (!n) throw Error('the test hung up');
    held += chunk.toString('latin1', 0, n);
  }
  const end = held.indexOf('\n');
  const answer = JSON.parse(held.slice(0, end));
  held = held.slice(end + 1);
  return answer;
}

registerHooks({
  resolve: (name, from, next) =>
    /^https?:/.test(from.parentURL || '') || /^https?:/.test(name)
      ? { url: String(new URL(name, from.parentURL)), shortCircuit: true }
      : next(name, from),
  load(url, about, next) {
    if (!/^https?:/.test(url)) return next(url, about);
    const { status, body } = ask(url);
    if (status !== 200) throw Error(`${status} for ${url}`);
    return { format: 'module', source: body, shortCircuit: true };
  },
});

/* A page with no pixels: anything asked of it answers, and any address it is given is requested. */
const things = new Map();
function thing(own = {}) {
  const kept = { clientWidth: 1280, clientHeight: 720, hidden: false, value: '30', ...own };
  return new Proxy(function () {}, {
    get(_, key) {
      if (key === Symbol.toPrimitive) return () => 0;
      if (key === Symbol.iterator) return [][Symbol.iterator].bind([]);
      if (key === 'then') return undefined;
      return key in kept ? kept[key] : (kept[key] = thing());
    },
    set(_, key, value) {
      if (key === 'src' || key === 'href') ask(value);
      kept[key] = value;
      return true;
    },
    apply: () => thing(),
    construct: () => thing(),
  });
}
const find = name => things.get(name) || things.set(name, thing()).get(name);
const heard = {};
const listen = (name, fn) => (heard[name] ??= []).push(fn);
const later = [];
const frames = [];
const caller = () =>
  function (url) {
    ask(url);
    return thing();
  };
Object.assign(globalThis, {
  document: thing({ querySelector: find, createElement: () => thing(), addEventListener: listen, activeElement: null }),
  addEventListener: listen,
  matchMedia: () => ({ matches: false }),
  devicePixelRatio: 1,
  Option: thing(),
  setTimeout: fn => later.push(fn),
  clearTimeout() {},
  setInterval: fn => later.push(fn),
  requestAnimationFrame: fn => frames.push(fn),
  XMLHttpRequest: class {
    open = (_, url) => ask(url);
    send() {}
  },
  EventSource: caller(),
  WebSocket: caller(),
  Worker: caller(),
  Image: thing(),
  async fetch(url) {
    const { status, body } = ask(url);
    return { ok: status === 200, status, json: async () => JSON.parse(body), text: async () => body };
  },
});
Object.defineProperty(globalThis, 'navigator', { value: thing({ sendBeacon: caller() }) });
const failures = [];
console.error = (...a) => failures.push(a.map(e => e?.stack || String(e)).join(' '));

for (const script of process.argv.slice(2)) await import(String(new URL(script, PAGE)));

/* Long enough for the first reading, a second, and the drawing in between; then every control, once. */
const settle = () => new Promise(done => setImmediate(done));
let clock = 0;
async function run(turns) {
  for (let i = 0; i < turns; i++) {
    await settle();
    for (const fn of frames.splice(0)) fn((clock += 40));
    if (i % 10 === 9) for (const fn of later.splice(0)) await fn();
  }
}
await run(30);
for (const id of ['#play', '#live', '#in', '#out', '#left', '#right', '#fit']) {
  find(id).onclick?.({});
  await run(5);
}
for (const fn of heard.visibilitychange || []) await fn();
await run(12);
if (find('#say').textContent.startsWith('Firestorm')) failures.push(find('#say').textContent);
if (failures.length) throw Error(failures.join('\n'));
process.exit(0);
