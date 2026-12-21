// Exercise the job page's live drawer script and inspect the rendered resource rows.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { runInNewContext } from 'node:vm';

const template = readFileSync(process.argv[2], 'utf8');
const script = template.match(/<script id="storm-details-script">([\s\S]*?)<\/script>/)[1];
const handlers = new Map();
const element = (name, props = {}) => ({ addEventListener: (type, fn) => handlers.set(`${name}:${type}`, fn), ...props });
let resourceRows, allocation, refresh;
const details = { replaceChildren: (_heading, list) => { resourceRows = list.children.map(node => node.textContent); } };
const nodes = {
  '#drawer-toggle': element('toggle', { getAttribute: () => 'false' }),
  '#drawer': { closest: () => ({ dataset: { drawer: 'visible' } }), querySelector: () => element('resources') },
  '#slip-form': element('slip'),
  '#fork-storm': element('fork'),
  '#drawer-job': details,
};
const jobId = 'demo/job';
const overviewUrl = '/jobs/demo%2Fjob';
runInNewContext(script, {
  jobId, overviewUrl, selected: 'session-1', overview: { querySelector: () => null },
  URLSearchParams,
  document: {
    querySelector: selector => nodes[selector],
    createElement: () => ({ children: [], append(...children) { this.children.push(...children); } }),
  },
  window: { firestormDrawer: { open() {} } },
  setInterval: fn => { refresh = fn; },
  fetch: async url => {
    assert.equal(url, `${overviewUrl}/drawer?session=session-1`);
    return { ok: true, json: async () => ({ resources: {}, display: { allocation } }) };
  },
});

const bucket = { label: 'installed reviewer', limit: 2, used: 1 };
// Deliberately only show one bucket. The displayed total must not be summed from these rows.
allocation = { limit: 4, used: 3, buckets: [bucket] };
handlers.get('toggle:click')();
await new Promise(resolve => setImmediate(resolve));
assert.deepEqual(resourceRows.slice(-4), ['Tokens', '3/4 in use', 'installed reviewer', '1/2 in use']);

allocation = { limit: 4, used: 0, buckets: [{ ...bucket, used: 0 }] };
await refresh();
assert.deepEqual(resourceRows.slice(-4), ['Tokens', '0/4 in use', 'installed reviewer', '0/2 in use']);

allocation = { limit: 4, used: null, buckets: [{ ...bucket, used: null }] };
await refresh();
assert.deepEqual(resourceRows.slice(-4), ['Tokens', 'limit 4 · usage unavailable', 'installed reviewer', 'limit 2 · usage unavailable']);

allocation = null;
await refresh();
assert.deepEqual(resourceRows, ['Readable', 'none']);
