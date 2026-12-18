// A storm drawn before its prime registered gains the Prime tab when the sessions feed reports it.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

class Element {
  children = [];
  dataset = {};
  constructor(tag) { this.tagName = tag; }
  get firstElementChild() { return this.children[0]; }
  after(node) { const at = this.parent.children.indexOf(this); node.parent = this.parent; this.parent.children.splice(at + 1, 0, node); }
  append(node) { node.parent = this; this.children.push(node); }
  querySelector(selector) {
    assert.equal(selector, '[data-prime-tab]');
    return this.children.find(child => 'primeTab' in child.dataset) || null;
  }
}
const window = {}, document = {createElement: tag => new Element(tag)};
new Function('window', 'document', readFileSync(process.argv[2], 'utf8'))(window, document);
const tabs = new Element('nav');
for (const label of ['Overview', 'Events', 'Effectiveness', 'Settings']) {
  const tab = new Element('a'); tab.textContent = label; tabs.append(tab);
}
const ensure = sessions => window.FirestormStormTabs.ensurePrime(tabs, sessions, '/jobs/sv-new');
const labels = () => tabs.children.map(tab => tab.textContent);

// Just created: no sessions yet, then only a worker. No prime, no tab.
assert.equal(ensure([]), null);
assert.equal(ensure([{id: 'w1', persona: 'mender', started_at: '2026-12-18T05:00:00'}]), null);
assert.deepEqual(labels(), ['Overview', 'Events', 'Effectiveness', 'Settings']);
// The prime registers: its tab follows Overview, linked by its agent.
const prime = ensure([
  {id: 'w1', persona: 'mender', started_at: '2026-12-18T05:00:00'},
  {id: 'p1', persona: 'supervisor', agent_id: 'head:sv-new', agent_name: 'malphas-1', started_at: '2026-12-18T05:01:00'},
]);
assert.deepEqual(labels(), ['Overview', 'Prime', 'Events', 'Effectiveness', 'Settings']);
assert.equal(prime.href, '/jobs/sv-new?session=head%3Asv-new');
// Later updates, and a page the server drew with the tab, add no second one.
assert.equal(ensure([{id: 'p2', persona: 'supervisor', started_at: '2026-12-18T06:00:00'}]), null);
assert.equal(labels().filter(label => label === 'Prime').length, 1);
