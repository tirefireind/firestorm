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
const ensure = coordinator => window.FirestormStormTabs.ensurePrime(tabs, coordinator, '/jobs/sv-new');
const labels = () => tabs.children.map(tab => tab.textContent);

assert.equal(ensure(null), null);
assert.deepEqual(labels(), ['Overview', 'Events', 'Effectiveness', 'Settings']);
// The tab honors the reference and label sent by the server.
const coordinator = JSON.parse(process.argv[3]);
const tab = ensure(coordinator);
assert.deepEqual(labels(), ['Overview', coordinator.label, 'Events', 'Effectiveness', 'Settings']);
assert.equal(tab.href, `/jobs/sv-new?${new URLSearchParams({session: coordinator.ref})}`);
// Later updates, and a page the server drew with the tab, add no second one.
assert.equal(ensure(coordinator), null);
assert.equal(labels().filter(label => label === coordinator.label).length, 1);
