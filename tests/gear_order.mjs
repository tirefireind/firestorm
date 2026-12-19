// Run shell_nav.js's gear arrangement on the page's gear groups (stdin: [{className, attrs}] in page order) and print
// the order the gear's sheet ends up holding them in, so a test checks the production sort, not the weights.
import { readFileSync } from 'node:fs';

class Element {
  constructor(className = '', attrs = {}) {
    this.className = className;
    this.attrs = attrs;
    this.children = [];
    this.parentNode = null;
    this.hidden = false;
    this.dataset = {};
    for (const [name, value] of Object.entries(attrs)) {
      if (name.startsWith('data-')) this.dataset[name.slice(5).replace(/-(\w)/g, (_, c) => c.toUpperCase())] = value;
    }
  }
  get classList() {
    const classes = new Set(this.className.split(/\s+/).filter(Boolean));
    return { contains: name => classes.has(name), toggle: (name, on) => { if (on) classes.add(name); else classes.delete(name); this.className = [...classes].join(' '); } };
  }
  get nextSibling() { const siblings = this.parentNode?.children ?? []; return siblings[siblings.indexOf(this) + 1] ?? null; }
  matches(selector) { return selector.startsWith('.') && this.classList.contains(selector.slice(1)); }
  insertBefore(node, before) {
    node.parentNode?.children.splice(node.parentNode.children.indexOf(node), 1);
    const index = before ? this.children.indexOf(before) : this.children.length;
    this.children.splice(index < 0 ? this.children.length : index, 0, node);
    node.parentNode = this;
  }
  append(node) { this.insertBefore(node, null); }
  remove() { this.parentNode?.children.splice(this.parentNode.children.indexOf(this), 1); this.parentNode = null; }
  querySelector() { return null; }
  setAttribute(name, value) { this.attrs[name] = value; }
  addEventListener() {}
}

const groups = JSON.parse(readFileSync(0, 'utf8'));
const toggle = new Element('sidebar-toggle'), sidebar = new Element('sidebar'), gear = new Element('page-toggle');
const sheet = new Element('page-sheet'), head = new Element('pane-head'), pane = new Element('pane');
pane.append(head);
const controls = groups.map(({ className, attrs }) => { const node = new Element(className, attrs); pane.append(node); return node; });
const body = new Element();
const document = {
  body,
  readyState: 'complete',
  querySelector: selector => ({ '.sidebar-toggle': toggle, '.sidebar': sidebar, '.page-toggle': gear, '.page-sheet': sheet, '.pane-head': head })[selector] ?? null,
  querySelectorAll: selector => (selector === '.pane [data-page-control]' ? controls : []),
  addEventListener() {},
};
const window = { FirestormSheet: { attach: () => ({ close() {} }), close() {} }, addEventListener() {} };
const matchMedia = () => ({ matches: false, addEventListener() {} });
const script = readFileSync(new URL('../src/firestorm/static/shell_nav.js', import.meta.url), 'utf8');
new Function('document', 'window', 'matchMedia', script)(document, window, matchMedia);
process.stdout.write(JSON.stringify(sheet.children.map(node => node.className)));
