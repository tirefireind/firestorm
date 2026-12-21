// Which code spans and links in an agent's reply name files (static/file_view.js), and how they are marked to open.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const root = {};
new Function('window', readFileSync(new URL('../src/firestorm/static/file_view.js', import.meta.url), 'utf8'))(root);
const {mentionedPath, linkFiles, resolveFrom} = root.FirestormFileView;

// Paths: a file by its extension, a directory or extensionless file by its slashes, well-known names alone.
for (const path of ['notes.md', 'src/firestorm/app.py', './scripts/run', '/tmp/firestorm-1091-review.XXXXXX/test.py',
  'projects/firestorm/', 'BUILD', 'tests/tool_view.mjs', '~/.config/firestorm.toml', 'ci-full.log']) {
  assert.equal(mentionedPath(path), path, path);
}
assert.equal(mentionedPath('  notes.md  '), 'notes.md', 'trimmed');
// Not paths: identifiers, dotted names without a file's extension, versions, labels, commands, URLs, prose.
for (const text of ['test_watch_service', 'firestorm.app', 'e.g.', '1.2.3', '//projects/firestorm:test', 'git status',
  'https://example.com/a.md', '--test_output=errors', '...', 'console_message_event()', '/', 'a b.md', '.md']) {
  assert.equal(mentionedPath(text), null, text);
}

// In a rendered reply: inline code naming a file becomes a focusable link to it; code in a block does not; a relative
// link to a file is marked with its path, and links to sites, console pages and anchors are left alone.
class Node {
  constructor(tagName, text = '', attributes = {}, inPre = false) {
    Object.assign(this, {tagName, textContent: text, attributes: {...attributes}, inPre, dataset: {}, classes: new Set(), title: ''});
  }
  closest(selector) { return selector === 'pre' && this.inPre ? {} : null; }
  getAttribute(name) { return this.attributes[name] ?? null; }
  setAttribute(name, value) { this.attributes[name] = value; }
  get classList() { return {add: name => this.classes.add(name)}; }
}
const codes = [new Node('code', 'src/firestorm/app.py'), new Node('code', 'test_watch_service'), new Node('code', 'notes.md', {}, true)];
const links = [new Node('a', 'the policy', {href: 'docs/testing.md#tiers'}), new Node('a', 'a site', {href: 'https://example.com/x.md'}),
  new Node('a', 'a page', {href: '/jobs/demo'}), new Node('a', 'an anchor', {href: '#top'}), new Node('a', 'spaced', {href: 'my%20notes.md'})];
linkFiles({querySelectorAll: selector => (selector === 'code' ? codes : links)});
assert.deepEqual(codes.map(code => [code.dataset.path, code.classes.has('file-ref'), code.attributes.tabindex]),
  [['src/firestorm/app.py', true, '0'], [undefined, false, undefined], [undefined, false, undefined]]);
assert.equal(codes[0].attributes.role, 'button');
assert.deepEqual(links.map(link => link.dataset.path), ['docs/testing.md', undefined, undefined, undefined, 'my notes.md']);

// A viewed Markdown file's own links mean paths from its directory.
assert.equal(resolveFrom('projects/firestorm/', 'docs/principles.md'), 'projects/firestorm/docs/principles.md');
assert.equal(resolveFrom('projects/firestorm/docs/', '../storms/README.md'), 'projects/firestorm/storms/README.md');
assert.equal(resolveFrom('', './notes.md'), 'notes.md');
assert.equal(resolveFrom('a/', '../../up.md'), '../up.md', 'past the start it stays relative: the server decides');
assert.equal(resolveFrom('a/', '/tmp/x.log'), '/tmp/x.log');
// Opened by its absolute path, a file's relative links stay absolute.
assert.equal(resolveFrom('/checkout/projects/firestorm/', 'docs/principles.md'), '/checkout/projects/firestorm/docs/principles.md');
assert.equal(resolveFrom('/checkout/docs/', '../README.md'), '/checkout/README.md');
assert.equal(resolveFrom('/a/', '../../up.md'), '/up.md', 'nothing is above the root');
