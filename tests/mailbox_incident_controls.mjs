// Exercise the rendered controls with the Web Crypto surface of an HTTP LAN page.
import assert from 'node:assert/strict';
import { webcrypto } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { runInNewContext } from 'node:vm';

const [action, note] = process.argv.slice(2);
const html = readFileSync(0, 'utf8');
const incident = html.match(/<form id="mailbox-decision">(.*?)<\/form>\s*<script>(.*?)<\/script>/s);
assert.ok(incident, 'rendered mailbox form and script');
assert.match(incident[1], /<button type="submit">/);
assert.match(incident[1], /<button type="button" id="dismiss-incident">/);

const listeners = new Map();
const status = {textContent: ''};
const elements = {
  '#mailbox-decision': {elements: {message: {value: note}}, addEventListener: listeners.set.bind(listeners)},
  '#dismiss-incident': {addEventListener: listeners.set.bind(listeners)},
  '#decision-status': status,
};
const requests = [];
let reloads = 0;
runInNewContext(incident[2], {
  isSecureContext: false,
  crypto: {getRandomValues: webcrypto.getRandomValues.bind(webcrypto)},
  document: {querySelector: selector => elements[selector]},
  fetch: async (url, request) => {
    requests.push({url, request});
    return {ok: true, json: async () => ({ok: true})};
  },
  location: {reload: () => reloads++},
});

let prevented = false;
const event = {preventDefault: () => { prevented = true; }};
const listener = listeners.get(action === 'ignore' ? 'click' : 'submit');
assert.equal(typeof listener, 'function', `${action} handler registered`);
listener(event);
await new Promise(setImmediate);
assert.equal(prevented, action !== 'ignore');
assert.equal(status.textContent, '');
assert.equal(reloads, 1);
assert.equal(requests.length, 1);
const [{url, request}] = requests;
assert.equal(request.method, 'POST');
assert.equal(request.headers['Content-Type'], 'application/json');
console.log(JSON.stringify({url, body: JSON.parse(request.body)}));
