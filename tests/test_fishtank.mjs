// Lay out a served feed and run it, live and replayed, with the page's own modules and no page.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

const [, , modules, feedPath] = process.argv;
const node = () => ({ getContext: () => ({ measureText: t => ({ width: t.length * 40 }), fillText() {}, clearRect() {} }) });
globalThis.document = { querySelector: () => ({ ...node(), getContext: () => null }), createElement: node };
globalThis.matchMedia = () => ({ matches: false });
const load = name => import(pathToFileURL(`${modules}/${name}.js`).href);

const { S } = await load('state');
const { take, during, turnAt } = await load('feed');
const { lay, shape, FORGE } = await load('floor');
const { jump, sim } = await load('shift');
const { everything } = await load('tell');

const feed = JSON.parse(readFileSync(feedPath, 'utf8'));
take(structuredClone(feed));
lay();
jump(S.edge);
assert.deepEqual(Object.keys(S.isles).sort(), [...feed.storms.map(s => s.id), FORGE].sort());

// Live: each running session has one robot, at work on a package that is really in front of it.
const working = () => S.bots.filter(b => b.run);
for (let i = 0; i < 600; i++) sim(1 / 30);
assert.equal(working().length, feed.runs.filter(r => r.end === null).length);
const mender = working().find(b => b.run.kind === 'work');
assert.equal(mender.name, 'Mender on task 3');
assert.deepEqual([mender.act.phase, mender.act.tool], ['tool', 'test']);
const list = everything().join('\n');
assert.match(list, /1 in review, 0 with their authors, 1 waiting on a director/);
assert.match(list, /Mender on task 3: Running tests/);
assert.match(list, /Task 2: Waiting on a director/);

// A second reading of the same floor moves nothing and rebuilds nothing.
const before = [shape(), ...S.bots.map(b => b.run)];
take({ ...structuredClone(feed), at: feed.at + 3 });
assert.deepEqual([shape(), ...S.bots.map(b => b.run)], before);
assert.ok(S.runs.includes(mender.run));

// A landing shows in its repository's own figures at once, though nothing on the floor has moved.
const { figuresOf } = await load('words');
const landed = structuredClone(feed);
landed.at += 4;
landed.forges[0].figures[0].value = '41';
take(landed);
assert.equal(shape(), before[0]);
assert.equal(figuresOf(feed.forges[0].storm)[0].value, '41');

// A session that ends frees its robot.
const ended = structuredClone(feed);
ended.at += 6;
for (const r of ended.runs) if (r.task === 3) Object.assign(r, { end: ended.at, outcome: 'opened', pr: 9 });
take(ended);
S.now = S.edge + 0.01;
for (let i = 0; i < 300; i++) sim(1 / 30);
assert.equal(mender.run, null);

// A session that starts now gets to its stop before its package does, and waits for it.
const started = structuredClone(ended);
started.at += 6;
started.runs.unshift({ ...feed.runs.find(r => r.task === 3), task: 4, start: started.at });
take(started);
S.now = S.edge + 0.01;
let waiting = 0;
let begun = null;
for (let i = 0; i < 1500 && !begun; i++) {
  sim(1 / 30);
  const b = working().find(b => b.run.task === 4);
  if (b.wait) waiting += 1;
  if (b.act) begun = b;
}
assert.ok(waiting > 30, 'the robot did not wait for its package');
const [x, y] = begun.job.p;
assert.ok(Math.hypot(x - begun.x, y - begun.y) < 1.2, 'the package is not at the stop its robot works at');

// Replayed at speed, no robot works on nothing, and none is left waiting for a package that never comes.
take(structuredClone(feed));
Object.assign(S, { live: false, playing: true, rate: 30 });
jump(S.since);
const eight = S.prs.find(p => p.pr === 8);
assert.equal(turnAt(eight, S.edge - 10).turn, 'director', 'its turn has not changed for half an hour');
assert.equal(turnAt(S.prs.find(p => p.pr === 7), S.edge - 125).turn, 'author', 'its first push had yet to come');
/* Six was closed without landing. It is on no list now, and it was here to be reviewed then. */
assert.doesNotMatch(list, /#6/);
const waited = new Map();
const reviewed = new Set();
let worked = 0;
while (S.now < S.edge) {
  S.now += (0.04 * S.rate) / 60;
  sim(0.032);
  sim(0.032);
  for (const b of working()) {
    assert.ok(during(b.run, S.now) || b.run.s <= S.now);
    if (b.act) {
      worked += 1;
      if (b.run.kind === 'review') reviewed.add(b.run.pr);
      assert.equal(b.job?.mode, 'bay', `${b.name} is working on nothing`);
    }
    waited.set(b, b.act ? 0 : (waited.get(b) || 0) + 0.064);
    assert.ok(waited.get(b) < 25, `${b.name} never got its package`);
  }
}
assert.ok(worked > 100);
assert.deepEqual([...reviewed].sort(), [5, 6, 7]);

// One that is closed while it is being read stays until its reader is done.
const shut = structuredClone(feed);
Object.assign(shut.prs.find(p => p.pr === 7), { turn: null, left: feed.at - 60 });
take(shut);
Object.assign(S, { live: true, rate: 1 });
jump(S.edge);
for (let i = 0; i < 300; i++) sim(1 / 30);
assert.ok(working().find(b => b.run.pr === 7).act, 'its package was taken away');
assert.match(everything()[0], /0 in review, 0 with their authors, 1 waiting on a director/);
