/* The working day: puts every package and robot where the feed says it is, and gets it there by belt, courier or tread. */
import { S, C, near, rnd, forgeOf, stormOf, lineOf } from './state.js';
import { BZ, SZ } from './chart.js';
import { during, hereAt, lead, liveTask, nodeOf, placeOf, reviewLine, soon, turnAt } from './feed.js';
import { heap } from './floor.js';
import { bot, doze, drive, face, fly, hand, hop, leave, onBelt, onto, park, ping, pose, runItem, runLinks, seat, send, ship } from './moves.js';
import { carry, runArm } from './robots.js';

const cap = t => t.charAt(0).toUpperCase() + t.slice(1);

/* A package keeps one marked stop for as long as it is at a station, and its robot works at that stop. */
export function berth(it, n) {
  if (!it.res || it.res.n !== n) {
    let k = 0;
    while (S.items.some(o => o !== it && !o.dead && o.res && o.res.n === n && o.res.k === k)) k++;
    it.res = { n, k };
  }
  return it.res.k;
}
export function spotOf(it, dt = 0) {
  const n = it.bay;
  const s = seat(n, n.robot ? berth(it, n) : n.bay.indexOf(it));
  const b = it.claim;
  const held = b && b.kind === 'rob' && b.act && b.act.phase === 'thinking';
  it.up = near(it.up || 0, b ? 1 : 0, 7, dt);
  it.lift = near(it.lift || 0, held ? 0.46 : 0, 5, dt);
  const square = Math.round((it.spin || 0) / (Math.PI / 2)) * (Math.PI / 2);
  it.spin = held ? (it.spin || 0) + dt * 1.1 : near(it.spin || 0, square, 6, dt);
  s[2] += 0.24 * it.up + it.lift;
  return s;
}
const docked = (it, n) => {
  if (!it || it.bay !== n || it.mode !== 'bay') return false;
  const s = seat(n, berth(it, n));
  return Math.hypot(it.p[0] - s[0], it.p[1] - s[1]) < 0.06;
};

/* What a session is doing is known only for now. In a replay a robot is simply at work. */
const actOf = r =>
  S.live && r.doing ? { phase: r.doing.phase, tool: r.doing.tool, since: r.doing.since } : { phase: 'active' };
/* A tool call can come and go between two feeds, so each thing seen is held long enough to be seen here. */
function perform(b, want, dt) {
  b.shown = (b.shown || 0) + dt;
  const o = b.act;
  if (!o || ((o.phase !== want.phase || o.tool !== want.tool) && b.shown > (o.phase === 'tool' ? 1.6 : 0.9))) {
    b.act = want;
    b.shown = 0;
  } else if (o.phase === want.phase && o.tool === want.tool) o.since = want.since;
}

/* ---- packages ---- */

function makePR(p) {
  const cub = S.slots.find(c => c.forge === p.forge && !c.pr);
  if (!cub) return null; // the floor is about to be laid out again with more room
  const it = { kind: 'pr', id: p.pr, data: p, col: p.col, line: lineOf(forgeOf(p.forge).storm), p: [cub.x, cub.y, 0.42] };
  Object.assign(it, { k: 1, sq: 1, t: 0, bay: null, cub, mode: 'rack', name: '#' + p.pr });
  cub.pr = it;
  S.items.push(it);
  return it;
}
function makeTask(t) {
  const line = lineOf(t.storm);
  const e = line.at[line.entry];
  const it = { kind: 'task', id: t.task, data: t, col: t.col, line, p: [e.x - 1.3, e.y, BZ + SZ / 2], k: 0 };
  Object.assign(it, { sq: 1, t: 0, bay: null, mode: 'free', name: 'Task ' + t.task });
  const q = S.piles.find(q => q.id === t.storm);
  if (q && q.count) {
    it.p = heap(q, q.count);
    it.k = 1;
  }
  S.items.push(it);
  return it;
}
const settleAt = (it, n) => {
  it.line = n.line;
  park(it, n);
  it.k = 1;
  it.p = spotOf(it);
};
const freeDock = s => S.docks[s].find(d => !S.items.some(i => i.dock === d)) || S.docks[s][0];

const rack = it => {
  it.leaving = false;
  ship(it, [it.cub.x, it.cub.y, 0.42], () => {
    it.mode = 'rack';
    it.t = 0;
    S.tower.sig = 1;
  });
};
/* The press at the end of a landing belt, and the hop into trunk. */
function press(it) {
  const n = it.bay;
  const t = forgeOf(it.data.forge).trunk;
  if (n.bay[0] !== it) return;
  n.busy = it.t > 0.5 && it.t < 2.1;
  if (n.ram > 0.8) it.sq = 0.32;
  if (it.t <= 2.4) return;
  ship(it, [t.x, t.y, 2], () =>
    hop(it, [t.x, t.y, 0.5], 0.35, 0, () => {
      t.g = 1;
      it.dead = true;
      it.cub.pr = null;
      S.lookUp = 1.6;
      S.tower.sig = 1;
    }));
  it.sq = 0.32;
}
function closeTask(it) {
  const c = S.closers[it.data.storm];
  leave(it);
  hop(it, [c.x, c.y, 0.4], 0.9, 2.6, () => {
    c.g = 1;
    it.dead = true;
  });
}

/* Sends whatever is at rest to where the feed says it should be. */
function steer(it) {
  if ((it.claim && it.kind === 'task') || !/bay|rack|dock|free/.test(it.mode)) return;
  const d = it.data;
  if (it.kind === 'task') {
    let at = nodeOf(d, S.now);
    if (at === 'closed') {
      /* A merged task passes the burn-in step on its way out. */
      const burnin = d.merged != null && it.line.at.burnin;
      if (!burnin || (it.bay === burnin && it.t > 2.5)) return closeTask(it);
      at = 'burnin';
    }
    if (!it.bay || it.bay.id !== at) send(it, it.line, at);
    return;
  }
  if (it.leaving) {
    if (it.bay && it.t > 1.2) rack(it);
    return;
  }
  const at = placeOf(d, S.now);
  const rev = reviewLine(d, S.now);
  if (at === 'land') {
    const land = lineOf(rev.storm + ' landing');
    if (it.line.form === 'landing' && it.bay) return press(it);
    const e = land.at[land.entry];
    return ship(it, [e.x - 1.3, e.y, BZ + SZ / 2], () => onto(it, land, 'readiness'));
  }
  if (at === 'gone') {
    leave(it);
    it.mode = 'wait';
    it.cub.pr = null;
    it.dead = true;
    return;
  }
  if (at === 'review') {
    if (it.bay && it.line === rev) return;
    const e = rev.at[rev.entry];
    return ship(it, [e.x - 1.3, e.y, BZ + SZ / 2], () => onto(it, rev, 'review'));
  }
  if (it.claim) return;
  if (S.docks[at]) {
    if (it.mode === 'dock') return;
    const dock = freeDock(at);
    ship(it, dock, () => {
      it.mode = 'dock';
      it.t = 0;
    });
    it.dock = dock;
    return;
  }
  if (it.mode === 'rack') return;
  if (it.bay && it.line.form === 'review') {
    /* Reviewed: it shows which way it went for a moment, then goes back to its slot at the forge. */
    const n = it.line.at[turnAt(d, S.now).turn === 'director' ? 'posted' : 'follow_up'];
    const s = seat(n, n.bay.length);
    leave(it);
    it.leaving = true;
    return hop(it, s, 0.7, 1.1, () => park(it, n));
  }
  rack(it);
}

/* ---- the piles of work nobody has started ---- */

function stock(q, dt, atOnce) {
  const s = q.storm.queued || { ready: 0, waiting: 0, blocked: 0 };
  const want = ['blocked', 'waiting', 'ready'].flatMap(is => Array(s[is]).fill(is));
  q.count = want.length;
  want.length = Math.min(want.length, 60); // ten high is plenty; the label has the number
  for (let i = 0; i < Math.max(want.length, q.box.length); i++) {
    const b = (q.box[i] ??= { k: 0, fall: 0, v: 0, live: false, tilt: Math.sin(i * 7.3) * 0.07 });
    if (want[i]) {
      if (!b.live) Object.assign(b, { live: true, k: 1, v: 0, fall: atOnce ? 0 : 5 + (i % 3) });
      b.is = want[i];
    } else if (b.live) {
      b.live = false;
      if (atOnce) b.k = 0;
    }
    if (!b.live) b.k = near(b.k, 0, 8, dt);
    if (b.fall > 0) {
      b.v += 26 * dt;
      b.fall = Math.max(0, b.fall - b.v * dt);
    }
  }
}

/* ---- robots ---- */

const stationOf = r => lineOf(r.storm).at[r.kind];
export const itemFor = r =>
  S.items.find(i =>
    r.kind === 'review' ? i.kind === 'pr' && i.id === r.pr && i.data.forge === r.forge
    : i.kind === 'task' && i.id === r.task && i.data.storm === r.storm);
const headOf = id => S.bots.find(b => b.kind === 'lead' && b.storm.id === id);

function assign() {
  for (const r of S.runs) {
    if (!during(r, S.now) || S.bots.some(b => b.run === r)) continue;
    const l = lineOf(r.storm);
    if (!l) continue;
    let b = S.bots.find(b => b.s === l && !b.run && (b.kind === 'rob' || b.kind === 'spot'));
    if (!b) {
      /* More sessions than the storm says it has room for: they are running all the same. */
      b = bot('', l.form === 'review' ? 'spot' : 'rob', l, l.ox + rnd(-0.8, 6), l.topY + 1.2, 'asleep');
      b.extra = true;
      S.bots.push(b);
    }
    Object.assign(b, { run: r, step: 1, leg: 0, job: null, state: 'idle' });
  }
}
const roleOf = r =>
  cap(r.label) + (r.kind === 'review' ? ' on #' + r.pr : r.kind === 'work' ? ' on task ' + r.task : ' following up on task ' + r.task);

function finish(b) {
  const { job, run } = b;
  if (job) {
    job.claim = null;
    if (b.hold) {
      job.mode = 'free';
      job.p = hand(b);
    }
  }
  Object.assign(b, { act: null, wait: false, run: null, job: null, step: 0, leg: 0, hold: null, spin: 0 });
  if (!S.playing || run.kind !== 'review' || !run.outcome) return;
  /* A verdict goes by way of the forge to whichever storm wrote the change. */
  const col = run.outcome === 'approve' ? C.green : C.red;
  const p = S.prs.find(p => p.pr === run.pr && p.forge === run.forge);
  ping(b, S.tower, col);
  const head = p && p.owner && headOf(p.owner);
  if (head) ping(S.tower, head, col);
}
function goHome(b, dt) {
  const [x, y] = b.home;
  if (Math.hypot(x - b.x, y - b.y) > 0.5) {
    b.state = 'idle';
    pose(b, 1.25, 0.45, 0.75, dt);
    if (drive(b, x, y, dt, 5)) b.leg = 0;
    return;
  }
  b.state = 'asleep';
  if (b.extra) b.gone = true;
}
/* Several agents can read one pull request at once; each after the first stands a little further along. */
function standAt(b) {
  const n = stationOf(b.run);
  const it = itemFor(b.run);
  const beside = it ? S.bots.filter(o => o.run && o !== b && itemFor(o.run) === it && o.run.key < b.run.key).length : 0;
  return [seat(n, it ? berth(it, n) : 0)[0] + beside * 1.15, n.y + (b.kind === 'rob' ? 1.02 : 1.3)];
}
function worker(b, dt) {
  if (!b.run) return goHome(b, dt);
  const n = stationOf(b.run);
  const it = itemFor(b.run);
  const [x, y] = standAt(b);
  b.wait = false;
  if (b.step === 1) {
    b.state = 'tool';
    b.act = null;
    b.neck = near(b.neck, 0.5, 3, dt);
    pose(b, 1.3, 0.5, 0.85, dt);
    if (drive(b, x, y, dt, 5)) b.step = 2;
    return;
  }
  if (Math.hypot(x - b.x, y - b.y) > 0.7) {
    b.step = 1;
    b.leg = 0;
    return;
  }
  b.x = near(b.x, x, 8, dt);
  b.y = near(b.y, y, 8, dt);
  b.state = 'work';
  const facing = face(b, -Math.PI / 2, dt, 5);
  /* No package at the stop, no work. */
  if (!docked(it, n)) {
    b.act = null;
    b.wait = true;
    b.neck = near(b.neck, 0.6, 3, dt);
    pose(b, 1.25, 0.45, 0.75, dt);
    return;
  }
  b.job = it;
  it.claim = b;
  if (!facing || Math.abs(b.x - x) > 0.05) {
    b.act = null;
    return;
  }
  perform(b, actOf(b.run), dt);
  const ph = b.act.phase;
  if (b.kind === 'spot') b.neck = near(b.neck, ph === 'tool' ? 0.42 : ph === 'waiting' ? 0.8 : 0.6, 4, dt);
  else if (ph === 'thinking') pose(b, 1.4, 1.02, 1.12, dt, 5);
  else if (ph === 'waiting') pose(b, 1.12, 0.8, 0.66, dt, 4);
  else pose(b, 1.16, 1.02, 0.66, dt, 6);
}

/* A storm's head, or a session above every storm. It has no package; it is up, at work, napping, or not there. */
function director(b, session, dt) {
  if (!session) {
    b.act = null;
    b.state = 'asleep';
    return;
  }
  const doing = S.live && session.doing ? session.doing : { phase: 'idle' };
  if (doing.phase === 'idle') {
    b.act = null;
    doze(b, dt);
    return;
  }
  b.idle = 0;
  b.state = 'work';
  perform(b, { ...doing }, dt);
  b.neck = near(b.neck, doing.phase === 'tool' ? 0.3 : 0.5, 3, dt);
}
function staff() {
  const up = S.bots.filter(b => b.kind === 'flier');
  S.overseers.forEach((o, i) => {
    let b = up[i];
    if (!b) {
      b = bot('', 'flier', { id: '', col: C.gold }, S.perch.x + (i % 3) * 5.2, S.perch.y + Math.floor(i / 3) * 3.4);
      S.bots.push(b);
    }
    b.session = o;
    b.name = cap(o.label) + (S.overseers.length > 1 ? ' ' + (i + 1) : '');
  });
  for (const b of up.slice(S.overseers.length)) b.gone = true;
}

const building = a =>
  S.bots.filter(b => b.run && b.act && b.act.phase === 'tool' && b.act.tool === 'build' && b.job && b.job.bay === a.n);
function tend(a, dt) {
  const q = building(a);
  a.b = q.length ? q[Math.floor(S.time / 3.4) % q.length] : null;
  runArm(a, a.b ? [a.b.job.p[0], a.b.job.p[1], a.b.job.p[2] + SZ / 2] : null, dt);
}

/** Straight to a minute, with nothing in between: used on load, by the slider, and after the floor is laid out again. */
export function jump(t) {
  S.now = t;
  S.items = [];
  S.links = [];
  S.flights.length = 0;
  for (const q of S.piles) {
    q.box = [];
    stock(q, 0, true);
  }
  for (const c of S.slots) c.pr = null;
  for (const n of S.nodes) {
    n.bay = [];
    n.busy = false;
  }
  for (const c of S.couriers) Object.assign(c, { job: null, x: c.dock[0], y: c.dock[1], h: 0.95 });
  for (const p of S.prs) {
    if (!hereAt(p, t)) continue;
    const it = makePR(p);
    const at = placeOf(p, t);
    if (!it) continue;
    if (at === 'review') settleAt(it, reviewLine(p, t).at.review);
    else if (S.docks[at]) {
      it.dock = freeDock(at);
      it.p = [...it.dock];
      it.mode = 'dock';
    }
  }
  for (const k of S.tasks) if (liveTask(k, t) && lineOf(k.storm)) settleAt(makeTask(k), lineOf(k.storm).at[nodeOf(k, t)]);
  S.bots = S.bots.filter(b => !b.extra);
  for (const b of S.bots) {
    Object.assign(b, { run: null, job: null, hold: null, step: 0, spin: 0, leg: 0, sig: 0 });
    if (b.kind === 'rob' || b.kind === 'spot') {
      Object.assign(b, { x: b.home[0], y: b.home[1], state: 'asleep', on: 0, pole: 0.8, droop: 0 });
    }
  }
  staff();
  assign();
  for (const b of S.bots) {
    if (!b.run) continue;
    [b.x, b.y] = standAt(b);
    Object.assign(b, { on: 1, pole: 2.05, a: -Math.PI / 2, step: 2 });
  }
  for (let i = 0; i < 45; i++) sim(1 / 30);
}

export function sim(dt) {
  S.time += dt;
  S.lookUp = Math.max(0, S.lookUp - dt);
  for (const b of S.bins) b.g = Math.max(0, b.g - dt * 2.6);
  for (const l of S.lines) l.run += dt * 2.1;
  for (const n of S.nodes) {
    n.g = Math.max(0, n.g - dt * 1.8);
    if (!n.press) continue;
    n.ram = near(n.ram, n.busy ? (Math.sin(S.time * 5) > 0 ? 1 : 0.15) : 0, 14, dt);
    if (!n.bay.length) n.busy = false;
  }
  for (const p of S.prs) if (hereAt(p, S.now) && !S.items.some(i => i.data === p)) makePR(p);
  for (const t of S.tasks)
    if (liveTask(t, S.now) && lineOf(t.storm) && !S.items.some(i => i.data === t)) makeTask(t);
  staff();
  for (const b of S.bots) if (b.run && (!during(b.run, S.now) || !S.runs.includes(b.run))) finish(b);
  assign();
  for (const it of [...S.items]) {
    runItem(it, dt);
    steer(it);
  }
  for (const q of S.piles) stock(q, dt);
  for (const a of S.arms) tend(a, dt);
  for (const c of S.couriers) fly(c, dt);
  runLinks(dt);
  for (const o of [...S.bots, S.tower]) o.sig = Math.max(0, (o.sig || 0) - dt * 0.8);
  S.items = S.items.filter(i => !i.dead);

  for (const r of S.bots) {
    r.blink -= dt;
    if (r.blink < -0.13) r.blink = rnd(2, 6);
    if (r.kind === 'rob' || r.kind === 'spot') {
      worker(r, dt);
      if (!r.run) r.act = null;
      r.name = r.run ? roleOf(r.run) : 'Free slot';
    } else if (r.kind === 'lead') {
      const head = stormOf(r.storm.id)?.head;
      director(r, head, dt);
      r.name = head ? `${cap(head.label)} of ${r.storm.id}` : `Head of ${r.storm.id}`;
    } else {
      director(r, r.session, dt);
      r.h = 0.5 + Math.sin(S.time * 0.9 + r.ph) * 0.08;
    }
    carry(r, dt);
    const down = r.state === 'asleep';
    r.pole = near(r.pole, down ? 0.8 : 2.05, 4, dt);
    r.on = near(r.on, down ? 0 : 1, 6, dt);
    r.look = near(r.look, S.lookUp > 0 && !down ? 1 : 0, 5, dt);
    r.droop = near(r.droop, r.state === 'nap' ? 1 : 0, 3, dt);
    if (r.kind !== 'flier') r.h = near(r.h, onBelt(r) ? BZ : 0, 12, dt);
    if (down) {
      pose(r, 0.68, 0.3, 0.36, dt, 4);
      r.neck = near(r.neck, 0, 4, dt);
    }
  }
  S.bots = S.bots.filter(b => !b.gone);
  keepApart(dt);
}

function keepApart(dt) {
  for (let i = 0; i < S.bots.length; i++)
    for (let j = i + 1; j < S.bots.length; j++) {
      const a = S.bots[i];
      const b = S.bots[j];
      if (a.kind === 'flier' || b.kind === 'flier' || a.s !== b.s) continue;
      const dx = b.x - a.x;
      const dy = b.y - a.y;
      const d = Math.hypot(dx, dy) || 0.01;
      if (d >= 1.2) continue;
      const fixed = q => q.state === 'asleep' || (q.run && q.step === 2);
      const push = ((1.2 - d) * Math.min(1, dt * 4)) / d;
      if (!fixed(a)) {
        a.x -= dx * push;
        a.y -= dy * push;
      }
      if (!fixed(b)) {
        b.x += dx * push;
        b.y += dy * push;
      }
    }
}
