/* How things get about: packages ride belts and hop between them, couriers carry them between islands, robots drive. */
import { S, near, rnd, wrap } from './state.js';
import { BZ, SZ, road, walk } from './chart.js';
import { spotOf } from './shift.js';
import { topOf } from './robots.js';

/** Where the k-th package at a step sits. A step that work passes through keeps its waiting packages beside the belt. */
export const seat = (n, k) =>
  n.leaf
    ? [n.x + (k % n.slots) * n.pitch, n.y, BZ + SZ / 2 + Math.floor(k / n.slots) * SZ * 1.03]
    : [n.x - (k % 3) * 0.72 + 0.1, n.y - 1, BZ + SZ / 2 + Math.floor(k / 3) * SZ * 1.03];

/* ---- packages ---- */

export function leave(it) {
  if (it.bay) it.bay.bay = it.bay.bay.filter(o => o !== it);
  Object.assign(it, { bay: null, claim: null, res: null, up: 0, t: 0, sq: 1 });
}
export function hop(it, to, d, arc, then) {
  Object.assign(it, { mode: 'hop', a: [...it.p], b: to, u: 0, d, arc, then });
}
export function park(it, n) {
  Object.assign(it, { mode: 'bay', bay: n, t: 0 });
  n.bay.push(it);
}
/** Has a courier take a package to a point, whichever is nearest and free. */
export function ship(it, to, then) {
  leave(it);
  it.dock = null;
  it.mode = 'wait';
  S.flights.push({ it, to, then });
}
const roads = (line, path) => {
  const pts = [];
  for (let i = 0; i + 1 < path.length; i++) pts.push(...road(line, path[i], path[i + 1]));
  return pts;
};
/** Puts a package that is at a belt's entry onto the belt, bound for a step. */
export function onto(it, line, dest) {
  const e = line.at[line.entry];
  Object.assign(it, { line, mode: 'belt', hold: 0, held: 0 });
  it.pts = [[e.x, e.y, line.entry], ...roads(line, walk(line, line.entry, dest) || [line.entry])];
}
/** The only way along a chart: by its declared edges, or back to its entry for another sweep. */
export function send(it, line, dest) {
  const from = it.line === line && it.bay && !it.bay.leaf ? walk(line, it.bay.id, dest) : null;
  leave(it);
  if (from) {
    const n = line.at[from[0]];
    it.mode = 'belt';
    it.pts = [[n.x + 0.75, n.y - 1], [n.x + 0.75, n.y], ...roads(line, from)];
    return;
  }
  const e = line.at[line.entry];
  const far = Math.hypot(it.p[0] - e.x, it.p[1] - e.y);
  hop(it, [e.x - 1.3, e.y, BZ + SZ / 2], 0.55 + far * 0.055, 1.6 + far * 0.13, () => onto(it, line, dest));
}

function ride(it, dt) {
  if (it.hold > 0) {
    it.hold -= dt;
    return;
  }
  const q = it.pts[0];
  if (!q) return;
  const dx = q[0] - it.p[0];
  const dy = q[1] - it.p[1];
  const d = Math.hypot(dx, dy);
  const v = 3.2 * dt;
  it.p[2] = near(it.p[2], BZ + SZ / 2, 9, dt);
  /* Keep a gap. Where two packages block each other at a merge, the older one goes first. */
  let stop = false;
  for (const o of S.items) {
    if (o === it || o.line !== it.line || o.mode !== 'belt' || !o.pts.length) continue;
    const ox = o.p[0] - it.p[0];
    const oy = o.p[1] - it.p[1];
    if (Math.hypot(ox, oy) >= 0.86) continue;
    const ahead = ox * dx + oy * dy > 0.02 * d;
    const mutual = -ox * (o.pts[0][0] - o.p[0]) - oy * (o.pts[0][1] - o.p[1]) > 0;
    if ((ahead && !mutual) || ((mutual || Math.abs(ox) + Math.abs(oy) < 0.05) && o.id < it.id)) stop = true;
  }
  it.held = stop ? (it.held || 0) + dt : Math.max(0, (it.held || 0) - dt * 2);
  if (stop && it.held < 4) return;
  if (d > v) {
    it.p[0] += (dx / d) * v;
    it.p[1] += (dy / d) * v;
    return;
  }
  it.p[0] = q[0];
  it.p[1] = q[1];
  it.pts.shift();
  const n = q[2] && it.line.at[q[2]];
  if (!n) return;
  if (!it.pts.length) return park(it, n);
  n.g = 1;
  it.hold = n.id === 'wait_quiet' ? 1.6 : 0.4;
}
export function runItem(it, dt) {
  it.k = near(it.k, 1, 6, dt);
  if (it.mode === 'rack' || it.mode === 'dock') it.t += dt;
  else if (it.mode === 'belt') ride(it, dt);
  else if (it.mode === 'hop') {
    it.u = Math.min(1, it.u + dt / it.d);
    const e = it.u * it.u * (3 - 2 * it.u);
    for (let i = 0; i < 3; i++) it.p[i] = it.a[i] + (it.b[i] - it.a[i]) * e;
    it.p[2] += Math.sin(Math.PI * e) * it.arc;
    if (it.u >= 1) {
      it.mode = '';
      it.then();
    }
  } else if (it.mode === 'bay') {
    it.t += dt;
    const s = spotOf(it, dt);
    for (let i = 0; i < 3; i++) it.p[i] = near(it.p[i], s[i], 7, dt) - (i === 2 && it.sq < 1 ? (1 - it.sq) * 0.03 : 0);
  }
}

/* ---- couriers ---- */

export function fly(c, dt) {
  const cruise = 3.3 + c.i * 0.38;
  if (!c.job && S.flights.length) {
    const far = q => Math.hypot(q.x - S.flights[0].it.p[0], q.y - S.flights[0].it.p[1]);
    const idle = S.couriers.filter(q => !q.job).sort((a, b) => far(a) - far(b));
    if (idle[0] === c) c.job = S.flights.shift();
  }
  const f = c.job;
  const to = f ? (f.held ? f.to : f.it.p) : c.dock;
  const gap = Math.hypot(to[0] - c.x, to[1] - c.y);
  const z = gap > 1.1 ? cruise : f ? to[2] + 0.62 : 0.95;
  if (f && gap < 0.16 && Math.abs(c.h - z) < 0.12) {
    if (!f.held) {
      f.held = true;
      f.it.mode = 'air';
    } else {
      f.it.p = [...f.to];
      f.it.mode = '';
      c.job = null;
      f.then();
    }
  }
  const dx = to[0] - c.x;
  const dy = to[1] - c.y;
  /* Up before along: it only creeps until it has cleared the robots. */
  const low = c.h < cruise - 0.9 && gap > 1.1;
  const v = Math.min(14, gap * 4) * (low ? 0.12 : 1) * dt;
  if (gap > 0.01) {
    c.x += (dx / gap) * Math.min(v, gap);
    c.y += (dy / gap) * Math.min(v, gap);
  }
  if (gap > 1) c.a += wrap(Math.atan2(dy, dx) - c.a) * Math.min(1, dt * 5);
  c.h = near(c.h, z, 4.5, dt);
  c.v = near(c.v || 0, Math.min(1, gap / 3), 4, dt);
  if (f && f.held && f.it.mode === 'air') f.it.p = [c.x, c.y, c.h - 0.62];
}

/* ---- messages ---- */

export const tipOf = o => o.tip || [o.x, o.y, topOf(o)];
/** Sends a pulse from a to b. */
export function ping(a, b, col) {
  if (!a || !b || a === b) return;
  S.links.push({ a, b, col, t: 0 });
  a.sig = 1;
}
export function runLinks(dt) {
  for (const l of S.links) {
    const was = l.t;
    l.t += dt / 1.25;
    if (was < 1 && l.t >= 1) {
      l.b.sig = 1;
      l.b.idle = 0;
    }
  }
  S.links = S.links.filter(l => l.t < 1.75);
}

/* ---- robots ---- */

/** kind: rob works on tasks, spot reads pull requests, lead heads a storm, flier watches over all of them. */
export const bot = (name, kind, s, x, y, state = 'idle') => ({
  name, kind, s, state, x, y,
  home: [x, y], a: -Math.PI / 2, step: 0, wait: false, leg: 0, run: null, job: null, hold: null, act: null,
  c: 1.3, hx: 0.5, hz: 0.8, pole: state === 'asleep' ? 0.8 : 2.05, neck: 0.4, h: 0, k: 1, spin: 0,
  on: state === 'asleep' ? 0 : 1, look: 0, blink: rnd(1, 5), ph: rnd(0, 6), sig: 0, idle: 0, droop: 0,
});
export function face(r, a, dt, k = 3.4) {
  const d = wrap(a - r.a);
  r.a += Math.sign(d) * Math.min(Math.abs(d), k * dt);
  return Math.abs(d) < 0.12;
}
/** Drives towards a point, round whatever stands in the way. True once there. */
export function drive(r, tx, ty, dt, speed = 2.7) {
  r.leg += dt;
  let dx = tx - r.x;
  let dy = ty - r.y;
  const d = Math.hypot(dx, dy);
  if (d < 0.2 || r.leg > 14) {
    r.leg = 0;
    return true;
  }
  let hit = null;
  let nearest = 1;
  for (const o of S.obstacles) {
    const t = ((o[0] - r.x) * dx + (o[1] - r.y) * dy) / (d * d);
    if (t < 0.01 || t > nearest || Math.hypot(tx - o[0], ty - o[1]) < o[2]) continue;
    if (Math.hypot(r.x + dx * t - o[0], r.y + dy * t - o[1]) < o[2]) {
      nearest = t;
      hit = o;
    }
  }
  if (hit) {
    const a = Math.atan2(r.y - hit[1], r.x - hit[0]);
    const b = Math.atan2(ty - hit[1], tx - hit[0]);
    const w = a + Math.sign(wrap(b - a) || 1) * 0.8;
    dx = hit[0] + Math.cos(w) * (hit[2] + 0.45) - r.x;
    dy = hit[1] + Math.sin(w) * (hit[2] + 0.45) - r.y;
  }
  const e = Math.atan2(dy, dx);
  face(r, e, dt, 5);
  const off = Math.abs(wrap(e - r.a));
  if (off < 0.8) {
    const v = speed * Math.min(1, 0.35 + d) * (1 - off);
    r.x += Math.cos(r.a) * v * dt;
    r.y += Math.sin(r.a) * v * dt;
  }
  return false;
}
export const hand = r => [r.x + Math.cos(r.a) * r.hx, r.y + Math.sin(r.a) * r.hx, r.hz + r.h];
export function pose(r, c, hx, hz, dt, k = 5) {
  r.c = near(r.c, c, k, dt);
  r.hx = near(r.hx, hx, k, dt);
  r.hz = near(r.hz, hz, k, dt);
}
/** Up with nothing to do. After two seconds of it, a nap. */
export function doze(r, dt) {
  r.idle += dt;
  r.state = r.idle > 2 ? 'nap' : 'idle';
  const breath = Math.sin(S.time * 1.6 + r.ph);
  pose(r, r.state === 'nap' ? 1.02 + breath * 0.05 : 1.25, 0.4, r.state === 'nap' ? 0.5 : 0.75, dt, 2.5);
  r.neck = near(r.neck, (r.kind === 'lead' ? 0.1 : 0.22) + breath * 0.04, 2, dt);
}
const M = 0.6;
export const onBelt = r =>
  S.lines.some(l =>
    l.belts.some(b =>
      r.x > Math.min(b[0], b[2]) - M && r.x < Math.max(b[0], b[2]) + M &&
      r.y > Math.min(b[1], b[3]) - M && r.y < Math.max(b[1], b[3]) + M));
