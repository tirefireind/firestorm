/* The robots: how each one is built, how it holds itself in each state, and the tool it has out. */
import { S, C, hex, near, rnd } from './state.js';
import { I, RX, RY, RZ, SC, T, bar, box } from './boxes.js';

const PALE = hex('#fffdf5');
const INK = hex('#24223a');
const HOT = hex('#ff8a3c');
export const PAPER = hex('#fbf7ea');

const { PI, sin, cos, abs, floor, hypot, max, min } = Math;
/** How far through its cycle something is, 0 to 1, at f cycles a second. */
const saw = (t, f) => (((t * f) % 1) + 1) % 1;
/** A hammer's stroke: up slowly, down fast, then a rest. */
const swing = p => (p < 0.62 ? sin(((p / 0.62) * PI) / 2) : p < 0.74 ? 1 - (p - 0.62) / 0.12 : 0);

/* ---- holding themselves ---- */

/* Where the tool hand goes, how the head follows, and how far along the stroke is, for each sort of work. */
function wield(kind, t) {
  if (kind === 'read') {
    const p = saw(t, 0.55);
    const q = p < 0.86 ? p / 0.86 : 1 - (p - 0.86) / 0.14;
    return { x: 0.7, z: 1.32, y: 0, yaw: -0.36 + 0.72 * q, pitch: 0.12, q, line: floor(t * 0.55) % 3 };
  }
  if (kind === 'search') {
    const q = sin(t * 2);
    return { x: 0.95, z: 1.42, y: q * 0.34, yaw: q * 0.34, pitch: 0.36, q };
  }
  if (kind === 'edit') {
    const y = sin(t * 1.7);
    return { x: 0.93 + 0.05 * sin(t * 9), z: 1.2 + 0.05 * abs(sin(t * 13)), y: 0.2 * y, yaw: 0.16 * y, pitch: 0.36, q: 0 };
  }
  if (kind === 'shell') return { x: 0.72, z: 1.14 + 0.1 * max(0, sin(t * 15)), y: 0, yaw: 0.1 * sin(t * 1.3), pitch: 0.3, q: 0 };
  /* The station's arm does the building. The robot holds the package and watches the arm go round. */
  if (kind === 'build') return { x: 0.92, z: 1.22, y: 0, yaw: 0.13 * sin(t * 2.1), pitch: 0.3, q: 0 };
  const test = kind === 'test';
  const p = saw(t, test ? 1.25 : 0.8);
  const q = swing(p);
  const hit = p > 0.72 && p < (test ? 0.9 : 0.98);
  return test
    ? { x: 0.9 - 0.35 * q, z: 1.2 + 0.72 * q, y: 0, yaw: 0, pitch: 0.26 - 0.34 * q, q, hit }
    : { x: 0.9, z: 1.16 + 0.46 * q, y: 0, yaw: 0, pitch: 0.24 - 0.2 * q, q, hit };
}

const pose = (yaw, pitch, roll, up) => ({ yaw, pitch, roll, up });
/* The head and neck in each state of the session. Thinking is the only one that waggles from side to side. */
const MOODS = {
  waiting: t => pose(0.12 * sin(t * 0.7), -0.34, 0, 0.04),
  thinking: t => pose(0.2 * sin(t * 1.6), 0.03, 0.3 * (0.55 + 0.45 * sin(t * 0.8)) * sin(t * 4.2), 0.1 * sin(t * 2.1)),
  responding: t => pose(0.1 * sin(t * 1.9), 0.1 * sin(t * 7), 0, 0.03 * sin(t * 7)),
  compacting: t => pose(0, 0.3, 0.05 * sin(t * 22), -0.42 - 0.12 * sin(t * 3)),
  retrying: t => pose(0.3 * sin(t * 2.6), -0.16, 0.12, 0),
  failed: () => pose(0.2, 0.62, 0.2, -0.5),
};
function mood(r) {
  const { phase, tool } = r.act || {};
  const t = S.time + r.ph;
  if (MOODS[phase]) return MOODS[phase](t);
  if (phase !== 'tool') return pose(0, 0, 0, 0);
  const w = wield(tool, t);
  return pose(w.yaw, w.pitch, 0, tool === 'test' || tool === 'send' ? 0.1 * w.q : 0);
}
/** Eases a robot from one mood to the next, and scales its tools in and out of its hand. */
export function carry(r, dt) {
  const to = mood(r);
  r.M ??= pose(0, 0, 0, 0);
  for (const i in r.M) r.M[i] = near(r.M[i], to[i], 14, dt);
  const want = r.act && r.act.phase === 'tool' && r.act.tool !== 'build' ? r.act.tool : null;
  if (want && (!r.wt || (r.wk || 0) < 0.08)) r.wt = want;
  const out = want && want === r.wt ? 1 : 0;
  r.wk = near(r.wk || 0, out, 9, dt);
  if (!out && r.wk < 0.02) r.wt = null;
  r.arm = near(r.arm || 0, r.wt ? 1 : 0, 9, dt);
}

/** The height of the top of a robot, where its signs hang. */
export const topOf = r =>
  r.h + (r.kind === 'rob' ? r.pole + 1 : r.kind === 'spot' ? 2.05 : r.kind === 'lead' ? 3.05 : 2.1);
const headAt = (h, r) => (r.M ? RX(RY(RZ(h, r.M.yaw), r.M.pitch), r.M.roll) : h);

/* ---- tools ---- */

/* A tool is drawn in a frame whose origin is the hand, with +x away from the robot. */
const TOOLS = {
  read(m, t, w) {
    m = RY(m, -0.16);
    for (const q of [-1, 1]) {
      const p = RZ(T(m, 0.1, 0, 0.16), q * 0.34);
      box(p, 0, q * 0.33, 0, 0.045, 0.64, 0.8, PALE, 0.35);
      for (const f of [-1, 1]) {
        box(p, f * 0.03, q * 0.33, 0.27, 0.02, 0.46, 0.13, INK);
        for (let i = 0; i < 3; i++) {
          const on = f < 0 && i === w.line;
          box(p, f * 0.03, q * 0.33, 0.09 - i * 0.14, 0.02, 0.48 - 0.1 * ((i + (q > 0)) % 2), 0.055, on ? C.cyan : C.mid, on ? 1 : 0);
        }
      }
    }
    const u = saw(t, 0.275);
    if (u < 0.22) box(RZ(T(m, 0.1, 0, 0.16), 1.2 - (2.4 * u) / 0.22), 0, 0.33, 0, 0.03, 0.62, 0.76, PALE, 0.35);
  },
  search(m, t, w, col) {
    box(m, 0, 0, 0.1, 0.13, 0.13, 0.36, C.dark);
    box(m, 0.04, 0, 0.3, 0.34, 0.42, 0.2, col);
    box(m, 0.04, 0, 0.19, 0.22, 0.32, 0.05, C.spot, 1);
    box(m, 0.04, 0, -0.03, 0.05, 0.72, 0.4, C.spot, 1, 1, 0.4);
    box(m, 0.04, 0, -0.24, 0.09, 0.78, 0.05, PALE, 1);
  },
  edit(m, t, w, col) {
    const p = RY(m, 0.42);
    box(p, 0, 0, 0.26, 0.2, 0.2, 0.66, col);
    box(p, 0, 0, 0.62, 0.26, 0.26, 0.12, C.dark);
    box(p, 0, 0, -0.16, 0.08, 0.08, 0.16, C.light);
    box(p, 0, 0, -0.27, 0.2, 0.2, 0.13, HOT, 1);
    sparks(6, t, 2.6, 0.37, (u, a, i) => {
      const d = 0.16 + 0.62 * u;
      const k = 0.12 * (1.2 - u);
      box(m, -0.1 + cos(a) * d, sin(a) * d, -0.15 + 0.8 * u - 0.9 * u * u, k, k, k, i % 2 ? C.spot : HOT, 1);
    });
  },
  test(m, t, w, col) {
    const p = RY(m, 0.12 - w.q * 1.05);
    box(p, 0.16, 0, 0.02, 0.62, 0.1, 0.1, C.dark);
    box(p, 0.46, 0, 0.02, 0.3, 0.62, 0.34, C.light);
    for (const q of [-1, 1]) box(p, 0.46, q * 0.3, 0.02, 0.34, 0.1, 0.38, col);
    if (!w.hit) return;
    for (let i = 0; i < 6; i++) {
      const a = (i * PI) / 3 + 0.3;
      box(RZ(T(m, 0.44 + cos(a) * 0.5, sin(a) * 0.5, -0.12), a), 0, 0, 0, 0.24, 0.06, 0.06, C.spot, 1);
    }
  },
  send(m, t, w, col) {
    box(m, 0, 0, 0.24, 0.16, 0.16, 0.3, C.dark);
    box(m, 0, 0, 0.42, 0.28, 0.28, 0.12, col);
    box(m, 0, 0, 0.02, 0.6, 0.6, 0.14, C.light);
    box(m, 0, 0, -0.07, 0.52, 0.52, 0.06, C.red);
    if (!w.hit) return;
    for (const q of [-1, 1]) {
      box(m, q * 0.48, 0, -0.1, 0.07, 0.8, 0.05, C.red, 1);
      box(m, 0, q * 0.48, -0.1, 0.8, 0.07, 0.05, C.red, 1);
    }
  },
};
function sparks(n, t, f, gap, draw) {
  for (let i = 0; i < n; i++) draw(saw(t + (i * gap) / f, f), i * 2.4 + floor(t * f + i * gap) * 1.7, i);
}
function drawTool(m, kind, t, size, col) {
  if (TOOLS[kind] && size > 0.04) TOOLS[kind](SC(m, size), t, wield(kind, t), col);
}
/* The shell is a fold-out desk, so it hangs off the body and not the hand. */
function drawDesk(m, x, z, t, size, col) {
  if (size < 0.04) return;
  m = SC(T(m, x, 0, z), size);
  box(m, 0, 0, 0, 0.42, 0.96, 0.08, C.dark);
  for (let i = 0; i < 8; i++) {
    const on = floor(t * 9 + i * 3.7) % 5 === 0;
    box(m, -0.09 + (i > 3 ? 0.16 : 0), -0.33 + (i % 4) * 0.22, 0.06, 0.1, 0.15, 0.05, on ? C.cyan : C.light, on ? 1 : 0);
  }
  const v = RY(T(m, 0.24, 0, 0.04), 0.32);
  box(v, 0, 0, 0.22, 0.07, 0.96, 0.44, col);
  box(v, -0.05, 0, 0.22, 0.03, 0.86, 0.34, INK);
  for (let i = 0; i < 3; i++) {
    const l = 0.2 + 0.5 * saw(floor(t * 3 + i) * 0.37, 1);
    box(v, -0.075, 0.4 - l / 2, 0.33 - i * 0.11, 0.02, l, 0.05, C.cyan, 1);
  }
  box(v, 0.05, -0.18 + 0.03 * floor((t * 4) % 5), 0.24, 0.03, 0.3, 0.06, C.cyan, 1);
  box(v, 0.05, 0.2, 0.24, 0.03, 0.12, 0.12, PALE, 1);
}
/* A pile of pages being squeezed, for a session that is compacting its context. */
function drawPages(m, x, z, t) {
  const g = 0.1 + 0.075 * (1 + sin(t * 3));
  for (let i = 0; i < 4; i++) box(m, x, 0, z + (i - 1.5) * g, 0.56, 0.62, 0.07, i % 2 ? C.mid : PALE);
}

/* ---- shared parts ---- */

/* Rank shows as radio gear, since the ones in charge are the ones who send. */
function mast(h, x, y, z, len, r, dish) {
  const on = r.sig > 0.05 && r.on > 0.3;
  const k = on ? 0.2 : 0.12;
  box(h, x, y, z + len / 2, 0.05, 0.05, len, C.dark);
  box(h, x, y, z + len, k, k, k, on ? C.spot : C.red, on ? 1 : 0);
  if (!dish) return;
  const d = RY(RZ(T(h, x, y, z + len * 0.55), sin(S.time * 0.6) * 0.7), -0.35);
  box(d, 0.1, 0, 0, 0.07, 0.62, 0.44, C.light);
  box(d, 0.2, 0, 0, 0.16, 0.07, 0.07, C.dark);
}
function treads(m, len, h, y) {
  for (const q of [-1, 1]) {
    box(m, 0, q * y, h / 2, len, 0.27, h, C.black, 0, 0.62);
    box(m, 0, q * (y + 0.14), h * 0.45, len * 0.3, 0.03, h * 0.34, C.mid);
  }
}
function eyes(m, x, z, gap, w, h, r) {
  const lit = r.on > 0.35;
  const open = r.state === 'nap' || r.blink < 0 ? 0.18 : 1;
  const c = r.act && r.act.phase === 'failed' ? C.red : lit ? C.cyan : C.off;
  for (const q of [-1, 1]) box(m, x, q * gap, z + r.look * 0.03, 0.03, w, h * (lit ? open : 0.2), c, lit ? 1 : 0);
}
/* A mouth moves only while the model is writing. */
function mouth(h, r, x, z, gap, w, tall) {
  if (!r.act || r.act.phase !== 'responding') return;
  const t = S.time + r.ph;
  for (let i = 0; i < 5; i++) box(h, x, (i - 2) * gap, z, 0.03, w, 0.03 + tall * abs(sin(t * (7 + i * 2.3) + i)), PALE, 1);
}
/* Heads and overseers have no arms: their tools come out of the body on an arm of their own. */
function gear(m, r, x, dz, sx, sz) {
  const t = S.time + r.ph;
  if (r.act && r.act.phase === 'compacting') drawPages(m, sx, sz + 0.2, t);
  if (!r.wt || r.wk < 0.04) return;
  if (r.wt === 'shell') return drawDesk(m, sx, sz, t, r.wk, r.s.col);
  const w = wield(r.wt, t);
  const X = x - 0.9 + w.x;
  const Z = w.z + dz;
  box(m, X / 2 + 0.1, 0, min(Z, sz) + 0.02, X, 0.1, 0.1, C.mid);
  box(m, X, w.y / 2, (min(Z, sz) + Z) / 2, 0.1, 0.1 + abs(w.y), abs(Z - sz) + 0.1, C.mid);
  drawTool(T(m, X, w.y, Z), r.wt, t, r.wk * 1.15, r.s.col);
}

/* ---- the robots ---- */

/* Works on tasks: two arms, and a head on a pole that drops when nobody is using it. */
function drawRob(r, m) {
  const act = r.act && r.act.phase;
  const t = S.time + r.ph;
  const w = r.wt && wield(r.wt, t);
  const pole = r.pole + (r.M ? r.M.up : 0);
  treads(m, 1.12, 0.4, 0.4);
  box(m, 0, 0, 0.24, 0.86, 0.6, 0.3, C.mid, 0, 0.7);
  box(m, 0, 0, (0.35 + pole) / 2, 0.13, 0.13, pole - 0.3, C.dark);
  box(m, 0, 0, r.c - 0.17, 0.4, 0.56, 0.54, C.light);
  box(m, 0.21, 0, r.c - 0.15, 0.03, 0.34, 0.26, r.s.col);
  if (act === 'compacting') drawPages(m, 0.8, r.hz + 0.1, t);
  if (r.wt === 'shell') drawDesk(m, 0.98, 1.12, t, r.wk, r.s.col);
  for (const q of [-1, 1]) {
    let { hx, hz } = r;
    if (w && (q === 1 || r.wt === 'shell')) {
      const f = q === 1 ? w : wield(r.wt, t + 0.21);
      hx += (f.x + 0.1 - hx) * r.arm;
      hz += (f.z - hz) * r.arm;
    }
    if (act === 'compacting') {
      hx = 0.8;
      hz += 0.1 + q * (0.2 + 0.13 * (1 + sin(t * 3)));
    }
    /* Shoulder to elbow to hand, the elbow found from the two lengths. */
    const upper = 0.54;
    const lower = 0.6;
    const d = min(upper + lower - 0.01, max(0.12, hypot(hx, hz - r.c)));
    const a = Math.atan2(hz - r.c, hx);
    const bend = a - Math.acos(max(-1, min(1, (upper * upper + d * d - lower * lower) / (2 * upper * d))));
    const [ex, ez] = [cos(bend) * upper, r.c + sin(bend) * upper];
    const [wx, wz] = [cos(a) * d, r.c + sin(a) * d];
    box(m, 0, q * 0.45, r.c, 0.28, 0.26, 0.28, r.s.col);
    bar(m, 0, r.c, ex, ez, q * 0.48, 0.13, C.mid);
    bar(m, ex, ez, wx, wz, q * 0.48, 0.11, C.mid);
    box(m, ex, q * 0.48, ez, 0.17, 0.17, 0.17, C.dark);
    box(m, wx, q * 0.41, wz, 0.36, 0.07, 0.42, C.dark);
    if (w && q === 1 && r.wt !== 'shell') drawTool(T(m, wx + 0.06, 0.12 * (1 - r.arm) + w.y, wz), r.wt, t, r.wk * 1.15, r.s.col);
  }
  const h = headAt(RY(T(m, 0, 0, pole), r.droop * 0.5 - r.look * 0.45), r);
  mouth(h, r, 0.315, 0.13, 0.1, 0.07, 0.09);
  box(h, 0, 0, 0.24, 0.56, 0.74, 0.46, C.light);
  box(h, 0.28, 0, 0.23, 0.05, 0.64, 0.27, C.black);
  box(h, 0, 0, 0.5, 0.58, 0.76, 0.09, r.s.col);
  eyes(h, 0.32, 0.23, 0.16, 0.15, 0.16, r);
  mast(h, -0.15, 0.26, 0.54, 0.34, r);
}

/* Reads pull requests: a dog on treads with one large eye. */
function drawSpot(r, m) {
  const act = r.act && r.act.phase;
  const t = S.time + r.ph;
  const w = r.wt && wield(r.wt, t);
  treads(m, 1.35, 0.44, 0.38);
  box(m, 0, 0, 0.45, 1, 0.5, 0.28, C.light);
  for (const q of [-1, 1]) box(m, q * 0.5, 0, 0.45, 0.2, 0.52, 0.3, r.s.col);
  const neck = max(0, r.neck + (r.M ? r.M.up * 0.9 : 0) + (act === 'thinking' ? 0.16 * sin(t * 1.5) : 0));
  const rise = 0.12 + neck * 1.25;
  const [bx, bz] = [-0.38, 0.62];
  const [ex, ez] = [bx + cos(rise) * 1.15, bz + sin(rise) * 1.15];
  for (const o of [0, 0.2]) bar(m, bx + o, bz, ex + o, ez, 0, 0.11, C.dark);
  box(m, bx + 0.1, 0, bz, 0.36, 0.3, 0.16, C.mid);
  const h = headAt(RY(T(m, ex + 0.14, 0, ez + 0.22), r.droop * 0.45 - r.look * 0.5), r);
  if (w && r.wt !== 'shell') {
    const u = T(m, ex + 0.62, 0, ez - 0.1);
    box(u, -0.2, 0, 0.06, 0.5, 0.12, 0.12, C.dark);
    drawTool(T(u, 0.1, w.y, (w.z - 1.3) * 0.6), r.wt, t, r.wk * 1.1, r.s.col);
  }
  if (r.wt === 'shell') drawDesk(m, 1.12, 0.9, t, r.wk, r.s.col);
  if (act === 'compacting') drawPages(m, 1, 0.8, t);
  mouth(h, r, 0.44, -0.16, 0.09, 0.06, 0.09);
  box(h, -0.18, 0, 0.04, 0.4, 0.52, 0.46, C.light);
  box(h, 0.2, 0, 0.04, 0.38, 0.56, 0.5, r.s.col);
  box(h, 0.4, 0, 0.04, 0.05, 0.4, 0.38, C.black);
  const lit = r.on > 0.35;
  const open = r.blink < 0 || r.state === 'nap' ? 0.2 : 1;
  box(h, 0.44, 0, 0.04, 0.04, 0.25, 0.25 * (lit ? open : 0.2), lit ? C.red : C.off, lit ? 1 : 0);
  mast(h, -0.28, 0.17, 0.26, 0.3, r);
}

/* Heads a storm: broad, on four wheels, with the dish. */
function drawLead(r, m) {
  for (const x of [-0.36, 0.36]) for (const y of [-0.42, 0.42]) box(m, x, y, 0.17, 0.32, 0.16, 0.34, C.black);
  box(m, 0, 0, 0.34, 1, 0.74, 0.2, C.dark);
  box(m, 0, 0, 0.86, 0.72, 0.64, 0.86, C.light, 0, 0.86, 0.94);
  for (const q of [-1, 1]) box(m, 0, q * 0.36, 0.84, 0.74, 0.1, 0.8, r.s.col, 0, 0.86);
  box(m, 0.34, 0, 0.66, 0.05, 0.38, 0.12, C.black);
  gear(m, r, 1.02, -0.2, 1, 0.98);
  const top = 1.3 + r.neck * 0.85 + (r.M ? r.M.up : 0);
  box(m, -0.05, 0, (1.2 + top) / 2, 0.24, 0.24, top - 1.1, C.mid);
  box(m, -0.05, 0, (1.2 + top) / 2 + 0.15, 0.15, 0.15, top - 0.95, C.dark);
  const idle = r.act || r.state !== 'idle' ? 0 : sin(S.time * 0.5) * 0.18;
  const h = headAt(RY(RZ(T(m, 0, 0, top + 0.42), idle), r.droop * 0.42 - r.look * 0.4), r);
  mouth(h, r, 0.16, -0.2, 0.13, 0.09, 0.12);
  mast(h, -0.05, -0.3, 0.45, 0.85, r, true);
  box(h, -0.03, 0, 0, 0.28, 1.08, 0.76, C.light);
  box(h, 0.12, 0, 0, 0.05, 0.94, 0.62, C.black);
  box(h, -0.03, 0, 0.42, 0.3, 1.1, 0.08, r.s.col);
  eyes(h, 0.16, 0.02, 0.24, 0.2, 0.26, r);
}

/* Watches over every storm: it flies, and it is trimmed in gold. */
function drawFlier(r, m) {
  const on = r.on > 0.35 && r.h > 0.2;
  m = RX(T(m, 0, 0, r.h + 0.12), sin(S.time * 1.1) * 0.05 * min(1, r.h));
  for (const x of [-1, 1])
    for (const y of [-1, 1]) {
      box(m, x * 0.62, y * 0.56, 0.2, 0.42, 0.42, 0.3, C.dark, 0, 0.72, 0.72);
      box(m, x * 0.62, y * 0.56, 0.37, 0.36, 0.36, 0.06, C.gold);
      if (on) box(m, x * 0.62, y * 0.56, 0.02, 0.26, 0.26, 0.05, C.cyan, 1);
    }
  box(m, 0, 0, 0.34, 1.2, 0.72, 0.2, C.light);
  box(m, 0, 0, 0.45, 0.8, 0.74, 0.06, C.gold);
  box(m, 0, 0, 0.62, 0.26, 0.26, 0.4, C.mid);
  gear(m, r, 0.98, -0.62, 0.98, 0.42);
  const h = headAt(RY(T(m, 0, 0, 1.12 + (r.M ? r.M.up * 0.6 : 0)), r.droop * 0.42 - r.look * 0.3), r);
  mouth(h, r, 0.26, -0.22, 0.13, 0.09, 0.1);
  box(h, 0, 0, 0, 0.42, 1.12, 0.72, C.light);
  box(h, 0.22, 0, 0, 0.05, 0.98, 0.56, C.black);
  box(h, 0, 0, 0.38, 0.44, 1.14, 0.07, C.gold);
  eyes(h, 0.26, 0, 0.25, 0.22, 0.26, r);
  for (const q of [-1, 1]) mast(h, -0.1, q * 0.42, 0.4, 0.5, r);
}

const DRAW = { rob: drawRob, spot: drawSpot, lead: drawLead, flier: drawFlier };
export function drawBot(r) {
  DRAW[r.kind](r, SC(RZ(T(I, r.x, r.y, r.kind === 'flier' ? 0 : r.h), r.a), r.k));
}

/* ---- signs over their heads, which always face the reader ---- */

const facing = (x, y, z) => [cos(S.yaw), sin(S.yaw), 0, -sin(S.yaw), cos(S.yaw), 0, 0, 0, 1, x, y, z];
const SIGNS = {
  waiting(g, t) {
    for (let i = 0; i < 3; i++) {
      const u = max(0, sin(t * 4 - i * 0.9));
      const k = 0.17 + 0.13 * u;
      box(g, (i - 1) * 0.4, 0, 0.1 + 0.1 * u, k, k, k, u > 0.35 ? C.blue : INK, 1);
    }
  },
  responding(g, t) {
    box(g, 0.3, 0, 0.32, 1.15, 0.1, 0.66, PALE, 1);
    box(g, -0.12, 0, -0.06, 0.2, 0.1, 0.14, PALE, 1, 1.6, 1);
    for (let i = 0; i < 3; i++) {
      const l = 0.86 * max(0.04, min(1, saw(t, 0.45) * 3.6 - i));
      box(g, -0.13 + l / 2, -0.07, 0.5 - i * 0.18, l, 0.04, 0.08, INK, 1);
    }
  },
  retrying(g, t) {
    for (let i = 0; i < 8; i++) {
      const q = (i * PI) / 4 + t * 3.4;
      const k = 0.09 + 0.014 * i;
      box(g, cos(q) * 0.38, 0, 0.34 + sin(q) * 0.38, k * 1.4, k, k * 1.4, i > 5 ? HOT : INK, 1);
    }
  },
  failed(g, t) {
    for (let i = 0; i < 3; i++) {
      const u = saw(t * 0.35 + i / 3, 1);
      const k = (0.16 + 0.24 * u) * (1 - u * 0.6);
      box(g, 0.1 * sin(i * 2 + t), 0, u - 0.1, k, k, k, C.mid, 1);
    }
  },
  compacting(g, t, r) {
    for (let i = 0; i < 4; i++) {
      const u = saw(t * 0.9 + i / 4, 1);
      const q = i % 2 ? 1 : -1;
      box(g, q * (0.45 + u * 0.55), 0, (r.kind === 'rob' ? -1.5 : -1.1) + u * 0.3, 0.2 * (1 - u), 0.1, 0.13 * (1 - u), PALE, 1);
    }
  },
};
export function drawSign(r) {
  if (r.droop > 0.15) drawSleep(r);
  const sign = r.act && r.on > 0.4 && SIGNS[r.act.phase];
  if (sign) sign(facing(r.x, r.y, topOf(r) + 0.3), S.time + r.ph, r);
}
function drawSleep(r) {
  const top = r.h + (r.kind === 'lead' ? 2.6 : 1.7);
  for (let k = 0; k < 3; k++) {
    const u = saw(S.time * 0.28 + k / 3 + r.ph, 1);
    const z = (0.13 + 0.17 * u) * min(1, u * 6, (1 - u) * 4) * min(1, r.droop * 1.2);
    if (z < 0.02) continue;
    const x = 0.25 + u * 0.75 + sin(u * 7 + r.ph) * 0.08;
    const m = facing(r.x + cos(S.yaw) * x, r.y + sin(S.yaw) * x, top + u * 1.25);
    for (const [a, b, d, e] of [[-z, z, z, z], [z, z, -z, -z], [-z, -z, z, -z]])
      box(RY(T(m, (a + d) / 2, 0, (b + e) / 2), -Math.atan2(e - b, d - a)), 0, 0, 0, hypot(d - a, e - b) + z * 0.17, z * 0.34, z * 0.34, INK, 1);
  }
}

/* ---- the arm bolted to each work station, which does the building ---- */

const REACH = 1.2; // each of its two links
export const armAt = (x, y, col) => ({ x, y, col, a: 0, r: 1.2, z: 0.62, w: 0, hot: 0, ph: rnd(0, 6), h: 0 });

const CORNERS = [[-1, -1], [1, -1], [1, 1], [-1, 1], [-1, -1]];
/** Moves an arm. `goal` is the middle of a package's top, or null to rest. */
export function runArm(A, goal, dt) {
  const sway = 0.35 * sin(S.time * 0.35 + A.ph);
  let [x, y, z] = [cos(sway) * 1.15, sin(sway) * 1.15, 0.6 + 0.05 * sin(S.time * 1.1 + A.ph)];
  let on = false;
  if (goal) {
    /* It welds round the four top edges, then lifts off to look. */
    const u = saw(S.time + A.ph, 0.3);
    const q = min(3.999, (u / 0.78) * 4);
    const i = floor(q);
    on = u < 0.78;
    const edge = k => (on ? (CORNERS[i][k] + (CORNERS[i + 1][k] - CORNERS[i][k]) * (q - i)) * 0.25 : 0);
    [x, y, z] = [goal[0] - A.x + edge(0), goal[1] - A.y + edge(1), goal[2] + (on ? 0.03 : 0.45)];
  }
  const to = Math.atan2(y, x);
  const d = Math.atan2(sin(to - A.a), cos(to - A.a));
  const k = goal ? 11 : 3.5;
  A.a += d * (1 - Math.exp(-k * dt));
  A.r = near(A.r, hypot(x, y), k, dt);
  A.z = near(A.z, z + (goal && abs(d) > 0.35 ? 0.5 : 0), k, dt);
  A.w = near(A.w, goal ? 1 : 0, 6, dt);
  A.hot = on && abs(d) < 0.3 && A.z - goal[2] < 0.12 ? 1 : 0;
}
export function drawArm(A) {
  const b = T(I, A.x, A.y, 0);
  const m = RZ(b, A.a);
  const t = S.time + A.ph;
  box(b, 0, 0, 0.1, 0.74, 0.74, 0.2, C.dark);
  box(m, 0, 0, 0.32, 0.44, 0.44, 0.26, C.light);
  box(m, 0, 0, 0.55, 0.4, 0.5, 0.24, A.col);
  const base = 0.6;
  const wrist = A.z + 0.46;
  const d = min(REACH * 2 - 0.02, hypot(A.r, wrist - base));
  const lift = Math.atan2(wrist - base, A.r) + Math.acos(d / (2 * REACH));
  const [ex, ez] = [cos(lift) * REACH, base + sin(lift) * REACH];
  bar(m, 0, base, ex, ez, 0, 0.2, C.light);
  bar(m, ex, ez, A.r, wrist, 0, 0.16, A.col);
  box(m, 0, 0, base, 0.3, 0.42, 0.3, C.dark);
  box(m, ex, 0, ez, 0.28, 0.4, 0.28, C.dark);
  /* The head has eyes, so that it reads as somebody. */
  const h = T(m, A.r, 0, wrist);
  const busy = A.w > 0.4;
  box(h, 0, 0, 0, 0.36, 0.4, 0.28, A.col);
  for (const q of [-1, 1]) box(h, 0, q * 0.205, 0.02, 0.2, 0.02, 0.12, busy || saw(t, 0.21) > 0.06 ? C.cyan : C.black, 1);
  box(h, 0.185, 0, 0.02, 0.02, 0.26, 0.12, C.cyan, 1);
  box(h, 0, 0, 0.19, 0.1, 0.1, 0.1, busy ? C.spot : C.red, busy ? 1 : 0.3);
  box(h, 0, 0, -0.22, 0.16, 0.16, 0.18, C.dark);
  box(h, 0, 0, -0.38, 0.08, 0.08, 0.16, A.hot ? HOT : C.mid, A.hot);
  if (!A.hot) return;
  sparks(7, t, 2.4, 0.31 * 2.4, (u, a, i) => {
    const q = 0.1 + 0.55 * u;
    const k = 0.12 * (1.15 - u);
    box(h, cos(a) * q, sin(a) * q, -0.42 + 0.75 * u - 0.95 * u * u, k, k, k, i % 2 ? C.spot : HOT, 1);
  });
}
