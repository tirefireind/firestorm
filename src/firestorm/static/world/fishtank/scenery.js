/* What stands on the floor besides robots: islands, belts, gates, presses, the forge, piles, packages and messages. */
import { S, C, forgeOf, hex, stormOf } from './state.js';
import { I, RX, RY, RZ, T, box } from './boxes.js';
import { BZ, SZ } from './chart.js';
import { needsDirector, turnAt } from './feed.js';
import { FORGE, heap } from './floor.js';
import { seat, tipOf } from './moves.js';
import { PAPER, drawArm, drawBot, drawSign } from './robots.js';
import { berth } from './shift.js';

const BELT = hex('#3a3750');
const SLAT = hex('#5b5775');
const LAND = hex('#d9d7c7');
const PILED = {
  ready: c => c,
  waiting: c => c.map((v, i) => v * 0.5 + C.light[i] * 0.5),
  blocked: () => C.mid,
};

/* Whose move a pull request is, as a colour: its reviewer's storm, its author's, or gold for a director. */
function mover(p) {
  const { turn } = turnAt(p, S.now);
  if (turn === 'reviewer' || turn === 'settling') return forgeOf(p.forge).col;
  if (turn === 'director') return C.gold;
  return p.owner && S.isles[p.owner] ? S.isles[p.owner].col : C.light;
}

function drawIsles() {
  for (const i of Object.values(S.isles)) {
    const w = i.x1 - i.x0;
    const x = (i.x0 + i.x1) / 2;
    const forge = i.id === FORGE;
    box(I, x, (i.y0 + i.y1) / 2, -0.09, w, i.y1 - i.y0, 0.12, forge ? C.mid : LAND);
    box(I, x, i.y0 - 0.05, -0.09, w, 0.12, 0.13, forge ? C.dark : i.col);
  }
  for (const c of S.slots) {
    const p = c.pr && c.pr.data;
    box(I, c.x, c.y, 0.03, 1.12, 1.12, 0.1, p ? p.col : C.dark);
    box(I, c.x, c.y, 0.05, 0.94, 0.94, 0.1, C.black);
    if (!p) continue;
    const col = mover(p);
    if (c.pr.mode !== 'rack') box(I, c.x, c.y, 0.1, 0.46, 0.46, 0.04, p.col);
    box(I, c.x, c.y - 0.86, 0.06, 0.94, 0.34, 0.14, C.dark);
    box(I, c.x, c.y - 0.86, 0.14, 0.8, 0.22, 0.06, col, 1);
    /* The post beside a slot grows with how long it has been that side's move. */
    const { since } = turnAt(p, S.now);
    if (since == null) continue;
    const h = Math.min(2.2, 0.1 + 0.36 * Math.log2(1 + Math.max(0, S.now - since) / 8));
    box(I, c.x + 0.55, c.y + 0.8, h / 2, 0.18, 0.18, h, col, 1);
  }
  for (const docks of Object.values(S.docks)) for (const d of docks) box(I, d[0], d[1], 0.02, 0.84, 0.84, 0.08, C.dark);
}

function drawLines() {
  for (const l of S.lines) {
    const paused = stormOf(l.storm)?.paused;
    for (const n of Object.values(l.at)) {
      const w = (n.slots - 1) * n.pitch;
      if (n.robot) box(I, n.x + w / 2, n.y + 0.62, -0.03, w + 1.7, 2.7, 0.08, C.mat);
      if (n.leaf) {
        box(I, n.x + w / 2, n.y, 0.03, w + 1.15, 1.15, 0.1, l.col);
        box(I, n.x + w / 2, n.y, 0.05, w + 0.95, 0.95, 0.12, BELT);
        /* A frame marks each stop a robot works at. */
        for (let k = 0; n.robot && k < n.slots; k++) {
          box(I, n.x + k * n.pitch, n.y, BZ - 0.005, 0.86, 0.86, 0.012, l.col);
          box(I, n.x + k * n.pitch, n.y, BZ, 0.74, 0.74, 0.012, SLAT);
        }
      } else if (n.siding) {
        box(I, n.x - 0.6, n.y - 1, 0.03, 2.5, 0.9, 0.1, l.col);
        box(I, n.x - 0.6, n.y - 1, 0.05, 2.34, 0.74, 0.12, BELT);
        box(I, n.x + 0.75, n.y - 0.5, 0.04, 0.6, 0.6, 0.1, BELT);
      }
    }
    for (const [x0, y0, x1, y1] of l.belts) {
      const len = Math.abs(x1 - x0) + Math.abs(y1 - y0);
      const across = y0 === y1;
      const sized = (a, b, z, h, col) => box(I, (x0 + x1) / 2, (y0 + y1) / 2, z, across ? a : b, across ? b : a, h, col);
      sized(len + 1, 1, 0.02, 0.08, paused ? C.red : l.col);
      sized(len + 0.84, 0.84, 0.04, 0.13, BELT);
      const way = Math.sign(y1 - y0);
      for (let p = paused ? 0 : l.run % 0.5; p < len; p += 0.5)
        box(I, x0 + (across ? p : 0), y0 + (across ? 0 : p * way), BZ - 0.004, across ? 0.08 : 0.7, across ? 0.7 : 0.08, 0.012, SLAT);
    }
  }
}

function drawGates() {
  for (const n of S.nodes) {
    const l = n.line;
    if (!n.leaf) {
      const lit = n.g > 0.02;
      for (const q of [-1, 1]) box(I, n.x, n.y + q * 0.6, 0.62, 0.2, 0.16, 1.24, C.light);
      box(I, n.x, n.y, 1.28, 0.3, 1.4, 0.2, l.col);
      box(I, n.x, n.y, 1.15, 0.12, 0.9, 0.07, lit ? C.spot : C.dark, lit ? 1 : 0);
      if (n.id === l.entry) {
        box(I, n.x - 0.05, n.y, 1.62, 0.5, 0.62, 0.46, C.light);
        box(I, n.x - 0.31, n.y, 1.62, 0.04, 0.4, 0.3, C.black);
        box(I, n.x - 0.34, n.y, 1.62, 0.04, 0.2, 0.2, C.cyan, 1);
      }
    }
    if (!n.press) continue;
    const top = 2.15;
    const head = l.form === 'landing' ? BZ + 0.2 + (1 - n.ram) : 0.95 + (1 - n.ram) * 0.55;
    for (const q of [-1, 1]) box(I, n.x, n.y + q * 0.72, top / 2, 0.26, 0.2, top, C.light);
    box(I, n.x, n.y, top, 0.6, 1.7, 0.3, l.col);
    box(I, n.x, n.y, (top + head) / 2 + 0.1, 0.2, 0.2, Math.max(0.05, top - head), C.mid);
    box(I, n.x, n.y, head + 0.16, 0.86, 0.86, 0.3, C.dark);
  }
}

function drawPiles() {
  for (const q of S.piles) {
    box(I, q.x, q.y, 0.03, 2.56, 1.8, 0.06, q.col);
    for (const k of [-1, 0, 1]) box(I, q.x, q.y + k * 0.6, 0.08, 2.46, 0.44, 0.05, C.light);
    q.box.forEach((b, i) => {
      if (b.k < 0.03) return;
      const [x, y, z] = heap(q, i);
      const m = RZ(T(I, x, y, z + b.fall), b.tilt);
      const s = SZ * b.k;
      const blocked = b.is === 'blocked';
      box(m, 0, 0, 0, s, s, s, PILED[b.is](q.col));
      box(m, 0, 0, 0, s * 0.1, s * 1.02, s * 1.02, blocked ? C.red : PAPER);
      if (blocked) box(m, 0, 0, 0, s * 1.02, s * 0.1, s * 1.02, C.red);
    });
  }
}

/* What finished work is dropped into. It squashes when something lands. */
function drawBin(b, col) {
  const g = Math.sin(b.g * Math.PI) * b.g;
  const w = b.w * (1 + g * 0.16);
  const h = b.h * (1 - g * 0.2);
  const m = T(I, b.x, b.y, 0);
  for (const x of [-1, 1]) for (const y of [-1, 1]) box(m, x * w * 0.3, y * w * 0.3, h * 0.2, 0.13, 0.13, h * 0.4, C.black);
  box(RX(T(m, 0, 0, h * 0.58), Math.PI), 0, 0, 0, w, w, h * 0.72, C.dark, 0, 0.55, 0.55);
  box(m, 0, 0, h * 0.93, w * 0.93, w * 0.93, 0.05, C.black);
  for (const q of [-1, 1]) {
    box(m, q * w * 0.5, 0, h * 0.97, 0.12, w + 0.12, 0.16, col);
    box(m, 0, q * w * 0.5, h * 0.97, w + 0.12, 0.12, 0.16, col);
  }
}

function drawForge() {
  /* A bar for each of the last 24 hours, as tall as the number that landed in it. */
  for (const { id, hours } of S.feedForges) {
    const { bars } = forgeOf(id);
    hours.forEach((v, i) => {
      const h = 0.08 + Math.min(4, v * 0.3);
      const last = i === hours.length - 1;
      box(I, bars[0] + i * bars[1] * 0.93, -3.68, h / 2, bars[1] * 0.68, 0.34, h, last ? C.gold : C.mid, last ? 1 : 0);
    });
  }
  const { x0, x1 } = S.isles[FORGE];
  const { x, sig } = S.tower;
  const on = sig > 0.05;
  box(I, (x0 + x1) / 2, -4.75, 0.3, x1 - x0 - 0.8, 1.05, 0.6, C.dark);
  box(I, (x0 + x1) / 2, -4.75, 0.62, x1 - x0 - 0.7, 1.12, 0.07, C.light);
  box(I, x, -4.75, 1.5, 1.5, 0.95, 1.8, C.light);
  box(I, x, -5.24, 1.55, 1.15, 0.06, 1.1, C.black);
  for (let k = 0; k < 3; k++) box(I, x - 0.36 + k * 0.36, -5.29, 1.55, 0.2, 0.05, 0.7, on ? C.spot : C.cyan, 1);
  box(I, x, -5.1, 3.05, 0.12, 0.12, 1.5, C.mid);
  box(RZ(T(I, x, -5.1, 3.45), S.time * 0.7), 0.12, 0, 0, 0.08, 0.95, 0.55, C.light);
  box(I, x, -5.1, 3.95, 0.24, 0.24, 0.24, on ? C.spot : C.red, on ? 1 : 0.35);
}

function drawItems() {
  for (const i of S.items) {
    if (i.up > 0.03 && i.bay) {
      const s = seat(i.bay, berth(i, i.bay));
      box(I, s[0], s[1], BZ + 0.12 * i.up, 0.44, 0.44, 0.24 * i.up, C.light);
    }
    const s = SZ * Math.max(0.02, i.k);
    const h = s * i.sq;
    const m = RZ(T(I, i.p[0], i.p[1], i.p[2] - (s - h) / 2), i.spin || 0);
    box(m, 0, 0, 0, s, s, h, i.col);
    /* A pull request is wrapped. A task is a plain box. */
    if (i.kind !== 'pr') continue;
    box(m, 0, 0, 0, s * 1.04, s * 0.24, h * 1.05, PAPER);
    box(m, 0, 0, 0, s * 0.24, s * 1.04, h * 1.05, PAPER);
  }
}

function drawCouriers() {
  for (const c of S.couriers) {
    const m = RY(RZ(T(I, c.x, c.y, c.h), c.a), (c.v || 0) * 0.22);
    for (const x of [-0.36, 0.36])
      for (const y of [-0.34, 0.34]) {
        box(m, x, y, 0.04, 0.3, 0.3, 0.13, C.dark, 0, 0.75, 0.75);
        box(m, x, y, 0.12, 0.26, 0.26, 0.04, C.light);
        if (c.h > 1.05) box(m, x, y, -0.05, 0.18, 0.18, 0.03, C.cyan, 1);
      }
    box(m, 0, 0, 0.06, 0.62, 0.4, 0.2, C.light);
    box(m, 0.31, 0, 0.07, 0.05, 0.28, 0.13, C.black);
    box(m, 0.34, 0, 0.07, 0.03, 0.16, 0.07, C.cyan, 1);
    for (const q of [-1, 1]) box(m, 0, q * 0.2, -0.17, 0.08, 0.05, 0.3, C.mid);
  }
}

function drawLinks() {
  for (const l of S.links) {
    const a = tipOf(l.a);
    const b = tipOf(l.b);
    const d = Math.hypot(a[0] - b[0], a[1] - b[1]);
    const n = Math.max(9, Math.round(d * 1.9));
    for (let i = 0; i <= n; i++) {
      const u = i / n;
      if (u > l.t || (l.t > 1 && u < (l.t - 1) * 1.4)) continue;
      const k = 0.075 + 0.13 * Math.exp(-(((l.t - u) * 9) ** 2));
      const at = j => a[j] + (b[j] - a[j]) * u;
      box(I, at(0), at(1), at(2) + 4 * u * (1 - u) * (0.5 + d * 0.13), k, k, k, l.col, 1);
    }
  }
}

/* A gold ! over work that is waiting for a person. */
function drawBeacons() {
  for (const i of S.items) {
    if (i.kind !== 'task' || !needsDirector(i.data)) continue;
    const z = i.p[2] + 1 + Math.sin(S.time * 2.4) * 0.08;
    box(I, i.p[0], i.p[1], z, 0.26, 0.26, 0.22, C.gold, 1);
    box(I, i.p[0], i.p[1], z + 0.62, 0.28, 0.28, 0.78, C.gold, 1);
  }
}

function ring(o, chosen) {
  if (!o || o.x0 !== undefined) return;
  const [x, y] = o.data ? o.p : [o.x, o.y];
  const r = o.kind === 'pile' ? 1.55 : o.data ? 0.56 : 0.9;
  const t = chosen ? 0.13 : 0.08;
  const col = chosen ? C.gold : C.light;
  for (const q of [-1, 1]) {
    box(I, x, y + q * r, 0.135, r * 2 + t, t, 0.02, col, 1);
    box(I, x + q * r, y, 0.135, t, r * 2 + t, 0.02, col, 1);
  }
}

export const LAYERS = {
  floor() {
    drawIsles();
    drawLines();
    if (S.hover !== S.sel) ring(S.hover, false);
    ring(S.sel, true);
  },
  solid() {
    drawGates();
    drawPiles();
    S.arms.forEach(drawArm);
    for (const f of S.forges) drawBin(f.trunk, C.light);
    for (const c of Object.values(S.closers)) drawBin(c, c.col);
    drawForge();
    drawItems();
    drawCouriers();
    S.bots.forEach(drawBot);
  },
  glow() {
    S.bots.forEach(drawSign);
    drawLinks();
    drawBeacons();
  },
};
