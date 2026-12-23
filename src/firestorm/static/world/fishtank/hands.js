/* Taking hold of the floor. One finger or a plain drag moves it; two fingers pinch and twist; Shift, or the right
   button, turns it; the wheel zooms to the cursor. A click that moved nothing chooses what is under it. */
import { $, S, cv, stage, wrap } from './state.js';
import { goHome, groundAt, panBy, proj, turnAbout, turnBy, zoomBy } from './camera.js';
import { select } from './card.js';

const held = new Map();
let press = null;
let pinch = null;

const at = e => {
  const b = cv.getBoundingClientRect();
  return [e.clientX - b.left, e.clientY - b.top];
};
const span = () => {
  const [a, b] = [...held.values()];
  const [dx, dy] = [b[0] - a[0], b[1] - a[1]];
  return { x: (a[0] + b[0]) / 2, y: (a[1] + b[1]) / 2, d: Math.hypot(dx, dy) || 1, a: Math.atan2(dy, dx) };
};

function under(e) {
  const [x, y] = at(e);
  let best = null;
  let nearest = Infinity;
  const consider = (o, point, reach) => {
    const p = proj(...point);
    const d = Math.hypot(p[0] - x, p[1] - y);
    if (d < reach && d < nearest) {
      nearest = d;
      best = o;
    }
  };
  const { ux } = S;
  for (const r of S.bots) consider(r, [r.x, r.y, (r.state === 'asleep' ? 0.6 : 1.25) + r.h], Math.max(24, ux * 1.1));
  for (const i of S.items) consider(i, i.p, Math.max(16, ux * 0.5));
  for (const q of S.piles) consider(q, q.p, Math.max(20, ux * 1.2));
  for (const a of S.arms) consider(a, [a.x, a.y, 0.7], Math.max(14, ux * 0.45));
  return best;
}
function isleUnder(e) {
  const [x, y] = groundAt(...at(e));
  return Object.values(S.isles).find(i => x > i.x0 && x < i.x1 && y > i.y0 - 2 && y < i.y1) || null;
}

function move(e, redraw) {
  const p = at(e);
  if (!held.has(e.pointerId)) {
    S.hover = under(e);
    cv.style.cursor = S.hover || isleUnder(e) ? 'pointer' : 'grab';
    return redraw();
  }
  let was = held.get(e.pointerId);
  if (held.size === 2) {
    held.set(e.pointerId, p);
    const n = span();
    panBy(n.x - pinch.x, n.y - pinch.y);
    zoomBy(n.d / pinch.d, n.x, n.y);
    turnAbout(wrap(n.a - pinch.a), n.x, n.y);
    pinch = n;
    return;
  }
  if (!press || held.size > 2) return;
  if (!press.moved) {
    if (Math.hypot(p[0] - press.p[0], p[1] - press.p[1]) < 5) return;
    press.moved = true;
    was = press.p;
    cv.style.cursor = 'grabbing';
  }
  held.set(e.pointerId, p);
  if (press.turn) turnBy((was[0] - p[0]) * 0.006);
  else panBy(p[0] - was[0], p[1] - was[1]);
}

/** Wires the controls up. `redraw` is called when only a highlight or the selection changed. */
export function takeHold(redraw) {
  const choose = o => {
    select(o);
    redraw();
  };
  cv.onpointerdown = e => {
    if (e.button > 2) return;
    cv.setPointerCapture(e.pointerId);
    held.set(e.pointerId, at(e));
    S.hover = null;
    if (held.size === 1) press = { p: at(e), moved: false, turn: e.shiftKey || e.button === 2, button: e.button };
    else if (held.size === 2) {
      pinch = span();
      if (press) press.moved = true;
    }
  };
  cv.onpointermove = e => move(e, redraw);
  cv.onpointerup = cv.onpointercancel = e => {
    if (!held.delete(e.pointerId)) return;
    if (held.size === 1) pinch = null;
    if (held.size) return;
    const d = press;
    press = pinch = null;
    cv.style.cursor = 'grab';
    if (e.type !== 'pointerup' || !d || d.moved || d.button) return;
    const o = under(e) || isleUnder(e);
    choose(o === S.sel ? null : o);
  };
  cv.onpointerleave = () => {
    if (!held.size) S.hover = null;
  };
  cv.oncontextmenu = e => e.preventDefault();
  const wheel = e => {
    e.preventDefault();
    const dy = e.deltaY * (e.deltaMode === 1 ? 16 : e.deltaMode === 2 ? S.H : 1);
    if (dy) zoomBy(Math.exp(-Math.max(-240, Math.min(240, dy)) * (e.ctrlKey ? 0.01 : 0.0022)), ...at(e));
  };
  stage.addEventListener('wheel', wheel, { passive: false });
  /* Safari reports a trackpad pinch as a gesture. */
  let scale = 1;
  stage.addEventListener('gesturestart', e => {
    e.preventDefault();
    scale = 1;
  });
  stage.addEventListener('gesturechange', e => {
    e.preventDefault();
    if (held.size) return;
    zoomBy(e.scale / scale, ...at(e));
    scale = e.scale;
  });

  $('#in').onclick = () => zoomBy(1.5);
  $('#out').onclick = () => zoomBy(1 / 1.5);
  $('#left').onclick = () => turnBy(-Math.PI / 4, true);
  $('#right').onclick = () => turnBy(Math.PI / 4, true);
  $('#fit').onclick = goHome;
  const KEYS = {
    ArrowLeft: () => panBy(70, 0, true),
    ArrowRight: () => panBy(-70, 0, true),
    ArrowUp: () => panBy(0, 70, true),
    ArrowDown: () => panBy(0, -70, true),
    '+': () => zoomBy(1.3),
    '=': () => zoomBy(1.3),
    '-': () => zoomBy(1 / 1.3),
    '[': () => turnBy(-Math.PI / 8, true),
    ']': () => turnBy(Math.PI / 8, true),
    0: goHome,
  };
  cv.onkeydown = e => {
    if (e.metaKey || e.ctrlKey || e.altKey || !KEYS[e.key]) return;
    e.preventDefault();
    KEYS[e.key]();
  };
  addEventListener('keydown', e => {
    if (e.key === 'Escape') choose(null);
  });
}
