/* The view: a point on the floor at the middle of it, and how much floor one pixel covers. It fits what is chosen until
   somebody takes hold of it. */
import { $, S, PITCH, still, wrap } from './state.js';
import { AX, view } from './words.js';

let focus = null;
let cam = null;
let goal = null;
let free = false;
let camAt = 0;
let touchedAt = -1e9;
let yawGoal = null;
let homing = false;
let redraw = () => {};
export const onMove = f => (redraw = f);
const moved = () => still && redraw();

const NEAREST = 1 / 115; // floor units per pixel, as close as it goes
const homeYaw = () => (S.W < 760 ? 1.62 : 0.42);
const all = () => Object.values(S.isles);
/* The whole floor includes whoever hovers beyond its edge. */
const whole = () => [
  ...all(),
  ...S.bots.filter(b => b.kind === 'flier').map(b => ({ x0: b.x - 1, x1: b.x + 1, y0: b.y - 1, y1: b.y + 1, top: 3.6 })),
];

function fitOf(list, c, s) {
  const sp = Math.sin(PITCH);
  const cp = Math.cos(PITCH);
  let [u0, u1, v0, v1] = [1e9, -1e9, 1e9, -1e9];
  /* 2.2 on the side nearest the reader is the name painted in front of each island. */
  const name = AX[view.way];
  for (const i of list)
    for (const x of [i.x0 - (name[1] < 0 ? 2.2 : 0), i.x1 + (name[1] > 0 ? 2.2 : 0)])
      for (const y of [i.y0 - (name[0] > 0 ? 2.2 : 0), i.y1 + (name[0] < 0 ? 2.2 : 0)])
        for (const z of [-0.1, y >= i.y1 ? i.top || 2.6 : 0.1]) {
          const u = c * x + s * y;
          const v = (-s * x + c * y) * sp + z * cp;
          u0 = Math.min(u0, u);
          u1 = Math.max(u1, u);
          v0 = Math.min(v0, v);
          v1 = Math.max(v1, v);
        }
  const um = (u0 + u1) / 2;
  const dm = ((v0 + v1) / 2 - 0.7) / sp;
  return { k: 1 / Math.min(S.W / (u1 - u0 + 1), S.H / (v1 - v0 + 0.6)), x: c * um - s * dm, y: s * um + c * dm };
}

/** Turns the view towards where it is going. Returns the seconds since the last frame. */
export function swivel() {
  const now = performance.now();
  const dt = Math.min(0.05, (now - camAt) / 1000);
  camAt = now;
  if (!S.turned) S.yaw = homeYaw();
  if (yawGoal !== null) {
    const d = wrap(yawGoal - S.yaw);
    S.yaw += still ? d : d * (1 - Math.exp(-dt * 9));
    if (Math.abs(wrap(yawGoal - S.yaw)) < 0.002) {
      S.yaw = yawGoal;
      yawGoal = null;
      if (homing) S.turned = homing = false;
    }
  }
  return dt;
}

export function follow(dt) {
  if (!free || !goal) goal = fitOf(focus ? [S.isles[focus]] : whole(), Math.cos(S.yaw), Math.sin(S.yaw));
  /* The distance per pixel moves in step with the position, so the ground under the cursor stays under the cursor. */
  cam ??= { ...goal };
  const e = still ? 1 : 1 - Math.exp(-dt * (free ? 20 : 5.5));
  for (const q of ['k', 'x', 'y']) cam[q] += (goal[q] - cam[q]) * e;
  S.ux = 1 / cam.k;
  S.mid[0] = cam.x;
  S.mid[1] = cam.y;
}
export const settled = () =>
  performance.now() - touchedAt > 300 &&
  yawGoal === null &&
  Math.abs(goal.k / cam.k - 1) < 0.02 &&
  Math.hypot(goal.x - cam.x, goal.y - cam.y) * S.ux < 6;

/** Where on screen a point of the floor is. */
export function proj(x, y, z) {
  x -= S.mid[0];
  y -= S.mid[1];
  const c = Math.cos(S.yaw);
  const s = Math.sin(S.yaw);
  const d = -s * x + c * y;
  return [S.W / 2 + (c * x + s * y) * S.ux, S.H / 2 - (z * Math.cos(PITCH) + d * Math.sin(PITCH) - 0.7) * S.ux];
}
const offset = (x, y, k) => {
  const c = Math.cos(S.yaw);
  const s = Math.sin(S.yaw);
  const u = (x - S.W / 2) * k;
  const d = ((S.H / 2 - y) * k + 0.7) / Math.sin(PITCH);
  return [c * u - s * d, s * u + c * d];
};
/** The point of the floor under a point of the screen. */
export const groundAt = (x, y) => offset(x, y, 1 / S.ux).map((v, i) => v + S.mid[i]);

export const focused = () => focus;
export function lookAt(id) {
  focus = id && S.isles[id] ? id : null;
  free = false;
  $('#look').value = focus || '';
  moved();
}
/** After the floor is laid out again: stay with the island being looked at, or fit the new floor. */
export const refit = () => lookAt(focus);

function take() {
  touchedAt = performance.now();
  if (free) return;
  free = true;
  focus = null;
  goal = { ...cam };
  $('#look').value = 'free';
}
function keepIn() {
  const i = all();
  const clamp = (v, a, b) => Math.max(a, Math.min(b, v));
  const x = clamp(goal.x, Math.min(...i.map(i => i.x0)) - 3, Math.max(...i.map(i => i.x1)) + 3);
  const y = clamp(goal.y, Math.min(...i.map(i => i.y0)) - 4, Math.max(...i.map(i => i.y1)) + 3);
  const by = [x - goal.x, y - goal.y];
  Object.assign(goal, { x, y });
  return by;
}
/** Zooms by a factor, holding still the ground under (x, y). */
export function zoomBy(f, x = S.W / 2, y = S.H / 2) {
  take();
  const farthest = fitOf(whole(), Math.cos(S.yaw), Math.sin(S.yaw)).k * 1.25;
  const k = Math.max(NEAREST, Math.min(Math.max(farthest, goal.k), goal.k / f));
  const a = offset(x, y, goal.k);
  const b = offset(x, y, k);
  goal = { k, x: goal.x + a[0] - b[0], y: goal.y + a[1] - b[1] };
  keepIn();
  moved();
}
export function panBy(dx, dy, glide) {
  take();
  const a = offset(0, 0, goal.k);
  const b = offset(dx, dy, goal.k);
  const m = [a[0] - b[0], a[1] - b[1]];
  goal.x += m[0];
  goal.y += m[1];
  const e = keepIn();
  if (!glide) {
    cam.x += m[0] + e[0];
    cam.y += m[1] + e[1];
  }
  moved();
}
export function turnBy(r, glide) {
  touchedAt = performance.now();
  S.turned = true;
  homing = false;
  if (glide) yawGoal = wrap((yawGoal ?? S.yaw) + r);
  else {
    yawGoal = null;
    S.yaw = wrap(S.yaw + r);
  }
  moved();
}
export function turnAbout(r, x, y) {
  const a = offset(x, y, goal.k);
  turnBy(r);
  const b = offset(x, y, goal.k);
  goal.x += a[0] - b[0];
  goal.y += a[1] - b[1];
  keepIn();
  cam = { ...goal };
}
export function goHome() {
  lookAt('');
  if (S.turned) {
    yawGoal = homeYaw();
    homing = true;
  }
  moved();
}
