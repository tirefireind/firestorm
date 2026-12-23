/* Lays the floor out for whatever storms the feed reports: an island each, and the forge they share. */
import { S, C, AUTHORS, REVIEWERS, lineOf } from './state.js';
import { CX, ROWP, SZ, lineAt } from './chart.js';
import { hereAt } from './feed.js';
import { armAt } from './robots.js';
import { bot } from './moves.js';

export const FORGE = 'the forge'; // a storm id has no spaces, so this is nobody's
const GAP = 2; // between islands side by side
const PITCH_Y = 16.6; // between rows of islands: room for a name painted in front of each
const SLOT = 1.6; // between pull request slots
const PER_ROW = 16; // slots before a repository starts another row

const isle = (id, col, x0, x1, y0, y1) => (S.isles[id] = { id, col, x0, x1, y0, y1 });

/** Everything that, when it changes, means the floor must be laid out again. */
export function shape() {
  return JSON.stringify([
    S.storms.map(s => [s.id, s.kind, s.forge, s.slots, s.charts, !!s.queued]),
    S.feedForges.map(f => [f.id, f.storm, roomFor(f.id)]),
  ]);
}

/* Slots for one repository: enough for its busiest moment in the history, and never fewer than it already had. */
const rooms = new Map();
function roomFor(forge) {
  const mine = S.prs.filter(p => p.forge === forge);
  const moments = [S.edge, ...mine.map(p => p.open ?? S.since)];
  const most = Math.max(0, ...moments.map(t => mine.filter(p => hereAt(p, t)).length));
  const room = Math.max(4, rooms.get(forge) || 0, most > (rooms.get(forge) || 0) ? most + 2 : 0);
  rooms.set(forge, room);
  return room;
}

function authorIsle(s, col, x, oy) {
  const ox = x + 3.7;
  const l = lineAt(s.charts.tasks, 'tasks', s.id, s.id, ox, oy, col);
  S.lines.push(l);
  isle(s.id, col, x, l.endX + 6.5, oy - 1.7, Math.max(l.topY, oy + 3 * ROWP) + 2.2);
  S.closers[s.id] = { x: ox + 0.1, y: oy - 0.15, w: 1.25, h: 1.05, g: 0, col };
  S.docks[s.id] = [0, 1, 2].map(i => [ox + 2.3 + i * 1.5, oy - 0.2, 0.42]);
  /* One robot for each session the storm may run. Folded and dark means nobody is using it. */
  for (let i = 0; i < s.slots; i++)
    S.bots.push(bot('Free slot', 'rob', l, ox + 1.35 + (i % 3) * 1.85, l.topY - 0.45 * ROWP - Math.floor(i / 3) * 1.5, 'asleep'));
  const head = bot('', 'lead', l, ox - 2.7, l.at[l.entry].y, 'asleep');
  head.a = 0;
  head.storm = s;
  S.bots.push(head);
  if (s.queued) {
    const q = { id: s.id, storm: s, x: ox - 1.25, y: oy + 5.5, col, box: [], kind: 'pile', name: 'Work waiting for ' + s.id };
    q.p = [q.x, q.y, 0.9];
    S.piles.push(q);
    S.obstacles.push([q.x, q.y, 1.5]);
  }
}

function reviewIsle(s, col, x, oy) {
  const ox = x + 1.9;
  const l = lineAt(s.charts.review, 'review', s.id, s.id, ox, oy, col);
  const land = lineAt(s.charts.landing, 'landing', s.id + ' landing', s.id, ox + 4.6, oy - 3.6, C.gold);
  S.lines.push(l, land);
  isle(s.id, col, x, Math.max(l.endX, land.endX) + 5.7, land.oy - 1.7, l.topY + 2.6);
  for (let i = 0; i < s.slots; i++)
    S.bots.push(bot('Free slot', 'spot', l, ox - 0.8 + (i % 5) * 1.85, l.topY + 0.1 * ROWP - Math.floor(i / 5) * 1.5, 'asleep'));
}

const widthOf = (chart, sides) => {
  const l = lineAt(chart, 'tasks', '', '', 0, 0, C.mid);
  return (l.cols.length - 1) * CX + sides;
};

export function lay() {
  Object.assign(S, { isles: {}, lines: [], slots: [], closers: {}, docks: {}, piles: [], obstacles: [], bots: [], items: [] });
  Object.assign(S, { links: [], flights: [], sel: null, hover: null });
  const authors = S.storms.filter(s => s.kind === 'author');
  const reviews = S.storms.filter(s => s.kind === 'review');
  const cols = authors.length <= 1 ? authors.length : authors.length <= 4 ? 2 : authors.length <= 9 ? 3 : 4;
  const rows = Math.max(1, cols ? Math.ceil(authors.length / cols) : 0, Math.min(2, reviews.length));
  const wide = Math.max(0, ...authors.map(s => widthOf(s.charts.tasks, 10.2))) + GAP;
  const wideReview = Math.max(0, ...reviews.map(s => widthOf(s.charts.review, 7.6))) + GAP;
  const reviewCols = Math.ceil(reviews.length / rows);
  const left = -(cols * wide + reviewCols * wideReview) / 2;

  /* Rows fill from the back, so a gap is at the front where it hides nothing. */
  authors.forEach((s, i) =>
    authorIsle(s, AUTHORS[i % AUTHORS.length], left + (i % cols) * wide, 4.2 + PITCH_Y * (rows - 1 - Math.floor(i / cols))));
  reviews.forEach((s, i) => {
    const x = left + cols * wide + Math.floor(i / rows) * wideReview;
    reviewIsle(s, REVIEWERS[i % REVIEWERS.length], x, 7.8 + PITCH_Y * (rows - 1 - (i % rows)));
  });
  layForge();

  S.nodes = S.lines.flatMap(l => Object.values(l.at));
  /* One arm to a work station, on its front edge, in the gap between the first two stops. It reaches them all. */
  S.arms = S.nodes
    .filter(n => n.robot)
    .map(n => ({ ...armAt(n.x + 1.13, n.y - 1.08, n.line.col), n, kind: 'arm', name: `Arm at ${n.line.storm}`, p: null }));
  S.bins = [...S.forges.map(f => f.trunk), ...Object.values(S.closers)];
  S.obstacles.push(
    ...S.nodes.filter(n => !n.leaf || n.press).map(n => [n.x, n.y, 0.95]),
    ...S.bins.map(b => [b.x, b.y, b.w * 0.62 + 0.5]),
    ...S.arms.map(a => [a.x, a.y, 0.55]),
  );

  /* The sessions above every storm hover over an empty place in the grid, or behind it when it is full. */
  const isles = Object.values(S.isles);
  const free = cols * rows > authors.length && cols > 1;
  S.perch = free
    ? { x: left + (cols - 1) * wide + 5, y: 7.8 }
    : { x: left + 6, y: Math.max(...isles.map(i => i.y1)) + 2 };
}

function layForge() {
  const isles = Object.values(S.isles);
  let [x0, x1] = isles.length ? [Math.min(...isles.map(i => i.x0)), Math.max(...isles.map(i => i.x1))] : [-10, 10];
  const parts = S.feedForges.map(f => {
    const room = roomFor(f.id);
    const rows = Math.ceil(room / PER_ROW);
    const across = Math.ceil(room / rows);
    return { ...f, room, rows, across, width: Math.max(across * SLOT, 9) };
  });
  const deep = Math.max(1, ...parts.map(p => p.rows));
  const needs = parts.reduce((w, p) => w + p.width + 3.6, 5.6);
  const spare = x1 - x0 - needs;
  if (spare < 0) {
    x0 += spare / 2;
    x1 -= spare / 2;
  }
  isle(FORGE, C.light, x0, x1, -9.5 - (deep - 1) * 2.6, -3.2);
  let x = x0 + 1.5;
  S.forges = parts.map((f, i) => {
    f.width += Math.max(0, spare) / parts.length;
    for (let k = 0; k < f.room; k++)
      S.slots.push({ forge: f.id, x: x + 0.2 + (k % f.across) * SLOT, y: -7.1 - Math.floor(k / f.across) * 2.6, pr: null });
    const review = lineOf(f.storm);
    const out = {
      id: f.id,
      storm: f.storm,
      col: review ? review.col : C.light,
      bars: [x, Math.min(0.98, (f.width - 1) / 23)],
      trunk: { x: x + f.width + 1.4, y: -6.6, w: 1.9, h: 1.25, g: 0 },
    };
    x += f.width + 3.6;
    if (!i) {
      S.tower = { x: x + 0.4, y: -6.5, tip: [x + 0.4, -5.1, 4.1], sig: 0 };
      x += 2.6;
    }
    return out;
  });
  if (!parts.length) S.tower = { x: 0, y: -6.5, tip: [0, -5.1, 4.1], sig: 0 };
  /* The couriers wait along the forge's belt, spread out so that one is never far from a job. */
  const n = 6;
  S.couriers = Array.from({ length: n }, (_, i) => {
    let at = x0 + ((x1 - x0) * (i + 0.5)) / n;
    if (Math.abs(at - S.tower.x) < 1.6) at = S.tower.x + 2;
    return { kind: 'courier', i: i % 4, x: at, y: -4.75, h: 0.95, a: -1.57, dock: [at, -4.75], job: null, ph: i };
  });
}

/** A box's place in a pile: three across, two deep, and up. */
export const heap = (q, i) => [
  q.x + ((i % 3) - 1) * 0.78,
  q.y + (0.5 - (Math.floor(i / 3) % 2)) * 0.78,
  0.12 + SZ / 2 + Math.floor(i / 6) * (SZ + 0.02),
];
