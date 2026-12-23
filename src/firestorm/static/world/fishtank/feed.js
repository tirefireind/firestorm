/* The feed, and the one question asked of it: where was this at minute t? */
import { S, PAINT, forgeOf, stormOf, lineOf } from './state.js';

let base = 0;
const minute = s => (s == null ? null : (s - base) / 60);
/** The wall-clock time of a minute on the floor. */
export const clockOf = m => new Date((base + m * 60) * 1000);

/* A row keeps its object from one feed to the next: a robot's run and a package's work are these objects. */
function merge(held, rows, key) {
  const old = new Map(held.map(o => [o.key, o]));
  const seen = new Map();
  return rows.map(row => {
    let k = key(row);
    const n = seen.get(k) || 0;
    seen.set(k, n + 1);
    if (n) k += '+' + n; // two agents can start on one pull request in the same second
    const o = old.get(k) || { key: k };
    old.delete(k);
    return Object.assign(o, row);
  });
}

export function take(feed) {
  if (!base) base = feed.at;
  S.edge = minute(feed.at);
  S.since = minute(feed.since);
  S.storms = merge(S.storms, feed.storms, s => s.id);
  S.overseers = feed.overseers;
  S.figures = feed.figures;
  S.feedForges = feed.forges;

  S.runs = merge(S.runs, feed.runs, r => [r.storm, r.kind, r.task ?? '', r.pr ?? '', r.start].join('/'));
  for (const r of S.runs) {
    r.s = minute(r.start);
    r.e = minute(r.end);
  }
  /* The feed lists runs newest first. Everything here reads them in the order they happened. */
  S.runs.sort((a, b) => a.s - b.s);

  const before = S.prs;
  S.prs = merge(before, feed.prs, p => p.forge + '#' + p.pr);
  for (const p of S.prs) {
    p.open = minute(p.opened);
    p.merged = minute(p.landed);
    p.closed = p.merged ?? minute(p.left);
    p.now = p.closed == null ? { turn: p.turn, since: minute(p.since) } : null;
    readPR(p);
  }
  /* One that is no longer listed was closed, or left the storm's scope, and nobody had reviewed it lately. */
  for (const p of before)
    if (!S.prs.includes(p) && feed.forges.some(f => f.id === p.forge)) {
      if (p.closed == null) p.closed = S.edge;
      p.now = null;
      if (p.closed > S.edge - 10) S.prs.push(p);
    }

  const open = new Map(feed.tasks.map(t => [t.storm + '/' + t.task, t]));
  for (const r of S.runs) {
    const k = r.storm + '/' + r.task;
    if (r.task != null && !open.has(k)) open.set(k, { storm: r.storm, task: r.task, pr: r.pr, turn: null, since: null });
  }
  S.tasks = merge(S.tasks, [...open.values()], t => t.storm + '/' + t.task);
  for (const t of S.tasks) readTask(t);
}

/* The moments that changed whose turn a pull request was, for a replay. */
function readPR(p) {
  const mine = S.runs.filter(r => r.pr === p.pr && r.forge === p.forge);
  p.reviews = mine.filter(r => r.kind === 'review');
  p.repairs = mine.filter(r => r.kind !== 'review');
  p.owner = p.repairs.length ? p.repairs[p.repairs.length - 1].storm : null;
  p.col = PAINT[p.pr % PAINT.length];
  p.marks = p.open == null || p.open < S.since ? [] : [[p.open, 'reviewer']];
  for (const r of mine) {
    if (r.e == null || !r.outcome) continue;
    p.marks.push([r.e, r.outcome === 'approve' ? 'director' : r.outcome === 'request_changes' ? 'author' : 'reviewer']);
  }
  p.marks.sort((a, b) => a[0] - b[0]);
}

function readTask(t) {
  t.runs = S.runs.filter(r => r.task === t.task && r.storm === t.storm);
  t.pr = t.runs.reduce((pr, r) => r.pr ?? pr, t.pr);
  t.col = PAINT[(t.pr || t.task) % PAINT.length];
  t.now = t.turn ? { turn: t.turn, since: minute(t.since) } : null;
  const last = t.runs[t.runs.length - 1];
  const forge = last ? last.forge : stormOf(t.storm)?.forge;
  const p = t.pr != null && S.prs.find(p => p.pr === t.pr && p.forge === forge);
  t.start = t.runs.length ? t.runs[0].s : -1e9;
  t.merged = p && p.merged != null ? p.merged : null;
  t.end = t.now || (last && last.e == null) ? null : t.merged ?? (last ? last.e : -1e9);
}

export const during = (r, t) => r.s <= t && (r.e === null || r.e > t);
/* In a replay the next run is known, so its package sets off early enough to be waiting at the stop. */
export const lead = () => (S.rate === 1 ? 9 : S.rate > 30 ? (9 * S.rate) / 4 : (9 * S.rate) / 1.6) / 60;
export const soon = (r, t) => r.s > t && r.s <= t + lead();

/* The latest turn is known from when it began, not only now. */
const known = (now, t) => now && (S.live || t >= S.edge || (now.since != null && t >= now.since));

/** Whose turn a pull request is, and since when if that is known. */
export function turnAt(p, t) {
  if (known(p.now, t)) return p.now;
  const on = p.reviews.find(r => during(r, t));
  if (on) return { turn: 'reviewer', since: on.s };
  const mark = p.marks.filter(m => m[0] <= t).pop();
  if (mark) return { turn: mark[1], since: mark[0] };
  /* Before anything on record, it was the turn of whoever moved next: its author if that was a push. */
  const next = p.marks.find(m => m[0] > t) || (p.now && [0, p.now.turn]);
  return { turn: next && next[1] === 'reviewer' ? 'author' : 'reviewer', since: null };
}
export const openAt = (p, t) => (p.open == null || p.open <= t) && (p.closed == null || p.closed > t);
/** Whether its package is on the floor: while it is open, and until whoever is reading it is done. */
export const hereAt = (p, t) => openAt(p, t) || p.reviews.some(r => during(r, t));

/** Where a pull request is: land, gone, review, rack (its slot at the forge), or the storm working on it. */
export function placeOf(p, t) {
  if (!hereAt(p, t)) return p.merged != null && p.merged <= t ? 'land' : 'gone';
  const work = p.repairs.find(r => during(r, t));
  if (work && S.docks[work.storm]) return work.storm;
  if (p.reviews.some(r => during(r, t) || soon(r, t))) return 'review';
  return turnAt(p, t).turn === 'reviewer' ? 'review' : 'rack';
}
/** The belt a pull request is reviewed on: its reviewer's, or the forge's usual one while it waits. */
export function reviewLine(p, t) {
  const r = p.reviews.find(r => during(r, t)) || p.reviews.find(r => soon(r, t));
  return (r && lineOf(r.storm)) || lineOf(forgeOf(p.forge).storm);
}

export const liveTask = (t, u) => t.start <= u + lead() && (t.end == null || t.end > u);
/** The step of its storm's chart a task is at, or closed. */
export function nodeOf(t, u) {
  if (!liveTask(t, u)) return 'closed';
  const r = t.runs.find(r => during(r, u)) || t.runs.find(r => soon(r, u));
  if (r) return r.kind;
  const at = lineOf(t.storm).at;
  if (known(t.now, u)) {
    if (t.now.turn === 'burnin' && at.burnin) return 'burnin';
    if (t.now.turn === 'work' && t.pr == null && at.open) return 'open';
  }
  return 'review';
}
export const needsDirector = t => S.live && t.now && t.now.turn === 'director';
