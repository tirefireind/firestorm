/* What things are, in words: for the callout, and for the list that says everything the floor shows. */
import { S, dur } from './state.js';
import { during, openAt, turnAt } from './feed.js';
import { figuresOf } from './words.js';

const PHASES = {
  starting: 'starting up',
  waiting: 'waiting on the model',
  thinking: 'thinking',
  responding: 'writing a reply',
  active: 'working',
  compacting: 'compacting its context',
  retrying: 'retrying the model',
  failed: 'stopped by an error',
};
const WORK = {
  read: 'reading',
  search: 'searching',
  edit: 'editing',
  shell: 'running a command',
  test: 'running tests',
  build: 'building',
  send: 'filing its result',
};
const TURNS = {
  reviewer: 'waiting on its reviewer',
  author: 'waiting on its author',
  director: 'waiting on a director',
  settling: 'settling before review',
  review: 'waiting on review',
  burnin: 'waiting out its burn-in',
  work: 'waiting for an agent',
};
export const sentence = t => t.charAt(0).toUpperCase() + t.slice(1) + '.';
const forHowLong = since => (since == null ? '' : ' for ' + dur(Math.max(0, S.now - since)));

function busy({ act, wait }) {
  if (!act) return wait ? 'waiting for its package' : 'getting into place';
  if (act.phase !== 'tool') return PHASES[act.phase] || PHASES.active;
  /* The feed's seconds, against the floor's minutes. */
  const s = act.since == null ? null : Math.max(1, Math.round(Date.now() / 1000 - act.since));
  return WORK[act.tool] + (s === null || s > 86400 ? '' : s < 90 ? `, ${s}s so far` : `, ${dur(s / 60)} so far`);
}

/** The lines under a thing's name. */
export function about(o) {
  if (o.kind === 'pile') {
    const q = o.storm.queued || {};
    const parts = [['ready', 'ready'], ['waiting', 'waiting on other items'], ['blocked', 'blocked']];
    const rows = q.rows_total ? [`${q.rows_open} of ${q.rows_total} burndown rows still open.`] : [];
    const counts = parts.filter(([k]) => q[k]).map(([k, w]) => `${q[k]} ${w}`);
    const when = S.live ? '' : 'Now, not then: ';
    return [`${when}${o.count} plan items nobody has started${counts.length ? ': ' + counts.join(', ') : ''}.`, ...rows];
  }
  if (o.kind === 'arm') return [o.b ? `Building for ${o.b.name}.` : 'Ready to build.'];
  if (o.kind === 'pr') {
    const p = o.data;
    const reading = p.reviews.filter(r => during(r, S.now)).length;
    if (!reading && p.merged != null && p.merged <= S.now) return ['Landing.'];
    const q = turnAt(p, S.now);
    const now = reading ? `being read by ${reading} agent${reading > 1 ? 's' : ''}` : TURNS[q.turn] || 'open';
    return [sentence(now + forHowLong(q.since)), ...(p.owner ? [`Written by ${p.owner}.`] : [])];
  }
  if (o.kind === 'task') {
    const t = o.data;
    const run = t.runs.find(r => during(r, S.now));
    if (run) return [sentence(`${run.kind === 'work' ? 'being worked on' : `follow-up on #${run.pr}`}${forHowLong(run.s)}`)];
    if (S.live && t.now) return [sentence((TURNS[t.now.turn] || TURNS.work) + forHowLong(t.now.since))];
    return [t.pr == null ? 'Waiting.' : `Waiting on #${t.pr}.`];
  }
  if (o.run) return [sentence(busy(o)), sentence(`on this${forHowLong(o.run.s)}`)];
  if (o.kind === 'rob' || o.kind === 'spot') return ['No session is using it.'];
  if (o.act) return [sentence(busy(o))];
  return [o.state === 'asleep' ? 'Not running.' : 'Up, with nothing to do.'];
}

export function tally() {
  const n = { review: 0, author: 0, director: 0 };
  for (const p of S.prs)
    if (openAt(p, S.now)) {
      const { turn } = turnAt(p, S.now);
      n[turn === 'reviewer' || turn === 'settling' ? 'review' : turn] += 1;
    }
  return `${n.review} in review, ${n.author} with their authors, ${n.director} waiting on a director`;
}

/** Everything on the floor, a line each. */
export function everything() {
  const line = o => `${o.name}: ${about(o).join(' ')}`;
  const figures = [...Object.keys(S.isles)].map(id => {
    const f = figuresOf(id).map(f => `${f.value} ${f.label}`);
    return f.length ? `${id}: ${f.join(', ')}.` : '';
  });
  return [
    `Open pull requests: ${tally()}.`,
    ...figures.filter(Boolean),
    ...S.bots.filter(b => b.run || b.kind === 'lead' || b.kind === 'flier').map(line),
    ...S.piles.map(line),
    ...S.items.filter(i => i.kind === 'pr').sort((a, b) => a.id - b.id).map(line),
    ...S.items.filter(i => i.kind === 'task').map(i => `${i.data.storm}, ${line(i)}`),
  ];
}
