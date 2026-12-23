/* One callout, only for what was clicked. It sits in the emptiest corner, and a line leads from it to the thing. */
import { $, S, dur } from './state.js';
import { focused, lookAt, proj, settled } from './camera.js';
import { needsDirector } from './feed.js';
import { FORGE } from './floor.js';
import { topOf } from './robots.js';
import { about, sentence, tally } from './tell.js';
import { AX, figuresOf, lengthOf, view } from './words.js';

const card = $('#card');
const leader = $('#lead');
let place = -1;
let shown = '';

const isIsle = o => o.x0 !== undefined;
const present = o =>
  isIsle(o) ? S.isles[o.id] === o : [S.piles, S.arms, S.bots, S.items].some(list => list.includes(o));

export function select(o) {
  S.sel = o;
  place = -1;
}

function anchor(o) {
  if (isIsle(o)) {
    const w = view.painted.find(q => q.t === o.id);
    if (!w) return [(o.x0 + o.x1) / 2, o.y0, 0];
    const k = lengthOf(w) / 2 + 0.45;
    return [w.x + AX[view.way][0] * k, w.y + AX[view.way][1] * k, 0];
  }
  if (o.kind === 'pile') return [o.x, o.y, 1.75];
  if (o.data) return [o.p[0], o.p[1], o.p[2] + 0.5];
  return [o.x, o.y, o.kind === 'arm' ? 1.9 : topOf(o) + 0.55];
}

const el = (tag, text, cls = '') => Object.assign(document.createElement(tag), { textContent: text, className: cls });

function contents(o) {
  if (!isIsle(o)) return { name: o.name, lines: about(o), figures: [], alerts: [], isle: '' };
  const storm = S.storms.find(s => s.id === o.id);
  const waiting = S.items.filter(i => i.kind === 'task' && i.data.storm === o.id && needsDirector(i.data));
  return {
    name: o.id === FORGE ? sentence(FORGE).slice(0, -1) : o.id,
    figures: figuresOf(o.id),
    lines: [...(storm && storm.paused ? ['Paused.'] : []), ...(o.id === FORGE ? [`Open pull requests: ${tally()}.`] : [])],
    alerts: waiting.map(i => `${i.name} has needed a director for ${dur(S.now - i.data.now.since)}`),
    isle: o.id,
    close: focused() === o.id,
  };
}
function fill(c) {
  const figures = el('div', '', 'figures');
  for (const f of c.figures) {
    const box = el('span', '');
    box.append(el('b', f.value), ` ${f.label}`);
    if (f.delta) {
      const delta = el('i', f.delta);
      delta.dataset.trend = f.trend;
      box.append(delta);
    }
    figures.append(box);
  }
  card.replaceChildren(el('b', c.name), ...(c.figures.length ? [figures] : []), ...c.lines.map(t => el('p', t)));
  card.append(...c.alerts.map(t => el('p', t, 'alert')));
  if (!c.isle) return;
  const look = el('button', c.close ? 'Show the whole floor' : 'Look closer');
  look.onclick = () => {
    lookAt(c.close ? '' : c.isle);
    place = -1;
  };
  card.append(look);
}

export function callout() {
  if (S.sel && !present(S.sel)) S.sel = null;
  card.hidden = !S.sel;
  leader.style.display = S.sel ? '' : 'none';
  if (!S.sel) {
    shown = '';
    return;
  }
  const c = contents(S.sel);
  const key = JSON.stringify(c);
  if (key !== shown) {
    shown = key;
    const held = card.contains(document.activeElement);
    fill(c);
    if (held) card.querySelector('button')?.focus();
  }
  const p = proj(...anchor(S.sel));
  const w = card.offsetWidth;
  const h = card.offsetHeight;
  const margin = 12;
  /* Five places along the top and five along the bottom, clear of the camera buttons. */
  const corner = k => {
    const x = margin + ((S.W - w - 2 * margin) * (k % 5)) / 4;
    return [x, k < 5 ? margin : S.H - h - margin - (x + w > S.W - 224 ? 48 : 0)];
  };
  const route = (x, y) => {
    const side = p[0] < x || p[0] > x + w;
    const X = p[0] < x ? x : p[0] > x + w ? x + w : p[0];
    const Y = side ? (y < S.H / 2 ? y + h - 18 : y + 18) : p[1] > y ? y + h : y;
    return [X, Y, side ? X + (p[0] > X ? 1 : -1) * Math.min(28, Math.abs(p[0] - X) / 2) : X];
  };
  if (place < 0 || settled()) {
    const busy = [
      ...S.bots.map(b => [b.x, b.y, b.kind === 'flier' ? 0.8 : 1.2]),
      ...S.items.map(i => i.p),
      ...S.piles.map(q => q.p),
      ...S.nodes.map(n => [n.x, n.y, 0.5]),
      ...view.painted.map(q => [q.x, q.y, 0]),
    ].map(q => proj(...q));
    const cost = k => {
      const [x, y] = corner(k);
      const [X, Y] = route(x, y);
      const dx = p[0] - X;
      const dy = p[1] - Y;
      const len2 = dx * dx + dy * dy || 1;
      const within = (q, m) => q[0] > x - m && q[0] < x + w + m && q[1] > y - m && q[1] < y + h + m;
      let total = Math.sqrt(len2) / 140 + (within(p, 24) ? 100 : 0);
      for (const q of busy) {
        if (within(q, 14)) total += 2;
        const u = ((q[0] - X) * dx + (q[1] - Y) * dy) / len2;
        const off = Math.hypot(X + dx * u - q[0], Y + dy * u - q[1]);
        if (u > 0 && u < 0.96 && off < Math.max(14, S.ux * 0.6)) total += 0.6;
      }
      return total;
    };
    const costs = Array.from({ length: 10 }, (_, k) => cost(k));
    const best = costs.indexOf(Math.min(...costs));
    if (place < 0 || costs[place] - costs[best] > 4) place = best;
  }
  const [x, y] = corner(place);
  const [X, Y, bend] = route(x, y);
  card.style.transform = `translate(${x}px,${y}px)`;
  if (p[0] < 0 || p[0] > S.W || p[1] < 0 || p[1] > S.H) leader.style.display = 'none';
  leader.firstElementChild.setAttribute('points', `${X},${Y} ${bend},${Y} ${p[0]},${p[1]}`);
  leader.lastElementChild.setAttribute('cx', p[0]);
  leader.lastElementChild.setAttribute('cy', p[1]);
}
