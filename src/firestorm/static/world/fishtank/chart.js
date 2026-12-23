/* Turns a storm's declared chart into belts: longest-path layers, then the row order with the shortest belts. */
export const CX = 3.4; // between columns
export const ROWP = 2.7; // between rows
export const BZ = 0.11; // the top of a belt
export const SZ = 0.62; // the side of a package

function plan(chart) {
  const out = n => chart.edges.filter(e => e[0] === n).map(e => e[1]);
  const layer = { [chart.entry]: 0 };
  for (let i = 0; i < chart.nodes.length; i++)
    for (const [a, b] of chart.edges) if (layer[a] !== undefined) layer[b] = Math.max(layer[b] || 0, layer[a] + 1);

  /* An edge that skips a layer passes through a stand-in on each one, so belts never cross a station. */
  const cols = [];
  const hops = [];
  const chains = {};
  for (const n of chart.nodes) (cols[layer[n.id]] ??= []).push(n.id);
  for (const [a, b] of chart.edges) {
    const chain = [a];
    for (let l = layer[a] + 1; l < layer[b]; l++) {
      const via = `${a}>${b}@${l}`;
      cols[l].push(via);
      chain.push(via);
    }
    chain.push(b);
    for (let i = 0; i + 1 < chain.length; i++) hops.push([chain[i], chain[i + 1]]);
    chains[a + '>' + b] = chain;
  }

  const rows = Math.max(...cols.map(c => c.length));
  let best = Infinity;
  let row = null;
  let tries = 0;
  const placeColumn = (l, at, cost) => {
    if (cost >= best) return;
    if (l === cols.length) {
      best = cost;
      row = { ...at };
      return;
    }
    placeStep(l, 0, [], at, cost);
  };
  const placeStep = (l, i, used, at, cost) => {
    if (cost >= best || (row && ++tries > 60000)) return;
    if (i === cols[l].length) return placeColumn(l + 1, at, cost);
    const n = cols[l][i];
    const into = hops.filter(h => h[1] === n);
    for (let r = 0; r < rows; r++) {
      if (used.includes(r)) continue;
      let c = cost + 0.01 * r * i + (l === 0 ? Math.abs(r - (rows - 1) / 2) * 0.1 : 0);
      for (const [a] of into) {
        c += Math.abs(at[a] - r);
        for (const [p, q] of hops)
          if (q !== n && at[q] !== undefined && cols[l].includes(q) && (at[p] - at[a]) * (at[q] - r) < 0) c += 2;
      }
      placeStep(l, i + 1, [...used, r], { ...at, [n]: r }, c);
    }
  };
  placeColumn(0, {}, 0);
  return { ...chart, layer, row, rows, cols, chains, out };
}

const pos = (l, k) => ({ x: l.ox + (l.at[k] ? l.layer[k] : +k.split('@')[1]) * CX, y: l.oy + l.row[k] * ROWP });

/** The corners of the belt from step a to step b. */
export function road(l, a, b) {
  const chain = l.chains[a + '>' + b];
  const pts = [];
  for (let i = 0; i + 1 < chain.length; i++) {
    const p = pos(l, chain[i]);
    const q = pos(l, chain[i + 1]);
    pts.push([p.x + 1.9, p.y], [p.x + 1.9, q.y], [q.x, q.y]);
  }
  pts[pts.length - 1][2] = b;
  return pts;
}

/** The steps from a to b along declared edges, or null when the chart has no such way. */
export function walk(l, a, b) {
  const seen = new Set();
  const go = n => {
    if (n === b) return [n];
    if (seen.has(n)) return null;
    seen.add(n);
    for (const m of l.out(n)) {
      const rest = go(m);
      if (rest) return [n, ...rest];
    }
    return null;
  };
  return go(a);
}

/** Every belt once: the union of the roads of all declared edges, as [x, y, x, y]. */
function belts(l) {
  const across = {};
  const along = {};
  const e = pos(l, l.entry);
  (across[e.y] ??= []).push([e.x - 1.5, e.x]);
  for (const [a, b] of l.edges) {
    let p = Object.values(pos(l, a));
    for (const q of road(l, a, b)) {
      if (q[0] !== p[0]) (across[p[1]] ??= []).push([p[0], q[0]]);
      else if (q[1] !== p[1]) {
        const k = p[0] + '|' + p[1] + '|' + Math.sign(q[1] - p[1]);
        if (!along[k] || Math.abs(q[1] - p[1]) > Math.abs(along[k][3] - along[k][1])) along[k] = [p[0], p[1], q[0], q[1]];
      }
      p = q;
    }
  }
  const found = Object.values(along);
  for (const y in across) {
    let cur = null;
    for (const s of across[y].sort((a, b) => a[0] - b[0])) {
      if (cur && s[0] <= cur[2] + 0.01) cur[2] = Math.max(cur[2], s[1]);
      else found.push((cur = [s[0], +y, s[1], +y]));
    }
  }
  return found;
}

/** A chart standing on the floor. `form` is tasks, review or landing. */
export function lineAt(chart, form, id, storm, ox, oy, col) {
  const l = { ...plan(chart), form, id, storm, ox, oy, col, run: 0, at: {} };
  for (const n of l.nodes) {
    const leaf = !l.out(n.id).length;
    const robot = leaf && n.kind === 'robot';
    const last = l.layer[n.id] === l.cols.length - 1;
    l.at[n.id] = {
      id: n.id,
      line: l,
      x: ox + l.layer[n.id] * CX,
      y: oy + l.row[n.id] * ROWP,
      leaf,
      robot,
      press: leaf && n.kind === 'press',
      siding: form === 'tasks' && !leaf && (n.id === 'review' || n.id === 'open'),
      bay: [],
      g: 0,
      ram: 0,
      pitch: robot ? 1.3 : 0.86,
      slots: robot && last ? 3 : 2,
    };
  }
  l.belts = belts(l);
  l.endX = ox + (l.cols.length - 1) * CX;
  l.topY = oy + (l.rows - 1) * ROWP;
  return l;
}
