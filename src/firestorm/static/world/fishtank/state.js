/* What every part of the fish tank shares: the page, the palette, and the floor as it stands. */
export const $ = s => document.querySelector(s);
export const stage = $('#stage');
export const cv = $('#cv');
export const gl = cv.getContext('webgl2', { antialias: true, stencil: true });
export const still = matchMedia('(prefers-reduced-motion: reduce)').matches;

/** Reads a #rrggbb colour as three numbers from 0 to 1. */
export const hex = h => [1, 3, 5].map(i => parseInt(h.slice(i, i + 2), 16) / 255);
export const C = {
  light: hex('#efece1'),
  mid: hex('#b9b6b4'),
  dark: hex('#45425c'),
  black: hex('#24223a'),
  cyan: hex('#5fe3ff'),
  red: hex('#ff4a36'),
  off: hex('#4b4862'),
  spot: hex('#ffe79c'),
  mat: hex('#d3d1c1'),
  orange: hex('#e0662f'),
  green: hex('#8fb238'),
  gold: hex('#f5b90f'),
  blue: hex('#2f86b8'),
};
/** Storm colours, in the order storms are laid out: authors first, then reviewers. */
export const AUTHORS = [C.orange, hex('#9a62b5'), C.green, hex('#d4486c'), hex('#c9a227'), hex('#5b7fc7')];
export const REVIEWERS = [C.blue, hex('#2fa396'), hex('#6d6ad0')];
/** Package colours, picked by number so one keeps its colour everywhere it goes. */
export const PAINT = [C.orange, C.blue, C.green, hex('#c9a227'), hex('#d4486c'), hex('#9a62b5'), hex('#2fa396')];

export const rnd = (a, b) => a + Math.random() * (b - a);
export const wrap = a => Math.atan2(Math.sin(a), Math.cos(a));
/** Moves v towards t, faster for a larger k, by the same path whatever the frame rate. */
export const near = (v, t, k, dt) => v + (t - v) * (1 - Math.exp(-k * dt));
/** A span of minutes, short: 42m, 4.2h, 3.1d. */
export const dur = m =>
  m == null ? '' : m < 60 ? Math.max(1, Math.round(m)) + 'm' : m < 2880 ? (m / 60).toFixed(1) + 'h' : (m / 1440).toFixed(1) + 'd';

/** The tilt of the camera. Everything else about the view can change. */
export const PITCH = 0.6;

export const S = {
  /* the clock. Minutes count from the first feed this page read; `edge` is the newest minute it knows about */
  now: 0,
  edge: 0,
  since: 0,
  live: true,
  playing: true,
  rate: 1,
  time: 0,
  /* what the feed said, merged in place so that robots and packages can hold on to it */
  storms: [],
  runs: [],
  prs: [],
  tasks: [],
  overseers: [],
  figures: [],
  feedForges: [],
  /* the floor, rebuilt by floor.js when the storms on it change */
  isles: {},
  lines: [],
  nodes: [],
  forges: [],
  slots: [],
  closers: {},
  docks: {},
  piles: [],
  arms: [],
  bins: [],
  obstacles: [],
  tower: null,
  /* what moves */
  items: [],
  bots: [],
  couriers: [],
  flights: [],
  links: [],
  lookUp: 0,
  /* the view */
  W: 1,
  H: 1,
  ux: 1,
  mid: [0, 0],
  yaw: 0.42,
  turned: false,
  sel: null,
  hover: null,
};

export const stormOf = id => S.storms.find(s => s.id === id);
export const lineOf = id => S.lines.find(l => l.id === id);
/** A repository, by the number the feed gives it. */
export const forgeOf = id => S.forges.find(f => f.id === id);
