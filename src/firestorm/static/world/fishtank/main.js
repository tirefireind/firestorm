/* The fish tank: agents at work, drawn from /public/fishtank.json and nothing else. */
import { $, S, cv, gl, stage, still } from './state.js';
import { frame, startBoxes } from './boxes.js';
import { follow, lookAt, onMove, refit, swivel } from './camera.js';
import { callout } from './card.js';
import { clockOf, take } from './feed.js';
import { lay, shape } from './floor.js';
import { takeHold } from './hands.js';
import { LAYERS } from './scenery.js';
import { jump, sim } from './shift.js';
import { everything } from './tell.js';
import { paintWords, startWords, turnWords } from './words.js';

const FEED = '/public/fishtank.json';
const EVERY = 3000;
const STALE = 20000;

let laid = '';
let heard = 0; // when the last feed arrived, on this page's clock
let failed = false;

const say = t => {
  if ($('#say').textContent !== t) $('#say').textContent = t;
};
const touch = matchMedia('(pointer: coarse)').matches;
const HOW = touch
  ? 'Pinch to zoom, drag to move, twist to turn. Tap anything to see what it is.'
  : 'Scroll to zoom, drag to move, Shift-drag to turn. Click anything to see what it is.';

function draw() {
  S.W = stage.clientWidth;
  S.H = stage.clientHeight;
  if (!gl || !S.W || !laid) return;
  const dt = swivel();
  turnWords();
  follow(dt);
  frame({ ...LAYERS, paint: paintWords });
  callout();
}

/* ---- the clock ---- */

const span = () => Math.round((S.edge - S.since) / 60) + ' hours';
function controls() {
  $('#clock').textContent = clockOf(S.now).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
  const scrub = $('#scrub');
  scrub.min = S.since;
  scrub.max = S.edge;
  if (document.activeElement !== scrub || S.playing) scrub.value = S.now;
  $('#live').setAttribute('aria-pressed', S.live);
  $('#play').textContent = S.live ? `Replay the last ${span()}` : S.playing ? 'Pause' : 'Play';
  if (!S.live) return;
  if (failed && performance.now() - heard > STALE)
    say(`Firestorm isn't answering. This is how it stood at ${clockOf(S.edge).toLocaleTimeString()}.`);
  else say(S.storms.length ? `Live. ${HOW}` : 'Live. No storms are running.');
}
function goLive() {
  Object.assign(S, { live: true, playing: true });
  jump(S.edge + (performance.now() - heard) / 60000);
  list();
  draw();
}
function replayFrom(t, playing) {
  Object.assign(S, { live: false, playing });
  jump(t);
  say('A replay. It shows who worked on what, and when; what each agent was doing inside its work is known only live.');
  draw();
}

function advance(dt) {
  if (S.live) S.now = Math.max(S.now, S.edge + (performance.now() - heard) / 60000);
  else if (S.playing) {
    S.now += (dt * S.rate) / 60;
    if (S.now >= S.edge) return goLive();
  }
  /* A fast replay moves its robots faster too, or they would never arrive. */
  const k = S.live || !S.playing || S.rate === 1 ? 1 : S.rate > 30 ? 4 : 1.6;
  for (let left = dt * k; left > 1e-6; left -= 0.04) sim(Math.min(left, 0.04));
}

/* ---- the feed ---- */

function list() {
  if (!$('#list').open) return;
  const rows = everything();
  const ul = $('#everything');
  while (ul.children.length > rows.length) ul.lastChild.remove();
  rows.forEach((t, i) => {
    const li = ul.children[i] || ul.appendChild(document.createElement('li'));
    if (li.textContent !== t) li.textContent = t;
  });
}

function relay() {
  const next = shape();
  if (next === laid) return;
  const first = !laid;
  laid = next;
  lay();
  jump(S.live ? S.edge : S.now);
  const look = $('#look');
  look.replaceChildren(look.options[0], look.options[1], ...Object.keys(S.isles).map(id => new Option(id, id)));
  /* A whole floor is too small to read on a phone, so it opens on the busiest storm. */
  if (first && stage.clientWidth < 760) {
    const at = id => S.runs.filter(r => r.storm === id && r.e === null).length;
    const authors = S.storms.filter(s => s.kind === 'author').sort((a, b) => at(b.id) - at(a.id));
    if (authors.length) return lookAt(authors[0].id);
  }
  refit();
}

async function hear() {
  if (document.hidden) return;
  try {
    const answer = await fetch(FEED, { cache: 'no-store' });
    if (!answer.ok) throw Error(answer.status);
    take(await answer.json());
    heard = performance.now();
    failed = false;
    relay();
    if (S.live && still) jump(S.edge);
  } catch (e) {
    failed = true;
    if (!heard) say("Firestorm isn't answering. Trying again.");
    if (!(e instanceof TypeError)) console.error(e);
    return;
  } finally {
    clearTimeout(hear.next);
    hear.next = setTimeout(hear, EVERY);
  }
  if (still || !gl) {
    controls();
    draw();
  }
}

/* ---- starting ---- */

let last = 0;
function loop(t) {
  const dt = Math.min(0.05, (t - last) / 1000);
  last = t;
  if (laid) {
    advance(dt);
    controls();
    draw();
  }
  requestAnimationFrame(loop);
}

if (gl) {
  startBoxes();
  startWords();
  cv.addEventListener('webglcontextlost', e => e.preventDefault());
  cv.addEventListener('webglcontextrestored', () => {
    startBoxes();
    startWords();
  });
} else {
  stage.hidden = true;
  $('#list').open = true;
}
onMove(draw);
takeHold(() => still && draw());
$('#look').onchange = e => e.target.value !== 'free' && lookAt(e.target.value);
$('#live').onclick = goLive;
$('#play').hidden = still;
$('#play').onclick = () => {
  if (S.live) replayFrom(S.since, true);
  else S.playing = !S.playing;
};
$('#rate').onchange = e => (S.rate = +e.target.value);
S.rate = +$('#rate').value;
$('#scrub').oninput = e => {
  replayFrom(+e.target.value, false);
  if (still) controls();
};
$('#list').ontoggle = list;
setInterval(() => laid && list(), 1000);
addEventListener('resize', () => still && draw());
let hidden = 0;
document.addEventListener('visibilitychange', async () => {
  if (document.hidden) {
    hidden = performance.now();
    return;
  }
  const away = performance.now() - hidden;
  await hear();
  if (S.live && laid && away > 10000) goLive(); // skip what was missed, and do not act it all out at once
});
hear();
if (!still) requestAnimationFrame(loop);
