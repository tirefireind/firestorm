/* Words painted on the floor. They are drawn after the floor and before shadows and robots, so everything passes over
   them, and they turn to stay readable from wherever the reader stands. */
import { S, PITCH, gl } from './state.js';
import { program } from './boxes.js';
import { FORGE } from './floor.js';

/** The floor's four directions; `view.way` is the one nearest to the reader's left to right. */
export const AX = [[1, 0], [0, 1], [-1, 0], [0, -1]];
export const view = { way: 0, painted: [] };

const TAR = [0.141, 0.133, 0.227];
const TALL = 1.35; // letters lie on a tilted floor, so they are drawn taller than they are wide
const SHEET = [4096, 2048];
const FACE = { b: '700 px system-ui,sans-serif', r: '500 px system-ui,sans-serif', m: '600 px ui-monospace,Menlo,monospace' };

const sheet = document.createElement('canvas');
[sheet.width, sheet.height] = SHEET;
const ink = sheet.getContext('2d');
const words = new Map();
let pen = { x: 0, y: 0, h: 0 };
let dirty = false;
let prog, U, vao, atlas;

/* A word's place on the sheet of lettering, written there the first time it is asked for. */
function lettered(text, face, big) {
  const key = face + big + text;
  const known = words.get(key);
  if (known) return known;
  const px = big ? 150 : 88;
  const h = Math.ceil(px * 1.3);
  ink.font = FACE[face].replace('px', px + 'px');
  const w = Math.ceil(ink.measureText(text).width) + 12;
  if (pen.x + w > SHEET[0]) pen = { x: 0, y: pen.y + pen.h, h: 0 };
  if (pen.y + h > SHEET[1]) {
    words.clear();
    ink.clearRect(0, 0, ...SHEET);
    pen = { x: 0, y: 0, h: 0 };
  }
  ink.fillStyle = '#fff';
  ink.textBaseline = 'middle';
  ink.fillText(text, pen.x + 6, pen.y + h / 2);
  const word = { uv: [pen.x / SHEET[0], pen.y / SHEET[1], w / SHEET[0], h / SHEET[1]], len: w / px, tall: h / px };
  pen.x += w + 4;
  pen.h = Math.max(pen.h, h + 4);
  words.set(key, word);
  dirty = true;
  return word;
}
const BIG = 1.05;
export const lengthOf = p => lettered(p.t, p.f, p.em > BIG).len * p.em;

const WORD_VERTEX = `#version 300 es
precision highp float;
uniform vec4 cam, uv, ax;
uniform vec3 at;
uniform vec2 scale;
uniform float lift;
out vec2 t;
void main() {
  vec2 q = vec2(gl_VertexID & 1, gl_VertexID >> 1);
  t = uv.xy + vec2(q.x, 1. - q.y) * uv.zw;
  vec2 w = at.xy + ax.xy * (q.x - .5) + ax.zw * (q.y - .5);
  float sx = cam.x * w.x + cam.y * w.y, d = -cam.y * w.x + cam.x * w.y;
  gl_Position = vec4(sx * scale.x, (at.z * cam.z + d * cam.w + lift) * scale.y, (d * cam.z - at.z * cam.w) * .006, 1.);
}`;
const WORD_FRAGMENT = `#version 300 es
precision highp float;
in vec2 t;
uniform sampler2D tex;
uniform vec4 col;
out vec4 o;
void main() { o = vec4(col.rgb, col.a * texture(tex, t).a); }`;

export function startWords() {
  [prog, U] = program(WORD_VERTEX, WORD_FRAGMENT, ['cam', 'uv', 'ax', 'at', 'scale', 'lift', 'col']);
  vao = gl.createVertexArray();
  atlas = gl.createTexture();
  dirty = true;
  gl.bindTexture(gl.TEXTURE_2D, atlas);
  gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.LINEAR_MIPMAP_LINEAR);
  gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
  gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
  const sharp = gl.getExtension('EXT_texture_filter_anisotropic');
  if (sharp) gl.texParameterf(gl.TEXTURE_2D, sharp.TEXTURE_MAX_ANISOTROPY_EXT, 8);
}

/** Chooses which way the words run, with some reluctance to change. */
export function turnWords() {
  const d = AX.map(a => a[0] * Math.cos(S.yaw) + a[1] * Math.sin(S.yaw));
  const best = d.indexOf(Math.max(...d));
  if (d[best] - d[view.way] > 0.12) view.way = best;
}

/* al is -1 to start at the point, 0 to be centred on it, and 1 to end at it, along x. */
function spot(t, x, y, em, al = 0, f = 'r', a = 0.82) {
  const p = { t, x, y, em, f, a };
  p.x -= (al * lengthOf(p)) / 2;
  return p;
}
/* In front of an island, along whichever edge is nearest the reader. */
function edge(i, t, em, al, f, a, off) {
  const p = { t, em, f, a };
  const d = AX[view.way];
  const half = [(i.x1 - i.x0) / 2, (i.y1 - i.y0) / 2];
  if (!d[0]) half.reverse();
  const k = al * (half[0] - lengthOf(p) / 2);
  const r = half[1] + off;
  p.x = (i.x0 + i.x1) / 2 + d[0] * k + d[1] * r;
  p.y = (i.y0 + i.y1) / 2 + d[1] * k - d[0] * r;
  return p;
}

export function figuresOf(id) {
  if (id === FORGE) return S.figures;
  const forge = S.feedForges.find(f => f.storm === id);
  return forge ? forge.figures : S.storms.find(s => s.id === id)?.figures || [];
}
const STATIONS = { work: 'new work', follow_up: 'follow-up', review: 'review', rebase: 'rebase' };

function signs() {
  const { way } = view;
  const out = [];
  for (const i of Object.values(S.isles)) {
    const room = AX[way][0] ? i.x1 - i.x0 : i.y1 - i.y0;
    const first = figuresOf(i.id)[0];
    const paused = S.storms.find(s => s.id === i.id)?.paused;
    const small = { t: paused ? 'paused' : first ? `${first.value} ${first.label}` : '', em: 0.85, f: 'r' };
    let em = way & 1 ? 1.25 : 1.65;
    const name = lengthOf({ t: i.id, em, f: 'b' });
    let fits = (room - (small.t ? lengthOf(small) + 1 : 0)) / name;
    const both = small.t && fits >= 0.75;
    if (!both) fits = room / name;
    em *= Math.min(1, fits);
    out.push(edge(i, i.id, em, -1, 'b', 0.95, em * 0.62 + 0.3));
    if (both) out.push(edge(i, small.t, small.em, 1, 'r', 0.72, em * 0.62 + 0.38));
  }
  for (const n of S.nodes) {
    if (!n.robot) continue;
    const t = STATIONS[n.id] || n.id;
    const last = n.line.layer[n.id] === n.line.cols.length - 1;
    if (last) out.push(spot(t, S.isles[n.line.storm].x1 - 0.3, n.y, 0.52, 1, 'm'));
    else out.push(spot(way === 0 ? t + ' →' : way === 2 ? '← ' + t : t, n.x - 2.35, n.y + 0.05, 0.52, 1, 'm'));
  }
  for (const q of S.piles) {
    const t = q.count + (S.live ? ' queued' : ' queued now');
    out.push(way & 1 ? spot(t, q.x - 0.2, q.y + 2.95, 0.7, 0, 'b') : spot(t, q.x - 1.25, q.y + 3.85, 0.8, -1, 'b'));
  }
  for (const c of S.slots) if (c.pr) out.push(spot(String(c.pr.id), c.x, c.y - 1.65, 0.54, 0, 'b', 0.85));
  for (const f of S.forges) out.push(spot('trunk', f.trunk.x, f.trunk.y - 1.9, 0.56, 0, 'b', 0.85));
  for (const b of S.bots)
    if (b.kind === 'flier') out.push(spot(b.name, b.x + 2 * AX[way][1], b.y - 2 * AX[way][0], 0.66, 0, 'b', 0.9));
  return out;
}

export function paintWords(c, s) {
  view.painted = signs();
  /* Asked for before any is drawn: writing a new word can clear the sheet of the others. */
  let placed;
  do {
    const size = words.size;
    placed = view.painted.map(p => [p, lettered(p.t, p.f, p.em > BIG)]);
    if (words.size >= size) break;
  } while (true);
  gl.useProgram(prog);
  gl.bindVertexArray(vao);
  gl.activeTexture(gl.TEXTURE0);
  gl.bindTexture(gl.TEXTURE_2D, atlas);
  if (dirty) {
    gl.texImage2D(gl.TEXTURE_2D, 0, gl.ALPHA, gl.ALPHA, gl.UNSIGNED_BYTE, sheet);
    gl.generateMipmap(gl.TEXTURE_2D);
    dirty = false;
  }
  gl.uniform4f(U.cam, c, s, Math.cos(PITCH), Math.sin(PITCH));
  gl.uniform2f(U.scale, (2 * S.ux) / S.W, (2 * S.ux) / S.H);
  gl.uniform1f(U.lift, -0.7);
  gl.enable(gl.BLEND);
  gl.blendFuncSeparate(gl.SRC_ALPHA, gl.ONE_MINUS_SRC_ALPHA, gl.ZERO, gl.ONE);
  gl.depthMask(false);
  const d = AX[view.way];
  for (const [p, w] of placed) {
    const l = w.len * p.em;
    const h = w.tall * p.em * TALL;
    gl.uniform4f(U.uv, ...w.uv);
    gl.uniform4f(U.ax, d[0] * l, d[1] * l, -d[1] * h, d[0] * h);
    gl.uniform3f(U.at, p.x - S.mid[0], p.y - S.mid[1], 0.02);
    gl.uniform4f(U.col, ...TAR, p.a);
    gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4);
  }
  gl.depthMask(true);
  gl.disable(gl.BLEND);
}
