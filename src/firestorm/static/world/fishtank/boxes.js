/* Everything on the floor is a box. This keeps the list of them for one frame and hands it to the graphics card. */
import { S, PITCH, cv, gl, hex, stage } from './state.js';

/* affine 3x4 matrices, column major */
export const I = [1, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0];
const mul = (a, b) => {
  const o = [];
  for (let c = 0; c < 4; c++)
    for (let r = 0; r < 3; r++)
      o.push(a[r] * b[c * 3] + a[3 + r] * b[c * 3 + 1] + a[6 + r] * b[c * 3 + 2] + (c === 3 ? a[9 + r] : 0));
  return o;
};
export const T = (m, x, y, z) => mul(m, [1, 0, 0, 0, 1, 0, 0, 0, 1, x, y, z]);
export const RZ = (m, a) => {
  const c = Math.cos(a);
  const s = Math.sin(a);
  return mul(m, [c, s, 0, -s, c, 0, 0, 0, 1, 0, 0, 0]);
};
export const RX = (m, a) => {
  const c = Math.cos(a);
  const s = Math.sin(a);
  return mul(m, [1, 0, 0, 0, c, s, 0, -s, c, 0, 0, 0]);
};
export const RY = (m, a) => {
  const c = Math.cos(a);
  const s = Math.sin(a);
  return mul(m, [c, 0, -s, 0, 1, 0, s, 0, c, 0, 0, 0]);
};
export const SC = (m, k) => mul(m, [k, 0, 0, 0, k, 0, 0, 0, k, 0, 0, 0]);

const F = 18; // numbers per box: three axes, a centre, colour and glow, taper
const MAX = 16000;
const buf = new Float32Array(F * MAX);
let n = 0;

/** A box in frame m. `glow` 1 ignores the light; tx and ty narrow its top. */
export function box(m, x, y, z, sx, sy, sz, col, glow = 0, tx = 1, ty = 1) {
  if (n >= MAX) return;
  const o = n++ * F;
  for (let i = 0; i < 3; i++) {
    buf[o + i] = m[i] * sx;
    buf[o + 3 + i] = m[3 + i] * sy;
    buf[o + 6 + i] = m[6 + i] * sz;
    buf[o + 9 + i] = m[i] * x + m[3 + i] * y + m[6 + i] * z + m[9 + i];
    buf[o + 12 + i] = col[i];
  }
  buf[o + 15] = glow;
  buf[o + 16] = tx;
  buf[o + 17] = ty;
}
/** A bar from (x1, z1) to (x2, z2) in the plane y of frame m. */
export function bar(m, x1, z1, x2, z2, y, t, col) {
  const at = RY(T(m, (x1 + x2) / 2, y, (z1 + z2) / 2), -Math.atan2(z2 - z1, x2 - x1));
  box(at, 0, 0, 0, Math.hypot(x2 - x1, z2 - z1) + t * 0.7, t, t, col);
}
export const count = () => n;

const DAY = hex('#e4e3d6');
const BOX_VERTEX = `#version 300 es
precision highp float;
precision highp int;
in vec3 p, X, Y, Z, P;
in vec4 col;
in vec2 tap;
uniform vec4 cam;
uniform vec2 scale;
uniform float lift;
uniform int shadow;
uniform vec3 L;
out vec3 w;
flat out vec4 c;
void main() {
  vec3 q = p;
  q.xy *= mix(vec2(1.), tap, p.z + .5);
  w = X * q.x + Y * q.y + Z * q.z + P;
  if (shadow == 1) {
    w.xy -= L.xy / L.z * max(w.z, 0.);
    w.z = .004;
  }
  float sx = cam.x * w.x + cam.y * w.y, d = -cam.y * w.x + cam.x * w.y;
  gl_Position = vec4(sx * scale.x, (w.z * cam.z + d * cam.w + lift) * scale.y, (d * cam.z - w.z * cam.w) * .006, 1.);
  c = col;
}`;
const BOX_FRAGMENT = `#version 300 es
precision highp float;
precision highp int;
in vec3 w;
flat in vec4 c;
uniform vec4 cam;
uniform vec3 L;
uniform int shadow;
out vec4 o;
void main() {
  if (shadow == 1) {
    o = vec4(vec3(.82), 1.);
    return;
  }
  vec3 g = normalize(cross(dFdx(w), dFdy(w)));
  vec3 v = vec3(cam.y * cam.z, -cam.x * cam.z, cam.w);
  if (dot(g, v) < 0.) g = -g;
  float d = max(dot(g, L), 0.);
  o = vec4(mix(c.rgb * (.56 + .5 * d), c.rgb, c.a), 1.);
}`;

export function program(vertex, fragment, uniforms) {
  const shader = (type, text) => {
    const o = gl.createShader(type);
    gl.shaderSource(o, text);
    gl.compileShader(o);
    if (!gl.getShaderParameter(o, gl.COMPILE_STATUS)) throw Error(gl.getShaderInfoLog(o));
    return o;
  };
  const p = gl.createProgram();
  gl.attachShader(p, shader(gl.VERTEX_SHADER, vertex));
  gl.attachShader(p, shader(gl.FRAGMENT_SHADER, fragment));
  gl.linkProgram(p);
  if (!gl.getProgramParameter(p, gl.LINK_STATUS)) throw Error(gl.getProgramInfoLog(p));
  return [p, Object.fromEntries(uniforms.map(k => [k, gl.getUniformLocation(p, k)]))];
}

const PARTS = [['X', 3, 0], ['Y', 3, 12], ['Z', 3, 24], ['P', 3, 36], ['col', 4, 48], ['tap', 2, 64]];
let prog, U, vao, instances, slots;

export function startBoxes() {
  [prog, U] = program(BOX_VERTEX, BOX_FRAGMENT, ['cam', 'scale', 'lift', 'shadow', 'L']);
  const v = [];
  for (let axis = 0; axis < 3; axis++)
    for (const side of [-0.5, 0.5]) {
      const at = (a, b) => {
        const r = [0, 0, 0];
        r[axis] = side;
        r[(axis + 1) % 3] = a;
        r[(axis + 2) % 3] = b;
        return r;
      };
      v.push(...at(-0.5, -0.5), ...at(0.5, -0.5), ...at(0.5, 0.5), ...at(-0.5, -0.5), ...at(0.5, 0.5), ...at(-0.5, 0.5));
    }
  vao = gl.createVertexArray();
  gl.bindVertexArray(vao);
  gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer());
  gl.bufferData(gl.ARRAY_BUFFER, new Float32Array(v), gl.STATIC_DRAW);
  const p = gl.getAttribLocation(prog, 'p');
  gl.enableVertexAttribArray(p);
  gl.vertexAttribPointer(p, 3, gl.FLOAT, false, 12, 0);
  instances = gl.createBuffer();
  gl.bindBuffer(gl.ARRAY_BUFFER, instances);
  gl.bufferData(gl.ARRAY_BUFFER, buf.byteLength, gl.DYNAMIC_DRAW);
  slots = PARTS.map(([name, size, at]) => [gl.getAttribLocation(prog, name), size, at]);
  for (const [at] of slots) {
    gl.enableVertexAttribArray(at);
    gl.vertexAttribDivisor(at, 1);
  }
  gl.enable(gl.DEPTH_TEST);
  gl.depthFunc(gl.LEQUAL);
}

const from = first => {
  for (const [at, size, off] of slots) gl.vertexAttribPointer(at, size, gl.FLOAT, false, F * 4, off + first * F * 4);
};

/**
 * One frame. `floor` draws what lies flat, `solid` what casts a shadow and `glow` what does not; `paint` puts words on
 * the floor between them, so everything passes over the words.
 */
export function frame({ floor, solid, glow, paint }) {
  const dpr = Math.min(devicePixelRatio || 1, 2);
  const w = Math.round(S.W * dpr);
  const h = Math.round(S.H * dpr);
  if (cv.width !== w || cv.height !== h) {
    cv.width = w;
    cv.height = h;
  }
  const c = Math.cos(S.yaw);
  const s = Math.sin(S.yaw);
  n = 0;
  floor();
  const ground = n;
  solid();
  const shaded = n;
  glow();
  for (let i = 0; i < n; i++) {
    buf[i * F + 9] -= S.mid[0];
    buf[i * F + 10] -= S.mid[1];
  }
  stage.style.background = '#e4e3d6';
  gl.viewport(0, 0, w, h);
  gl.clearColor(...DAY, 1);
  gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT | gl.STENCIL_BUFFER_BIT);
  const use = () => {
    gl.useProgram(prog);
    gl.bindVertexArray(vao);
    gl.bindBuffer(gl.ARRAY_BUFFER, instances);
  };
  use();
  gl.bufferSubData(gl.ARRAY_BUFFER, 0, buf, 0, n * F);
  const l = Math.hypot(0.35, 0.62, 1);
  gl.uniform4f(U.cam, c, s, Math.cos(PITCH), Math.sin(PITCH));
  gl.uniform2f(U.scale, (2 * S.ux) / S.W, (2 * S.ux) / S.H);
  gl.uniform1f(U.lift, -0.7);
  gl.uniform3f(U.L, -0.35 / l, -0.62 / l, 1 / l);
  from(0);
  gl.uniform1i(U.shadow, 0);
  gl.drawArraysInstanced(gl.TRIANGLES, 0, 36, ground);
  paint(c, s);
  use();
  /* Shadows: every solid box flattened along the light, darkening each pixel once however many overlap there. */
  from(ground);
  gl.uniform1i(U.shadow, 1);
  gl.enable(gl.BLEND);
  gl.blendFunc(gl.DST_COLOR, gl.ZERO);
  gl.enable(gl.STENCIL_TEST);
  gl.stencilFunc(gl.EQUAL, 0, 255);
  gl.stencilOp(gl.KEEP, gl.KEEP, gl.INCR);
  gl.depthMask(false);
  gl.drawArraysInstanced(gl.TRIANGLES, 0, 36, shaded - ground);
  gl.depthMask(true);
  gl.disable(gl.STENCIL_TEST);
  gl.disable(gl.BLEND);
  gl.uniform1i(U.shadow, 0);
  gl.drawArraysInstanced(gl.TRIANGLES, 0, 36, n - ground);
}
