import type { BuildingFloor, ModelSketch } from "../api/client";

// A building model drawn in software on a plain canvas: parallel projection and a
// depth buffer, so it is right from every side, from above and from below, and
// needs no WebGL and no library. The scale is one for the model and the canvas,
// never fitted to the angle: turning does not zoom, and nothing is ever cut.

type V3 = [number, number, number];
interface Face { rings: V3[][]; n: V3; rgb: V3 }
interface Edge { a: V3; b: V3; n: V3[]; rgb: V3 }
/** Points are metres from the middle of the model: east, north, up. */
export interface Scene { faces: Face[]; edges: Edge[]; rXY: number; r: number;
  /** Of a bridge: the middle of its deck, every few metres from one end to the other. */
  path: V3[] }

const HUE: Record<string, V3> = {
  basement: [120, 113, 108], ground: [214, 178, 130], upper: [226, 204, 170],
  roof_room: [186, 146, 110], roof: [186, 146, 110], balcony: [198, 188, 172],
  deck: [196, 190, 180], pier: [158, 150, 140], abutment: [158, 150, 140],
};
/** Two walls that turn less than this between them are one curved wall. */
const SHARP = Math.cos((25 * Math.PI) / 180);
const PAD = 0.94;

const area = (r: number[][]) =>
  r.reduce((a, p, i) => { const q = r[(i + 1) % r.length]; return a + p[0] * q[1] - q[0] * p[1]; }, 0);

export function buildScene(floors: BuildingFloor[]): Scene {
  // Basements are left out, unless there is nothing else. Other floors under the plan's
  // 0.00 stay: on a slope it is the street's level, with storeys in the open below it.
  const shown = floors.filter((f) => f.k !== "basement" || f.t > 0);
  const use = (shown.length ? shown : floors)
    .map((f) => ({ ...f, b: shown.length && f.k === "basement" ? Math.max(f.b, 0) : f.b }));
  const pts = use.flatMap((f) => f.r[0]);
  const mid = (v: number[]) => (v.reduce((a, b) => Math.min(a, b), Infinity) + v.reduce((a, b) => Math.max(a, b), -Infinity)) / 2;
  const cx = mid(pts.map((p) => p[0])), cy = mid(pts.map((p) => p[1]));
  const cz = mid(use.flatMap((f) => [f.b, f.t]));

  const faces: Face[] = [], edges: Edge[] = [];
  const path: V3[] = [];
  // A deck comes in short pieces: where two of them meet there is no end to draw.
  const at2 = (p: number[], q: number[]) => [p, q].map((v) => `${v[0].toFixed(1)},${v[1].toFixed(1)}`).sort().join(" ");
  const sides = new Map<string, number>();
  for (const f of use) if (f.k === "deck")
    f.r[0].forEach((p, j) => { const k = at2(p, f.r[0][(j + 1) % f.r[0].length]); sides.set(k, (sides.get(k) ?? 0) + 1); });
  let rXY = 0, r = 0;
  for (const f of use) {
    if (f.k === "deck") {
      const n = f.r[0].length, sum = (i: number) => f.r[0].reduce((a, p) => a + p[i], 0) / n;
      path.push([sum(0) - cx, sum(1) - cy, (f.b + f.t) / 2 - cz]);
    }
    const rgb = HUE[f.k] ?? HUE.upper, line = rgb.map((v) => v * 0.55) as V3;
    const top: V3[][] = [], bottom: V3[][] = [];
    f.r.forEach((ring, i) => {
      // outer outlines run counter-clockwise and holes clockwise: the wall's
      // outside is then always on the right
      const dir = area(ring) > 0 === (i === 0) ? ring : ring.slice().reverse();
      const at = dir.filter((p, j) => { const q = dir[(j + 1) % dir.length]; return p[0] !== q[0] || p[1] !== q[1]; });
      if (at.length < 3) return;
      const up = at.map((p): V3 => [p[0] - cx, p[1] - cy, f.t - cz]);
      const dn = at.map((p): V3 => [p[0] - cx, p[1] - cy, f.b - cz]);
      const ns = at.map((p, j): V3 => {
        const q = at[(j + 1) % at.length], dx = q[0] - p[0], dy = q[1] - p[1], l = Math.hypot(dx, dy);
        return [dy / l, -dx / l, 0];
      });
      top.push(up); bottom.push(dn);
      at.forEach((_, j) => {
        const k = (j + 1) % at.length, before = ns[(j + at.length - 1) % at.length];
        const flat = Math.hypot(up[j][0], up[j][1]);
        rXY = Math.max(rXY, flat);
        r = Math.max(r, Math.hypot(flat, up[j][2]), Math.hypot(flat, dn[j][2]));
        const inner = f.k === "deck" && (sides.get(at2(at[j], at[k])) ?? 0) > 1;
        faces.push({ rings: [[dn[j], dn[k], up[k], up[j]]], n: ns[j], rgb });
        if (inner) return;
        edges.push({ a: up[j], b: up[k], n: [ns[j], [0, 0, 1]], rgb: line });
        edges.push({ a: dn[j], b: dn[k], n: [ns[j], [0, 0, -1]], rgb: line });
        if (f.k !== "deck" && before[0] * ns[j][0] + before[1] * ns[j][1] < SHARP)
          edges.push({ a: dn[j], b: up[j], n: [before, ns[j]], rgb: line });
      });
    });
    if (top.length) faces.push({ rings: top, n: [0, 0, 1], rgb }, { rings: bottom, n: [0, 0, -1], rgb });
  }
  return { faces, edges, rXY: rXY || 1, r: r || 1, path };
}

/** Pixels to a metre: the largest at which the model stays whole at every angle. */
export const fixedScale = (s: Scene, w: number, h: number) =>
  Math.min(w / (2 * s.rXY), h / (2 * s.r)) * PAD;

/** Draws into `out` (RGBA words, clear where there is no building). `turn` goes
 *  round the building; `tilt` is 90 straight from above, 0 level, -90 from below.
 *  `fit` is for a picture that does not turn. `zoom` comes nearer, to the point `look`. */
export function render(s: Scene, turn: number, tilt: number, w: number, h: number,
  out: Uint32Array, depth: Float32Array, line = 1, fit = false, zoom = 1, look: V3 = [0, 0, 0]) {
  out.fill(0);
  depth.fill(Infinity);
  const a = (turn * Math.PI) / 180, p = (tilt * Math.PI) / 180;
  const c = Math.cos(a), si = Math.sin(a), cp = Math.cos(p), sp = Math.sin(p);
  const whole = fixedScale(s, w, h);
  let k = whole * zoom, ox = w / 2, oy = h / 2;
  if (fit) {
    // a still picture: as large as this one angle lets it be, and in the middle
    let x0 = Infinity, x1 = -Infinity, y0 = Infinity, y1 = -Infinity;
    for (const e of s.edges) for (const v of [e.a, e.b]) {
      const x = v[0] * c - v[1] * si, y = -((v[0] * si + v[1] * c) * sp + v[2] * cp);
      x0 = Math.min(x0, x); x1 = Math.max(x1, x); y0 = Math.min(y0, y); y1 = Math.max(y1, y);
    }
    k = Math.min(w / (x1 - x0 || 1), h / (y1 - y0 || 1)) * 0.9;
    ox -= ((x0 + x1) / 2) * k; oy -= ((y0 + y1) / 2) * k;
  }
  // to the right, down the screen, away from the viewer: all in pixels
  const view = (v: V3): V3 => {
    const x = v[0] - look[0], y = v[1] - look[1], z = v[2] - look[2], d = x * si + y * c;
    return [ox + (x * c - y * si) * k, oy - (d * sp + z * cp) * k, (d * cp - z * sp) * k];
  };
  const turned = (n: V3): V3 => {
    const d = n[0] * si + n[1] * c;
    return [n[0] * c - n[1] * si, -(d * sp + n[2] * cp), d * cp - n[2] * sp];
  };
  const word = (rgb: V3, by: number) =>
    ((255 << 24) | (Math.min(255, rgb[2] * by) << 16) | (Math.min(255, rgb[1] * by) << 8) | Math.min(255, rgb[0] * by)) >>> 0;

  for (const f of s.faces) {
    const n = turned(f.n);
    if (n[2] > -1e-3) continue; // turned away, or seen edge on
    // light from above the viewer's left shoulder, so every side can be told apart
    const colour = word(f.rgb, 0.6 + 0.46 * Math.max(0, -0.38 * n[0] - 0.62 * n[1] - 0.68 * n[2]));
    const rings = f.rings.map((r) => r.map(view));
    const o = rings[0][0], gx = -n[0] / n[2], gy = -n[1] / n[2];
    let y0 = Infinity, y1 = -Infinity;
    for (const r of rings) for (const v of r) { y0 = Math.min(y0, v[1]); y1 = Math.max(y1, v[1]); }
    for (let y = Math.max(0, Math.ceil(y0 - 0.5)); y <= Math.min(h - 1, Math.floor(y1 - 0.5)); y++) {
      const cy = y + 0.5, xs: number[] = [];
      for (const r of rings)
        for (let i = 0, j = r.length - 1; i < r.length; j = i++) {
          const u = r[i], v = r[j];
          if (u[1] > cy !== v[1] > cy) xs.push(u[0] + ((cy - u[1]) * (v[0] - u[0])) / (v[1] - u[1]));
        }
      xs.sort((m, q) => m - q);
      for (let i = 0; i + 1 < xs.length; i += 2) {
        const x1 = Math.min(w - 1, Math.floor(xs[i + 1] - 0.5));
        for (let x = Math.max(0, Math.ceil(xs[i] - 0.5)); x <= x1; x++) {
          const z = o[2] + gx * (x + 0.5 - o[0]) + gy * (cy - o[1]), at = y * w + x;
          if (z < depth[at]) { depth[at] = z; out[at] = colour; }
        }
      }
    }
  }
  const near = Math.max(1.5 * line, 0.006 * s.r * (fit ? k : whole)); // lines lie on their faces: let them win
  for (const e of s.edges) {
    if (!e.n.some((n) => turned(n)[2] < -1e-3)) continue;
    const u = view(e.a), v = view(e.b), colour = word(e.rgb, 1);
    const steps = Math.max(1, Math.ceil(Math.max(Math.abs(v[0] - u[0]), Math.abs(v[1] - u[1]))));
    for (let i = 0; i <= steps; i++) {
      const t = i / steps, z = u[2] + (v[2] - u[2]) * t - near;
      const x0 = Math.round(u[0] + (v[0] - u[0]) * t - line / 2), y0 = Math.round(u[1] + (v[1] - u[1]) * t - line / 2);
      for (let y = Math.max(0, y0); y < Math.min(h, y0 + line); y++)
        for (let x = Math.max(0, x0); x < Math.min(w, x0 + line); x++)
          if (z < depth[y * w + x]) out[y * w + x] = colour;
    }
  }
}

const KINDS = ["basement", "ground", "upper", "roof_room", "roof", "balcony", "deck", "pier", "abutment"];
/** The small shape of the list (app/services/building_model_sketch.py) as floors. Equal storeys
 *  come as one: they are parted again, but never more finely than `lines` over the whole height,
 *  or a tower in a small picture would be all lines. */
export function sketchFloors(s: ModelSketch, lines = 24): BuildingFloor[] {
  const top = Math.max(1, ...s.f.map((f) => f[2])) - Math.min(0, ...s.f.map((f) => f[1]));
  return s.f.flatMap(([k, b, t, n, rings]) => {
    const parts = Math.max(1, Math.min(n, Math.round(((t - b) / top) * lines))), step = (t - b) / parts;
    const r = rings.map((q) => Array.from({ length: q.length / 2 }, (_, i) => [q[2 * i] * s.u, q[2 * i + 1] * s.u]));
    return Array.from({ length: parts }, (_, i) =>
      ({ k: KINDS[k] ?? "upper", b: (b + i * step) * s.u, t: (b + (i + 1) * step) * s.u, r }));
  });
}
