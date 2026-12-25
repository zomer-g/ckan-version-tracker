import type { BuildingFloor } from "../api/client";

// A building model as flat faces for an SVG: parallel projection from above,
// far faces first. Floors that lie wholly under the ground are left out.

export interface Face { d: string; fill: string; stroke: string }

const HUE: Record<string, [number, number, number]> = {
  basement: [120, 113, 108], ground: [214, 178, 130], upper: [226, 204, 170],
  roof_room: [186, 146, 110], balcony: [198, 188, 172],
};
const TILT = (35 * Math.PI) / 180;

const shade = (k: string, by: number) =>
  `rgb(${(HUE[k] ?? HUE.upper).map((v) => Math.round(Math.min(255, v * by))).join(",")})`;
const area = (r: number[][]) =>
  r.reduce((a, p, i) => { const q = r[(i + 1) % r.length]; return a + p[0] * q[1] - q[0] * p[1]; }, 0);

export function drawModel(floors: BuildingFloor[], turnDeg: number): { faces: Face[]; box: number[] } {
  const a = (turnDeg * Math.PI) / 180, c = Math.cos(a), s = Math.sin(a);
  const sin = Math.sin(TILT), cos = Math.cos(TILT);
  const shown = floors.filter((f) => f.t > 0);
  const use = shown.length ? shown : floors;
  let x0 = Infinity, y0 = Infinity, x1 = -Infinity, y1 = -Infinity;
  const at = (p: number[], z: number) => {
    // after the turn: x to the right, d away from the viewer
    const x = p[0] * c - p[1] * s, d = p[0] * s + p[1] * c;
    const X = x, Y = -d * sin - z * cos;
    x0 = Math.min(x0, X); x1 = Math.max(x1, X); y0 = Math.min(y0, Y); y1 = Math.max(y1, Y);
    return `${X.toFixed(2)} ${Y.toFixed(2)}`;
  };
  const depth = (p: number[]) => p[0] * s + p[1] * c;
  const near = (f: BuildingFloor) => Math.min(...f.r[0].map(depth));
  const order = use.map((f) => ({ f, base: Math.max(f.b, 0), near: near(f) }))
    .sort((p, q) => p.base - q.base || q.near - p.near);

  const faces: Face[] = [];
  for (const { f, base } of order) {
    const walls: { d: string; fill: string; depth: number }[] = [];
    f.r.forEach((ring, i) => {
      const r = area(ring) > 0 === (i === 0) ? ring : ring.slice().reverse();
      r.forEach((p, j) => {
        const q = r[(j + 1) % r.length], dx = q[0] - p[0], dy = q[1] - p[1], len = Math.hypot(dx, dy);
        if (!len) return;
        // outward normal of a counter-clockwise outline, turned like the model
        const nx = (dy * c + dx * s) / len, nd = (dy * s - dx * c) / len;
        if (nd >= 0) return; // faces away
        walls.push({
          d: `M${at(p, base)}L${at(q, base)}L${at(q, f.t)}L${at(p, f.t)}Z`,
          fill: shade(f.k, 0.72 + 0.16 * nx), depth: depth(p) + depth(q),
        });
      });
    });
    walls.sort((p, q) => q.depth - p.depth);
    for (const w of walls) faces.push({ d: w.d, fill: w.fill, stroke: w.fill });
    faces.push({
      d: f.r.map((r) => `M${r.map((p) => at(p, f.t)).join("L")}Z`).join(""),
      fill: shade(f.k, 1.04), stroke: shade(f.k, 0.6),
    });
  }
  const pad = Math.max(x1 - x0, y1 - y0) * 0.05 || 1;
  return { faces, box: [x0 - pad, y0 - pad, x1 - x0 + 2 * pad, y1 - y0 + 2 * pad] };
}

const KIND: Record<string, string> = {
  basement: "מרתף", ground: "קומת קרקע", upper: "קומה", roof_room: "גג", balcony: "מרפסת",
};

/** The floors as GeoJSON in WGS84, heights in metres from the plan's 0.00. */
export function modelGeoJSON(m: { at: number[]; zero: number; name: string; id: string; tik: string; f: BuildingFloor[] }, source: string) {
  const ll = ([x, y]: number[]) => [
    +(m.at[0] + x / (111320 * Math.cos((m.at[1] * Math.PI) / 180))).toFixed(7),
    +(m.at[1] + y / 110900).toFixed(7),
  ];
  return {
    type: "FeatureCollection", name: m.name, source,
    note: "מודל נפח לפי תוכנית הבניין, לא מדידה של מה שנבנה. ייתכנו טעויות.",
    features: m.f.map((f) => ({
      type: "Feature",
      properties: { id: m.id, name: m.name, tik: m.tik, floor: KIND[f.k] ?? f.k, base_m: f.b, top_m: f.t,
        zero_above_sea_m: m.zero },
      geometry: { type: "Polygon", coordinates: f.r.map((ring, i) => {
        const r = (area(ring) > 0 === (i === 0) ? ring : ring.slice().reverse()).map(ll);
        const [p, q] = [r[0], r[r.length - 1]];
        return p[0] === q[0] && p[1] === q[1] ? r : [...r, p];
      }) },
    })),
  };
}
