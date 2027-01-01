import { describe, expect, it } from "vitest";

import { buildScene, fixedScale, render, sketchFloors } from "./buildingModelDraw";

const square = [[-5, -5], [5, -5], [5, 5], [-5, 5]];
const long = [[40, 0], [100, 0], [100, 8], [40, 8]];
const box = { k: "ground", b: 0, t: 3, r: [square] };
const W = 200, H = 120;

function draw(floors: (typeof box)[], turn: number, tilt: number) {
  const out = new Uint32Array(W * H);
  render(buildScene(floors), turn, tilt, W, H, out, new Float32Array(W * H));
  let x0 = W, x1 = -1, y0 = H, y1 = -1, n = 0;
  out.forEach((v, i) => {
    if (!v) return;
    n++;
    x0 = Math.min(x0, i % W); x1 = Math.max(x1, i % W);
    y0 = Math.min(y0, Math.floor(i / W)); y1 = Math.max(y1, Math.floor(i / W));
  });
  return { out, n, x0, x1, y0, y1, middle: out[(H / 2) * W + W / 2] };
}

describe("the building model view", () => {
  it("never cuts the model, whatever the angle", () => {
    for (const f of [[box], [{ ...box, t: 60 }], [{ ...box, r: [long] }, { ...box, b: 3, t: 20 }]])
      for (let turn = 0; turn < 360; turn += 15)
        for (let tilt = -90; tilt <= 90; tilt += 15) {
          const d = draw(f, turn, tilt);
          expect(d.n).toBeGreaterThan(0);
          expect(Math.min(d.x0, d.y0)).toBeGreaterThan(0);
          expect(d.x1).toBeLessThan(W - 1);
          expect(d.y1).toBeLessThan(H - 1);
        }
  });
  it("keeps one scale: a wall is as long on the page after a full look around", () => {
    const k = fixedScale(buildScene([box]), W, H);
    for (const tilt of [-90, 0, 90]) {
      const d = draw([box], 0, tilt);
      expect(Math.abs(d.x1 - d.x0 - 10 * k)).toBeLessThan(3);
    }
  });
  it("shows the roof from above and the underside from below", () => {
    const f = [box, { ...box, k: "roof_room", b: 3, t: 6 }];
    expect(draw(f, 20, 90).middle).not.toBe(draw(f, 20, -90).middle);
  });
  it("hides what stands behind", () => {
    const back = { k: "balcony", b: 0, t: 3, r: [square.map(([x, y]) => [x, y + 30])] };
    const only = draw([box, { ...back, k: "ground" }], 0, 0), both = draw([box, back], 0, 0);
    expect(both.middle).toBe(only.middle);
  });
  it("sees the near wall whichever way the outline runs", () => {
    const other = [{ ...box, r: [square.slice().reverse()] }];
    expect(Array.from(draw(other, 30, 35).out)).toEqual(Array.from(draw([box], 30, 35).out));
  });
  it("leaves a courtyard open", () => {
    const yard = square.map(([x, y]) => [x * 0.5, y * 0.5]);
    expect(draw([{ ...box, r: [square, yard] }], 0, 90).middle).toBe(0);
  });
  it("leaves buried floors out, but keeps a wholly buried building", () => {
    const cellar = { ...box, k: "basement", b: -3, t: 0 };
    expect(buildScene([cellar, box]).faces).toHaveLength(6);
    expect(buildScene([cellar]).faces).toHaveLength(6);
    // on a slope: a storey in the open below the plan's 0.00
    expect(buildScene([{ ...box, k: "upper", b: -3, t: 0 }, box]).faces).toHaveLength(12);
  });
});

describe("a bridge", () => {
  const piece = (i: number) => ({ k: "deck", b: 10, t: 13, r: [[[i * 5, 0], [i * 5 + 5, 0], [i * 5 + 5, 8], [i * 5, 8]]] });
  const deck = Array.from({ length: 100 }, (_, i) => piece(i));
  it("has no lines between the pieces of its deck, and a path along it", () => {
    const s = buildScene(deck);
    expect(s.path).toHaveLength(100);
    expect(s.path[0][0]).toBeCloseTo(-247.5);
    // above and under on both sides, and the two open ends
    expect(s.edges).toHaveLength(100 * 2 * 2 + 2 * 2);
  });
  it("comes near to one place, which is then in the middle", () => {
    const s = buildScene(deck), d = new Float32Array(W * H);
    const far = new Uint32Array(W * H), near = new Uint32Array(W * H);
    render(s, 0, 90, W, H, far, d);
    render(s, 0, 90, W, H, near, d, 1, false, 5, s.path[0]);
    const n = (o: Uint32Array) => o.reduce((a, v) => a + (v ? 1 : 0), 0);
    expect(n(near)).toBeGreaterThan(n(far) * 3);
    expect(near[(H / 2) * W + W / 2 + 10]).not.toBe(0);
    expect(near[(H / 2) * W + W / 2 - 20]).toBe(0);      // past the end of the bridge
  });
});

describe("the small picture of the list", () => {
  const s = { u: 0.5, f: [[1, 0, 8, 1, [[0, 0, 40, 0, 40, 20, 0, 20]]], [2, 8, 248, 40, [[0, 0, 40, 0, 40, 20, 0, 20]]]] } as
    Parameters<typeof sketchFloors>[0];
  it("turns the units back to metres and parts equal storeys, not too finely", () => {
    const f = sketchFloors(s);
    expect(f[0]).toEqual({ k: "ground", b: 0, t: 4, r: [[[0, 0], [20, 0], [20, 10], [0, 10]]] });
    expect(f.length).toBe(24);
    expect(f[f.length - 1].t).toBeCloseTo(124);
    expect(sketchFloors({ u: 1, f: [[2, 0, 6, 2, [[0, 0, 9, 0, 9, 9]]]] }).length).toBe(2);
  });
  it("fills the picture, whole and in the middle", () => {
    const out = new Uint32Array(W * H);
    render(buildScene(sketchFloors(s)), 30, 35, W, H, out, new Float32Array(W * H), 1, true);
    const ys = [...out.keys()].filter((i) => out[i]).map((i) => Math.floor(i / W));
    const y0 = Math.min(...ys), y1 = Math.max(...ys);
    expect(y0).toBeGreaterThan(0);
    expect(y1).toBeLessThan(H - 1);
    expect(y1 - y0).toBeGreaterThan(H * 0.85);
    expect(Math.abs(y0 + y1 - H)).toBeLessThan(4);
  });
});
