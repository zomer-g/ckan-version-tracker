import { describe, expect, it } from "vitest";

import { buildScene, fixedScale, render } from "./buildingModelDraw";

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
  });
});
