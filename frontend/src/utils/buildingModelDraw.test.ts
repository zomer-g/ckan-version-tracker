import { describe, expect, it } from "vitest";

import { drawModel, modelGeoJSON } from "./buildingModelDraw";

const square = [[-5, -5], [5, -5], [5, 5], [-5, 5]];
const floors = [
  { k: "basement", b: -3, t: 0, r: [square] },
  { k: "ground", b: 0, t: 3, r: [square] },
];

describe("drawModel", () => {
  it("draws two walls and a roof of a turned box, and no buried floor", () => {
    const { faces, box } = drawModel(floors, 30);
    expect(faces).toHaveLength(3);
    expect(box.every(Number.isFinite)).toBe(true);
  });
  it("sees the near wall whichever way the outline runs", () => {
    const back = [{ ...floors[1], r: [square.slice().reverse()] }];
    expect(drawModel(back, 0).faces.map((f) => f.d.length)).toEqual(drawModel([floors[1]], 0).faces.map((f) => f.d.length));
    // at 0 degrees the viewer stands south: only the wall y = -5 faces them, lower on the page than the roof's far edge
    expect(drawModel([floors[1]], 0).faces).toHaveLength(2);
    expect(drawModel([floors[1]], 0).faces[0].d).toContain("M-5.00 2.87");
  });
  it("keeps a wholly buried building visible", () => {
    expect(drawModel([floors[0]], 10).faces.length).toBeGreaterThan(1);
  });
});

describe("modelGeoJSON", () => {
  it("closes outlines around the model's point", () => {
    const g = modelGeoJSON({ at: [35.2, 31.8], zero: 750, name: "א", id: "p-1", tik: "1", f: floors }, "https://x");
    const ring = g.features[1].geometry.coordinates[0];
    expect(ring).toHaveLength(5);
    expect(ring[0]).toEqual(ring[4]);
    expect(Math.abs(ring[0][0] - 35.2)).toBeLessThan(0.0001);
  });
});
