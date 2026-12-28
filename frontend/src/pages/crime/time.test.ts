import { describe, expect, it } from "vitest";
import { allValues, change, itemsAt, onShapes, ownPlaces, periodKey, periodName, type Timeline } from "./time";

const year = (y: number, source: "foi" | "police" = "police") => ({ year: y, quarter: null, source, partial: false, total: null });
const t: Timeline = {
  level: "settlement", grain: "year", yearly_only: false, source: "",
  periods: [year(2013, "foi"), year(2014, "foi"), year(2025)],
  items: [
    { code: "70", name: "עיר", kind: "place", counts: [10, null, 15], rates: [1, null, 1.5] },
    { code: "7", name: "קיבוץ", kind: "place", counts: [8, null, null], inside: "5526" },
    { code: "5526", name: "מועצה", kind: "council", counts: [90, 80, -1] },
  ],
};

describe("the timeline", () => {
  it("tells a hidden small number, a missing one and a figure apart", () => {
    const now = itemsAt(t, 2);
    expect(now.get("70")).toMatchObject({ count: 15, rate: 1.5 });
    expect(now.get("5526")).toMatchObject({ count: null, label: "פחות מ-5", small: true });
    expect(now.has("7")).toBe(false);
  });
  it("draws a small settlement as its council in every period", () => {
    const at = (i: number) => onShapes(itemsAt(t, i), ["70", "7", "9901"], { "7": 5526 }, ownPlaces(t));
    expect([0, 1].map((i) => at(i).get("7")?.count)).toEqual([90, 80]);
    expect(at(1).has("70")).toBe(false);
    expect(at(0).has("9901")).toBe(false);
  });
  it("cuts the colours from what is drawn, over all periods", () => {
    expect(allValues(t, "count")).toEqual([10, 15, 90, 80]);
  });
  it("says a change only between two known figures", () => {
    const [a, b] = [itemsAt(t, 0), itemsAt(t, 2)];
    expect(change(a.get("70"), b.get("70"), "count")).toBe("+5 (+50%)");
    expect(change(a.get("5526"), b.get("5526"), "count")).toBeNull();
  });
  it("names a period", () => {
    const q = { ...year(2025), quarter: 2 };
    expect([periodKey(q), periodName(q), periodName({ ...year(2026), partial: true })]).toEqual(["2025-2", "רבעון 2, 2025", "2026 (חלקית)"]);
  });
});
