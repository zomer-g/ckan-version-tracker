import { describe, expect, it } from "vitest";
import { modelOptions, modelSummary, planFiles } from "./buildingModelNames";

const m = (id: string, name: string, tik: string, year: number | null, plan = tik) => ({ id, name, tik, year, plans: [{ id: plan }] });
const kibbutz = [m("c", "מבנה", "820186", 1982), m("a", "מבנה", "820186", 1982), m("d", "מבנה", "720044", 1972), m("h", "חדר האוכל", "790186", 1983)];

describe("names of the models on one parcel", () => {
  it("tells buildings of one name apart, the same way whichever was clicked", () => {
    const rows = modelOptions(kibbutz);
    expect(rows.map((r) => r.label)).toEqual(["חדר האוכל, 1983", "מבנה, 1972, תיק 720044",
      "מבנה, 1982, תיק 820186 (1 מתוך 2)", "מבנה, 1982, תיק 820186 (2 מתוך 2)"]);
    expect(modelOptions([...kibbutz].reverse()).slice(1)).toEqual(rows.slice(1));
  });
  it("keeps a campus's own names, and no year when there is none", () => {
    expect(modelOptions([m("1", "בניין א", "1", 2001), m("2", "בניין ב", "1", null)]).map((r) => r.label)).toEqual(["בניין א, 2001", "בניין ב"]);
  });
  it("says each name once and counts a shared file once", () => {
    expect(modelSummary(kibbutz)).toBe("חדר האוכל · מבנה (3 בניינים)");
    expect(planFiles(kibbutz)).toBe(3);
  });
  it("cuts a long list and counts what is left", () => {
    const many = Array.from({ length: 11 }, (_, i) => m(String(i), `בניין ${i}`, "1", null));
    expect(modelSummary(many)).toBe("בניין 0 · בניין 1 · בניין 2 · בניין 3 · בניין 4 · ועוד 6 בניינים");
  });
});
