import { describe, expect, it, vi } from "vitest";

vi.mock("leaflet", () => ({ default: {} }));
vi.mock("react-leaflet", () => ({}));

import { percent, runs, say, steps, type Figure } from "./SurveyCharts";

const f = (value: number | null, quality: Figure["quality"] = "ok") => ({ value, quality });

describe("the survey's figures", () => {
  it("keeps the publisher's brackets and never prints a hidden figure", () => {
    expect(say(f(8.19), percent)).toBe("8.2%");
    expect(say(f(1.5, "low"), percent)).toBe("(1.5%)");
    expect(say(f(null, "hidden"), percent)).toBe("לא פורסם");
    expect(say(f(null, "none"), percent)).toBe("אין מקרים");
    expect(say(null, percent)).toBe("לא פורסם");
  });
  it("breaks the line at a missing year", () => {
    expect(runs([f(1), f(2), f(null, "hidden"), f(3)])).toEqual([[0, 1], [3]]);
  });
  it("rounds the axis up past the largest value", () => {
    expect(steps(9.7)).toEqual([0, 2.5, 5, 7.5, 10]);
    expect(steps(308)).toEqual([0, 100, 200, 300, 400]);
  });
});
