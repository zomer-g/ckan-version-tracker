import { describe, expect, it, vi } from "vitest";

vi.mock("leaflet", () => ({ default: {} }));
vi.mock("react-leaflet", () => ({}));
vi.mock("../../components/map/HebrewBasemap", () => ({ default: () => null }));

import { apiQuery, ask, tabHref } from "./police";
import { axisTop } from "./TrendTab";
import { classes } from "./PoliceMap";

describe("the police filter", () => {
  it("sends the page's parameters under the API's names", () => {
    expect(apiQuery({ settlement: "5000", from: "2024", to: "2025" }, { level: "stat_area" }))
      .toBe("settlement=5000&year_from=2024&year_to=2025&level=stat_area");
  });
  it("keeps the filter between tabs and starts at the first page", () => {
    const p = new URLSearchParams("tab=map&settlement=70&from=2025&offset=100");
    expect(tabHref(p, "trend", { from: null })).toBe("?tab=trend&settlement=70");
  });
});

describe("scales", () => {
  it("puts about the same number of places in each class", () => {
    expect(classes([1, 2, 3, 4, 5, 6, 7, 8, 9, 10])).toEqual([2, 4, 6, 8, 10]);
    expect(classes([7, 7, 7])).toEqual([7]);
    expect(classes([])).toEqual([]);
  });
  it("tops the axis at a round number", () => {
    expect([0, 3, 7, 80093, 21, 400].map(axisTop)).toEqual([4, 4, 8, 200000, 40, 400]);
  });
});

describe("asking while the server starts", () => {
  it("waits through 503 and returns the answer", async () => {
    vi.useFakeTimers();
    const codes = [503, 503, 200];
    vi.stubGlobal("fetch", vi.fn(async () => new Response('{"ok":1}', { status: codes.shift() })));
    const got = ask("police");
    await vi.runAllTimersAsync();
    expect(await got).toEqual({ ok: 1 });
    expect(fetch).toHaveBeenCalledTimes(3);
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });
  it("does not ask again after another error", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => new Response('{"detail":"לא"}', { status: 400 })));
    await expect(ask("map")).rejects.toThrow("לא");
    expect(fetch).toHaveBeenCalledTimes(1);
    vi.unstubAllGlobals();
  });
});
