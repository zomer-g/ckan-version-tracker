import { describe, expect, it } from "vitest";
import { heights, matches, utc } from "./api";

describe("heights", () => {
  it("says what is known, and that a missing ceiling is missing", () => {
    expect(heights({ lower: "פני הקרקע", upper: "2,000 רגל מעל פני הים" })).toBe("מפני הקרקע עד 2,000 רגל מעל פני הים");
    expect(heights({ lower: "500 רגל", upper: "FL85" })).toBe("מ-500 רגל עד FL85");
    expect(heights({ lower: "פני הקרקע", upper: "ללא הגבלת גובה" })).toBe("מפני הקרקע ללא הגבלת גובה");
    expect(heights({ lower: "פני הים" })).toContain("הגבול העליון לא חולץ");
    expect(heights({})).toBe("");
  });
});

it("shows a UTC time as written, and leaves other text alone", () => {
  expect(utc("2026-12-28T16:36Z")).toBe("28.12.2026 16:36");
  expect(utc("")).toBe("");
});

it("finds every word, in any field and any case", () => {
  expect(matches("llbg drone", "LLBG", "DRONE ACT")).toBe(true);
  expect(matches("llbg uav", "LLBG", "DRONE ACT")).toBe(false);
});
