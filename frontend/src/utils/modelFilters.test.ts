import { describe, expect, it } from "vitest";

import { added, chosenOf, count, isMavat, listUrl, toggled, withChosen } from "./modelFilters";

const at = (s: string) => new URLSearchParams(s);

describe("the filters in the address", () => {
  it("are read as lists, once each, and only the known ones", () => {
    expect(chosenOf(at("basis=no_plan&use=home, education,home&x=1&permit="))).toEqual({
      basis: ["no_plan"], use: ["home", "education"] });
  });
  it("come back to the same address", () => {
    const p = at("q=רמות&use=home,education");
    expect(listUrl(withChosen(p, chosenOf(p)))).toBe(`/projects/models?q=${encodeURIComponent("רמות")}&use=home,education`);
  });
  it("go back to the first page and take the place of the old city", () => {
    const p = withChosen(at("city=beeri&page=3&q=a"), { place: ["beeri"], use: ["farm"] });
    expect(p.toString()).toBe("q=a&place=beeri&use=farm");
  });
  it("leave nothing behind when all are cleared", () => {
    expect(listUrl(withChosen(at("basis=no_plan&city=beeri&page=2"), {}))).toBe("/projects/models");
  });
});

describe("choosing", () => {
  it("adds and takes off one value", () => {
    const one = toggled({}, "use", "home");
    expect(toggled(one, "use", "farm")).toEqual({ use: ["home", "farm"] });
    expect(count(toggled(one, "use", "home"))).toBe(0);
  });
  it("a tag that is already chosen stays chosen", () => {
    expect(added({ use: ["home"] }, "use", "home")).toEqual({ use: ["home"] });
  });
});

describe("isMavat", () => {
  it("goes by the address", () => {
    expect(isMavat("https://mavat.iplan.gov.il/SV4/1/1/310")).toBe(true);
    expect(isMavat("https://archive-binyan.tel-aviv.gov.il/x?u=https://mavat.iplan.gov.il/")).toBe(false);
    expect(isMavat("https://mavat.iplan.gov.il.example.com/")).toBe(false);
    expect(isMavat(null)).toBe(false);
  });
});
