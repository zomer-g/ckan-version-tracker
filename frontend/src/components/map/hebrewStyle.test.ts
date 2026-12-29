import { describe, expect, it } from "vitest";
import { createExpression } from "@maplibre/maplibre-gl-style-spec";
import { HEBREW_NAME, inHebrew, withHouseNumbers } from "./hebrewStyle";

function label(properties: Record<string, string>): unknown {
  const made = createExpression(HEBREW_NAME, "layers[0].layout.text-field");
  if (made.result !== "success") throw new Error(JSON.stringify(made.value));
  return made.value.evaluate({ zoom: 8 }, { type: "Point", properties } as never);
}

describe("the Hebrew base map", () => {
  it("names a place in Hebrew, whatever its local name", () => {
    expect(label({ name: "عمّان", "name:he": "עמאן", "name:en": "Amman" })).toBe("עמאן");
  });
  it("keeps a local name that is not in Arabic letters", () => {
    expect(label({ name: "רחוב הרצל", "name:en": "Herzl Street" })).toBe("רחוב הרצל");
  });
  it("shows the Latin name, never the Arabic one, when there is no Hebrew", () => {
    expect(label({ name: "جرجا", "name:latin": "Girga" })).toBe("Girga");
    expect(label({ name: "جرجا" })).toBe("");
    expect(label({ name: "صلخد", "name:latin": "صلخد" })).toBe("");
  });
  it("hides the caption of the territories and keeps the others", () => {
    expect(label({ class: "country", iso_a2: "PS", "name:he": "השטחים הפלסטיניים" })).toBe("");
    expect(label({ class: "country", iso_a2: "JO", "name:he": "ירדן" })).toBe("ירדן");
    expect(label({ class: "city", "name:he": "רמאללה" })).toBe("רמאללה");
  });
  it("changes name labels only", () => {
    const style = { layers: [{ id: "bg" }, { id: "ref", layout: { "text-field": ["get", "ref"] } },
      { id: "city", layout: { "text-field": ["get", "name"], "text-size": 12 } }] };
    const out = inHebrew(style);
    expect(out.layers.slice(0, 2)).toEqual(style.layers.slice(0, 2));
    expect(out.layers[2].layout).toEqual({ "text-field": HEBREW_NAME, "text-size": 12 });
  });
  it("adds house numbers over the other layers", () => {
    const out = withHouseNumbers({ layers: [{ id: "bg" }] });
    expect(out.layers.map((l) => l.id)).toEqual(["bg", "house-numbers"]);
  });
});
