import { describe, expect, it } from "vitest";
import { govmapLayerIdOf } from "./GovmapRemovedLayers";

describe("govmapLayerIdOf", () => {
  it("reads lay= from a GovMap link, as a whole number", () => {
    expect(govmapLayerIdOf("govmap", "https://www.govmap.gov.il/?c=1,2&z=3&lay=210537")).toBe("210537");
    expect(govmapLayerIdOf("govmap", "https://www.govmap.gov.il/?lay=64&b=1")).toBe("64");
  });
  it("prefers the configured layer id", () => {
    expect(govmapLayerIdOf("govmap", "https://www.govmap.gov.il/?lay=1", { layer_id: "380" })).toBe("380");
  });
  it("ignores other sources and links without a layer", () => {
    expect(govmapLayerIdOf("ckan", "https://www.govmap.gov.il/?lay=64")).toBeNull();
    expect(govmapLayerIdOf("govmap", "https://www.govmap.gov.il/?g=397")).toBeNull();
  });
});
