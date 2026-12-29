/**
 * The site's base map with Hebrew labels, for a react-leaflet map. It stands
 * where a <TileLayer> would, also inside a <LayersControl.BaseLayer>.
 *
 * The standard openstreetmap.org tiles are pictures that name each place in its
 * local language, so a map of the whole country opens mostly in Arabic. These
 * are the same OpenStreetMap data as vector tiles (OpenFreeMap: free, no key),
 * where the page picks the language. With no WebGL, or when the service does
 * not answer, the map falls back to the standard tiles.
 */
import { createElementObject, createLayerComponent, type LayerProps } from "@react-leaflet/core";
import L from "leaflet";
import { inHebrew, withHouseNumbers } from "./hebrewStyle";

/** "light" is a grey map to colour over; "streets" has colours, shops and house numbers. */
type Look = "light" | "streets";
const STYLE = { light: "positron", streets: "bright" };
const MAX_ZOOM = 19;
const OSM = '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>';
const CREDIT = `<a href="https://openfreemap.org">OpenFreeMap</a> &copy; <a href="https://www.openmaptiles.org/">OpenMapTiles</a> ${OSM}`;

function hasWebGL(): boolean {
  const gl = document.createElement("canvas").getContext("webgl2");
  gl?.getExtension("WEBGL_lose_context")?.loseContext();
  return !!gl;
}

async function hebrewLayer(look: Look): Promise<L.Layer> {
  if (!hasWebGL()) throw new Error("no WebGL");
  const [style, gl, { default: workerUrl }, { maplibreGL }] = await Promise.all([
    fetch(`https://tiles.openfreemap.org/styles/${STYLE[look]}`, { signal: AbortSignal.timeout(8000) }).then((r) => {
      if (!r.ok) throw new Error(`base map style: ${r.status}`);
      return r.json();
    }),
    import("maplibre-gl"),
    import("maplibre-gl/dist/maplibre-gl-worker.mjs?url"),
    import("@maplibre/maplibre-gl-leaflet"),
    import("maplibre-gl/dist/maplibre-gl.css"),
  ]);
  gl.setWorkerUrl(workerUrl);
  const hebrew = inHebrew(style);
  return maplibreGL({ style: look === "streets" ? withHouseNumbers(hebrew) : hebrew,
    attributionControl: { customAttribution: CREDIT } });
}

/** An ordinary layer at once; the map itself is put in it when it arrives. */
class Basemap extends L.LayerGroup {
  constructor(look: Look) {
    super();
    hebrewLayer(look).then((l) => this.addLayer(l)).catch(() => {
      this.clearLayers();
      this.addLayer(L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", { attribution: OSM, maxZoom: MAX_ZOOM }));
    });
  }
  // A tile layer limits how far the map zooms in; this one has to say so itself.
  beforeAdd(map: L.Map): this {
    if (map.options.maxZoom === undefined) map.setMaxZoom(MAX_ZOOM);
    return this;
  }
}

export default createLayerComponent<Basemap, LayerProps & { look: Look }>(
  ({ look }, context) => createElementObject(new Basemap(look), context));
