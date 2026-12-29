/**
 * A light base map with Hebrew labels, for a react-leaflet map.
 *
 * The standard openstreetmap.org tiles are pictures that name each place in its
 * local language, so a map of the whole country opens mostly in Arabic. These
 * are the same OpenStreetMap data as vector tiles (OpenFreeMap: free, no key),
 * where the page picks the language. With no WebGL, or when the service does
 * not answer, the map falls back to the standard tiles.
 */
import { useEffect, useState } from "react";
import { TileLayer, useMap } from "react-leaflet";
import type L from "leaflet";
import { inHebrew } from "./hebrewStyle";

const STYLE = "https://tiles.openfreemap.org/styles/positron";
const OSM = '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>';
const CREDIT = `<a href="https://openfreemap.org">OpenFreeMap</a> &copy; <a href="https://www.openmaptiles.org/">OpenMapTiles</a> ${OSM}`;

async function hebrewLayer(signal: AbortSignal): Promise<L.Layer> {
  const [style, gl, { default: workerUrl }, { maplibreGL }] = await Promise.all([
    fetch(STYLE, { signal: AbortSignal.any([signal, AbortSignal.timeout(8000)]) }).then((r) => {
      if (!r.ok) throw new Error(`base map style: ${r.status}`);
      return r.json();
    }),
    import("maplibre-gl"),
    import("maplibre-gl/dist/maplibre-gl-worker.mjs?url"),
    import("@maplibre/maplibre-gl-leaflet"),
    import("maplibre-gl/dist/maplibre-gl.css"),
  ]);
  gl.setWorkerUrl(workerUrl);
  return maplibreGL({ style: inHebrew(style), attributionControl: { customAttribution: CREDIT } });
}

export default function HebrewBasemap() {
  const map = useMap();
  const [failed, setFailed] = useState(false);
  useEffect(() => {
    const stop = new AbortController();
    let layer: L.Layer | undefined;
    hebrewLayer(stop.signal).then((made) => {
      if (stop.signal.aborted) return;
      layer = made;
      made.addTo(map);   // throws when the browser has no WebGL
    }).catch(() => {
      if (stop.signal.aborted) return;
      try { layer?.remove(); } catch { /* it was never fully added */ }
      layer = undefined;
      setFailed(true);
    });
    return () => { stop.abort(); layer?.remove(); };
  }, [map]);
  return failed ? <TileLayer url="https://tile.openstreetmap.org/{z}/{x}/{y}.png" attribution={OSM} /> : null;
}
