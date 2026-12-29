/** The Leaflet half of the map tab, loaded only when the tab is open. */
import { useEffect } from "react";
import { MapContainer, TileLayer, useMap } from "react-leaflet";
import L from "leaflet";
import type { Feature, GeoJsonObject } from "geojson";
import "leaflet/dist/leaflet.css";
import { CHECK, heights, STATUS, utc, type AreaFile, type AreaProps, type Notam } from "./api";

/** Popups are built as nodes, never as markup: the text comes from the sources. */
function popup(title: string, facts: [string, string | undefined][], link?: [string, string]): HTMLElement {
  const box = document.createElement("div");
  box.dir = "rtl";
  box.style.cssText = "text-align:right;max-height:260px;overflow:auto;color:#111827";
  const add = (tag: string, text: string) => {
    const el = document.createElement(tag);
    el.textContent = text;
    el.style.whiteSpace = "pre-line";
    box.appendChild(el);
    return el;
  };
  add("strong", title);
  for (const [k, v] of facts) if (v) add("div", k ? `${k}: ${v}` : v);
  if (link && /^https:\/\//.test(link[1])) {
    const a = add("a", link[0]) as HTMLAnchorElement;
    a.href = link[1];
    a.target = "_blank";
    a.rel = "noopener noreferrer";
  }
  return box;
}

function areaPopup(p: AreaProps): HTMLElement {
  const title = [p.designator, p.name].filter((x, i, a) => x && a.indexOf(x) === i).join(" · ");
  return popup(title || p.kind || "", [
    ["", p.kind], ["גובה", heights(p)], ["גובה השדה", p.elevation], ["גובה בנתיב", p.altitude],
    ["גובה מרבי לבנייה", p.build_height], ["רעש", p.noise], ["ההגבלה", p.rule], ["סעיף", p.clause],
    ["הערה", p.limits_note], ["שעות", p.activity_hours],
    ["עונה", p.season], ["חל על", p.applies_to], ["חריגים", p.exceptions], ["תיאום", p.coordination],
    ["בדיקה", CHECK[p.status]], ["מה לבדוק", p.review_reasons],
    ["מקור הקו", p.geometry_source], ["", p.warning],
  ], p.source_url ? [`${p.source_title ?? "המסמך"}${p.source_page ? `, עמוד ${p.source_page}` : ""}`, p.source_url] : undefined);
}

export function notamPopup(r: Notam): HTMLElement {
  const box = popup(`NOTAM ${r.notam_id}`, [
    ["מצב", STATUS[r.status]], ["מ", `${utc(r.valid_from)} UTC`],
    ["עד", r.valid_to ? `${utc(r.valid_to)} UTC${r.estimated_end === "כן" ? " (משוער)" : ""}` : "קבוע"],
    ["שעות", r.schedule], ["גובה", [r.lower_limit, r.upper_limit].filter(Boolean).join(" – ")],
  ]);
  const text = document.createElement("div");
  text.dir = "ltr";
  text.lang = "en";
  text.textContent = r.text;
  text.style.cssText = "white-space:pre-line;text-align:left;margin-top:6px";
  box.appendChild(text);
  return box;
}

function Drawn({ data, color, look, open }: {
  data: GeoJsonObject; color: string;
  look?: (f: Feature) => L.PathOptions; open: (f: Feature) => HTMLElement;
}) {
  const map = useMap();
  useEffect(() => {
    const layer = L.geoJSON(data, {
      style: (f) => ({ color, weight: 1.5, fillColor: color, fillOpacity: 0.16, ...(f && look?.(f)) }),
      pointToLayer: (f, at) => L.circleMarker(at, { radius: 5, color, weight: 1.5, fillColor: color, fillOpacity: 0.7, ...look?.(f) }),
      onEachFeature: (f, l) => { l.bindPopup(() => open(f), { minWidth: 240, maxWidth: 320 }); },
    }).addTo(map);
    return () => { layer.remove(); };
    // `look` and `open` are module functions.
  }, [map, data, color, look, open]);
  return null;
}

const areaLook = (f: Feature): L.PathOptions => (f.properties?.status === "review" ? { dashArray: "6 5" } : {});
const areaOpen = (f: Feature) => areaPopup(f.properties as AreaProps);
const notamOpen = (f: Feature) => notamPopup(f.properties as Notam);
const notamLook = (): L.PathOptions => ({ weight: 2.5, fillOpacity: 0.22 });

/** Wheel zoom starts with a click on the map, so scrolling the page passes over it. */
function WheelGuard() {
  const map = useMap();
  useEffect(() => {
    map.scrollWheelZoom.disable();
    const on = () => map.scrollWheelZoom.enable();
    const off = () => map.scrollWheelZoom.disable();
    map.on("click focus", on);
    map.on("mouseout blur", off);
    return () => { map.off("click focus", on); map.off("mouseout blur", off); };
  }, [map]);
  return null;
}

export default function AviationMap({ layers, notams, notamColor }: {
  layers: { key: string; color: string; file: AreaFile }[]; notams: Notam[]; notamColor: string;
}) {
  return (
    <div style={{ direction: "ltr", isolation: "isolate" }}>
      <MapContainer center={[31.6, 34.9]} zoom={8} zoomSnap={0.5} preferCanvas
        style={{ height: "min(75vh, 700px)", borderRadius: "var(--radius)" }}>
        <TileLayer url="https://tile.openstreetmap.org/{z}/{x}/{y}.png"
          attribution='&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>' />
        <WheelGuard />
        {layers.map((l) => <Drawn key={l.key} data={withShapes(l.file)} color={l.color} look={areaLook} open={areaOpen} />)}
        {notams.length > 0 && <Drawn data={asFeatures(notams)} color={notamColor} look={notamLook} open={notamOpen} />}
      </MapContainer>
    </div>
  );
}

// The same object for the same input, so a layer is not drawn again on every render.
const made = new WeakMap<object, GeoJsonObject>();
function once(from: object, make: () => GeoJsonObject): GeoJsonObject {
  let out = made.get(from);
  if (!out) made.set(from, out = make());
  return out;
}
const withShapes = (f: AreaFile) => once(f, () => ({
  type: "FeatureCollection", features: f.features.filter((x) => x.geometry),
} as GeoJsonObject));
const asFeatures = (rows: Notam[]) => once(rows, () => ({
  type: "FeatureCollection",
  features: rows.map((r) => ({ type: "Feature", properties: r, geometry: r.geometry })),
} as GeoJsonObject));
