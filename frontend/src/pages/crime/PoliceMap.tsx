/** The Leaflet half of the map tab, loaded only when the tab is open. */
import { useEffect, useMemo, useRef } from "react";
import { GeoJSON, MapContainer, TileLayer, useMap } from "react-leaflet";
import L from "leaflet";
import type { Feature, FeatureCollection } from "geojson";
import "leaflet/dist/leaflet.css";
import type { MapItem } from "./MapTab";
import { Ltr, num, type Level } from "./police";

// One hue, light to dark. Fixed in both themes: the base map is light in both.
const RAMP = ["#CCEBF3", "#68C4DE", "#1094B8", "#065B76", "#003647"];
const SMALL = "#F3F1E7";   // 0 to 4 cases, or a place with no rate
const HATCH = "url(#crime-no-data)";

/** Upper bounds of five classes with about the same number of places in each. */
export function classes(values: number[]): number[] {
  const v = [...values].sort((a, b) => a - b);
  if (!v.length) return [];
  return [...new Set(RAMP.map((_, i) => v[Math.ceil(((i + 1) * v.length) / RAMP.length) - 1]))];
}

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

function Fit({ features, fitKey }: { features: Feature[]; fitKey: string }) {
  const map = useMap();
  const done = useRef("");
  useEffect(() => {
    if (!features.length || done.current === fitKey) return;
    done.current = fitKey;
    const b = L.geoJSON({ type: "FeatureCollection", features } as FeatureCollection).getBounds();
    if (b.isValid()) map.fitBounds(b, { padding: [6, 6], maxZoom: 14 });
  }, [features, fitKey, map]);
  return null;
}

export default function PoliceMap({ shapes, level, items, metric, onlySettlement, selected, onPick }: {
  shapes: FeatureCollection | null;
  level: Level;
  items: Map<string, MapItem>;
  metric: "count" | "rate";
  onlySettlement?: string;
  selected?: string;
  onPick: (code: string) => void;
}) {
  const features = useMemo(() => (shapes?.features ?? []).filter(
    (f) => !onlySettlement || f.properties?.settlement === onlySettlement), [shapes, onlySettlement]);
  const value = (i: MapItem) => (metric === "rate" ? i.rate : i.count);
  const bounds = useMemo(() => classes([...items.values()].map((i) => (metric === "rate" ? i.rate : i.count))
    .filter((v): v is number => !!v)), [items, metric]);

  function style(code: string): L.PathOptions {
    const i = items.get(code);
    const v = i ? value(i) : null;
    const fill = !i ? HATCH : !v ? SMALL : RAMP[Math.min(bounds.findIndex((b) => v <= b), RAMP.length - 1)];
    const on = code === selected;
    return {
      // White seams only where the shapes are large: across the country they
      // would cover the small settlements.
      fillColor: fill, fillOpacity: i ? 0.8 : 1,
      color: on ? "#992C2C" : !i ? "#848C97" : onlySettlement || level === "station" ? "#ffffff" : "#065B76",
      weight: on ? 3 : !i ? 0.2 : onlySettlement || level === "station" ? 0.8 : 0.4, opacity: 1,
    };
  }
  function text(f: Feature): string {
    const i = items.get(f.properties?.code);
    const box = document.createElement("div");
    const add = (t: string, bold = false) => {
      const d = document.createElement("div");
      d.textContent = t;
      if (bold) d.style.fontWeight = "700";
      box.appendChild(d);
    };
    add(i?.name ?? f.properties?.name ?? "", true);
    add(i ? `תיקים: ${i.label}` : "המשטרה לא פרסמה נתון");
    if (i?.rate != null) add(`ל-1,000 תושבים בשנה: ${i.rate}`);
    else if (i && metric === "rate") add("אין שיעור: מעט תיקים או פחות מ-1,000 תושבים");
    return box.outerHTML;
  }

  // Leaflet binds handlers once; they read what is current through this.
  const now = useRef({ text, onPick });
  now.current = { text, onPick };
  const layer = useRef<L.GeoJSON | null>(null);
  useEffect(() => {
    layer.current?.setStyle((f) => style(f?.properties?.code));
    layer.current?.eachLayer((l) => {
      const path = l as L.Path & { feature?: Feature };
      if (path.feature?.properties?.code === selected) path.bringToFront();
    });
  });

  const show = (v: number) => (metric === "rate" ? String(v) : num(v));
  return (
    <>
      <svg width="0" height="0" aria-hidden="true" style={{ position: "absolute" }}>
        <defs>
          <pattern id="crime-no-data" width="7" height="7" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
            <rect width="7" height="7" fill="#ffffff" fillOpacity="0.35" />
            <line x1="0" y1="0" x2="0" y2="7" stroke="#848C97" strokeWidth="1.6" />
          </pattern>
        </defs>
      </svg>
      <div style={{ direction: "ltr", isolation: "isolate" }}>
        <MapContainer center={[31.6, 34.9]} zoom={8} zoomSnap={0.5} style={{ height: "min(75vh, 680px)", borderRadius: "var(--radius)" }}>
          <TileLayer url="https://tile.openstreetmap.org/{z}/{x}/{y}.png"
            attribution='&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>' />
          <WheelGuard />
          <Fit features={features} fitKey={`${level}:${onlySettlement ?? ""}:${features.length > 0}`} />
          {features.length > 0 && (
            <GeoJSON
              key={`${level}:${onlySettlement ?? ""}:${features.length}`}
              ref={layer}
              data={{ type: "FeatureCollection", features } as FeatureCollection}
              style={(f) => style(f?.properties?.code)}
              onEachFeature={(f, l) => {
                l.bindTooltip(() => now.current.text(f), { sticky: true, direction: "top" });
                l.on("click", () => now.current.onPick(f.properties?.code));
              }}
            />
          )}
        </MapContainer>
      </div>
      <ul aria-label="מקרא" style={{ listStyle: "none", padding: 0, margin: "0.5rem 0 0", display: "flex", flexWrap: "wrap", gap: "0.3rem 0.9rem", fontSize: "0.82rem" }}>
        <li style={{ fontWeight: 600 }}>{metric === "rate" ? "תיקים ל-1,000 תושבים בשנה" : "תיקים"}</li>
        {bounds.map((b, i) => (
          <li key={b}><Swatch fill={RAMP[i]} /> {i === 0 ? <>עד <Ltr>{show(b)}</Ltr></> : <>מעל <Ltr>{show(bounds[i - 1])}</Ltr> ועד <Ltr>{show(b)}</Ltr></>}</li>
        ))}
        <li><Swatch fill={SMALL} /> {metric === "rate" ? "אין שיעור" : "0, או פחות מ-5"}</li>
        <li><Swatch fill={HATCH} /> אין נתון</li>
      </ul>
    </>
  );
}

function Swatch({ fill }: { fill: string }) {
  return (
    <svg width="16" height="16" aria-hidden="true" style={{ verticalAlign: "-3px", background: "#fff" }}>
      <rect x="0.5" y="0.5" width="15" height="15" fill={fill} stroke="#848C97" />
    </svg>
  );
}
