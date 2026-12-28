/** The Leaflet half of the map tab, loaded only when the tab is open. */
import { useEffect, useMemo, useRef, useState } from "react";
import { GeoJSON, MapContainer, Pane, TileLayer, useMap } from "react-leaflet";
import L from "leaflet";
import type { Feature, FeatureCollection } from "geojson";
import "leaflet/dist/leaflet.css";
import { change, type MapItem } from "./time";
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

type Metric = "count" | "rate";

/** One period of the map: the shapes in the colours of its figures. */
function Shapes({ features, items, bounds, metric, level, zoomed, selected, name, onPick, text }: {
  features: Feature[]; items: Map<string, MapItem>; bounds: number[]; metric: Metric; level: Level;
  zoomed: boolean; selected?: string; name: string; onPick: (code: string) => void; text: (f: Feature) => string;
}) {
  const layer = useRef<L.GeoJSON | null>(null);
  function style(code: string): L.PathOptions {
    const i = items.get(code);
    const v = i ? (metric === "rate" ? i.rate : i.count) : null;
    const fill = !i ? HATCH : !v ? SMALL : RAMP[Math.min(bounds.findIndex((b) => v <= b), RAMP.length - 1)] ?? RAMP[RAMP.length - 1];
    const on = !!selected && (code === selected || i?.code === selected);
    return {
      // White seams only where the shapes are large: across the country they
      // would cover the small settlements.
      fillColor: fill, fillOpacity: i ? 0.8 : 1,
      color: on ? "#992C2C" : !i ? "#848C97" : zoomed || level === "station" ? "#ffffff" : "#065B76",
      weight: on ? (i?.kind === "council" ? 1.5 : 3) : !i ? 0.2 : zoomed || level === "station" ? 0.8 : 0.4, opacity: 1,
    };
  }
  // Leaflet binds handlers once; they read what is current through this.
  const now = useRef({ text, onPick, items });
  now.current = { text, onPick, items };
  useEffect(() => {
    layer.current?.setStyle((f) => style(f?.properties?.code));
    layer.current?.eachLayer((l) => {
      const path = l as L.Path & { feature?: Feature };
      if (path.feature?.properties?.code === selected) path.bringToFront();
    });
    // eslint-disable-next-line react-hooks/exhaustive-deps -- all that style reads
  }, [items, bounds, metric, selected, features]);
  return (
    <GeoJSON
      key={`${name}:${level}:${zoomed}:${features.length}:${features[0]?.properties?.code}`}
      ref={layer}
      data={{ type: "FeatureCollection", features } as FeatureCollection}
      style={(f) => style(f?.properties?.code)}
      onEachFeature={(f, l) => {
        l.bindTooltip(() => now.current.text(f), { sticky: true, direction: "top" });
        l.on("click", () => now.current.onPick(now.current.items.get(f.properties?.code)?.code ?? f.properties?.code));
      }}
    />
  );
}

/** Cuts the two panes at the divider: each shows, and answers the mouse, on its own side only. */
function Cut({ at }: { at: number }) {
  const map = useMap();
  useEffect(() => {
    const cut = () => {
      const size = map.getSize();
      const nw = map.containerPointToLayerPoint([0, 0]);
      const se = map.containerPointToLayerPoint(size);
      const x = nw.x + size.x * at;
      const before = map.getPane("crime-before");
      const after = map.getPane("crime-after");
      if (before) before.style.clip = `rect(${nw.y}px, ${x}px, ${se.y}px, ${nw.x}px)`;
      if (after) after.style.clip = `rect(${nw.y}px, ${se.x}px, ${se.y}px, ${x}px)`;
    };
    cut();
    map.on("move zoom moveend zoomend resize viewreset", cut);
    return () => { map.off("move zoom moveend zoomend resize viewreset", cut); };
  }, [map, at]);
  return null;
}

function Divider({ at, onAt }: { at: number; onAt: (v: number) => void }) {
  const keep = (v: number) => onAt(Math.max(0.02, Math.min(0.98, v)));
  const drag = (e: React.PointerEvent<HTMLDivElement>) => {
    if (!e.currentTarget.hasPointerCapture(e.pointerId)) return;
    const box = e.currentTarget.parentElement!.getBoundingClientRect();
    keep((e.clientX - box.left) / box.width);
  };
  return (
    <div role="slider" tabIndex={0} aria-label="הקו המפריד בין לפני לאחרי" aria-orientation="horizontal"
      aria-valuemin={0} aria-valuemax={100} aria-valuenow={Math.round(at * 100)}
      onPointerDown={(e) => { e.preventDefault(); e.currentTarget.focus(); e.currentTarget.setPointerCapture(e.pointerId); }}
      onPointerMove={drag}
      onKeyDown={(e) => {
        const d = e.key === "ArrowRight" ? 0.03 : e.key === "ArrowLeft" ? -0.03 : 0;
        if (d) { e.preventDefault(); keep(at + d); }
      }}
      style={{ position: "absolute", top: 0, bottom: 0, left: `${at * 100}%`, width: 44, marginLeft: -22, zIndex: 900, cursor: "ew-resize", touchAction: "none" }}>
      <div style={{ position: "absolute", top: 0, bottom: 0, left: 20, width: 4, background: "#ffffff", boxShadow: "0 0 0 1px #21262d" }} />
      <div aria-hidden="true" style={{ position: "absolute", top: "50%", left: 2, width: 40, height: 40, marginTop: -20, borderRadius: "50%", background: "#ffffff", color: "#21262d", boxShadow: "0 0 0 1px #21262d", display: "grid", placeItems: "center", fontWeight: 700 }}>‹ ›</div>
    </div>
  );
}

const TAG: React.CSSProperties = {
  position: "absolute", top: 64, zIndex: 800, background: "#ffffff", color: "#21262d", padding: "0.2rem 0.6rem",
  borderRadius: 6, fontWeight: 700, direction: "rtl", pointerEvents: "none", boxShadow: "0 0 0 1px #21262d",
};

export default function PoliceMap({ shapes, level, items, after, names, values, metric, onlySettlement, selected, onPick }: {
  shapes: FeatureCollection | null;
  level: Level;
  /** Shape code -> what it shows. With ``after`` this is the earlier side. */
  items: Map<string, MapItem>;
  after?: Map<string, MapItem>;
  /** The names of the two sides, or of the one period shown. */
  names?: [string, string?];
  /** The figures the colour classes are cut from. */
  values: number[];
  metric: Metric;
  onlySettlement?: string;
  selected?: string;
  onPick: (code: string) => void;
}) {
  const [at, setAt] = useState(0.5);
  const features = useMemo(() => (shapes?.features ?? []).filter(
    (f) => !onlySettlement || f.properties?.settlement === onlySettlement), [shapes, onlySettlement]);
  const bounds = useMemo(() => classes(values), [values]);

  function text(f: Feature): string {
    const code = f.properties?.code;
    const i = items.get(code);
    const j = after?.get(code);
    const known = i ?? j;
    const box = document.createElement("div");
    box.dir = "rtl";
    const add = (t: string, bold = false) => {
      const d = document.createElement("div");
      d.textContent = t;
      if (bold) d.style.fontWeight = "700";
      box.appendChild(d);
    };
    const own = f.properties?.name ?? "";
    const figure = (x: MapItem | undefined) => (!x ? "אין נתון"
      : metric === "rate" ? (x.rate != null ? `${x.rate} ל-1,000 תושבים` : "אין שיעור") : `${x.label} תיקים`);
    // A council's own name when the shape is a settlement counted in it.
    add(known?.kind === "council" ? own || known.name : known?.name ?? own, true);
    if (known?.kind === "council") add(`נספר בתוך ${known.name}. המספר הוא של כל המועצה:`);
    if (after) {
      add(`${names?.[0]}: ${figure(i)}`);
      add(`${names?.[1]}: ${figure(j)}`);
      const d = change(i, j, metric);
      if (d) add(`שינוי: \u2066${d}\u2069`);
      return box.outerHTML;
    }
    add(i ? `תיקים: ${i.label}` : "המשטרה לא פרסמה נתון");
    if (i?.rate != null) add(`ל-1,000 תושבים בשנה: ${i.rate}`);
    else if (i && metric === "rate") add("אין שיעור: מעט תיקים או פחות מ-1,000 תושבים");
    return box.outerHTML;
  }

  const shared = { features, bounds, metric, level, zoomed: !!onlySettlement, selected, onPick, text };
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
      <div style={{ direction: "ltr", isolation: "isolate", position: "relative" }}>
        <MapContainer center={[31.6, 34.9]} zoom={8} zoomSnap={0.5} style={{ height: "min(75vh, 680px)", borderRadius: "var(--radius)" }}>
          <TileLayer url="https://tile.openstreetmap.org/{z}/{x}/{y}.png"
            attribution='&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>' />
          <WheelGuard />
          <Fit features={features} fitKey={`${level}:${onlySettlement ?? ""}:${features.length > 0}`} />
          {features.length > 0 && (after ? (
            <>
              <Pane name="crime-before" style={{ zIndex: 410 }}><Shapes {...shared} name="before" items={items} /></Pane>
              <Pane name="crime-after" style={{ zIndex: 411 }}><Shapes {...shared} name="after" items={after} /></Pane>
              <Cut at={at} />
            </>
          ) : <Shapes {...shared} name="one" items={items} />)}
        </MapContainer>
        {after && <>
          <span style={{ ...TAG, left: 10 }}>לפני: {names?.[0]}</span>
          <span style={{ ...TAG, right: 10 }}>אחרי: {names?.[1]}</span>
          <Divider at={at} onAt={setAt} />
        </>}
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
