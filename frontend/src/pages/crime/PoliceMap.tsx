/** The Leaflet half of the map tab, loaded only when the tab is open. */
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { GeoJSON, MapContainer, Pane, TileLayer, useMap, ZoomControl } from "react-leaflet";
import L from "leaflet";
import type { Feature, FeatureCollection } from "geojson";
import "leaflet/dist/leaflet.css";
import { change, MIN_CHANGE, percent, type MapItem } from "./time";
import { Ltr, num, type Level } from "./police";

// One hue, light to dark. Fixed in both themes: the base map is light in both.
const RAMP = ["#CCEBF3", "#68C4DE", "#1094B8", "#065B76", "#003647"];
const ZERO = "#FFFFFF";
const SMALL = "url(#crime-small)";   // 1 to 4 cases, a place with no rate, or too few for a change
const HATCH = "url(#crime-no-data)";
// The change between two periods: teal down, brown up, grey in between.
const STEPS: { upTo: number; fill: string; label: string }[] = [
  { upTo: -25, fill: "#065B76", label: "ירידה של 25% ויותר" }, { upTo: -10, fill: "#7FB3C4", label: "ירידה של 10% עד 25%" },
  { upTo: 10, fill: "#D9D9D6", label: "עד 10% לכל כיוון" }, { upTo: 25, fill: "#E3A27A", label: "עלייה של 10% עד 25%" },
  { upTo: Infinity, fill: "#9A3F0C", label: "עלייה של 25% ויותר" },
];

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

/** A name for the keyboard stop that Leaflet makes of the map. */
function Named() {
  const map = useMap();
  useEffect(() => {
    const el = map.getContainer();
    el.setAttribute("role", "region");
    el.setAttribute("aria-label", "מפה. החיצים מזיזים אותה, ופלוס ומינוס משנים את קנה המידה. אותם נתונים נמצאים בטבלה שמתחת למפה.");
  }, [map]);
  return null;
}

/** Fits the map to its shapes once per ``fitKey``; ``skip`` leaves it where the reader is. */
function Fit({ features, fitKey, skip }: { features: Feature[]; fitKey: string; skip: () => boolean }) {
  const map = useMap();
  const done = useRef("");
  useEffect(() => {
    if (!features.length || done.current === fitKey) return;
    const first = !done.current;
    done.current = fitKey;
    if (!first && skip()) return;
    const b = L.geoJSON({ type: "FeatureCollection", features } as FeatureCollection).getBounds();
    if (b.isValid()) map.fitBounds(b, { padding: [6, 6], maxZoom: 13 });
  }, [features, fitKey, map, skip]);
  return null;
}

type Metric = "count" | "rate";

/** One period of the map: the shapes in the colours of its figures. */
function Shapes({ features, items, then, councilOf, bounds, metric, level, zoomed, selected, name, onPick, text }: {
  features: Feature[]; items: Map<string, MapItem>; bounds: number[]; councilOf: Record<string, string>;
  /** The later period, when the colours tell the change. */
  then?: Map<string, MapItem>; metric: Metric; level: Level;
  zoomed: boolean; selected?: string; name: string; onPick: (code: string) => void; text: (f: Feature) => string;
}) {
  const layer = useRef<L.GeoJSON | null>(null);
  // A council is one area: its settlements' outlines are drawn first and their
  // fills over them, so only the outer border is left.
  // The council's open land comes under the council's own code.
  const councils = useMemo(() => new Set(Object.values(councilOf)), [councilOf]);
  const drawn = useMemo(() => {
    const groups = new Map<string, Feature[]>();
    const alone: Feature[] = [];
    for (const f of features) {
      const code = f.properties?.code;
      const c = councilOf[code] ?? (councils.has(code) ? code : undefined);
      if (c) groups.set(c, [...(groups.get(c) ?? []), f]);
      else alone.push(f);
    }
    return [...[...groups.values()].flatMap((g) => [
      ...g.map((f) => ({ ...f, properties: { ...f.properties, edge: true } })), ...g]), ...alone];
  }, [features, councilOf, councils]);
  const chosen = selected && (councilOf[selected] ?? selected);

  function fillOf(code: string): string {
    const i = items.get(code);
    if (then) {
      const p = percent(i, then.get(code), metric);
      return p === null ? HATCH : p === "few" ? SMALL : STEPS.find((s) => p <= s.upTo)!.fill;
    }
    if (!i) return HATCH;
    const v = metric === "rate" ? i.rate : i.count;
    if (v == null) return SMALL;
    if (v === 0) return ZERO;
    return RAMP[Math.min(bounds.findIndex((b) => v <= b), RAMP.length - 1)] ?? RAMP[RAMP.length - 1];
  }
  function style(f?: Feature): L.PathOptions {
    const code = f?.properties?.code;
    const council = councilOf[code] ?? (councils.has(code) ? code : undefined);
    const on = !!chosen && (council ?? code) === chosen;
    if (f?.properties?.edge) return { fill: false, color: on ? "#992C2C" : "#044E66", weight: on ? 6 : 2.4, opacity: 1 };
    const fill = fillOf(code);
    if (council) return { fillColor: fill, fillOpacity: 1, color: fill.startsWith("#") ? fill : "#F4F2F7", weight: 1, opacity: 1 };
    const wide = zoomed || level === "station";
    return {
      // White seams only where the shapes are large: across the country they
      // would cover the small settlements.
      fillColor: fill, fillOpacity: 1, opacity: 1,
      color: on ? "#992C2C" : wide && fill.startsWith("#") && fill !== ZERO ? "#ffffff" : wide ? "#848C97" : "#044E66",
      weight: on ? 3 : wide ? 0.8 : 0.5,
    };
  }
  // Leaflet binds handlers once; they read what is current through this.
  const now = useRef({ text, onPick, items });
  now.current = { text, onPick, items };
  useEffect(() => {
    layer.current?.setStyle((f) => style(f));
    layer.current?.eachLayer((l) => {
      const path = l as L.Path & { feature?: Feature };
      const c = path.feature?.properties?.code;
      if (chosen && (councilOf[c] ?? c) === chosen) path.bringToFront();
    });
    // eslint-disable-next-line react-hooks/exhaustive-deps -- all that style reads
  }, [items, then, bounds, metric, selected, drawn]);
  return (
    <GeoJSON
      key={`${name}:${level}:${zoomed}:${drawn.length}:${features[0]?.properties?.code}`}
      ref={layer}
      data={{ type: "FeatureCollection", features: drawn } as FeatureCollection}
      style={(f) => style(f)}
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

export default function PoliceMap({ shapes, level, items, after, names, values, metric, change: asChange, councilOf, onlySettlement, selected, onPick }: {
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
  /** Colour the change from ``items`` to ``after``, on one map; else the two are split by a divider. */
  change: boolean;
  councilOf: Record<string, string>;
  onlySettlement?: string;
  selected?: string;
  onPick: (code: string) => void;
}) {
  const [at, setAt] = useState(0.5);
  const features = useMemo(() => (shapes?.features ?? []).filter(
    (f) => !onlySettlement || f.properties?.settlement === onlySettlement), [shapes, onlySettlement]);
  const bounds = useMemo(() => classes(values), [values]);
  // A place chosen in the filter is brought into view; one clicked here already is.
  const clicked = useRef("");
  const skip = useCallback(() => !!selected && clicked.current === selected, [selected]);
  const focus = useMemo(() => {
    const target = selected && (councilOf[selected] ?? selected);
    const found = target ? features.filter((f) => (councilOf[f.properties?.code] ?? f.properties?.code) === target) : [];
    return found.length ? found : features;
  }, [features, selected, councilOf]);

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
      if (asChange && percent(i, j, metric) === "few") add(`פחות מ-${MIN_CHANGE} תיקים באחת התקופות`);
      return box.outerHTML;
    }
    add(i ? `תיקים: ${i.label}` : "המשטרה לא פרסמה נתון");
    if (i?.rate != null) add(`ל-1,000 תושבים בשנה: ${i.rate}`);
    else if (i && metric === "rate") add("אין שיעור: מעט תיקים או פחות מ-1,000 תושבים");
    return box.outerHTML;
  }

  const shared = { features, bounds, metric, level, zoomed: !!onlySettlement, selected, councilOf, text,
    onPick: (code: string) => { clicked.current = code; onPick(code); } };
  const show = (v: number) => (metric === "rate" ? String(v) : num(v));
  return (
    <>
      <svg width="0" height="0" aria-hidden="true" style={{ position: "absolute" }}>
        <defs>
          <pattern id="crime-no-data" width="7" height="7" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
            <rect width="7" height="7" fill="#ffffff" />
            <line x1="0" y1="0" x2="0" y2="7" stroke="#848C97" strokeWidth="1.6" />
          </pattern>
          <pattern id="crime-small" width="5" height="5" patternUnits="userSpaceOnUse">
            <rect width="5" height="5" fill="#F1EBFA" />
            <circle cx="2.5" cy="2.5" r="1.1" fill="#6B4FA0" />
          </pattern>
        </defs>
      </svg>
      <div style={{ direction: "ltr", isolation: "isolate", position: "relative" }}>
        <MapContainer className="crime-map" center={[31.6, 34.9]} zoom={8} zoomSnap={0.5} zoomControl={false} style={{ borderRadius: "var(--radius)" }}>
          <ZoomControl zoomInTitle="הגדלה" zoomOutTitle="הקטנה" />
          <Named />
          <TileLayer url="https://tile.openstreetmap.org/{z}/{x}/{y}.png"
            attribution='&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>' />
          <WheelGuard />
          <Fit features={focus} fitKey={`${level}:${onlySettlement ?? ""}:${selected ?? ""}`} skip={skip} />
          {features.length > 0 && (after && !asChange ? (
            <>
              <Pane name="crime-before" style={{ zIndex: 410, opacity: 0.88 }}><Shapes {...shared} name="before" items={items} /></Pane>
              <Pane name="crime-after" style={{ zIndex: 411, opacity: 0.88 }}><Shapes {...shared} name="after" items={after} /></Pane>
              <Cut at={at} />
            </>
          ) : <Pane name="crime-one" style={{ zIndex: 410, opacity: 0.88 }}><Shapes {...shared} name="one" items={items} then={asChange ? after : undefined} /></Pane>)}
        </MapContainer>
        {after && !asChange && <>
          <span style={{ ...TAG, left: 10 }}>לפני: {names?.[0]}</span>
          <span style={{ ...TAG, right: 10 }}>אחרי: {names?.[1]}</span>
          <Divider at={at} onAt={setAt} />
        </>}
      </div>
      <ul aria-label="מקרא" style={{ listStyle: "none", padding: 0, margin: "0.5rem 0 0", display: "flex", flexWrap: "wrap", gap: "0.3rem 0.9rem", fontSize: "0.82rem" }}>
        <li style={{ fontWeight: 600 }}>{asChange ? <>שינוי מ-{names?.[0]} ל-{names?.[1]}</> : metric === "rate" ? "תיקים ל-1,000 תושבים בשנה" : "תיקים"}</li>
        {asChange && STEPS.map((s) => <li key={s.fill}><Swatch fill={s.fill} /> {s.label}</li>)}
        {!asChange && bounds.map((b, i) => (
          <li key={b}><Swatch fill={RAMP[i]} /> {i === 0 ? <>עד <Ltr>{show(b)}</Ltr></> : <>מעל <Ltr>{show(bounds[i - 1])}</Ltr> ועד <Ltr>{show(b)}</Ltr></>}</li>
        ))}
        {!asChange && <li><Swatch fill={ZERO} /> 0</li>}
        <li><Swatch fill={SMALL} /> {asChange ? `פחות מ-${MIN_CHANGE} תיקים` : metric === "rate" ? "אין שיעור: מעט תיקים או תושבים" : "פחות מ-5"}</li>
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
