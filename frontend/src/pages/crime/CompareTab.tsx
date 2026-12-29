/**
 * Stage 2: cases by place and offence group, 2010 to now. Up to five places, or
 * one place against places of similar size and socio-economic cluster. State is
 * in the query string under c-prefixed names; what is missing there comes from the
 * place and offence chosen in the other tabs. Places are shown in the order the
 * reader picked them or by name: there is no ranking.
 */
import { useEffect, useMemo, useRef, useState } from "react";
import { Link, useSearchParams } from "react-router-dom";
import { countedIn } from "./Answer";
import { chosenNames, tidy, TypePicker, useCrime, useFilter, type PoliceOptions } from "./police";

export const ready = true;

type Place = { code: string; name: string; kind: "settlement" | "council"; cluster: number | null; population: number | null };
type Point = {
  year: number; count: number | null; label: string; small: boolean; rate: number | null;
  missing: boolean; partial: boolean; computed?: boolean;
};
type Series = Place & { points: Point[] };
type PeerPoint = {
  year: number; n: number; count: number | null; rate: number | null;
  count_band: [number, number] | null; rate_band: [number, number] | null;
};
type Meta = {
  years: number[]; source_change: number; police_ready: boolean; partial: Record<string, string>;
  overlap: { foi: number; police: number }; source: string; population_source: string;
};
type Catalogue = Meta & { places: Place[]; groups: string[]; types: { code: number; name: string; group: string }[]; files: { title: string; url: string }[]; max_places: number };
type Comparison = Meta & {
  group: string; typed: boolean; series: Series[];
  peers: null | {
    rule: { ratio: number; clusters: number; year: number } | null; places: Place[]; points: PeerPoint[];
  };
};
type Measure = "rate" | "count";

const DEFAULT_PLACES = "3000,5000,4000";
// Validated order (adjacent pairs, colour-blind safe); the table carries the numbers too.
const COLORS = [1, 2, 3, 4, 5].map((i) => `var(--crime-${i})`);
const PEER_COLOR = "var(--text-muted)";
// Each line has its own dashes too, so the colour is never the only sign.
const DASHES = ["", "8 4", "2 4", "12 4 2 4", "16 6"];
const dashOf = (color: string) => DASHES[COLORS.indexOf(color)] ?? "";
/** Two decimals under 10, as the server rounds them. */
const rateText = (v: number) => nf(v, v < 10 ? 2 : 1);
const nf = (v: number, digits = 0) =>
  v.toLocaleString("he-IL", { minimumFractionDigits: digits, maximumFractionDigits: digits });

async function get<T>(path: string, signal: AbortSignal): Promise<T> {
  const r = await fetch(`/api/crime${path}`, { signal });
  if (!r.ok) {
    const body = await r.json().catch(() => null);
    throw new Error(typeof body?.detail === "string" ? body.detail : "הנתונים לא נטענו. נסו שוב בעוד רגע.");
  }
  return r.json();
}

function useGet<T>(path: string | null) {
  const [state, setState] = useState<{ path: string | null; data: T | null; error: string }>({ path: null, data: null, error: "" });
  const [again, setAgain] = useState(0);
  useEffect(() => {
    if (!path) return;
    const ctl = new AbortController();
    get<T>(path, ctl.signal)
      .then((data) => setState({ path, data, error: "" }))
      .catch((e) => { if (!ctl.signal.aborted) setState({ path, data: null, error: e.message }); });
    return () => ctl.abort();
  }, [path, again]);
  return { retry: () => setAgain((n) => n + 1), data: state.data, error: state.path === path ? state.error : "", loading: !!path && state.path !== path };
}

export default function CompareTab() {
  const [params, setParams] = useSearchParams();
  const cat = useGet<Catalogue>("/series");
  const { filter } = useFilter();
  const inherits = !!(filter.settlement || filter.group || filter.type);
  const police = useCrime<PoliceOptions>(inherits ? "police" : null);
  const waiting = inherits && police.loading;
  const own = params.get("cplaces");
  const from = police.data && filter.settlement && own === null ? countedIn(police.data, filter.settlement) : undefined;
  const codes = (own ?? from ?? DEFAULT_PLACES).split(",").filter(Boolean).slice(0, 5);
  const peers = params.has("cvs") ? params.get("cvs") === "peers" : !!from;
  const chosen = chosenNames(police.data, filter);
  // "all" is a choice made here: it keeps the other tabs' offence out.
  const pickOf = (key: string, other: string) => { const v = params.get(key); return v === "all" ? "" : v ?? other; };
  const fresh = !params.has("cgroup") && !params.has("ctype");
  const type = pickOf("ctype", fresh && chosen.type ? filter.type! : "");
  const group = pickOf("cgroup", fresh ? chosen.group?.name ?? "" : "");
  const measure: Measure = params.get("cmeasure") === "count" ? "count" : "rate";
  const shown = peers ? codes.slice(0, 1) : codes;

  const set = (patch: Record<string, string | null>) => setParams((p) => {
    const now = { cplaces: codes.join(","), cvs: peers ? "peers" : "places", cgroup: group || "all", ctype: type || "all" };
    for (const [k, v] of Object.entries({ ...now, ...patch })) {
      if (v === null) p.delete(k); else p.set(k, v);
    }
    return p;
  }, { replace: true });

  const query = shown.length && !waiting
    ? `/compare?places=${shown.join(",")}${type ? `&type=${type}` : group ? `&group=${encodeURIComponent(group)}` : ""}${peers ? "&peers=true" : ""}`
    : null;
  const cmp = useGet<Comparison>(query);
  const byCode = useMemo(() => new Map(cat.data?.places.map((p) => [p.code, p])), [cat.data]);

  // A colour stays with its place when another one is removed.
  const slots = useRef(new Map<string, number>());
  for (const c of [...slots.current.keys()]) if (!codes.includes(c)) slots.current.delete(c);
  for (const c of codes) {
    if (slots.current.has(c)) continue;
    const used = new Set(slots.current.values());
    slots.current.set(c, COLORS.findIndex((_, i) => !used.has(i)));
  }
  const colorOf = (code: string) => COLORS[slots.current.get(code) ?? 0];

  const add = (code: string) => {
    if (peers) set({ cplaces: code });
    else if (!codes.includes(code) && codes.length < 5) set({ cplaces: [...codes, code].join(",") });
  };
  const d = shown.length ? cmp.data : null;

  return (
    <section aria-label="השוואה בין יישובים" className="crime-compare">
      <div className="card" style={{ padding: "1rem", marginBottom: "1rem", display: "grid", gap: "0.8rem" }}>
        <Toggle legend="מה משווים" value={peers ? "peers" : "places"}
          options={[["places", "עד חמישה יישובים"], ["peers", "יישוב מול דומים לו"]]}
          onChange={(v) => set({ cvs: v, ...(v === "peers" ? { cplaces: codes[0] ?? "3000" } : {}) })} />
        <PlacePicker places={cat.data?.places ?? []} taken={shown} full={!peers && codes.length >= 5}
          label={peers ? "החלפת יישוב" : "הוספת יישוב או מועצה אזורית"} onPick={add} />
        <ul style={{ display: "flex", flexWrap: "wrap", gap: "0.4rem", listStyle: "none", margin: 0, padding: 0 }}>
          {shown.map((c) => (
            <li key={c} style={{ display: "inline-flex", alignItems: "center", gap: "0.4rem", border: "1px solid var(--tint-neutral-bd)", borderRadius: "var(--radius-full)", padding: "0.15rem 0.7rem" }}>
              <Swatch color={colorOf(c)} />
              {byCode.get(c)?.name ?? c}
              {!peers && (
                <button type="button" aria-label={`הסרת ${byCode.get(c)?.name ?? c}`}
                  onClick={() => set({ cplaces: codes.filter((x) => x !== c).join(",") })}
                  style={{ border: 0, background: "none", cursor: "pointer", fontSize: "1.1rem", minWidth: 28, minHeight: 28, color: "var(--text-muted)" }}>×</button>
              )}
            </li>
          ))}
        </ul>
        <div style={{ display: "flex", flexWrap: "wrap", gap: "0.8rem 1.5rem", alignItems: "end" }}>
          <label style={{ display: "grid", gap: "0.25rem", maxWidth: "100%" }}>
            <span className="text-sm text-muted">קבוצת עבירות</span>
            <select value={group} onChange={(e) => set({ cgroup: e.target.value || "all", ctype: "all" })} style={{ minHeight: 40, maxWidth: "100%" }}>
              <option value="">כל התיקים</option>
              {(cat.data?.groups ?? []).map((g) => <option key={g} value={g}>{g}</option>)}
            </select>
          </label>
          {(cat.data?.types.length ?? 0) > 0 && (
            <div style={{ display: "grid", gap: "0.25rem", minWidth: "min(100%, 15rem)" }}>
              <span className="text-sm text-muted">סוג עבירה (מ-2021)</span>
              {group && !cat.data!.types.some((t) => t.group === group)
                ? <span className="text-muted">אין פילוח בקבוצה הזאת</span>
                : <TypePicker types={cat.data!.types} value={type} group={group || undefined}
                    onPick={(v, g) => set({ ctype: v || "all", ...(v ? { cgroup: g } : {}) })} />}
            </div>
          )}
          <Toggle legend="מה מודדים" value={measure} options={[["rate", "ל-1,000 תושבים"], ["count", "מספר תיקים"]]}
            onChange={(v) => set({ cmeasure: v === "count" ? "count" : null })} />
        </div>
      </div>

      {(cat.error || cmp.error) && (
        <p role="alert" style={{ color: "var(--danger)" }}>{cmp.error || cat.error}{" "}
          <button type="button" className="btn-secondary" onClick={cmp.error ? cmp.retry : cat.retry}>נסו שוב</button></p>
      )}
      {!shown.length && <p>בחרו יישוב כדי לראות את הסדרה שלו.</p>}
      {d && !d.police_ready && (
        <p role="status" className="card" style={{ padding: "0.7rem 1rem" }}>
          נתוני המשטרה מ-{d.source_change} ואילך לא זמינים כרגע. מוצגות השנים 2010 עד 2020.
        </p>
      )}
      {!d && (cmp.loading || waiting) && <p role="status">טוען…</p>}
      {d && !cmp.error && (
        <div style={{ opacity: cmp.loading ? 0.55 : 1 }} aria-busy={cmp.loading}>
          <h2 style={{ fontSize: "1.15rem", margin: "0 0 0.3rem" }}>
            תיקי חקירה{measure === "rate" ? " ל-1,000 תושבים" : ""}, {tidy(d.group) || "כל התיקים"}
          </h2>
          <div className="crime-links" style={{ marginBottom: "0.4rem" }}>
            {d.series.map((s) => <Link key={s.code} to={`/projects/crime/place/${s.code}`}>עמוד היישוב: {s.name}</Link>)}
          </div>
          <Legend d={d} colorOf={colorOf} />
          <Chart d={d} measure={measure} colorOf={colorOf} />
          {d.peers && <Peers d={d} />}
          <Notes d={d} measure={measure} />
          <Table d={d} measure={measure} />
          <Sources d={d} files={cat.data?.files ?? []} />
        </div>
      )}
    </section>
  );
}

function Swatch({ color }: { color: string }) {
  return (
    <svg aria-hidden="true" width={34} height={8} style={{ flex: "none", direction: "ltr" }}>
      <line x1={0} x2={34} y1={4} y2={4} strokeWidth={3} strokeDasharray={dashOf(color)} style={{ stroke: color }} />
    </svg>
  );
}

function Toggle({ legend, value, options, onChange }: {
  legend: string; value: string; options: [string, string][]; onChange: (v: string) => void;
}) {
  return (
    <div role="group" aria-label={legend} style={{ display: "flex", flexWrap: "wrap", gap: "0.4rem" }}>
      {options.map(([k, label]) => (
        <button key={k} type="button" aria-pressed={k === value}
          className={k === value ? "btn-primary" : "btn-secondary"} onClick={() => onChange(k)}>{label}</button>
      ))}
    </div>
  );
}

const plain = (s: string) => s.replace(/["'׳״\-–]/g, " ").replace(/\s+/g, " ").trim();

function PlacePicker({ places, taken, full, label, onPick }: {
  places: Place[]; taken: string[]; full: boolean; label: string; onPick: (code: string) => void;
}) {
  const [text, setText] = useState("");
  const [at, setAt] = useState(0);
  const q = plain(text);
  const hits = useMemo(() => {
    if (!q) return [];
    const open = places.filter((p) => !taken.includes(p.code));
    const starts = open.filter((p) => plain(p.name).startsWith(q));
    return [...starts, ...open.filter((p) => !starts.includes(p) && plain(p.name).includes(q))].slice(0, 8);
  }, [q, places, taken]);
  const pick = (p: Place) => { onPick(p.code); setText(""); setAt(0); };
  return (
    <div style={{ position: "relative", maxWidth: 420 }}>
      <label style={{ display: "grid", gap: "0.25rem" }}>
        <span className="text-sm text-muted">{full ? "אפשר להשוות עד חמישה. הסירו יישוב כדי להוסיף אחר." : label}</span>
        <input type="text" role="combobox" aria-expanded={!!q} aria-controls="crime-place-hits" autoComplete="off"
          aria-activedescendant={hits[at] ? `crime-place-${hits[at].code}` : undefined}
          value={text} disabled={full} placeholder="שם יישוב" style={{ minHeight: 40, width: "100%" }}
          onChange={(e) => { setText(e.target.value); setAt(0); }}
          onKeyDown={(e) => {
            if (e.key === "ArrowDown") { e.preventDefault(); setAt((i) => Math.min(i + 1, hits.length - 1)); }
            else if (e.key === "ArrowUp") { e.preventDefault(); setAt((i) => Math.max(i - 1, 0)); }
            else if (e.key === "Enter" && hits[at]) { e.preventDefault(); pick(hits[at]); }
            else if (e.key === "Escape") setText("");
          }} />
      </label>
      {q && (
        <ul id="crime-place-hits" role="listbox" aria-label="יישובים"
          style={{ position: "absolute", insetInline: 0, zIndex: 20, background: "var(--surface)", border: "1px solid var(--border)", borderRadius: "var(--radius)", boxShadow: "var(--shadow-md)", listStyle: "none", margin: "2px 0 0", padding: 4 }}>
          {hits.map((p, i) => (
            <li key={p.code} id={`crime-place-${p.code}`} role="option" aria-selected={i === at}
              onMouseEnter={() => setAt(i)} onClick={() => pick(p)}
              style={{ padding: "0.5rem 0.6rem", cursor: "pointer", borderRadius: 6, ...(i === at ? { background: "var(--surface-2)", outline: "2px solid var(--primary-700)", outlineOffset: -2 } : {}) }}>
              {p.name}{p.population ? <span className="text-sm text-muted"> · {nf(p.population)} תושבים</span> : null}
            </li>
          ))}
          {!hits.length && <li role="option" aria-disabled="true" aria-selected={false} className="text-muted" style={{ padding: "0.5rem 0.6rem" }}>אין יישוב כזה בנתונים</li>}
        </ul>
      )}
    </div>
  );
}

function Legend({ d, colorOf }: { d: Comparison; colorOf: (c: string) => string }) {
  const withPeers = !!d.peers?.places.length;
  if (d.series.length < 2 && !withPeers) return null;
  return (
    <div style={{ display: "flex", flexWrap: "wrap", gap: "0.2rem 1rem", alignItems: "center" }}>
      {d.series.map((s) => (
        <span key={s.code} style={{ display: "inline-flex", alignItems: "center", gap: 6 }}><Swatch color={colorOf(s.code)} />{s.name}</span>
      ))}
      {withPeers && (
        <span style={{ display: "inline-flex", alignItems: "center", gap: 6 }}>
          <Swatch color={PEER_COLOR} />חציון הדומים, והתחום שבו נמצאת המחצית האמצעית שלהם
        </span>
      )}
    </div>
  );
}

function ticks(max: number): number[] {
  const p = Math.pow(10, Math.floor(Math.log10(max / 5)));
  const step = ([1, 2, 2.5, 5, 10].find((s) => s * p >= max / 5) ?? 10) * p;
  const out = [];
  for (let v = 0; v < max + step; v += step) out.push(+v.toFixed(3));
  return out;
}

function Chart({ d, measure, colorOf }: { d: Comparison; measure: Measure; colorOf: (c: string) => string }) {
  const box = useRef<HTMLDivElement>(null);
  const [W, setW] = useState(800);
  const [hover, setHover] = useState<number | null>(null);
  useEffect(() => {
    if (!box.current) return;
    const ro = new ResizeObserver(([e]) => setW(Math.max(280, Math.round(e.contentRect.width))));
    ro.observe(box.current);
    return () => ro.disconnect();
  }, []);

  const narrow = W < 560;
  const H = narrow ? 300 : 380;
  const M = { l: narrow ? 44 : 54, r: narrow ? 14 : 24, t: 34, b: 30 };
  // A partial year has no rate, so it is not on the rate axis at all.
  const years = d.years.filter((y) => measure === "count" || !(String(y) in d.partial));
  const val = (p: Point | PeerPoint) => (measure === "rate" ? p.rate : p.count);
  const band = (p: PeerPoint) => (measure === "rate" ? p.rate_band : p.count_band);
  const peerPoints = d.peers?.points ?? [];
  const max = Math.max(measure === "rate" ? 0.1 : 1, ...d.series.flatMap((s) => s.points.map((p) => val(p) ?? 0)),
    ...peerPoints.map((p) => band(p)?.[1] ?? 0));
  const ys = ticks(max);
  const top = ys[ys.length - 1];
  const X = (y: number) => M.l + ((y - years[0]) / Math.max(1, years[years.length - 1] - years[0])) * (W - M.l - M.r);
  const Y = (v: number) => H - M.b - (v / top) * (H - M.t - M.b);
  const has = (y: number) => years.includes(y);
  const partial = (y: number) => String(y) in d.partial;
  const change = X(d.source_change - 0.5);

  /** Runs of years in a row, broken at a missing year, the change of source and a partial year. */
  function runs<T extends { year: number }>(points: T[], ok: (p: T) => boolean): T[][] {
    const out: T[][] = [];
    let prev: T | null = null;
    for (const p of points) {
      if (!has(p.year) || !ok(p) || partial(p.year)) { prev = null; continue; }
      if (prev && prev.year === p.year - 1 && p.year !== d.source_change) out[out.length - 1].push(p);
      else out.push([p]);
      prev = p;
    }
    return out;
  }
  const path = (pts: [number, number][]) => pts.map(([x, y], i) => `${i ? "L" : "M"}${x.toFixed(1)},${y.toFixed(1)}`).join("");

  const at = (clientX: number) => {
    const r = box.current!.getBoundingClientRect();
    const i = Math.round(((clientX - r.left - M.l) / (W - M.l - M.r)) * (years.length - 1));
    setHover(years[Math.max(0, Math.min(years.length - 1, i))]);
  };
  const step = narrow ? 4 : 2;
  const digits = [0, 1, 2].find((n) => ys.every((v) => Math.abs(v - +v.toFixed(n)) < 1e-9)) ?? 3;

  return (
    <div ref={box} style={{ position: "relative", direction: "ltr", touchAction: "pan-y", margin: "0.4rem 0" }}
      onPointerMove={(e) => at(e.clientX)} onPointerDown={(e) => at(e.clientX)} onPointerLeave={() => setHover(null)}>
      <svg width={W} height={H} role="img" tabIndex={0} style={{ display: "block", maxWidth: "100%" }}
        aria-label={`תיקי חקירה לפי שנה: ${d.series.map((s) => s.name).join(", ")}. החיצים עוברים בין השנים, והמספרים גם בטבלה.`}
        onBlur={() => setHover(null)}
        onKeyDown={(e) => {
          if (e.key !== "ArrowRight" && e.key !== "ArrowLeft") return;
          e.preventDefault();
          const i = hover === null ? -1 : years.indexOf(hover);
          setHover(years[Math.max(0, Math.min(years.length - 1, i + (e.key === "ArrowRight" ? 1 : -1)))]);
        }}>
        {ys.map((v) => (
          <g key={v}>
            <line x1={M.l} x2={W - M.r} y1={Y(v)} y2={Y(v)} style={{ stroke: "var(--border)" }} />
            <text x={M.l - 6} y={Y(v) + 4} textAnchor="end" fontSize={12} style={{ fill: "var(--text-muted)" }}>{nf(v, digits)}</text>
          </g>
        ))}
        {years.filter((y) => (y - years[0]) % step === 0).map((y) => (
          <text key={y} x={X(y)} y={H - 10} textAnchor="middle" fontSize={12} style={{ fill: "var(--text-muted)" }}>{y}{partial(y) ? "*" : ""}</text>
        ))}
        {has(d.source_change) && !d.typed && (
          <g>
            <line x1={change} x2={change} y1={M.t - 8} y2={H - M.b} style={{ stroke: "var(--text-muted)" }} strokeWidth={1.5} />
            <text x={change} y={14} textAnchor="middle" direction="rtl" fontSize={12} fontWeight={600} style={{ fill: "var(--text)" }}>שינוי מקור 2020/2021</text>
          </g>
        )}
        {runs(peerPoints, (p) => band(p) !== null).map((r) => (
          <path key={`b${r[0].year}`} style={{ fill: PEER_COLOR }} fillOpacity={0.16} d={
            r.length === 1
              ? `M${X(r[0].year) - 3},${Y(band(r[0])![0])}h6V${Y(band(r[0])![1])}h-6Z`
              : `${path(r.map((p) => [X(p.year), Y(band(p)![1])]))}${path([...r].reverse().map((p) => [X(p.year), Y(band(p)![0])])).replace("M", "L")}Z`} />
        ))}
        {runs(peerPoints, (p) => val(p) !== null).map((r) => (
          <path key={`m${r[0].year}`} fill="none" style={{ stroke: PEER_COLOR }} strokeWidth={2} d={path(r.map((p) => [X(p.year), Y(val(p)!)]))} />
        ))}
        {hover !== null && has(hover) && (
          <line x1={X(hover)} x2={X(hover)} y1={M.t} y2={H - M.b} style={{ stroke: "var(--text-muted)" }} strokeWidth={1} />
        )}
        {d.series.map((s) => (
          <g key={s.code} style={{ stroke: colorOf(s.code) }}>
            {runs(s.points, (p) => val(p) !== null).map((r) => (
              <path key={r[0].year} fill="none" strokeWidth={2.5} strokeDasharray={dashOf(colorOf(s.code))} strokeLinejoin="round" d={path(r.map((p) => [X(p.year), Y(val(p)!)]))} />
            ))}
            {s.points.filter((p) => has(p.year) && val(p) !== null).map((p) => (
              <circle key={p.year} cx={X(p.year)} cy={Y(val(p)!)} strokeWidth={2} r={hover === p.year ? 5 : 3}
                style={{ fill: p.partial || p.computed ? "var(--bg)" : colorOf(s.code) }} />
            ))}
          </g>
        ))}
      </svg>
      {hover !== null && has(hover) && (
        <div role="status" style={{
          position: "absolute", top: M.t, direction: "rtl", pointerEvents: "none", maxWidth: 230, fontSize: "0.85rem",
          ...(X(hover) > W / 2 ? { right: W - X(hover) + 12 } : { left: X(hover) + 12 }),
          background: "var(--surface)", border: "1px solid var(--border)", borderRadius: "var(--radius)", boxShadow: "var(--shadow-md)", padding: "0.5rem 0.7rem",
        }}>
          <strong>{hover}{partial(hover) ? `, ${d.partial[hover]}` : ""}</strong>
          {d.series.map((s) => (
            <div key={s.code} style={{ display: "flex", gap: 6, alignItems: "center" }}>
              <Swatch color={colorOf(s.code)} /><span>{s.name}: <b>{text(s.points.find((p) => p.year === hover)!, measure)}</b></span>
            </div>
          ))}
          {peerPoints.filter((p) => p.year === hover).map((p) => (
            <div key="peers" style={{ display: "flex", gap: 6, alignItems: "center" }}>
              <Swatch color={PEER_COLOR} /><span>חציון הדומים: <b>{peerText(p, measure)}</b></span>
            </div>
          ))}
        </div>
      )}
    </div>
  );
}

function text(p: Point, measure: Measure): string {
  if (p.missing || measure === "count" || p.small) return p.label;
  return p.rate === null ? "אין שיעור" : rateText(p.rate);
}
function peerText(p: PeerPoint, measure: Measure): string {
  const v = measure === "rate" ? p.rate : p.count;
  return v === null ? "אין נתון" : measure === "rate" ? rateText(v) : nf(v);
}

function Peers({ d }: { d: Comparison }) {
  const { rule, places } = d.peers!;
  const kind = d.series[0].kind === "council" ? "מועצות אזוריות" : "יישובים";
  if (!rule) return <p>לא נמצאו מספיק {kind} דומים בגודל ובאשכול ל{d.series[0].name}, ולכן אין קבוצת השוואה.</p>;
  return (
    <details>
      <summary style={{ cursor: "pointer" }}>{places.length} {kind} דומים ל{d.series[0].name}, לפי א״ב</summary>
      <p className="text-sm">
        דומים: פי {rule.ratio} תושבים לכל היותר לכל כיוון (ב-{rule.year}), ואשכול חברתי-כלכלי במרחק של עד {rule.clusters === 1 ? "דרגה אחת" : `${rule.clusters} דרגות`}.
      </p>
      <p className="text-sm">{places.map((p) => p.name).join(" · ")}</p>
    </details>
  );
}

function Notes({ d, measure }: { d: Comparison; measure: Measure }) {
  const notes = d.typed ? [
    "סוגי עבירה מופיעים רק בקובצי המשטרה, ולכן הסדרה מתחילה ב-2021. תשובות חופש המידע ל-2010 עד 2020 מפרטות קבוצות עבירה בלבד.",
    "השנה היא השנה שבה התרחשה העבירה, ולא שנת פתיחת התיק.",
  ] : [
    `עד 2020 המספרים הם מתשובות המשטרה לבקשות חופש מידע, ומ-${d.source_change} מקובצי המשטרה. בינואר עד מרץ 2021, שנמצאים בשני המקורות, יש ${nf(d.overlap.foi)} תיקים בתשובות ו-${nf(d.overlap.police)} בקבצים. הקו נקטע במעבר ביניהם.`,
    `מ-${d.source_change} השנה היא השנה שבה התרחשה העבירה, ולא שנת פתיחת התיק. בתשובות לשנים הקודמות לא בדקנו לפי איזה מועד נספרו התיקים.`,
    "2020 היא סכום של שלוש תשובות, שכל אחת מהן מכסה חלק אחר של השנה.",
  ];
  const partial = Object.entries(d.partial);
  if (partial.length) {
    notes.push(measure === "rate"
      ? `${partial[0][0]} חלקית (${partial[0][1]}), ולכן אין לה שיעור לתושבים. היא מופיעה במספר התיקים.`
      : `* ${partial[0][0]} חלקית: ${partial[0][1]}.`);
  }
  if (measure === "rate") notes.push("השיעור מחושב לפי האוכלוסייה באותה שנה. 2010 חושבה לפי 2011, ומ-2025 לפי 2024. אין שיעור ליישוב שיש בו פחות מ-1,000 תושבים.");
  const early = d.series.filter((s) => d.group && s.points.some((p) => p.missing && p.year < 2014));
  if (early.length) notes.push(`אין פירוט לקבוצות עבירות ב-2010 עד 2013 עבור ${early.map((s) => s.name).join(", ")}. קובץ היישובים שמתחילים באותיות א ו-ב פורסם עם סך התיקים בלבד.`);
  if (d.series.some((s) => s.kind === "settlement" && s.points.some((p) => p.missing && p.year >= 2014))) {
    notes.push("״אין נתון״ אינו אפס. ברוב השנים מ-2014 המשטרה מפרטת כ-200 עד 250 יישובים, ושאר היישובים נספרים בתוך המועצה האזורית שלהם.");
  }
  if (d.series.some((s) => s.kind === "council")) {
    notes.push("מועצה אזורית נספרת בלי היישובים שהמשטרה מפרטת בנפרד." + (d.typed ? "" : " ב-2010 עד 2013 (עיגול חלול) המספר הוא סכום של היישובים במועצה, כי בשנים האלה פורסמו יישובים בלבד."));
  }
  if (d.series.some((s) => s.points.some((p) => p.small))) notes.push("מספר של 1 עד 4 תיקים מוצג כ״פחות מ-5״ בטבלה, ואין לו נקודה בגרף.");
  if (d.group) notes.push("תיק אחד יכול להופיע בכמה קבוצות עבירות, ולכן הקבוצות לא מסתכמות לסך התיקים.");
  return <ul className="text-sm" style={{ paddingInlineStart: "1.2rem", margin: "0.8rem 0" }}>{notes.map((n) => <li key={n}>{n}</li>)}</ul>;
}

function Table({ d, measure }: { d: Comparison; measure: Measure }) {
  const cell = { padding: "0.3rem 0.7rem", borderBottom: "1px solid var(--border)", textAlign: "start" as const, whiteSpace: "nowrap" as const };
  return (
    <details>
      <summary style={{ cursor: "pointer" }}>המספרים בטבלה</summary>
      <div style={{ overflowX: "auto" }} tabIndex={0} role="region" aria-label="טבלת הנתונים">
        <table style={{ borderCollapse: "collapse", fontSize: "0.9rem" }}>
          <caption className="sr-only">{measure === "rate" ? "תיקים ל-1,000 תושבים" : "מספר תיקים"} לפי שנה ומקום</caption>
          <thead><tr>
            <th style={cell} scope="col">שנה</th>
            {d.series.map((s) => <th key={s.code} style={cell} scope="col">{s.name}</th>)}
            {!!d.peers?.points.length && <th style={cell} scope="col">חציון הדומים</th>}
          </tr></thead>
          <tbody>{d.years.map((y, i) => (
            <tr key={y}>
              <th style={cell} scope="row">{y}{d.partial[y] ? ` (${d.partial[y]})` : ""}</th>
              {d.series.map((s) => <td key={s.code} style={cell}>{text(s.points[i], measure)}</td>)}
              {!!d.peers?.points.length && <td style={cell}>{peerText(d.peers.points[i], measure)}</td>}
            </tr>
          ))}</tbody>
        </table>
      </div>
    </details>
  );
}

function Sources({ d, files }: { d: Comparison; files: { title: string; url: string }[] }) {
  return (
    <div className="text-sm text-muted" style={{ marginTop: "0.8rem" }}>
      <p style={{ margin: 0 }}>מקור: {d.source}. {d.population_source}.</p>
      <details>
        <summary style={{ cursor: "pointer" }}>קובצי המקור של 2010 עד 2020</summary>
        <ul>{files.map((f) => <li key={f.url}><a href={f.url} target="_blank" rel="noopener noreferrer">{f.title}</a></li>)}</ul>
      </details>
    </div>
  );
}
