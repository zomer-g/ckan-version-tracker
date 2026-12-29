/**
 * What the three police tabs (map, trend, table) share: the filter in the query
 * string, the calls to /api/crime, and the notes that travel with the figures.
 *
 * The filter is read from the URL and sent as is to every call, so the tabs
 * describe the same cases and a copied address opens the same view.
 */
import { useCallback, useEffect, useMemo, useState } from "react";
import { Link, useSearchParams } from "react-router-dom";
import SearchableSelect from "../../components/SearchableSelect";

export type Level = "settlement" | "stat_area" | "station";

export interface Shown { count: number | null; label: string; small: boolean }
export interface PoliceYear {
  year: number; quarters: number; rows: number; cases: number;
  cases_without_settlement: number; cases_without_area: number;
  edition: string | null; dataset_id: string | null;
}
export interface PoliceGroup {
  code: number; name: string; in_stat_area: boolean; yearly_only: boolean;
  types: { code: number; name: string }[];
}
export interface PoliceOptions {
  years: PoliceYear[]; default_year: number; population_year: number;
  groups: PoliceGroup[];
  settlements: { code: number; name: string; has_areas: boolean }[];
  stations: string[]; source: string;
  /** Settlement -> the regional council its cases are counted in. */
  members: Record<string, number>;
}

/** The filter's names in the page's address -> in the API. */
const API_NAME = {
  settlement: "settlement", area: "area", station: "station",
  group: "group", type: "type", from: "year_from", to: "year_to",
} as const;
type Key = keyof typeof API_NAME;
export type Filter = Partial<Record<Key, string>>;

export function apiQuery(f: Filter, extra: Record<string, string | number> = {}): string {
  const p = new URLSearchParams();
  for (const [k, name] of Object.entries(API_NAME)) {
    const v = f[k as Key];
    if (v) p.set(name, v);
  }
  for (const [k, v] of Object.entries(extra)) p.set(k, String(v));
  return p.toString();
}

export function useFilter() {
  const [params, setParams] = useSearchParams();
  const filter: Filter = {};
  for (const k of Object.keys(API_NAME) as Key[]) {
    const v = params.get(k);
    if (v) filter[k] = v;
  }
  const patch = useCallback((next: Record<string, string | null>) => {
    setParams((prev) => {
      const p = new URLSearchParams(prev);
      for (const [k, v] of Object.entries(next)) {
        if (v) p.set(k, v);
        else p.delete(k);
      }
      if (!("offset" in next)) p.delete("offset");
      return p;
    }, { replace: true });
  }, [setParams]);
  return { filter, params, patch };
}

/** The address of another tab with the same filter, some of it changed. */
export function tabHref(params: URLSearchParams, tab: string, next: Record<string, string | null>) {
  const p = new URLSearchParams(params);
  p.set("tab", tab);
  p.delete("offset");
  for (const [k, v] of Object.entries(next)) {
    if (v) p.set(k, v);
    else p.delete(k);
  }
  return `?${p}`;
}

/** GET /api/crime/<path>; the newest path wins, the last answer stays meanwhile. */
export function useCrime<T>(path: string | null) {
  const [state, setState] = useState<{ data: T | null; error: string | null; loading: boolean }>(
    { data: null, error: null, loading: true });
  useEffect(() => {
    if (!path) return;
    const stop = new AbortController();
    setState((s) => ({ ...s, loading: true, error: null }));
    fetch(`/api/crime/${path}`, { signal: stop.signal })
      .then(async (r) => {
        const body = await r.json().catch(() => null);
        if (!r.ok) {
          throw new Error(typeof body?.detail === "string" ? body.detail : "הנתונים לא נטענו. נסו שוב.");
        }
        setState({ data: body as T, error: null, loading: false });
      })
      .catch((e: Error) => {
        if (stop.signal.aborted) return;
        setState({ data: null, error: e instanceof TypeError ? "אין חיבור לשרת. נסו שוב." : e.message, loading: false });
      });
    return () => stop.abort();
  }, [path]);
  return state;
}

/** Runs of digits keep their order inside Hebrew text. */
export function Ltr({ children }: { children: React.ReactNode }) {
  return <span style={{ unicodeBidi: "isolate", direction: "ltr", display: "inline-block" }}>{children}</span>;
}

export const num = (n: number) => n.toLocaleString("he-IL");

/** Room between the columns of the data tables of these tabs. */
export const TABLE_CSS = ".crime-table { border-collapse: collapse } .crime-table th, .crime-table td "
  + "{ padding: 0.4rem 0.6rem; text-align: start; border-bottom: 1px solid var(--border) }";

const FIELD: React.CSSProperties = { display: "flex", flexDirection: "column", gap: "0.2rem", minWidth: 0 };
const SELECT: React.CSSProperties = { padding: "0.35rem 0.5rem", width: "100%" };

/** An offence type, found by typing: of the chosen group, or of all of them. */
export function TypePicker({ types, value, onPick, group }: {
  types: { code: number; name: string; group: string }[];
  value: string; group?: string; onPick: (code: string, group: string | null) => void;
}) {
  const shown = group ? types.filter((t) => t.group === group) : types;
  return (
    <SearchableSelect
      ariaLabel="סוג עבירה" allLabel={group ? "כל הסוגים בקבוצה" : "כל הסוגים"} value={value} style={{ width: "100%" }}
      placeholder="הקלידו סוג עבירה…"
      options={shown.map((t) => ({ value: String(t.code), label: t.name, hint: group ? undefined : t.group }))}
      onChange={(v) => onPick(v, types.find((t) => String(t.code) === v)?.group ?? null)} />
  );
}

export function FilterBar({ options, level, defaultYear, hideYears, children }: {
  options: PoliceOptions;
  /** The map's level; a statistical area narrows the offences to choose from. */
  level?: Level;
  /** The year shown when the address names none (the map); else all years. */
  defaultYear?: number;
  /** The map's timeline picks its periods itself. */
  hideYears?: boolean;
  children?: React.ReactNode;
}) {
  const { filter, patch } = useFilter();
  const perArea = level === "stat_area" || !!filter.area;
  const group = options.groups.find((g) => String(g.code) === filter.group);
  const types = useMemo(() => options.groups.flatMap((g) => g.types.map((t) => ({ ...t, group: g.name }))), [options]);
  const years = options.years.map((y) => y.year);
  const from = filter.from ?? String(defaultYear ?? years[0]);
  const to = filter.to ?? String(defaultYear ?? years[years.length - 1]);

  return (
    <div className="card" style={{ padding: "0.55rem 0.8rem 0.7rem", marginBottom: "0.6rem" }}>
      <div className="crime-filters">
        {children}
        <div style={FIELD}>
          <span>יישוב או מועצה</span>
          <SearchableSelect
            ariaLabel="יישוב או מועצה אזורית" allLabel="כל היישובים" value={filter.settlement ?? ""} style={{ width: "100%" }}
            options={options.settlements.map((s) => ({ value: String(s.code), label: s.name }))}
            onChange={(v) => patch({ settlement: v, area: null, station: null })} />
        </div>
        <div style={FIELD}>
          <span>תחנת משטרה</span>
          <SearchableSelect
            ariaLabel="תחנת משטרה" allLabel="כל התחנות" value={filter.station ?? ""} style={{ width: "100%" }}
            options={options.stations.map((s) => ({ value: s, label: s }))}
            onChange={(v) => patch({ station: v, settlement: null, area: null })} />
        </div>
        <label style={FIELD}>
          <span>קבוצת עבירות</span>
          <select style={SELECT} value={filter.group ?? ""} onChange={(e) => patch({ group: e.target.value, type: null })}>
            <option value="">כל העבירות</option>
            {options.groups.filter((g) => !perArea || g.in_stat_area || String(g.code) === filter.group)
              .map((g) => <option key={g.code} value={g.code}>{g.name}</option>)}
          </select>
        </label>
        <div style={FIELD}>
          <span>סוג עבירה</span>
          {perArea ? <span className="text-muted" style={{ padding: "0.35rem 0" }}>לא מוצג לפי אזור סטטיסטי</span>
            : group && !group.types.length ? <span className="text-muted" style={{ padding: "0.35rem 0" }}>אין פילוח בקבוצה הזאת. <Link to="/projects/crime/guide#murder">למה?</Link></span>
              : <TypePicker types={types} value={filter.type ?? ""} group={group?.name}
                  onPick={(v, name) => patch({
                    type: v, ...(v ? { group: String(options.groups.find((g) => g.name === name)?.code ?? "") } : {}),
                  })} />}
        </div>
        {!hideYears && <div className="crime-years" style={FIELD}>
          <span>שנים</span>
          <div style={{ display: "flex", gap: "0.4rem", alignItems: "center" }}>
            <select aria-label="משנת" style={SELECT} value={from}
              onChange={(e) => patch({ from: e.target.value, to: Number(to) < Number(e.target.value) ? e.target.value : to })}>
              {years.map((y) => <option key={y} value={y}>{y}</option>)}
            </select>
            <span>עד</span>
            <select aria-label="עד שנת" style={SELECT} value={to}
              onChange={(e) => patch({ to: e.target.value, from: Number(from) > Number(e.target.value) ? e.target.value : from })}>
              {years.map((y) => <option key={y} value={y}>{y}</option>)}
            </select>
          </div>
        </div>}
      </div>
      {filter.area && (
        <div style={{ marginTop: "0.6rem", fontSize: "0.9rem" }}>
          אזור סטטיסטי <Ltr>{filter.area}</Ltr>{" "}
          <button type="button" className="btn-secondary" onClick={() => patch({ area: null })}>הסרת האזור</button>
        </div>
      )}
    </div>
  );
}

/** The notes that belong to every figure here. */
export function PoliceNotes({ options, children }: { options: PoliceOptions; children?: React.ReactNode }) {
  const partial = options.years.filter((y) => y.quarters < 4);
  const editions = [...new Set(options.years.map((y) => y.edition).filter(Boolean))] as string[];
  return (
    <div className="text-muted" style={{ fontSize: "0.82rem", lineHeight: 1.7, marginTop: "1rem" }}>
      <ul style={{ margin: 0, paddingInlineStart: "1.1rem" }}>
        <li>אלה נתוני אכיפה. מספר התיקים תלוי גם בנכונות לדווח ובמה שהמשטרה בוחרת לאכוף. <Link to="/projects/crime/enforcement">ההבדל בין פשיעה לאכיפה</Link></li>
        {children}
        <li>מ-<Ltr>2021</Ltr> השנה והרבעון הם המועד שבו התרחשה העבירה, לפי המשטרה, ולא המועד שבו נפתח התיק. לכן אי אפשר ללמוד מהם מתי המשטרה פעלה.</li>
        <li>המספרים הם תיקי חקירה. תיק עם כמה עבירות נספר פעם אחת, ובכל קבוצת עבירות שיש בו. לכן הקבוצות אינן מסתכמות לסך הכול.</li>
        <li>תיק נרשם במקום העבירה. במרכזי ערים, באזורי בילוי ובאזורי תעסוקה נפתחים גם תיקים של מי שאינם גרים שם.</li>
        {partial.map((y) => <li key={y.year}>שנת <Ltr>{y.year}</Ltr> חלקית: פורסמו <Ltr>{y.quarters}</Ltr> רבעונים.</li>)}
        <li>1 עד 4 תיקים מוצגים כ&quot;פחות מ-5&quot;.</li>
      </ul>
      <div style={{ marginTop: "0.4rem" }}>
        <Link to="/projects/crime/guide">איך הנתונים נאספו ועובדו</Link>. מקור: {options.source}.
        {editions.length > 0 && <> מהדורת הפרסום: <Ltr>{editions.map((e) => e.split("-").reverse().join(".")).join(", ")}</Ltr>.</>}
      </div>
    </div>
  );
}

/** Loading, an error, or the tab itself once the options are here. */
export function WithOptions({ children }: { children: (o: PoliceOptions) => React.ReactNode }) {
  const { data, error } = useCrime<PoliceOptions>("police");
  if (error) return <Failed text={error} />;
  if (!data) return <p role="status">טוען…</p>;
  return <>{children(data)}</>;
}

export function Failed({ text }: { text: string }) {
  return <p role="alert" style={{ color: "var(--danger)" }}>{text}</p>;
}
