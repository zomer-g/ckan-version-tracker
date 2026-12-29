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

/** What the comparison tab keeps for itself; a new place or offence here starts it afresh. */
const COMPARE_KEYS = ["cplaces", "cgroup", "ctype", "cvs"];
const CHOICE: string[] = ["settlement", "station", "area", "group", "type"];

export function useFilter() {
  const [params, setParams] = useSearchParams();
  const filter: Filter = {};
  for (const k of Object.keys(API_NAME) as Key[]) {
    const v = params.get(k);
    if (v) filter[k] = v;
  }
  const patch = useCallback((next: Record<string, string | null>, push = false) => {
    setParams((prev) => {
      const p = new URLSearchParams(prev);
      for (const [k, v] of Object.entries(next)) {
        if (v) p.set(k, v);
        else p.delete(k);
      }
      if (!("offset" in next)) p.delete("offset");
      if (CHOICE.some((k) => k in next)) for (const k of COMPARE_KEYS) p.delete(k);
      return p;
    }, { replace: !push });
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

// The options are asked for by the page and by every tab: one request serves them all.
const kept = new Map<string, Promise<unknown>>();

// 503: the server has just started and is still loading the figures. That takes
// seconds, so the page keeps saying "loading" and asks again, for a minute.
const WAIT_MS = 4000;
const TRIES = 15;

export async function ask(path: string, signal?: AbortSignal): Promise<unknown> {
  let r = await fetch(`/api/crime/${path}`, { signal });
  for (let i = 1; r.status === 503 && i < TRIES; i++) {
    await new Promise((next) => setTimeout(next, WAIT_MS));
    signal?.throwIfAborted();
    r = await fetch(`/api/crime/${path}`, { signal });
  }
  const body = await r.json().catch(() => null);
  if (!r.ok) throw new Error(typeof body?.detail === "string" ? body.detail : "הנתונים לא נטענו.");
  return body;
}
function askOnce(path: string): Promise<unknown> {
  let p = kept.get(path);
  if (!p) {
    p = ask(path);
    kept.set(path, p);
    p.catch(() => kept.delete(path));
  }
  return p;
}

/** GET /api/crime/<path>; the newest path wins, the last answer stays meanwhile. */
export function useCrime<T>(path: string | null) {
  const [again, setAgain] = useState(0);
  const [state, setState] = useState<{ data: T | null; error: string | null; loading: boolean }>(
    { data: null, error: null, loading: true });
  useEffect(() => {
    if (!path) return;
    const stop = new AbortController();
    setState((s) => ({ ...s, loading: true, error: null }));
    (path === "police" ? askOnce(path) : ask(path, stop.signal))
      .then((body) => { if (!stop.signal.aborted) setState({ data: body as T, error: null, loading: false }); })
      .catch((e: Error) => {
        if (stop.signal.aborted) return;
        setState({ data: null, error: e instanceof TypeError ? "אין חיבור לשרת." : e.message, loading: false });
      });
    return () => stop.abort();
  }, [path, again]);
  const retry = useCallback(() => setAgain((n) => n + 1), []);
  return { ...state, retry };
}

/** Some names reach us from the police file with their brackets turned: "(תקיפה (למעט עובדי ציבור". */
export function tidy(name: string): string {
  const m = /^\(([^()]*)\s\(([^()]*)$/.exec(name);
  return GLUED[name] ?? (m ? `${m[1]} (${m[2]})` : name);
}
/** Commas that got lost on the way into the police file. */
const GLUED: Record<string, string> = {
  "סחריבוא ויצוא סמים": "סחר, יבוא ויצוא סמים", "גידולייצור והפקת-סמים": "גידול, ייצור והפקת סמים",
  "חטיפהכפייה ומאסר שווא": "חטיפה, כפייה ומאסר שווא", "מלאכותתעשיותעסקים": "מלאכות, תעשיות, עסקים",
  "נשקתחמושת וחמרי נפץ": "נשק, תחמושת וחומרי נפץ",
};

/** Everyday words -> the start of the police's name for it. */
const ALSO: [RegExp, string][] = [
  [/^התפרצות/, "פריצה פריצות לדירה לבית לעסק גנב"], [/גניבה שמוש רכב|מתוך רכב|חלקי רכב/, "גניבת רכב מכונית אוטו פריצה לרכב"],
  [/סמים/, "סם קנאביס חשיש מריחואנה"], [/^תקיפה|תקיפה \(/, "אלימות מכות"], [/חבלה גופנית/, "אלימות פציעה דקירה"],
  [/^איומים/, "איום"], [/קטטות/, "אלימות תגרה"], [/^גרימת נזק/, "ונדליזם השחתה"], [/מרמה ועושק/, "הונאה עוקץ"], [/כרטיסי חיוב/, "אשראי הונאה"],
  [/נגד המחשב/, "סייבר האקר פריצה למחשב"], [/^סחיטה/, "פרוטקשן דמי חסות"], [/^נשק/, "ירי אקדח כלי ירייה"], [/אמל"ח/, "נשק ירי"],
  [/סכינים/, "סכין דקירה"], [/^מטרד/, "רעש שכנים"], [/חטיפת ארנקים|^כייסות/, "כיס ארנק גניבה"], [/^שוד/, "גזל"], [/^שכרות/, "אלכוהול נהיגה בשכרות"],
  [/^גניבת אופניים/, "קורקינט"], [/בעלי - חיים/, "התעללות בחיות"],
];
export const alsoCalled = (name: string) => ALSO.filter(([re]) => re.test(name)).map(([, w]) => w).join(" ") || undefined;

/** What the address asks about, in words. A type may come without its group. */
export function chosenNames(o: PoliceOptions | null, f: Filter) {
  const group = o?.groups.find((g) => (f.type ? g.types.some((t) => String(t.code) === f.type) : String(g.code) === f.group))
    ?? o?.groups.find((g) => String(g.code) === f.group);
  const type = group?.types.find((t) => String(t.code) === f.type);
  const place = f.area ? `אזור סטטיסטי ${f.area}`
    : f.settlement ? o?.settlements.find((s) => String(s.code) === f.settlement)?.name : f.station;
  return { group, type, place, offence: type ? tidy(type.name) : group?.name };
}

/** Runs of digits keep their order inside Hebrew text. */
export function Ltr({ children }: { children: React.ReactNode }) {
  return <span style={{ unicodeBidi: "isolate", direction: "ltr", display: "inline-block" }}>{children}</span>;
}

export const num = (n: number) => n.toLocaleString("he-IL");

/** Room between the columns of the data tables of these tabs. */
export const TABLE_CSS = ".crime-table { border-collapse: collapse } .crime-table caption { text-align: start } .crime-table th, .crime-table td "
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
      options={shown.map((t) => ({ value: String(t.code), label: tidy(t.name), hint: group ? undefined : t.group, search: alsoCalled(t.name) }))}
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
  const { filter, params, patch } = useFilter();
  const [open, setOpen] = useState(false);
  const perArea = level === "stat_area" || !!filter.area;
  const { group, place, offence } = chosenNames(options, filter);
  const types = useMemo(() => options.groups.flatMap((g) => g.types.map((t) => ({ ...t, group: g.name }))), [options]);
  const years = options.years.map((y) => y.year);
  const from = filter.from ?? String(defaultYear ?? years[0]);
  const to = filter.to ?? String(defaultYear ?? years[years.length - 1]);

  return (
    <div className="card" style={{ padding: "0.55rem 0.8rem 0.7rem", marginBottom: "0.6rem" }}>
      <button type="button" className="crime-filters-open btn-secondary" aria-expanded={open} onClick={() => setOpen(!open)}>
        <span>{[place ?? "כל הארץ", offence ?? "כל העבירות", !hideYears && (from === to ? from : `${from} עד ${to}`)].filter(Boolean).join(" · ")}</span>
        <u>{open ? "סגירה" : "שינוי"}</u>
      </button>
      <div className={`crime-filters${open ? " is-open" : ""}`}>
        {children}
        <div style={FIELD}>
          <span>יישוב או מועצה</span>
          <SearchableSelect
            ariaLabel="יישוב או מועצה אזורית" allLabel="כל היישובים" value={filter.settlement ?? ""} style={{ width: "100%" }}
            options={options.settlements.map((s) => ({ value: String(s.code), label: s.name }))}
            onChange={(v) => patch({ settlement: v, area: null, station: null, ...(params.get("level") === "station" ? { level: null } : {}) })} />
        </div>
        <div style={FIELD}>
          <span>תחנת משטרה</span>
          <SearchableSelect
            ariaLabel="תחנת משטרה" allLabel="כל התחנות" value={filter.station ?? ""} style={{ width: "100%" }}
            options={options.stations.map((s) => ({ value: s, label: s }))}
            onChange={(v) => patch({
              // Only the station map can show a station.
              station: v, settlement: null, area: null, ...(v || params.get("level") === "station" ? { level: "station" } : {}),
            })} />
        </div>
        <label style={FIELD}>
          <span>קבוצת עבירות</span>
          <select style={SELECT} value={group ? String(group.code) : ""} onChange={(e) => patch({ group: e.target.value, type: null })}>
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

/** The last year the police have a file for, partial or not (29.12.2026). */
const PUBLISHED_TO = 2026;

/** The notes that belong to every figure here. */
export function PoliceNotes({ options, children }: { options: PoliceOptions; children?: React.ReactNode }) {
  const partial = options.years.filter((y) => y.quarters < 4);
  const editions = [...new Set(options.years.map((y) => y.edition).filter(Boolean))] as string[];
  const last = options.years[options.years.length - 1]?.year;
  const [open] = useState(() => !window.matchMedia("(max-width: 640px)").matches);
  return (
    <details open={open} className="text-muted" style={{ fontSize: "0.85rem", lineHeight: 1.7, marginTop: "1rem" }}>
      <summary>הערות לנתונים</summary>
      <ul style={{ margin: 0, paddingInlineStart: "1.1rem" }}>
        <li>אלה נתוני אכיפה. מספר התיקים תלוי גם בנכונות לדווח ובמה שהמשטרה בוחרת לאכוף. <Link to="/projects/crime/enforcement">ההבדל בין פשיעה לאכיפה</Link></li>
        {children}
        <li>מ-<Ltr>2021</Ltr> השנה והרבעון הם המועד שבו התרחשה העבירה, לפי המשטרה, ולא המועד שבו נפתח התיק. לכן אי אפשר ללמוד מהם מתי המשטרה פעלה.</li>
        <li>המספרים הם תיקי חקירה. תיק עם כמה עבירות נספר פעם אחת, ובכל קבוצת עבירות שיש בו. לכן הקבוצות אינן מסתכמות לסך הכול.</li>
        <li>תיק נרשם במקום העבירה. במרכזי ערים, באזורי בילוי ובאזורי תעסוקה נפתחים גם תיקים של מי שאינם גרים שם.</li>
        {partial.map((y) => <li key={y.year}>שנת <Ltr>{y.year}</Ltr> חלקית: פורסמו <Ltr>{y.quarters}</Ltr> רבעונים.</li>)}
        {last < PUBLISHED_TO && <li>השנה האחרונה כאן היא <Ltr>{last}</Ltr>. המשטרה כבר פרסמה נתונים חלקיים ל-<Ltr>{PUBLISHED_TO}</Ltr>, והם עוד לא נוספו לעמוד.</li>}
        <li>1 עד 4 תיקים מוצגים כ&quot;פחות מ-5&quot;.</li>
      </ul>
      <div style={{ marginTop: "0.4rem" }}>
        <Link to="/projects/crime/guide">איך הנתונים נאספו ועובדו</Link>. מקור: {options.source}.
        {editions.length > 0 && <> מהדורת הפרסום: <Ltr>{editions.map((e) => e.split("-").reverse().join(".")).join(", ")}</Ltr>.</>}
      </div>
    </details>
  );
}

/** Loading, an error, or the tab itself once the options are here. */
export function WithOptions({ children }: { children: (o: PoliceOptions) => React.ReactNode }) {
  const { data, error, retry } = useCrime<PoliceOptions>("police");
  if (error) return <Failed text={error} retry={retry} />;
  if (!data) return <p role="status">טוען…</p>;
  return <>{children(data)}</>;
}

export function Failed({ text, retry }: { text: string; retry?: () => void }) {
  const { filter, patch } = useFilter();
  return (
    <div role="alert" style={{ display: "flex", flexWrap: "wrap", alignItems: "center", gap: "0.5rem", margin: "0.5rem 0" }}>
      <span style={{ color: "var(--danger)" }}>{text}</span>
      {retry && <button type="button" className="btn-secondary" onClick={retry}>נסו שוב</button>}
      {Object.keys(filter).length > 0 && (
        <button type="button" className="btn-secondary"
          onClick={() => patch(Object.fromEntries(Object.keys(API_NAME).map((k) => [k, null])))}>ניקוי הסינון</button>
      )}
    </div>
  );
}
