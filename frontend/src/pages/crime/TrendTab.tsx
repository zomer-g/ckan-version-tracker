/** Cases per quarter or year, and what they are made of. */
import { useState } from "react";
import { Link } from "react-router-dom";
import Answer from "./Answer";
import {
  apiQuery, chosenNames, Failed, FilterBar, Ltr, PoliceNotes, tabHref, tidy, useCrime, useFilter, WithOptions,
  type PoliceOptions, type Shown,
} from "./police";

export const ready = true;

export interface Period extends Shown { year: number; quarter: number | null; partial: boolean; quarters: number | null }
export interface TrendAnswer { grain: "quarter" | "year"; yearly_only: boolean; total: Shown; data: Period[]; area_name?: string | null }
export interface BreakdownAnswer { by: "group" | "type" | null; total: Shown; data: (Shown & { code: number; name: string })[] }

export default function TrendTab() {
  return <WithOptions>{(o) => <View options={o} />}</WithOptions>;
}

function View({ options }: { options: PoliceOptions }) {
  const { filter, params, patch } = useFilter();
  const grain = params.get("grain") === "year" ? "year" : "quarter";
  const q = apiQuery(filter, { grain });
  const trend = useCrime<TrendAnswer>(`trend?${q}`);
  const parts = useCrime<BreakdownAnswer>(`breakdown?${apiQuery(filter)}`);
  const { group, offence, place: named } = chosenNames(options, filter);
  const place = (filter.area && trend.data?.area_name) || named || "כל הארץ";

  return (
    <section aria-label="מגמה לאורך זמן">
      <FilterBar options={options}>
        <label style={{ display: "flex", flexDirection: "column", gap: "0.2rem" }}>
          <span>פירוט</span>
          <select style={{ padding: "0.35rem 0.5rem" }} value={trend.data?.yearly_only ? "year" : grain}
            disabled={trend.data?.yearly_only} onChange={(e) => patch({ grain: e.target.value === "year" ? "year" : null })}>
            <option value="quarter">לפי רבעון</option>
            <option value="year">לפי שנה</option>
          </select>
        </label>
      </FilterBar>
      <Answer options={options} filter={filter}>
        <Link to={tabHref(params, "map", { from: null, to: null, grain: null })}>במפה</Link>
        {filter.settlement && <Link to={tabHref(params, "compare", { cplaces: null, cgroup: null, ctype: null, cvs: null })}>השוואה למקומות דומים</Link>}
        <Link to={tabHref(params, "table", {})}>השורות מהמקור</Link>
      </Answer>
      {trend.error ? <Failed text={trend.error} retry={trend.retry} /> : trend.data && (
        <div className="card" style={{ padding: "0.9rem", opacity: trend.loading ? 0.6 : 1 }}>
          <h2 style={{ fontSize: "1.05rem", margin: "0 0 0.2rem" }}>תיקים לפי מועד העבירה: {place}, {offence ?? "כל העבירות"}</h2>
          <p style={{ margin: "0 0 0.6rem" }}>סך הכול <strong><Ltr>{trend.data.total.label}</Ltr></strong> תיקים.
            {trend.data.yearly_only && " הקבוצה הזאת מוצגת לפי שנה בלבד."}</p>
          <Bars data={trend.data.data} />
          <details style={{ marginTop: "0.6rem" }}>
            <summary>הנתונים כטבלה</summary>
            <table className="crime-table">
              <thead><tr><th scope="col">תקופה</th><th scope="col">תיקים</th></tr></thead>
              <tbody>{trend.data.data.map((d) => <tr key={name(d)}><th scope="row">{name(d)}</th><td><Ltr>{d.label}</Ltr></td></tr>)}</tbody>
            </table>
          </details>
          <a href={`/api/crime/trend?${q}&format=csv`} download>הורדה כ-CSV</a>
        </div>
      )}
      {parts.data?.by && parts.data.data.length > 0 && (
        <div className="card" style={{ padding: "0.9rem", marginTop: "0.8rem", opacity: parts.loading ? 0.6 : 1 }}>
          <h2 style={{ fontSize: "1.05rem", margin: "0 0 0.2rem" }}>{parts.data.by === "group" ? "לפי קבוצת עבירות" : `סוגי העבירות בקבוצת ${group?.name ?? ""}`}</h2>
          <p className="text-muted" style={{ margin: "0 0 0.6rem", fontSize: "0.85rem" }}>
            תיק עם עבירות {parts.data.by === "group" ? "משתי קבוצות נספר בשתיהן" : "משני סוגים נספר בשניהם"}, ולכן אין לחבר את השורות.
          </p>
          <Parts data={parts.data.data} onPick={parts.data.by === "group" ? (c) => patch({ group: String(c), type: null }) : undefined} />
        </div>
      )}
      <PoliceNotes options={options} />
    </section>
  );
}

const name = (d: Period) => `${d.quarter ? `רבעון ${d.quarter}, ` : ""}${d.year}${d.partial ? ` (${d.quarters} רבעונים)` : ""}`;

/** An axis top at or above ``max`` whose quarters are round, whole numbers. */
export function axisTop(max: number): number {
  const step = Math.max(max, 4) / 4;
  const p = 10 ** Math.floor(Math.log10(step));
  return 4 * ([1, 2, 5, 10].map((k) => k * p).find((s) => s >= step) ?? 10 * p);
}

export function Bars({ data }: { data: Period[] }) {
  const [at, setAt] = useState<number | null>(null);
  const top = axisTop(Math.max(...data.map((d) => d.count ?? 0), 0));
  const H = 220;
  const shown = at != null ? data[at] : null;
  const numbers = data.length <= 8;
  return (
    <div>
      <div aria-live="polite" style={{ minHeight: "1.6em", fontSize: "0.9rem" }}>
        {shown ? <>{name(shown)}: <strong><Ltr>{shown.label}</Ltr></strong> תיקים</> : <span className="text-muted">עברו עם העכבר או המקלדת על עמודה כדי לראות את המספר.</span>}
      </div>
      <div style={{ display: "flex", direction: "ltr", gap: "0.4rem" }}>
        <div aria-hidden="true" style={{ height: H, display: "flex", flexDirection: "column", justifyContent: "space-between", fontSize: "0.72rem", color: "var(--text-muted)", textAlign: "right", margin: "-0.5em 0" }}>
          {[1, 0.75, 0.5, 0.25, 0].map((k) => <span key={k}>{(top * k).toLocaleString("he-IL")}</span>)}
        </div>
        <div style={{ flex: 1, minWidth: 0 }}>
          <div onMouseLeave={() => setAt(null)} style={{
            height: H, paddingTop: 0, display: "flex", alignItems: "stretch", borderBottom: "1px solid var(--text-muted)",
            backgroundImage: "linear-gradient(to bottom, var(--border) 1px, transparent 1px)", backgroundSize: "100% 25%",
          }}>
            {data.map((d, i) => (
              <div key={name(d)} role="img" tabIndex={0} aria-label={`${name(d)}: ${d.label} תיקים`}
                onMouseEnter={() => setAt(i)} onFocus={() => setAt(i)} onClick={() => setAt(i)}
                style={{ flex: 1, display: "flex", flexDirection: "column", justifyContent: "flex-end", alignItems: "center", fontSize: "0.78rem", paddingInline: 1, marginInlineStart: d.quarter === 1 && i ? 6 : 0 }}>
                {numbers && <span aria-hidden="true">{d.small ? "<5" : d.label}</span>}
                <div style={{
                  flex: "none", width: "100%", maxWidth: 44, borderRadius: "4px 4px 0 0",
                  height: d.small ? 3 : `${(100 * (d.count ?? 0)) / top}%`,
                  background: at === i ? "var(--primary-700)" : "var(--primary-500)",
                  ...(d.partial ? { background: "transparent", border: "2px dashed var(--primary-500)", borderBottom: 0 } : {}),
                }} />
              </div>
            ))}
          </div>
          <div aria-hidden="true" style={{ display: "flex", fontSize: "0.75rem", color: "var(--text-muted)" }}>
            {[...new Set(data.map((d) => d.year))].map((y) => {
              const n = data.filter((d) => d.year === y).length;
              return <span key={y} style={{ flex: n, textAlign: "center" }}>{y}</span>;
            })}
          </div>
        </div>
      </div>
    </div>
  );
}

export function Parts({ data, onPick }: { data: BreakdownAnswer["data"]; onPick?: (code: number) => void }) {
  const max = Math.max(...data.map((d) => d.count ?? 0), 1);
  return (
    <ul style={{ listStyle: "none", margin: 0, padding: 0, display: "grid", gap: "0.45rem" }}>
      {data.map((d) => (
        <li key={d.code}>
          <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", gap: "0.8rem", fontSize: "0.9rem" }}>
            {onPick
              ? <button type="button" className="crime-link" onClick={() => onPick(d.code)}>{tidy(d.name)}</button>
              : <span>{tidy(d.name)}</span>}
            <Ltr>{d.label}</Ltr>
          </div>
          <div style={{ height: 10, borderRadius: "0 4px 4px 0", width: d.small ? 3 : `${(100 * (d.count ?? 0)) / max}%`, background: "var(--primary-500)", borderStartEndRadius: 4, borderEndEndRadius: 4 }} />
        </li>
      ))}
    </ul>
  );
}
