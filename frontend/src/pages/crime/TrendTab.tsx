/** Cases per quarter or year, and what they are made of. */
import { useState } from "react";
import {
  apiQuery, Failed, FilterBar, Ltr, PoliceNotes, TABLE_CSS, useCrime, useFilter, WithOptions,
  type PoliceOptions, type Shown,
} from "./police";

export const ready = true;

interface Period extends Shown { year: number; quarter: number | null; partial: boolean; quarters: number | null }
interface TrendAnswer { grain: "quarter" | "year"; yearly_only: boolean; total: Shown; data: Period[] }
interface BreakdownAnswer { by: "group" | "type" | null; total: Shown; data: (Shown & { code: number; name: string })[] }

export default function TrendTab() {
  return <WithOptions>{(o) => <View options={o} />}</WithOptions>;
}

function View({ options }: { options: PoliceOptions }) {
  const { filter, params, patch } = useFilter();
  const grain = params.get("grain") === "year" ? "year" : "quarter";
  const q = apiQuery(filter, { grain });
  const trend = useCrime<TrendAnswer>(`trend?${q}`);
  const parts = useCrime<BreakdownAnswer>(`breakdown?${apiQuery(filter)}`);
  const place = filter.area ? `אזור סטטיסטי ${filter.area}`
    : filter.settlement ? options.settlements.find((s) => String(s.code) === filter.settlement)?.name
      : filter.station ?? "כל הארץ";
  const group = options.groups.find((g) => String(g.code) === filter.group);
  const type = group?.types.find((t) => String(t.code) === filter.type);

  return (
    <section aria-label="מגמה לאורך זמן">
      <FilterBar options={options}>
        <label style={{ display: "flex", flexDirection: "column", gap: "0.2rem", fontSize: "0.85rem" }}>
          <span>פירוט</span>
          <select style={{ padding: "0.35rem 0.5rem" }} value={trend.data?.yearly_only ? "year" : grain}
            disabled={trend.data?.yearly_only} onChange={(e) => patch({ grain: e.target.value === "year" ? "year" : null })}>
            <option value="quarter">לפי רבעון</option>
            <option value="year">לפי שנה</option>
          </select>
        </label>
      </FilterBar>
      {trend.error ? <Failed text={trend.error} /> : trend.data && (
        <div className="card" style={{ padding: "0.9rem", opacity: trend.loading ? 0.6 : 1 }}>
          <h2 style={{ fontSize: "1.05rem", margin: "0 0 0.2rem" }}>תיקים שנפתחו: {place}, {type?.name ?? group?.name ?? "כל העבירות"}</h2>
          <p style={{ margin: "0 0 0.6rem" }}>סך הכול <strong><Ltr>{trend.data.total.label}</Ltr></strong> תיקים.
            {trend.data.yearly_only && " הקבוצה הזאת מוצגת לפי שנה בלבד."}</p>
          <Bars data={trend.data.data} />
          <details style={{ marginTop: "0.6rem" }}>
            <summary>הנתונים כטבלה</summary>
            <style>{TABLE_CSS}</style>
            <table className="crime-table">
              <thead><tr><th scope="col">תקופה</th><th scope="col">תיקים</th></tr></thead>
              <tbody>{trend.data.data.map((d) => <tr key={name(d)}><td>{name(d)}</td><td><Ltr>{d.label}</Ltr></td></tr>)}</tbody>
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
      <PoliceNotes options={options}>
        <li>שינוי במספר התיקים יכול לנבוע גם משינוי בדיווח, באכיפה או ברישום.</li>
      </PoliceNotes>
    </section>
  );
}

const name = (d: Period) => `${d.quarter ? `רבעון ${d.quarter}, ` : ""}${d.year}${d.partial ? ` (${d.quarters} רבעונים)` : ""}`;

/** A round axis top at or above ``max``. */
export function axisTop(max: number): number {
  if (max <= 4) return 4;
  const p = 10 ** Math.floor(Math.log10(max));
  return [1, 2, 4, 5, 10].map((k) => k * p).find((t) => t >= max) ?? 10 * p;
}

function Bars({ data }: { data: Period[] }) {
  const [at, setAt] = useState<number | null>(null);
  const top = axisTop(Math.max(...data.map((d) => d.count ?? 0), 0));
  const H = 220;
  const shown = at != null ? data[at] : null;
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
            height: H, display: "flex", alignItems: "stretch", borderBottom: "1px solid var(--text-muted)",
            backgroundImage: "linear-gradient(to bottom, var(--border) 1px, transparent 1px)", backgroundSize: "100% 25%",
          }}>
            {data.map((d, i) => (
              <div key={name(d)} role="img" tabIndex={0} aria-label={`${name(d)}: ${d.label} תיקים`}
                onMouseEnter={() => setAt(i)} onFocus={() => setAt(i)} onClick={() => setAt(i)}
                style={{ flex: 1, display: "flex", alignItems: "flex-end", justifyContent: "center", paddingInline: 1, marginInlineStart: d.quarter === 1 && i ? 6 : 0 }}>
                <div style={{
                  width: "100%", maxWidth: 44, borderRadius: "4px 4px 0 0",
                  height: d.small ? 3 : `${(100 * (d.count ?? 0)) / top}%`,
                  background: at === i ? "var(--primary-700)" : "var(--primary-500)",
                  opacity: d.partial ? 0.55 : 1,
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

function Parts({ data, onPick }: { data: BreakdownAnswer["data"]; onPick?: (code: number) => void }) {
  const max = Math.max(...data.map((d) => d.count ?? 0), 1);
  return (
    <ul style={{ listStyle: "none", margin: 0, padding: 0, display: "grid", gap: "0.45rem" }}>
      {data.map((d) => (
        <li key={d.code}>
          <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", gap: "0.8rem", fontSize: "0.9rem" }}>
            {onPick
              ? <button type="button" onClick={() => onPick(d.code)} style={{ background: "none", border: 0, padding: 0, color: "var(--primary-700)", textDecoration: "underline", textAlign: "start" }}>{d.name}</button>
              : <span>{d.name}</span>}
            <Ltr>{d.label}</Ltr>
          </div>
          <div style={{ height: 10, borderRadius: "0 4px 4px 0", width: d.small ? 3 : `${(100 * (d.count ?? 0)) / max}%`, background: "var(--primary-500)", borderStartEndRadius: 4, borderEndEndRadius: 4 }} />
        </li>
      ))}
    </ul>
  );
}
