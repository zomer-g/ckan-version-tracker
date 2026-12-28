/** Cases on the map, by settlement, statistical area or police station area. */
import { lazy, Suspense, useMemo } from "react";
import { Link } from "react-router-dom";
import type { FeatureCollection } from "geojson";
import {
  apiQuery, Failed, FilterBar, Ltr, num, PoliceNotes, TABLE_CSS, tabHref, useCrime, useFilter, WithOptions,
  type Filter, type Level, type PoliceOptions, type Shown,
} from "./police";

export const ready = true;

const PoliceMap = lazy(() => import("./PoliceMap"));

export interface MapItem extends Shown { code: string; name: string; population: number | null; rate: number | null }
interface MapAnswer {
  level: Level; years: number[]; full_years: boolean; total: Shown; without_place: Shown;
  population_year: number | null; items: MapItem[];
}

const LEVELS: { key: Level; label: string }[] = [
  { key: "settlement", label: "יישובים" },
  { key: "stat_area", label: "אזורים סטטיסטיים" },
  { key: "station", label: "תחנות משטרה" },
];

export default function MapTab() {
  return <WithOptions>{(o) => <View options={o} />}</WithOptions>;
}

function View({ options }: { options: PoliceOptions }) {
  const { filter, params, patch } = useFilter();
  const level = LEVELS.find((l) => l.key === params.get("level"))?.key ?? "settlement";
  const metric = params.get("metric") === "rate" && level !== "station" ? "rate" : "count";
  const year = String(options.default_year);

  // The map shows every place of its level; the chosen place is marked on it.
  // Only the areas are narrowed, to the chosen settlement.
  const city = filter.settlement ?? (filter.area ? String(Math.floor(Number(filter.area) / 10000)) : undefined);
  const asked: Filter = {
    group: filter.group, type: level === "stat_area" ? undefined : filter.type,
    from: filter.from ?? year, to: filter.to ?? year,
    settlement: level === "stat_area" ? city : undefined,
  };
  const { data, error, loading } = useCrime<MapAnswer>(`map?${apiQuery(asked, { level })}`);
  const shapes = useCrime<FeatureCollection>(`map/shapes?level=${level}`);
  const selected = level === "station" ? filter.station : level === "stat_area" ? filter.area : filter.settlement;
  const items = useMemo(() => new Map((data?.level === level ? data.items : []).map((i) => [i.code, i])), [data, level]);
  const chosen = selected ? items.get(selected) : undefined;

  const pick = (code: string) => patch(
    level === "station" ? { station: code, settlement: null, area: null }
      : level === "stat_area" ? { area: code, settlement: null, station: null }
        : { settlement: code, area: null, station: null });

  return (
    <section aria-label="מפת תיקי החקירה">
      <FilterBar options={options} level={level} defaultYear={options.default_year}>
        <label style={{ display: "flex", flexDirection: "column", gap: "0.2rem", fontSize: "0.85rem" }}>
          <span>חלוקה</span>
          <select style={{ padding: "0.35rem 0.5rem" }} value={level}
            onChange={(e) => patch({
              level: e.target.value,
              ...(e.target.value === "stat_area" ? {
                type: null,
                ...(options.groups.some((g) => String(g.code) === filter.group && !g.in_stat_area) ? { group: null } : {}),
              } : {}),
            })}>
            {LEVELS.map((l) => <option key={l.key} value={l.key}>{l.label}</option>)}
          </select>
        </label>
        <label style={{ display: "flex", flexDirection: "column", gap: "0.2rem", fontSize: "0.85rem" }}>
          <span>הצבע לפי</span>
          <select style={{ padding: "0.35rem 0.5rem" }} value={metric} disabled={level === "station"}
            onChange={(e) => patch({ metric: e.target.value === "rate" ? "rate" : null })}>
            <option value="count">מספר תיקים</option>
            <option value="rate">תיקים ל-1,000 תושבים</option>
          </select>
        </label>
      </FilterBar>

      {error && <Failed text={error} />}
      {shapes.error && <Failed text={shapes.error} />}
      {data && (
        <p style={{ margin: "0 0 0.6rem" }}>
          <strong><Ltr>{data.total.label}</Ltr></strong> תיקים נפתחו{" "}
          {data.years.length > 1
            ? <>בשנים <Ltr>{data.years[0]}</Ltr> עד <Ltr>{data.years[data.years.length - 1]}</Ltr></>
            : <>בשנת <Ltr>{data.years[0]}</Ltr></>}
          {data.without_place.label !== "0" && (
            <>. ל-<Ltr>{data.without_place.label}</Ltr> מהם אין במקור {level === "station" ? "תחנה עם אזור" : level === "stat_area" ? "אזור סטטיסטי" : "יישוב"}, והם אינם במפה</>
          )}.
        </p>
      )}
      {metric === "rate" && data && !data.full_years && (
        <p role="status">שיעור לתושב מוצג רק לשנים מלאות. בחרו שנים שפורסמו בהן ארבעה רבעונים.</p>
      )}

      <div style={{ position: "relative", opacity: loading || shapes.loading ? 0.6 : 1 }}>
        <Suspense fallback={<div style={{ height: "min(75vh, 680px)" }}>טוען מפה…</div>}>
          <PoliceMap
            shapes={shapes.data} level={level} items={items} metric={metric}
            onlySettlement={level === "stat_area" ? city : undefined} selected={selected} onPick={pick} />
        </Suspense>
      </div>

      {selected && !loading && (
        <div className="card" role="status" style={{ marginTop: "0.8rem", padding: "0.8rem" }}>
          {chosen ? (
            <>
              <strong>{chosen.name}</strong>: <Ltr>{chosen.label}</Ltr> תיקים
              {chosen.rate != null && <>, <Ltr>{chosen.rate}</Ltr> ל-1,000 תושבים בשנה</>}
              {chosen.population != null && <> (<Ltr>{num(chosen.population)}</Ltr> תושבים {data?.population_year != null ? <>ב-<Ltr>{data.population_year}</Ltr></> : "בממוצע לשנים האלה"})</>}
            </>
          ) : "למקום שנבחר אין נתונים בקובצי המשטרה."}
          {chosen && <div style={{ display: "flex", gap: "1rem", flexWrap: "wrap", marginTop: "0.4rem" }}>
            <Link to={tabHref(params, "trend", { from: null, to: null })}>המגמה במקום הזה</Link>
            <Link to={tabHref(params, "table", {})}>השורות מהמקור</Link>
            {level === "settlement" && options.settlements.some((s) => String(s.code) === selected && s.has_areas) && (
              <Link to={tabHref(params, "map", { level: "stat_area", type: null })}>לפי אזורים ביישוב</Link>
            )}
          </div>}
        </div>
      )}

      {data && (
        <details style={{ marginTop: "0.8rem" }}>
          <summary>הנתונים כטבלה, לפי סדר האלף-בית</summary>
          <AsTable items={data.items} rates={level !== "station"} />
          <a href={`/api/crime/map?${apiQuery(asked, { level, format: "csv" })}`} download>הורדה כ-CSV</a>
        </details>
      )}

      <PoliceNotes options={options}>
        {level === "settlement" && (
          <li>
            השיעור מחושב לפי אוכלוסיית היישוב באותה שנה לפי הלמ&quot;ס (מ-<Ltr>2025</Ltr> לפי <Ltr>2024</Ltr>), רק ביישוב שיש בו 1,000 תושבים ומעלה.
          </li>
        )}
        {level === "stat_area" && (
          <li>
            השיעור מחושב לפי אוכלוסיית האזור ב-<Ltr>{options.population_year}</Ltr>, השנה האחרונה שהלמ&quot;ס פרסמה לפי חלוקת <Ltr>2011</Ltr>, רק באזור שיש בו 1,000 תושבים ומעלה.
          </li>
        )}
        {level === "stat_area" && <li>האזורים הם לפי חלוקת 2011, כפי שהמשטרה מפרסמת. באזור מוצגות ארבע קבוצות עבירה והסך הכול.</li>}
        <li>שטח מקווקו: המשטרה לא פרסמה נתון למקום הזה. זה לא אפס.</li>
      </PoliceNotes>
    </section>
  );
}

function AsTable({ items, rates }: { items: MapItem[]; rates: boolean }) {
  const sorted = useMemo(() => [...items].sort((a, b) => a.name.localeCompare(b.name, "he", { numeric: true })), [items]);
  return (
    <div className="scroll-region" tabIndex={0} role="region" aria-label="תיקים לפי מקום" style={{ maxHeight: 360, overflow: "auto", margin: "0.5rem 0" }}>
      <style>{TABLE_CSS}</style>
      <table className="crime-table">
        <thead><tr><th scope="col">מקום</th><th scope="col">תיקים</th>{rates && <><th scope="col">תושבים</th><th scope="col">ל-1,000 בשנה</th></>}</tr></thead>
        <tbody>
          {sorted.map((i) => (
            <tr key={i.code}>
              <td>{i.name}</td><td><Ltr>{i.label}</Ltr></td>
              {rates && <><td><Ltr>{i.population != null ? num(i.population) : "—"}</Ltr></td><td><Ltr>{i.rate ?? "—"}</Ltr></td></>}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
