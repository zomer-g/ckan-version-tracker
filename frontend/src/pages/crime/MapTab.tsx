/**
 * Cases on the map, by settlement, statistical area or police station area.
 *
 * Three views of time: a slider with play (the default), the change between two
 * periods (inside a settlement: the two of them split by a divider), and one sum
 * over a range of years. The first two hold every period
 * of the map at once (/map/timeline), so moving in time asks for nothing.
 */
import { lazy, Suspense, useCallback, useMemo, useState } from "react";
import { Link } from "react-router-dom";
import type { FeatureCollection } from "geojson";
import {
  apiQuery, Failed, FilterBar, Ltr, num, PoliceNotes, tabHref, useCrime, useFilter, WithOptions,
  type Filter, type Level, type PoliceOptions, type Shown,
} from "./police";
import Answer, { countedIn } from "./Answer";
import { allValues, change, itemsAt, MIN_CHANGE, percent, onShapes, ownPlaces, periodKey, periodName, shown, type MapItem, type Timeline } from "./time";
import { TimeSlider, TwoPeriods } from "./TimeControls";

export const ready = true;

const PoliceMap = lazy(() => import("./PoliceMap"));

interface MapAnswer {
  level: Level; years: number[]; full_years: boolean; total: Shown; without_place: Shown;
  population_year: number | null; items: MapItem[];
}

const LEVELS: { key: Level; label: string }[] = [
  { key: "settlement", label: "יישובים ומועצות" },
  { key: "stat_area", label: "אזורים סטטיסטיים" },
  { key: "station", label: "תחנות משטרה" },
];
const VIEWS = [
  { key: "time", label: "ציר זמן" },
  { key: "split", label: "מה השתנה" },
  { key: "range", label: "טווח שנים" },
] as const;

const FIELD: React.CSSProperties = { display: "flex", flexDirection: "column", gap: "0.2rem", minWidth: 0 };
const NONE: MapItem[] = [];

export default function MapTab() {
  return <WithOptions>{(o) => <View options={o} />}</WithOptions>;
}

function View({ options }: { options: PoliceOptions }) {
  const { filter, params, patch } = useFilter();
  const level = LEVELS.find((l) => l.key === params.get("level"))?.key ?? "settlement";
  // An address from before the timeline names its years and no view.
  const view = VIEWS.find((v) => v.key === params.get("view"))?.key ?? (filter.from || filter.to ? "range" : "time");
  const ranged = view === "range";
  const grain = params.get("grain") === "quarter" && !ranged ? "quarter" : "year";
  const metric = params.get("metric") === "rate" && level !== "station" && grain === "year" ? "rate" : "count";
  const year = String(options.default_year);

  // The map shows every place of its level; the chosen place is marked on it.
  // Only the areas are narrowed, to the chosen settlement.
  const wanted = filter.settlement ?? (filter.area ? String(Math.floor(Number(filter.area) / 10000)) : undefined);
  const hasAreas = options.settlements.some((s) => String(s.code) === wanted && s.has_areas);
  const city = level === "stat_area" && hasAreas ? wanted : undefined;
  const offence: Filter = { group: filter.group, type: level === "stat_area" ? undefined : filter.type, settlement: city };
  const asked: Filter = { ...offence, from: filter.from ?? year, to: filter.to ?? year };

  const sum = useCrime<MapAnswer>(ranged ? `map?${apiQuery(asked, { level })}` : null);
  const line = useCrime<Timeline>(ranged ? null : `map/timeline?${apiQuery(offence, { level, grain })}`);
  const shapes = useCrime<FeatureCollection>(`map/shapes?level=${level}`);
  const data = ranged && sum.data?.level === level ? sum.data : null;
  const time = !ranged && line.data?.level === level ? line.data : null;
  const loading = ranged ? sum.loading : line.loading;
  const error = ranged ? sum.error : line.error;

  const periods = time?.periods ?? [];
  const index = (name: string, otherwise: number) => {
    const i = periods.findIndex((p) => periodKey(p) === params.get(name));
    return i >= 0 ? i : Math.max(0, otherwise);
  };
  const lastWhole = periods.reduce((best, p, i) => (p.partial ? best : i), 0);
  const at = index("at", lastWhole);
  // Across the country a divider would compare the west in one year with the east in another.
  const curtain = view === "split" && !!city;
  const a = index("a", periods.findIndex((p) => p.source === "police"));
  const b = index("b", lastWhole);

  const codes = useMemo(
    () => (shapes.data?.features ?? []).map((f) => String(f.properties?.code)), [shapes.data]);
  const now = useMemo(() => (time ? itemsAt(time, view === "split" ? a : at)
    : new Map((data?.items ?? NONE).map((i) => [i.code, i]))), [time, data, view, a, at]);
  const then = useMemo(() => (time && view === "split" ? itemsAt(time, b) : undefined), [time, view, b]);
  const members = level === "settlement" ? options.members : undefined;
  const own = useMemo(() => (time ? ownPlaces(time) : new Set((data?.items ?? NONE).map((i) => i.code))), [time, data]);
  const drawn = useMemo(() => (members ? onShapes(now, codes, members, own) : now), [now, codes, members, own]);
  const drawnThen = useMemo(() => (then && members ? onShapes(then, codes, members, own) : then), [then, codes, members, own]);
  // A settlement with no figure of its own -> the council it is drawn with, as one area.
  const councilOf = useMemo(() => Object.fromEntries(Object.entries(members ?? {})
    .filter(([c]) => !own.has(c)).map(([c, k]) => [c, String(k)])), [members, own]);
  const values = useMemo(() => (time ? allValues(time, metric)
    : (data?.items ?? NONE).map((i) => (metric === "rate" ? i.rate : i.count)).filter((v): v is number => !!v)),
  [time, data, metric]);

  const selected = level === "station" ? filter.station : level === "stat_area" ? filter.area : filter.settlement;
  const find = (m?: Map<string, MapItem>) => (!selected || !m ? undefined
    : m.get(own.has(selected) || !members?.[selected] ? selected : String(members[selected])));
  const chosen = find(now);
  const chosenThen = find(then);

  const pick = (code: string) => patch(
    level === "station" ? { station: code, settlement: null, area: null }
      : level === "stat_area" ? { area: code, settlement: null, station: null }
        : { settlement: code, area: null, station: null });
  const onAt = useCallback(
    (i: number) => patch({ at: time?.periods[i] ? periodKey(time.periods[i]) : null }), [patch, time]);

  const figure = (i: MapItem | undefined) => (!i ? "אין נתון" : <><Ltr>{i.label}</Ltr> תיקים{i.rate != null && <> (<Ltr>{i.rate}</Ltr> ל-1,000 תושבים)</>}</>);
  const diff = change(chosen, chosenThen, metric);
  const total = periods[at]?.total;
  const place = !!(filter.settlement || filter.area || filter.station);
  const answered: Filter = level === "stat_area" ? { ...filter, type: undefined } : filter;
  // One whole year of the police files is what the answer card says by itself.
  const plain = !!time && view === "time" && !periods[at]?.quarter && periods[at]?.source === "police";
  const lead = plain || !selected || loading ? undefined : then ? (
    chosen || chosenThen ? (
      <>
        <strong>{(chosen ?? chosenThen)!.name}</strong>: {periodName(periods[a])}, {figure(chosen)}. {periodName(periods[b])}, {figure(chosenThen)}.
        {diff && <> שינוי: <strong><Ltr>{diff}</Ltr></strong>.</>}
      </>
    ) : "למקום שנבחר אין נתונים בשתי התקופות."
  ) : chosen ? (
    <>
      <strong>{chosen.name}</strong>: {figure(chosen)}{time ? <>, {periodName(periods[at])}</> : <>, <Ltr>{data!.years[0]}</Ltr> עד <Ltr>{data!.years[data!.years.length - 1]}</Ltr></>}
    </>
  ) : "למקום שנבחר אין נתון בתקופה הזאת.";

  return (
    <section aria-label="מפת תיקי החקירה">
      <FilterBar options={options} level={level} defaultYear={options.default_year} hideYears={!ranged}>
        <label style={FIELD}>
          <span>הצגה לפי</span>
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
        <label style={FIELD}>
          <span>הצבע לפי</span>
          <select style={{ padding: "0.35rem 0.5rem" }} value={metric} disabled={level === "station" || grain === "quarter"}
            onChange={(e) => patch({ metric: e.target.value === "rate" ? "rate" : null })}>
            <option value="count">מספר תיקים</option>
            <option value="rate">תיקים ל-1,000 תושבים</option>
          </select>
        </label>
        {!ranged && (
          <label style={FIELD}>
            <span>תקופה</span>
            <select style={{ padding: "0.35rem 0.5rem" }} value={time?.yearly_only ? "year" : grain} disabled={time?.yearly_only}
              onChange={(e) => patch({ grain: e.target.value === "quarter" ? "quarter" : null, at: null, a: null, b: null })}>
              <option value="year">לפי שנה</option>
              <option value="quarter">לפי רבעון (מ-2021)</option>
            </select>
          </label>
        )}
      </FilterBar>

      {error && <Failed text={error} retry={ranged ? sum.retry : line.retry} />}
      {shapes.error && <Failed text={shapes.error} retry={shapes.retry} />}
      <Answer options={options} filter={answered} lead={lead} year={plain ? periods[at].year : undefined}>
        <Link to={tabHref(params, "trend", { from: null, to: null })}>המגמה במקום הזה</Link>
        {filter.settlement && <Link to={tabHref(params, "compare", { cplaces: null, cgroup: null, ctype: null, cvs: null })}>השוואה למקומות דומים</Link>}
        <Link to={tabHref(params, "table", {})}>השורות מהמקור</Link>
        {level === "settlement" && hasAreas && (
          <Link to={tabHref(params, "map", { level: "stat_area", type: null })}>לפי שכונות ואזורים ביישוב</Link>
        )}
        {filter.settlement && <Link to={`/projects/crime/place/${countedIn(options, filter.settlement)}`}>עמוד היישוב</Link>}
      </Answer>
      {level === "stat_area" && wanted && !hasAreas && (
        <p role="status">במקום שנבחר אין בקבצים חלוקה לאזורים סטטיסטיים. המפה מציגה את כל האזורים בארץ.</p>
      )}
      <div className="card crime-time" style={{ padding: "0.55rem 0.8rem", marginBottom: "0.6rem", display: "grid", gap: "0.45rem" }}>
        <div style={{ display: "flex", flexWrap: "wrap", alignItems: "center", gap: "0.4rem 1rem" }}>
          <div role="group" aria-label="תצוגת הזמן במפה" style={{ display: "flex", flexWrap: "wrap", gap: "0.35rem" }}>
            {VIEWS.map((v) => (
              <button key={v.key} type="button" aria-pressed={v.key === view}
                className={v.key === view ? "btn-primary" : "btn-secondary"}
                onClick={() => patch({ view: v.key, ...(v.key === "range" ? {} : { from: null, to: null }) })}>{v.key === "split" && city ? "לפני ואחרי" : v.label}</button>
            ))}
          </div>
          {time && view === "time" && total != null && (
            <span className={place ? "text-muted" : undefined} style={{ fontSize: place ? "0.82rem" : "0.9rem" }}>
              <strong><Ltr>{shown(total).label}</Ltr></strong> תיקים {city ? "ביישוב" : "בכל הארץ"} בתקופה הזאת, כולל תיקים שאין להם מקום במפה.{periods[at].partial && <strong> התקופה חלקית.</strong>}
            </span>
          )}
          {data && (
            <span style={{ fontSize: "0.9rem" }}>
              <strong><Ltr>{data.total.label}</Ltr></strong> תיקים{" "}
              {data.years.length > 1
                ? <>בשנים <Ltr>{data.years[0]}</Ltr> עד <Ltr>{data.years[data.years.length - 1]}</Ltr></>
                : <>בשנת <Ltr>{data.years[0]}</Ltr></>}
              {data.without_place.label !== "0" && (
                <>. ל-<Ltr>{data.without_place.label}</Ltr> מהם אין במקור {level === "station" ? "תחנה עם אזור" : level === "stat_area" ? "אזור סטטיסטי" : "יישוב או מועצה אזורית"}, והם אינם במפה</>
              )}.
            </span>
          )}
        </div>
        {time && view === "time" && <TimeSlider periods={periods} at={at} onAt={onAt}
          note={filter.type && level === "settlement" ? "סוגי עבירה קיימים רק מ-2021. לשנים קודמות יש קבוצות עבירה בלבד." : undefined} />}
        {time && view === "split" && (
          <TwoPeriods sides={curtain} periods={periods} a={a} b={b}
            onPick={(x, y) => patch({ a: periodKey(periods[x]), b: periodKey(periods[y]) })} />
        )}
      </div>
      {metric === "rate" && data && !data.full_years && (
        <p role="status">שיעור לתושב מוצג רק לשנים מלאות. בחרו שנים שפורסמו בהן ארבעה רבעונים.</p>
      )}
      {metric === "rate" && view === "time" && periods[at]?.partial && (
        <p role="status">שיעור לתושב מוצג רק לשנים מלאות, והשנה הזאת פורסמה בחלקה.</p>
      )}

      <div style={{ position: "relative", opacity: loading || shapes.loading ? 0.6 : 1 }}>
        {(loading || shapes.loading) && <p role="status" className="crime-map-wait">טוען את המפה…</p>}
        <Suspense fallback={<div className="crime-map">טוען מפה…</div>}>
          <PoliceMap
            shapes={shapes.data} level={level} items={drawn} after={drawnThen} values={values} metric={metric}
            names={time && view === "split" ? [periodName(periods[a]), periodName(periods[b])] : undefined}
            change={view === "split" && !curtain} councilOf={councilOf}
            onlySettlement={city} selected={selected} onPick={pick} />
        </Suspense>
      </div>

      {(data || time) && (
        <details key={then && level === "station" ? "sorted" : "plain"} open={!!then && level === "station"} style={{ marginTop: "0.8rem" }}>
          <summary>{then && level === "station" ? "הנתונים כטבלה, עם מיון לפי שינוי" : "הנתונים כטבלה, לפי סדר האלף-בית"}</summary>
          <p style={{ margin: "0.3rem 0", fontSize: "0.85rem" }}>לחיצה על שם בוחרת את המקום.
            {then && level !== "station" && " אין כאן מיון לפי שינוי: יישובים ושכונות לא מדורגים."}</p>
          {data ? <AsTable onPick={pick} items={data.items} rates={level !== "station"} />
            : then ? <Both onPick={pick} sortable={level === "station"} before={now} after={then} names={[periodName(periods[a]), periodName(periods[b])]} metric={metric} />
              : <AsTable onPick={pick} items={[...now.values()]} rates={level !== "station" && grain === "year"} noPopulation />}
          <a href={data ? `/api/crime/map?${apiQuery(asked, { level, format: "csv" })}`
            : `/api/crime/map/timeline?${apiQuery(offence, { level, grain, format: "csv" })}`} download>
            {data ? "הורדה כ-CSV" : "הורדת כל התקופות כ-CSV"}
          </a>
        </details>
      )}

      <PoliceNotes options={options}>
        {view === "split" && !curtain && <li>שינוי באחוזים מוצג רק במקום שיש בו לפחות <Ltr>{MIN_CHANGE}</Ltr> תיקים בכל אחת מהתקופות. שינוי בתיקים יכול לנבוע מפשיעה, מדיווח, מאכיפה או מרישום.</li>}
        {level === "station" && <li>גבולות התחנות הם העדכניים, גם בשנים קודמות.</li>}
        {(view === "time" || curtain) && <li>הצבעים קבועים לאורך כל התקופות, ולכן שינוי בצבע הוא שינוי במספר.</li>}
        {level === "settlement" && (
          <li>
            המשטרה מפרסמת בשמו יישוב שהוא רשות מקומית, ועוד כמה עשרות מקומות. תיק ביישוב אחר נרשם במועצה האזורית שלו, ולכן כל יישובי המועצה מוצגים כשטח אחד, עם המספר של המועצה כולה.
          </li>
        )}
        {level === "settlement" && !ranged && (
          <li>
            {periods.some((p) => p.source === "foi")
              ? <>עד <Ltr>2020</Ltr> הנתונים הם מתשובות המשטרה לבקשות חופש מידע, ומ-<Ltr>2021</Ltr> מקובצי המשטרה באתר data.gov.il. בתשובות לא בדקנו אם השנה היא שנת העבירה או שנת פתיחת התיק. הקו המקווקו בציר הזמן מסמן את המעבר.</>
              : <>ציר הזמן מתחיל ב-<Ltr>2021</Ltr>. לשנים קודמות פורסמו רק מספרים שנתיים לפי קבוצת עבירות.</>}
          </li>
        )}
        {level === "settlement" && (
          <li>
            השיעור מחושב לפי אוכלוסיית המקום באותה שנה לפי הלמ&quot;ס (מ-<Ltr>2025</Ltr> לפי <Ltr>2024</Ltr>), רק במקום שיש בו 1,000 תושבים ומעלה.
          </li>
        )}
        {level === "stat_area" && (
          <li>
            השיעור מחושב לפי אוכלוסיית האזור ב-<Ltr>{options.population_year}</Ltr>, השנה האחרונה שהלמ&quot;ס פרסמה לפי חלוקת <Ltr>2011</Ltr>, רק באזור שיש בו 1,000 תושבים ומעלה.
          </li>
        )}
        {level === "stat_area" && <li>האזורים הם לפי חלוקת 2011, כפי שהמשטרה מפרסמת. באזור מוצגות ארבע קבוצות עבירה והסך הכול.</li>}
        {time?.yearly_only && <li>עבירות מין מוצגות לפי שנה בלבד.</li>}
        <li>שטח מקווקו: המשטרה לא פרסמה נתון למקום הזה. זה לא אפס.</li>
      </PoliceNotes>
    </section>
  );
}

const byName = (x: { name: string }, y: { name: string }) => x.name.localeCompare(y.name, "he", { numeric: true });

function Scroll({ children }: { children: React.ReactNode }) {
  return (
    <div className="scroll-region" tabIndex={0} role="region" aria-label="תיקים לפי מקום" style={{ maxHeight: 360, overflow: "auto", margin: "0.5rem 0" }}>
      <table className="crime-table">{children}</table>
    </div>
  );
}

function AsTable({ items, rates, noPopulation, onPick }: { onPick: (code: string) => void; items: MapItem[]; rates: boolean; noPopulation?: boolean }) {
  const sorted = useMemo(() => [...items].sort(byName), [items]);
  return (
    <Scroll>
      <thead><tr><th scope="col">מקום</th><th scope="col">תיקים</th>{rates && <>{!noPopulation && <th scope="col">תושבים</th>}<th scope="col">ל-1,000 בשנה</th></>}</tr></thead>
      <tbody>
        {sorted.map((i) => (
          <tr key={i.code}>
            <th scope="row"><Pick i={i} onPick={onPick} /></th><td><Ltr>{i.label}</Ltr></td>
            {rates && <>{!noPopulation && <td><Ltr>{i.population != null ? num(i.population) : "—"}</Ltr></td>}<td><Ltr>{i.rate ?? "—"}</Ltr></td></>}
          </tr>
        ))}
      </tbody>
    </Scroll>
  );
}

function Pick({ i, onPick }: { i: MapItem; onPick: (code: string) => void }) {
  return <button type="button" className="crime-link" onClick={() => onPick(i.code)}>{i.name}</button>;
}

/** Sorted by change on request, for stations alone: settlements and areas are not ranked. */
function Both({ before, after, names, metric, sortable, onPick }: {
  sortable: boolean; onPick: (code: string) => void;
  before: Map<string, MapItem>; after: Map<string, MapItem>; names: [string, string]; metric: "count" | "rate";
}) {
  const [sort, setSort] = useState<"name" | "up" | "down">("name");
  const pct = (i: MapItem) => percent(before.get(i.code), after.get(i.code), metric);
  const rows = useMemo(() => {
    const all = [...new Map([...before, ...after]).values()].sort(byName);
    if (!sortable || sort === "name") return all;
    const known = all.filter((i) => typeof pct(i) === "number");
    known.sort((x, y) => ((pct(x) as number) - (pct(y) as number)) * (sort === "up" ? 1 : -1));
    return [...known, ...all.filter((i) => !known.includes(i))];
    // eslint-disable-next-line react-hooks/exhaustive-deps -- pct reads before, after and metric
  }, [before, after, metric, sortable, sort]);
  const cell = (i: MapItem | undefined) => (!i ? "אין נתון" : metric === "rate" ? i.rate ?? "—" : i.label);
  return (
    <Scroll>
      <thead><tr>
        <th scope="col" aria-sort={sortable && sort === "name" ? "ascending" : undefined}>
          {sortable ? <button type="button" className="crime-link" onClick={() => setSort("name")}>מקום{sort === "name" && " ▲"}</button> : "מקום"}
        </th>
        <th scope="col">{names[0]}</th><th scope="col">{names[1]}</th>
        <th scope="col" aria-sort={!sortable || sort === "name" ? undefined : sort === "up" ? "ascending" : "descending"}>
          {sortable ? <button type="button" className="crime-link" onClick={() => setSort(sort === "up" ? "down" : "up")}>
            שינוי <span className="sr-only">, מיון</span>{sort === "up" ? "▲" : sort === "down" ? "▼" : "↕"}</button> : "שינוי"}
        </th>
      </tr></thead>
      <tbody>
        {rows.map((i) => (
          <tr key={i.code}>
            <th scope="row"><Pick i={i} onPick={onPick} /></th><td><Ltr>{cell(before.get(i.code))}</Ltr></td><td><Ltr>{cell(after.get(i.code))}</Ltr></td>
            <td><Ltr>{change(before.get(i.code), after.get(i.code), metric) ?? "—"}</Ltr></td>
          </tr>
        ))}
      </tbody>
    </Scroll>
  );
}
