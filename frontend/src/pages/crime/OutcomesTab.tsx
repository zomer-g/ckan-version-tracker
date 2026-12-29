/**
 * אחרי התיק: arrests, closure, indictments, drugs and calls to the 100 line.
 * Owned by stage 3; see docs/crime-project/parallel-work.md.
 *
 * Each topic is one reply with its own unit, so topics are never drawn on one
 * chart. State lives in the query string under "o_" names, which keeps it apart
 * from the other tabs.
 */
import { useEffect, useMemo, useState } from "react";
import { useSearchParams } from "react-router-dom";
import SearchableSelect from "../../components/SearchableSelect";
import { Ltr, useCrime, useFilter, type PoliceOptions } from "./police";
import OutcomesChart from "./OutcomesChart";
import { Cell, Point, Topic, View, getTopics, getView, downloadUrl } from "./outcomesApi";

export const ready = true;

const PAGE = 25;
const field: React.CSSProperties = { display: "flex", flexDirection: "column", gap: "0.25rem", minWidth: 0 };

function useLoaded<T>(load: (() => Promise<T>) | null, key: string) {
  const [state, setState] = useState<{ key: string; data?: T; error?: string }>({ key: "" });
  useEffect(() => {
    if (!load) return;
    let live = true;
    load().then(
      (data) => live && setState({ key, data }),
      (e: Error) => live && setState({ key, error: e.message }),
    );
    return () => { live = false; };
    // eslint-disable-next-line react-hooks/exhaustive-deps -- key names everything load uses
  }, [key]);
  return { ...state, loading: !!load && state.key !== key };
}

export default function OutcomesTab() {
  const { data: topics, error } = useLoaded(getTopics, "topics");
  if (error) return <p role="alert">{error}</p>;
  if (!topics) return <p role="status">טוען…</p>;
  return <Outcomes topics={topics} />;
}

function Outcomes({ topics }: { topics: Topic[] }) {
  const [params, setParams] = useSearchParams();
  const get = (k: string) => params.get(`o_${k}`) ?? "";
  const topic = topics.find((t) => t.key === get("topic")) ?? topics.find((t) => t.key === "closure") ?? topics[0];
  const measure = topic.measures.find((m) => m.key === get("measure")) ?? topic.measures[0];
  const place = topic.places.find((p) => p.value === get("place"));
  const grain = topic.quarters && get("grain") === "quarter" ? "quarter" : "year";
  const year = (k: string, fallback: number) => {
    const y = Number(get(k));
    return topic.years.includes(y) ? y : fallback;
  };
  const from = year("from", topic.years[0]);
  const to = Math.max(from, year("to", topic.years[topic.years.length - 1]));
  const group = get("group");
  const kind = get("kind");

  const set = (changes: Record<string, string>) => setParams((p) => {
    for (const [k, v] of Object.entries(changes)) {
      if (v) p.set(`o_${k}`, v); else p.delete(`o_${k}`);
    }
    return p;
  }, { replace: true });

  const waiting = topic.place_required && !place;
  const query = {
    topic: topic.key, measure: measure.key, place: place?.value ?? "", group, kind, grain,
    from: String(from), to: String(to),
  };
  const key = JSON.stringify(query);
  const { data: view, error, loading } = useLoaded<View>(waiting ? null : () => getView(query), key);

  const where = place?.name ?? (topic.place_label === "יחידת תביעות" ? "כל היחידות" : "כל הארץ");
  const title = [measure.label, kind || group, where].filter(Boolean).join(" · ");

  return (
    <section aria-label="אחרי התיק">
      <div style={{
        display: "grid", gap: "0.75rem", alignItems: "end", marginBottom: "1rem",
        gridTemplateColumns: "repeat(auto-fit, minmax(min(100%, 13rem), 1fr))",
      }}>
        <label style={field}>
          <span>נושא</span>
          <select value={topic.key} onChange={(e) => set({
            topic: e.target.value, measure: "", group: "", kind: "", grain: "", from: "", to: "",
          })}>
            {topics.map((t) => <option key={t.key} value={t.key}>{t.title}</option>)}
          </select>
        </label>
        {topic.measures.length > 1 && (
          <label style={field}>
            <span>מה סופרים</span>
            <select value={measure.key} onChange={(e) => set({ measure: e.target.value })}>
              {topic.measures.map((m) => <option key={m.key} value={m.key}>{m.label}</option>)}
            </select>
          </label>
        )}
        {topic.place_label && (
          <div style={field}>
            <span>{topic.place_label}</span>
            <SearchableSelect
              value={place?.value ?? ""} ariaLabel={topic.place_label} style={{ width: "100%" }}
              allLabel={topic.place_required ? "בחרו רשות" : topic.place_label === "רשות" ? "כל הארץ" : "כל היחידות"}
              options={topic.places.map((p) => ({ value: p.value, label: p.name }))}
              onChange={(v) => set({ place: v, group: "", kind: "" })}
            />
          </div>
        )}
        <div style={{ display: "flex", gap: "0.5rem" }}>
          <label style={{ ...field, flex: 1 }}>
            <span>משנת</span>
            <select value={from} onChange={(e) => set({ from: e.target.value })}>
              {topic.years.map((y) => <option key={y}>{y}</option>)}
            </select>
          </label>
          <label style={{ ...field, flex: 1 }}>
            <span>עד שנת</span>
            <select value={to} onChange={(e) => set({ to: e.target.value })}>
              {topic.years.filter((y) => y >= from).map((y) => <option key={y}>{y}</option>)}
            </select>
          </label>
        </div>
        {topic.quarters && (
          <label style={field}>
            <span>רזולוציה</span>
            <select value={grain} onChange={(e) => set({ grain: e.target.value === "quarter" ? "quarter" : "" })}>
              <option value="year">שנים</option>
              <option value="quarter">רבעונים</option>
            </select>
          </label>
        )}
      </div>

      <ForPlace topics={topics} topic={topic} place={place?.value} set={set} />
      {waiting && <p>בנושא הזה אין מספר ארצי. בחרו רשות כדי לראות נתונים.</p>}
      {!waiting && error && !loading && <p role="alert" style={{ color: "var(--danger)" }}>{error}</p>}
      {!waiting && !view && loading && <p role="status">טוען…</p>}
      {!waiting && view && (
        <div aria-busy={loading} style={{ opacity: loading ? 0.6 : 1 }}>
          {(topic.key === "closure" || topic.key === "exposure") && <OutOfHundred view={view} exposure={topic.key === "exposure"} />}
          <div className="card" style={{ marginBottom: "1rem" }}>
            <h2 style={{ marginTop: 0, fontSize: "1.1rem" }}>{title}</h2>
            <p style={{ color: "var(--text-muted)", marginTop: 0 }}>יחידת הספירה: {view.unit}</p>
            {(group || kind) && (
              <button type="button" className="btn-secondary" style={{ marginBottom: "0.75rem" }}
                onClick={() => set(kind ? { kind: "" } : { group: "" })}>
                {kind && group ? `חזרה אל ${group}` : topic.key === "calls" ? "חזרה לכל הנושאים" : "חזרה לכל העבירות"}
              </button>
            )}
            {view.points.length
              ? <OutcomesChart points={view.points} unit={view.unit} title={title} />
              : <p>אין נתונים בשנים שנבחרו.</p>}
          </div>
          <OutcomesTable
            key={`${topic.key}|${place?.value}|${group}`} view={view} selected={kind || group || measure.key}
            onPick={(k) => set(view.table.kind === "measure" ? { measure: k }
              : view.table.kind === "group" ? { group: k, kind: "" } : { kind: k })}
          />
        </div>
      )}

      <div className="card" style={{ marginTop: "1rem" }}>
        <h2 style={{ marginTop: 0, fontSize: "1.1rem" }}>הערות לנתונים</h2>
        <ul style={{ paddingInlineStart: "1.25rem", margin: 0 }}>
          {topic.notes.map((n) => <li key={n}>{n}</li>)}
          <li>מספרים בין 1 ל-4 מוצגים כאן "פחות מ-5".</li>
        </ul>
        <h2 style={{ fontSize: "1.1rem" }}>מקור והורדה</h2>
        <p>משטרת ישראל, בתשובות לבקשות חופש מידע שפורסמו במידע לעם. הקבצים כפי שפורסמו:</p>
        <ul style={{ paddingInlineStart: "1.25rem" }}>
          {topic.sources.map((s) => (
            <li key={s.id}><a href={s.url} target="_blank" rel="noreferrer">{s.title}</a></li>
          ))}
        </ul>
        {!waiting && (
          <a className="btn-secondary" style={{ display: "inline-flex", alignItems: "center", textDecoration: "none" }}
            href={downloadUrl(topic.key, place?.value ?? "", place || !topic.place_label ? grain : "year")}>
            הורדת הטבלה המחושבת (CSV): {topic.title}, {place?.name ?? "כל המקומות"}
          </a>
        )}
      </div>
    </section>
  );
}

/** The place chosen in the other tabs: which topics have it, and that this one does not. */
function ForPlace({ topics, topic, place, set }: {
  topics: Topic[]; topic: Topic; place?: string; set: (c: Record<string, string>) => void;
}) {
  const { filter } = useFilter();
  const code = filter.settlement;
  const options = useCrime<PoliceOptions>(code ? "police" : null).data;
  if (!code || place === code) return null;
  const name = topics.flatMap((t) => t.places).find((p) => p.value === code)?.name
    ?? options?.settlements.find((s) => String(s.code) === code)?.name;
  if (!name) return null;
  const having = topics.filter((t) => t.places.some((p) => p.value === code));
  const here = having.includes(topic);
  return (
    <div className="card" style={{ padding: "0.7rem 1rem", marginBottom: "1rem", display: "flex", flexWrap: "wrap", gap: "0.5rem", alignItems: "center" }}>
      <span>{here ? `כאן לא נבחר מקום. בשאר הלשוניות בחרתם את ${name}.` : `המספרים בנושא הזה אינם של ${name}: התשובה לא מפרטת יישובים.`}</span>
      {(here ? [topic] : having).map((t) => (
        <button key={t.key} type="button" className="btn-secondary"
          onClick={() => set({ topic: t.key, place: code, ...(here ? {} : { measure: "", group: "", kind: "", grain: "", from: "", to: "" }) })}>
          {here ? `הצגת ${name}` : `${name}: ${t.title}`}
        </button>
      ))}
    </div>
  );
}

const ENDS = ["closed", "closed_unknown", "closed_interest", "closed_evidence", "indicted"];

/** The same reply as shares of the cases opened that year. */
function OutOfHundred({ view, exposure }: { view: View; exposure: boolean }) {
  const { kind, rows, years } = view.table;
  const opened = rows.find((r) => r.key === "opened");
  if (kind !== "measure" || !opened) return null;
  const cell: React.CSSProperties = { padding: "0.45rem 0.6rem", borderBottom: "1px solid var(--border)", textAlign: "start" };
  return (
    <div className="card" style={{ marginBottom: "1rem" }}>
      <h2 style={{ marginTop: 0, fontSize: "1.1rem" }}>מתוך 100 תיקים{exposure && " של עבירות חשיפה"}, כמה נסגרו וכמה הגיעו לכתב אישום</h2>
      <p>
        השנה היא שנת פתיחת התיק. בשנים האחרונות חלק מהתיקים עוד היו בטיפול כשהנתונים הופקו, ולכן ירידה בסוף הטבלה אינה בהכרח שינוי.
      </p>
      <div className="scroll-region" tabIndex={0} role="region" aria-label="שיעורים מתוך 100 תיקים" style={{ overflowX: "auto" }}>
        <table style={{ width: "100%", borderCollapse: "collapse" }}>
          <caption className="sr-only">מתוך 100 תיקים שנפתחו בכל שנה</caption>
          <thead><tr><th scope="col" style={cell}>מה קרה בתיק</th>{years.map((y) => <th key={y} scope="col" style={cell}><Ltr>{y}</Ltr></th>)}</tr></thead>
          <tbody>
            {ENDS.map((k) => rows.find((r) => r.key === k)).filter((r) => !!r).map((r) => (
              <tr key={r.key}>
                <th scope="row" style={{ ...cell, fontWeight: ["closed", "indicted"].includes(r.key) ? 700 : 400, paddingInlineStart: r.key.startsWith("closed_") ? "1.6rem" : "0.6rem" }}>{r.label}</th>
                {r.cells.map((c, i) => {
                  const all = opened.cells[i]?.count;
                  return <td key={years[i]} style={cell}>{c?.count != null && all ? <Ltr>{Math.round((100 * c.count) / all)}</Ltr> : "—"}</td>;
                })}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <p className="text-muted text-sm" style={{ marginBottom: 0 }}>
        השורות אינן מסתכמות ל-100: יש עילות סגירה נוספות, ותיק יכול להיספר גם כסגור וגם עם כתב אישום.
      </p>
    </div>
  );
}

const firstColumn = (view: View) =>
  view.table.kind === "measure" ? "מה סופרים"
    : view.topic === "calls" ? (view.table.kind === "group" ? "נושא" : "סוג אירוע")
      : view.table.kind === "group" ? "קבוצת עבירות" : "סוג עבירה";

function OutcomesTable({ view, selected, onPick }: {
  view: View; selected: string; onPick: (key: string) => void;
}) {
  const [limit, setLimit] = useState(PAGE);
  const { rows, years } = view.table;
  const partial = useMemo(() => {
    const ends: Record<number, Point> = {};
    for (const p of view.points) ends[Number(p.start.slice(0, 4))] = p;
    return (y: number) => ends[y]?.partial || (ends[y] && !ends[y].end.endsWith("-12-31"));
  }, [view.points]);
  if (!rows.length) return null;
  const cell: React.CSSProperties = { padding: "0.5rem", borderBottom: "1px solid var(--border)" };
  return (
    <div className="card">
      <div className="scroll-region" tabIndex={0} role="region" aria-label="טבלת הנתונים" style={{ overflowX: "auto" }}>
        <table style={{ width: "100%", borderCollapse: "collapse" }}>
          <caption className="sr-only">{view.unit} לפי שנה. שורות הטבלה אינן מסתכמות לסך הכול.</caption>
          <thead>
            <tr>
              <th scope="col" style={cell}>{firstColumn(view)}</th>
              {years.map((y) => (
                <th key={y} scope="col" style={{ ...cell, textAlign: "end", whiteSpace: "nowrap" }}>
                  {y}{partial(y) && <span style={{ fontWeight: 400 }}> (חלקית)</span>}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {rows.slice(0, limit).map((r) => (
              <tr key={r.key} style={r.key === selected ? { background: "var(--surface-2)" } : undefined}>
                <th scope="row" style={{ ...cell, fontWeight: r.key === selected ? 700 : 400, minWidth: "10rem" }}>
                  <button type="button" onClick={() => onPick(r.key)} aria-pressed={r.key === selected} style={{
                    background: "none", border: 0, padding: 0, font: "inherit", color: "var(--primary)",
                    textAlign: "start", cursor: "pointer", textDecoration: "underline", minHeight: 24,
                  }}>{r.label}</button>
                </th>
                {r.cells.map((c, i) => <Value key={years[i]} cell={c} style={cell} />)}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {rows.length > limit && (
        <button type="button" className="btn-secondary" style={{ marginTop: "0.75rem" }}
          onClick={() => setLimit((n) => n + 100)}>
          הצגת שורות נוספות ({(rows.length - limit).toLocaleString("he-IL")} נותרו)
        </button>
      )}
    </div>
  );
}

function Value({ cell, style }: { cell: Cell | null; style: React.CSSProperties }) {
  return (
    <td style={{ ...style, textAlign: "end", whiteSpace: "nowrap", fontVariantNumeric: "tabular-nums",
      color: !cell || cell.small ? "var(--text-muted)" : undefined }}>
      {cell ? cell.label : "לא נמסר"}
    </td>
  );
}
