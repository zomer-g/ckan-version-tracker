/**
 * ספריית המקורות (stage 4; see docs/crime-project/parallel-work.md).
 *
 * Every filter is in the query string under an `s_` prefix, because the tabs
 * share one URL and "area" or "year" means something else on the map.
 * `s_source=<source_id>` opens the library on one source, for links from the
 * other tabs.
 */
import { useEffect, useState } from "react";
import { useSearchParams } from "react-router-dom";
import Pagination from "../../components/Pagination";

export const ready = true;

interface Source {
  key: string; source_id: string; kind: string; tier: string; title: string;
  file: string | null; sheet: string | null; link: string; body: string | null;
  uploader: string | null; years: string | null; rows: number | null;
  units: string | null; areas: string | null; grain: string | null;
  classification: string | null; format: string | null; coverage: string | null;
  preference: string | null; preference_reason: string | null; notes: string | null;
  checked: string; files: number | null; sql_table: string | null;
  copies?: Source[];
}
type Facet = { value: string; count: number }[];
interface Answer {
  loaded: boolean; total: number; copies: number; page: number; pages: number;
  reviewed: string; facets: Record<string, Facet>; rows: Source[];
}

const SELECTS: [string, string][] = [
  ["tier", "קשר לפשיעה"], ["body", "הגוף שענה"], ["unit", "יחידת ספירה"], ["area", "רמה גאוגרפית"],
  ["format", "פורמט"], ["kind", "סוג"], ["preference", "איזה מקור עדיף"], ["checked", "איך נבדק הסיווג"],
];
const TYPED = ["q", "year_from", "year_to"];
const KEYS = [...TYPED, ...SELECTS.map(([k]) => k), "source"];
const LABELS: Record<string, Record<string, string>> = {
  tier: { core: "עוסק ישירות בפשיעה", adjacent: "נושא קרוב" },
  kind: { sheet: "גיליון במידע לעם", dataset: "מאגר או שכבה", documents: "חבילת מסמכים" },
  preference: { preferred: "המקור העדיף", partial: "עדיף לחלק מהנתונים", superseded: "יש מקור עדיף ממנו" },
  checked: { hand: "נבדק ידנית", rule: "לפי כלל אוטומטי" },
};
const label = (k: string, v: string) => LABELS[k]?.[v] ?? v;
const n = (x: number) => x.toLocaleString("he-IL");
const copiesText = (x: number) => (x === 1 ? "עותק זהה אחד" : `${n(x)} עותקים זהים`);

const TONE: Record<string, [string, string]> = {
  preferred: ["var(--tint-good-bg)", "var(--tint-good-fg)"],
  superseded: ["var(--tint-bad-bg)", "var(--tint-bad-fg)"],
};
function Tag({ tone, children }: { tone?: string; children: React.ReactNode }) {
  const [background, color] = TONE[tone ?? ""] ?? ["var(--surface-2)", "var(--text)"];
  return (
    <span style={{ background, color, padding: "0 0.45rem", borderRadius: 4, fontSize: "0.78rem", whiteSpace: "nowrap" }}>
      {children}
    </span>
  );
}

function where(link: string): string {
  if (link.includes("odata.org.il")) return "מידע לעם";
  if (link.includes("data.gov.il")) return "data.gov.il";
  return "גרסאות לעם";
}

function SourceLink({ s, children }: { s: Source; children: React.ReactNode }) {
  return (
    <a href={s.link} target="_blank" rel="noopener noreferrer">
      <bdi>{children}</bdi><span className="sr-only"> ({where(s.link)}, נפתח בחלון חדש)</span>
    </a>
  );
}

/** File and sheet, each isolated: a Latin file name must not flip the line. */
function Place({ s }: { s: Source }) {
  return (
    <>
      {s.file && <bdi>{s.file}</bdi>}
      {s.file && s.sheet && " · "}
      {s.sheet && <>גיליון <bdi>{s.sheet}</bdi></>}
    </>
  );
}

/** Files and sheets of one publication, together. */
function grouped(rows: Source[]): Source[][] {
  const by = new Map<string, Source[]>();
  for (const s of rows) by.set(s.title, [...(by.get(s.title) ?? []), s]);
  return [...by.values()];
}

function Item({ s, more: siblings = [] }: { s: Source; more?: Source[] }) {
  const documents = s.kind === "documents";
  const facts: [string, string | null][] = documents
    ? [["גוף", s.body], ["שנים", s.years], ["פורמט", s.format], ["קבצים", s.files ? n(s.files) : null]]
    : [
        ["גוף", s.body], ["שנים", s.years], ["שורות", s.rows != null ? n(s.rows) : null],
        ["יחידת ספירה", s.units || "לא נקבעה"], ["גאוגרפיה", s.areas], ["זמן", s.grain === "ללא" ? null : s.grain],
        ["סיווג", s.classification === "ללא" ? null : s.classification], ["פורמט", s.format],
      ];
  const more = [
    s.coverage && `כיסוי שנמדד: ${s.coverage}`, s.notes, s.uploader && `העלה: ${s.uploader}`,
    s.sql_table && `טבלה: ${s.sql_table}`,
    !documents && (s.checked === "hand" ? "הסיווג נבדק ידנית מול כותרות הגיליון" : "הסיווג נקבע לפי כלל אוטומטי"),
  ].filter(Boolean) as string[];
  const copies = s.copies ?? [];
  return (
    <li className="about-card" style={{ display: "grid", gap: "0.35rem", margin: 0, padding: "0.9rem 1.1rem", minWidth: 0, overflowWrap: "anywhere" }}>
      <div style={{ display: "flex", flexWrap: "wrap", gap: "0.3rem 0.5rem", alignItems: "baseline" }}>
        <h3 style={{ margin: 0, fontSize: "1rem", minWidth: 0 }}><SourceLink s={s}>{s.title}</SourceLink></h3>
        <Tag>{label("tier", s.tier)}</Tag>
        {documents && <Tag>מסמכים בלבד</Tag>}
        {s.preference && <Tag tone={s.preference}>{label("preference", s.preference)}</Tag>}
      </div>
      {(s.file || s.sheet) && <div className="text-muted text-sm"><Place s={s} /></div>}
      {s.preference_reason && <div className="text-sm">{s.preference_reason}</div>}
      <dl style={{ display: "flex", flexWrap: "wrap", gap: "0.2rem 1.1rem", margin: 0, fontSize: "0.88rem" }}>
        {facts.filter(([, v]) => v).map(([k, v]) => (
          <div key={k} style={{ display: "flex", gap: "0.3rem", minWidth: 0 }}>
            <dt className="text-muted" style={{ whiteSpace: "nowrap" }}>{k}:</dt>
            <dd style={{ margin: 0 }}><bdi>{v}</bdi></dd>
          </div>
        ))}
      </dl>
      {documents && <div className="text-muted text-sm">רק קישור: תוכן המסמכים לא יובא.</div>}
      {more.length > 0 && <div className="text-muted text-sm">{more.map((m) => <div key={m}><bdi>{m}</bdi></div>)}</div>}
      {copies.length > 0 && (
        <details>
          <summary style={{ cursor: "pointer", fontSize: "0.88rem" }}>
            {copiesText(copies.length)}
          </summary>
          <ul style={{ margin: "0.3rem 0 0", paddingInlineStart: "1.2rem", fontSize: "0.88rem" }}>
            {copies.map((c) => (
              <li key={c.key}>
                <SourceLink s={c}>{c.title}</SourceLink>
                <span className="text-muted">{" "}{c.file || c.sheet ? <Place s={c} /> : c.notes}</span>
              </li>
            ))}
          </ul>
        </details>
      )}
      {siblings.length > 0 && (
        <details>
          <summary style={{ cursor: "pointer", fontWeight: 600 }}>
            {siblings.length === 1 ? "עוד קובץ או גיליון אחד באותו פרסום" : `עוד ${n(siblings.length)} קבצים וגיליונות באותו פרסום`}
          </summary>
          <ul style={{ listStyle: "none", padding: 0, margin: "0.5rem 0 0", display: "grid", gap: "0.6rem" }}>
            {siblings.map((x) => <Item key={x.key} s={x} />)}
          </ul>
        </details>
      )}
    </li>
  );
}

export default function SourcesTab() {
  const [params, setParams] = useSearchParams();
  const get = (k: string) => params.get(`s_${k}`) ?? "";
  const page = Math.max(1, Number(get("page")) || 1);
  const filters = new URLSearchParams();
  for (const k of KEYS) if (get(k)) filters.set(k, get(k));
  // Opens on the sources behind the maps and charts. An address with a filter and no
  // such choice is an older link, and means the whole library.
  const used = get("used") ? get("used") === "yes" : !filters.size;
  if (used) filters.set("used", "true");
  const query = filters.toString();

  const typed = TYPED.map(get).join("\n");
  const [draft, setDraft] = useState<Record<string, string>>({});
  useEffect(() => {
    const v = typed.split("\n");
    setDraft(Object.fromEntries(TYPED.map((k, i) => [k, v[i]])));
  }, [typed]);

  const [data, setData] = useState<Answer | null>(null);
  const [error, setError] = useState("");
  const [again, setAgain] = useState(0);
  useEffect(() => {
    const stop = new AbortController();
    setError("");
    fetch(`/api/crime/sources?${query}${query ? "&" : ""}page=${page}`, { signal: stop.signal })
      .then((r) => {
        if (!r.ok) throw new Error(r.status === 429 ? "יותר מדי בקשות. נסו שוב בעוד דקה." : "הרשימה לא נטענה. נסו שוב.");
        return r.json();
      })
      .then(setData)
      .catch((e) => { if (!stop.signal.aborted) setError(e instanceof TypeError ? "אין חיבור לשרת." : e.message); });
    return () => stop.abort();
  }, [query, page, again]);

  const update = (patch: Record<string, string>) =>
    setParams((old) => {
      const p = new URLSearchParams(old);
      for (const [k, v] of Object.entries({ page: "", used: used ? "yes" : "all", ...patch })) {
        if (v.trim()) p.set(`s_${k}`, v.trim());
        else p.delete(`s_${k}`);
      }
      return p;
    });

  const input = (k: string, text: string, props: React.InputHTMLAttributes<HTMLInputElement>) => (
    <label className="eng-field">
      <span>{text}</span>
      <input className="form-input" value={draft[k] ?? ""} {...props}
        onChange={(e) => setDraft({ ...draft, [k]: e.target.value })} />
    </label>
  );

  return (
    <section aria-label="ספריית המקורות">
      <p className="eng-note">
        כל קובץ, מאגר ושכבה על פשיעה שנמצאו בגרסאות לעם ובמידע לעם, עם קישור למקור. יחידות ספירה שונות
        (תיק, חשוד, מעצר, כתב אישום) לא מתחברות זו לזו.
        {data?.reviewed && <> הרשימה נכונה ל-{data.reviewed.split("-").reverse().join(".")}.</>}
      </p>
      <form className="about-card eng-form" role="search" onSubmit={(e) => { e.preventDefault(); update(draft); }}>
        <div className="eng-form-main">
          {input("q", "חיפוש", { type: "search", maxLength: 200, placeholder: "נושא, שם קובץ, יישוב, גוף…" })}
          <button type="submit" className="btn btn-primary">חיפוש</button>
        </div>
        <div className="eng-grid" style={{ gridTemplateColumns: "repeat(auto-fill, minmax(min(130px, 100%), 1fr))" }}>
          {input("year_from", "משנת", { type: "number", min: 1948, max: 2100, inputMode: "numeric" })}
          {input("year_to", "עד שנת", { type: "number", min: 1948, max: 2100, inputMode: "numeric" })}
          <label className="eng-field">
            <span>אילו מקורות</span>
            <select className="form-input" value={used ? "yes" : "all"} onChange={(e) => update({ ...draft, used: e.target.value })}>
              <option value="yes">בשימוש בגרפים</option>
              <option value="all">כל המקורות שנמצאו</option>
            </select>
          </label>
          {SELECTS.map(([k, text]) => {
            const options = data?.facets[k] ?? [];
            const value = get(k);
            return (
              <label key={k} className="eng-field">
                <span>{text}</span>
                <select className="form-input" value={value} onChange={(e) => update({ ...draft, [k]: e.target.value })}>
                  <option value="">הכול</option>
                  {value && !options.some((o) => o.value === value) && <option value={value}>{label(k, value)}</option>}
                  {options.map((o) => <option key={o.value} value={o.value}>{label(k, o.value)} ({n(o.count)})</option>)}
                </select>
              </label>
            );
          })}
        </div>
      </form>

      {error && <div className="abroad-error" role="alert">{error} <button type="button" className="btn-secondary" onClick={() => setAgain((x) => x + 1)}>נסו שוב</button></div>}
      {!data && !error && <p role="status" className="text-muted">טוען…</p>}
      {data && !data.loaded && <p>רשימת המקורות עוד לא נטענה.</p>}
      {data?.loaded && (
        <>
          <div className="abroad-section-head" style={{ marginTop: "1rem" }}>
            <h2 aria-live="polite" style={{ margin: 0, fontSize: "1.15rem" }}>
              {n(data.total)} מקורות{used && " שהמפות והגרפים נשענים עליהם"}
              {data.copies > 0 && <span className="text-muted text-sm"> ועוד {copiesText(data.copies)}</span>}
            </h2>
            <span style={{ display: "flex", gap: "0.5rem", flexWrap: "wrap" }}>
              {KEYS.some(get) && (
                <button type="button" className="btn btn-secondary abroad-btn"
                  onClick={() => update(Object.fromEntries([...KEYS, "used"].map((k) => [k, ""])))}>
                  ניקוי הסינון
                </button>
              )}
              <a className="btn btn-secondary abroad-btn" href={`/api/crime/sources.csv${query ? `?${query}` : ""}`}>הורדת CSV</a>
            </span>
          </div>
          {data.total === 0 && <p>לא נמצאו מקורות לסינון הזה.</p>}
          {used && (
            <p><button type="button" className="crime-link" onClick={() => update({ ...draft, used: "all" })}>חיפוש בכל המקורות שנמצאו, גם אלה שאינם בגרפים</button></p>
          )}
          <ul style={{ listStyle: "none", padding: 0, margin: 0, display: "grid", gap: "0.6rem" }}>
            {grouped(data.rows).map(([s, ...more]) => <Item key={s.key} s={s} more={more} />)}
          </ul>
          <Pagination page={data.page} pageCount={data.pages} label="המקורות"
            onChange={(p) => { update({ page: String(p) }); window.scrollTo({ top: 0 }); }} />
        </>
      )}
    </section>
  );
}
