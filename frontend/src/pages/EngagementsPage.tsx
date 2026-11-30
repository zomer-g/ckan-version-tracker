import { Fragment, useEffect, useMemo, useState } from "react";
import { useSearchParams } from "react-router-dom";
import {
  EngagementFile,
  EngagementFilters,
  EngagementRow,
  EngagementRowDetail,
  EngagementSearch,
  EngagementStats,
  LawyerPaymentSearch,
  engagementsApi,
} from "../api/client";
import { useDocumentTitle } from "../hooks/useDocumentTitle";

/**
 * דוחות התקשרויות — the government's quarterly engagement reports, unified.
 *
 * Every office publishes its report as an Excel file in gov.il's "מאגר
 * התשובות"; OVER tracks the collector as a dataset, and
 * app/services/engagements.py reads every file into one table
 * (public.over_engagements) through an explicit header-synonym table.
 *
 * Three tabs:
 *   חיפוש — filter and browse the rows; each row opens with every field, the
 *           header it was read from, the unmapped cells, and links to the
 *           Excel on gov.il and to the version on OVER.
 *   קבצים — every source file and how it was read (or why it was not).
 *   מיפוי — the unified schema, the synonym table, and the headers no synonym
 *           maps yet.
 *
 * The filter and the open row live in the URL, so a search is a link.
 */

type Tab = "search" | "payments" | "files" | "mapping";
const TABS: [Tab, string][] = [
  ["search", "חיפוש"],
  ["payments", "תשלומים לעורכי דין"],
  ["files", "קבצי המקור"],
  ["mapping", "מיפוי הכותרות"],
];
const PAGE = 50;

const FILTER_KEYS: (keyof EngagementFilters)[] = [
  "q", "supplier", "supplier_id", "publisher", "procurement_method", "exempt",
  "year_from", "year_to", "quarter", "min_value", "max_value", "date_from", "date_to", "currency",
  "file", "history", "key",
];
const NUMERIC = new Set(["year_from", "year_to", "quarter", "min_value", "max_value"]);

const SORTS: [string, string][] = [
  ["value_desc", "ערך הזמנה — מהגבוה"],
  ["value_asc", "ערך הזמנה — מהנמוך"],
  ["date_desc", "תאריך הזמנה — מהחדש"],
  ["date_asc", "תאריך הזמנה — מהישן"],
  ["period_desc", "תקופת הדוח — מהחדשה"],
];

const STATUS_LABEL: Record<string, string> = {
  loaded: "נטען",
  no_header: "לא נמצאה שורת כותרות של דוח התקשרויות",
  empty: "כותרות נמצאו, אין שורות",
  not_excel: "לא קובץ אקסל",
  error: "שגיאה בקריאת הקובץ",
};

const fmt = (n: number | null | undefined) => (n == null ? "—" : n.toLocaleString("he-IL"));

function money(v: number | null | undefined, cur: string | null | undefined): string {
  if (v == null) return "—";
  const s = v.toLocaleString("he-IL", { maximumFractionDigits: 0 });
  const c = (cur || "").toUpperCase();
  return c === "ILS" || !c ? `₪${s}` : c === "USD" ? `$${s}` : c === "EUR" ? `€${s}` : `${s} ${c}`;
}

function period(r: { report_year: number | null; report_quarter: number | null }): string {
  if (!r.report_year) return "—";
  return r.report_quarter ? `ר${r.report_quarter} ${r.report_year}` : String(r.report_year);
}

function showValue(v: unknown): string {
  if (v == null || v === "") return "—";
  if (typeof v === "number") return v.toLocaleString("he-IL", { maximumFractionDigits: 2 });
  return String(v);
}

function ExtLink({ href, children }: { href: string; children?: React.ReactNode }) {
  return (
    <a href={href} target="_blank" rel="noopener noreferrer">
      {children}
      <span className="sr-only"> (נפתח בחלון חדש)</span>
    </a>
  );
}

function readFilters(p: URLSearchParams): EngagementFilters {
  const f: Record<string, unknown> = {};
  for (const k of FILTER_KEYS) {
    const v = p.get(k);
    if (v == null || v === "") continue;
    if (k === "exempt" || k === "history") f[k] = v === "1" || v === "true";
    else if (NUMERIC.has(k)) {
      const n = Number(v);
      if (!Number.isNaN(n)) f[k] = n;
    } else f[k] = v;
  }
  return f as EngagementFilters;
}

function SourceLinks({ r }: { r: EngagementRow }) {
  return (
    <span className="eng-links">
      {r.source_url && <ExtLink href={r.source_url}>הקובץ ב-gov.il</ExtLink>}
      <ExtLink href={r.version_url}>הגרסה בגרסאות לעם{r.version_number ? ` (${r.version_number})` : ""}</ExtLink>
    </span>
  );
}

function RowDetail({ id, onClose }: { id: number; onClose: () => void }) {
  const [row, setRow] = useState<EngagementRowDetail | null>(null);
  const [err, setErr] = useState<string | null>(null);
  useEffect(() => {
    let alive = true;
    setRow(null);
    setErr(null);
    engagementsApi
      .row(id)
      .then((r) => alive && setRow(r.row))
      .catch((e) => alive && setErr(String(e.message || e)));
    return () => {
      alive = false;
    };
  }, [id]);
  const extra = row?.extra ? Object.entries(row.extra) : [];
  return (
    <section className="about-card eng-detail" aria-label="פרטי השורה">
      <div className="abroad-section-head">
        <h2>שורה {id}</h2>
        <button type="button" className="btn btn-secondary abroad-btn" onClick={onClose}>
          סגירה
        </button>
      </div>
      {err && <div className="abroad-error" role="alert">{err}</div>}
      {!row && !err && <p className="text-muted">טוען…</p>}
      {row && (
        <>
          <p className="eng-prov">
            <b>מקור:</b> {row.file_name} · גיליון «{row.sheet}» · שורה {row.source_row}
            {row.item_title ? <> · {row.item_title}</> : null}
            {!row.in_latest && <> · <span className="abroad-tag">הקובץ כבר לא בגרסה האחרונה</span></>}
            <br />
            <SourceLinks r={row} />
          </p>
          <div className="abroad-table-wrap">
            <table className="abroad-table">
              <thead>
                <tr>
                  <th scope="col">שדה</th>
                  <th scope="col">ערך</th>
                  <th scope="col">הכותרת בקובץ המקור</th>
                </tr>
              </thead>
              <tbody>
                {row.fields
                  .filter((f) => f.original_header || (f.value != null && f.value !== ""))
                  .map((f) => (
                    <tr key={f.key}>
                      <th scope="row">{f.label}</th>
                      <td><bdi>{showValue(f.value)}</bdi></td>
                      <td className="text-muted">{f.original_header || "—"}</td>
                    </tr>
                  ))}
              </tbody>
            </table>
          </div>
          {row.history.length > 1 && (
            <>
              <h3 className="eng-h3">
                ההתקשרות מופיעה ב-{row.history.length} דוחות{row.history.length >= 100 ? " (100 האחרונים)" : ""}
              </h3>
              <p className="text-muted text-sm eng-note">
                הדוחות מצטברים: כל דוח רבעוני מציג את ההתקשרות עם הסכומים המצטברים עד אליו. השורה
                המסומנת היא מהדוח האחרון, וזו השורה שמוצגת בחיפוש.
              </p>
              <div className="abroad-table-wrap">
                <table className="abroad-table">
                  <thead>
                    <tr>
                      <th scope="col">דוח</th>
                      <th scope="col" className="num">ערך הזמנה</th>
                      <th scope="col" className="num">ביצוע מצטבר</th>
                      <th scope="col">תוקף עד</th>
                      <th scope="col">מקור</th>
                    </tr>
                  </thead>
                  <tbody>
                    {row.history.map((h) => (
                      <tr key={h.id} className={h.id === row.id ? "is-selected" : undefined}>
                        <th scope="row" className="eng-nowrap">
                          {period(h)}
                          {h.is_latest && <span className="abroad-tag eng-tag">אחרון</span>}
                        </th>
                        <td className="num">{money(h.order_value, h.currency)}</td>
                        <td className="num">{money(h.invoiced_total, h.currency)}</td>
                        <td className="eng-nowrap">{h.valid_until || "—"}</td>
                        <td className="text-sm">
                          <span className="eng-links">
                            {h.source_url && <ExtLink href={h.source_url}>gov.il</ExtLink>}
                            <ExtLink href={h.version_url}>גרסה {h.version_number ?? ""}</ExtLink>
                            <span className="text-muted">שורה {h.source_row}</span>
                          </span>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </>
          )}
          {extra.length > 0 && (
            <>
              <h3 className="eng-h3">עמודות שלא מופו (נשמרו כפי שהן)</h3>
              <dl className="abroad-attrs">
                {extra.map(([k, v]) => (
                  <div key={k}>
                    <dt>{k}</dt>
                    <dd><bdi>{showValue(v)}</bdi></dd>
                  </div>
                ))}
              </dl>
            </>
          )}
        </>
      )}
    </section>
  );
}

function SearchTab({ stats }: { stats: EngagementStats | null }) {
  const [params, setParams] = useSearchParams();
  const filters = useMemo(() => readFilters(params), [params]);
  const sort = params.get("sort") || "value_desc";
  const offset = Math.max(0, Number(params.get("offset") || 0) || 0);
  const openRow = Number(params.get("row") || 0) || null;
  const history = !!filters.history;

  const [draft, setDraft] = useState<Record<string, string>>({});
  useEffect(() => {
    const d: Record<string, string> = {};
    for (const k of FILTER_KEYS) {
      const v = params.get(k);
      if (v != null) d[k] = v;
    }
    setDraft(d);
  }, [params]);

  const [res, setRes] = useState<EngagementSearch | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  useEffect(() => {
    let alive = true;
    setBusy(true);
    setErr(null);
    engagementsApi
      .search(filters, sort, PAGE, offset)
      .then((r) => alive && setRes(r))
      .catch((e) => alive && setErr(String(e.message || e)))
      .finally(() => alive && setBusy(false));
    return () => {
      alive = false;
    };
  }, [filters, sort, offset]);

  const update = (patch: Record<string, string | null>) => {
    const p = new URLSearchParams(params);
    for (const [k, v] of Object.entries(patch)) {
      if (v == null || v === "") p.delete(k);
      else p.set(k, v);
    }
    setParams(p);
  };

  const submit = (e: React.FormEvent) => {
    e.preventDefault();
    const patch: Record<string, string | null> = { offset: null };
    for (const k of FILTER_KEYS) patch[k] = (draft[k] || "").trim() || null;
    update(patch);
  };

  const field = (k: string, label: string, props: React.InputHTMLAttributes<HTMLInputElement> = {}) => (
    <label className="eng-field">
      <span>{label}</span>
      <input
        className="form-input"
        value={draft[k] || ""}
        onChange={(e) => setDraft({ ...draft, [k]: e.target.value })}
        {...props}
      />
    </label>
  );

  const total = res?.total;
  return (
    <>
      <form className="about-card eng-form" onSubmit={submit} role="search">
        <div className="eng-form-main">
          {field("q", "חיפוש חופשי", {
            placeholder: 'ספק, מטרת ההתקשרות, משרד… ("ביטוי מדויק" במירכאות)',
            type: "search",
          })}
          <button type="submit" className="btn btn-primary">חיפוש</button>
        </div>
        <details className="eng-more" open={Object.keys(filters).some((k) => k !== "q")}>
          <summary>סינון מתקדם</summary>
          <div className="eng-grid">
            {field("publisher", "משרד / גוף מפרסם")}
            {field("supplier", "שם ספק")}
            {field("supplier_id", 'ח"פ / ת"ז ספק', { inputMode: "numeric" })}
            {field("procurement_method", "אופן רכישה")}
            {field("year_from", "שנת דוח מ-", { type: "number", min: 2000, max: 2100 })}
            {field("year_to", "שנת דוח עד", { type: "number", min: 2000, max: 2100 })}
            <label className="eng-field">
              <span>רבעון</span>
              <select
                className="form-input"
                value={draft.quarter || ""}
                onChange={(e) => setDraft({ ...draft, quarter: e.target.value })}
              >
                <option value="">הכול</option>
                {[1, 2, 3, 4].map((q) => (
                  <option key={q} value={q}>{q}</option>
                ))}
              </select>
            </label>
            {field("min_value", "ערך הזמנה מ-", { type: "number", min: 0 })}
            {field("max_value", "ערך הזמנה עד", { type: "number", min: 0 })}
            {field("date_from", "תאריך הזמנה מ-", { type: "date" })}
            {field("date_to", "תאריך הזמנה עד", { type: "date" })}
            {field("currency", "מטבע (ILS, USD…)", { maxLength: 3 })}
            <label className="abroad-check">
              <input
                type="checkbox"
                checked={draft.exempt === "1" || draft.exempt === "true"}
                onChange={(e) => setDraft({ ...draft, exempt: e.target.checked ? "1" : "" })}
              />
              רק התקשרויות בפטור ממכרז
            </label>
          </div>
          {filters.file && (
            <p className="text-sm">
              מוצגות שורות מקובץ אחד בלבד.{" "}
              <button type="button" className="btn btn-secondary abroad-btn" onClick={() => update({ file: null, offset: null })}>
                הסרת הסינון
              </button>
            </p>
          )}
        </details>
      </form>

      {openRow && <RowDetail id={openRow} onClose={() => update({ row: null })} />}

      <section className="abroad-section">
        <div className="abroad-section-head">
          <h2>
            {total == null
              ? "תוצאות"
              : res?.total_capped
                ? `יותר מ-10,000 ${history ? "הופעות" : "התקשרויות"}`
                : `${fmt(total)} ${history ? "הופעות" : "התקשרויות"}`}
          </h2>
          {!filters.file && !filters.key && (
            <label className="abroad-check eng-history-toggle">
              <input
                type="checkbox"
                checked={history}
                onChange={(e) => update({ history: e.target.checked ? "1" : null, offset: null })}
              />
              הצגת ההיסטוריה (כל ההופעות בכל הדוחות)
            </label>
          )}
          <label className="eng-field eng-sort">
            <span>מיון</span>
            <select className="form-input" value={sort} onChange={(e) => update({ sort: e.target.value, offset: null })}>
              {SORTS.map(([v, l]) => (
                <option key={v} value={v}>{l}</option>
              ))}
            </select>
          </label>
        </div>
        <p className="text-muted text-sm eng-note" role="note">
          {history
            ? "מוצגות כל ההופעות: התקשרות פתוחה חוזרת בכל דוח רבעוני עד שהיא נסגרת, ולכן אותה התקשרות יכולה להופיע כאן כמה פעמים. אל תסכמו סכומים על פני הופעות."
            : "כל התקשרות מוצגת פעם אחת, מהדוח האחרון שבו היא מופיעה. התקשרות שהופיעה בכמה דוחות מסומנת, וההיסטוריה שלה נפתחת בלחיצה על השורה."}
        </p>
        {err && <div className="abroad-error" role="alert">{err}</div>}
        {busy && !res && <p className="text-muted">טוען…</p>}
        {res && res.rows.length === 0 && <p className="text-muted">לא נמצאו שורות.</p>}
        {res && res.rows.length > 0 && (
          <div className="abroad-table-wrap" aria-busy={busy}>
            <table className="abroad-table eng-table">
              <thead>
                <tr>
                  <th scope="col">מטרת ההתקשרות</th>
                  <th scope="col">ספק</th>
                  <th scope="col">גוף מפרסם</th>
                  <th scope="col" className="num">ערך הזמנה</th>
                  <th scope="col">תאריך</th>
                  <th scope="col">אופן רכישה</th>
                  <th scope="col">דוח</th>
                  <th scope="col">מקור</th>
                </tr>
              </thead>
              <tbody>
                {res.rows.map((r) => (
                  <tr key={r.id} className={openRow === r.id ? "is-selected" : undefined}>
                    <th scope="row">
                      <button
                        type="button"
                        className="linkish"
                        aria-pressed={openRow === r.id}
                        onClick={() => update({ row: String(r.id) })}
                      >
                        <bdi>{r.purpose || r.budget_item_desc || "(ללא תיאור)"}</bdi>
                      </button>
                    </th>
                    <td>
                      <bdi>{r.supplier_name || "—"}</bdi>
                      {r.supplier_id && <div className="text-muted text-sm">ח"פ {r.supplier_id}</div>}
                    </td>
                    <td><bdi>{r.publisher || r.purchasing_org || "—"}</bdi></td>
                    <td className="num">{money(r.order_value, r.currency)}</td>
                    <td className="eng-nowrap">{r.order_date || "—"}</td>
                    <td className="text-sm">
                      {r.procurement_method || "—"}
                      {r.exemption_reason && <div className="text-muted">{r.exemption_reason}</div>}
                    </td>
                    <td className="eng-nowrap">
                      {period(r)}
                      {r.appearances > 1 && (
                        <div>
                          <span className="abroad-tag eng-tag" title="ההתקשרות מופיעה בכמה דוחות מצטברים; זו ההופעה מהדוח המוצג">
                            {history ? (r.is_latest ? "הדוח האחרון" : "דוח קודם") : `ב-${r.appearances} דוחות`}
                          </span>
                        </div>
                      )}
                    </td>
                    <td className="text-sm">
                      <div title={r.file_name}>שורה {r.source_row}</div>
                      <SourceLinks r={r} />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
        {res && (res.rows.length === PAGE || offset > 0) && (
          <div className="eng-pager">
            <button
              type="button"
              className="btn btn-secondary abroad-btn"
              disabled={offset === 0}
              onClick={() => update({ offset: String(Math.max(0, offset - PAGE)) || null })}
            >
              הקודם
            </button>
            <span className="text-muted">
              {fmt(offset + 1)}–{fmt(offset + res.rows.length)}
            </span>
            <button
              type="button"
              className="btn btn-secondary abroad-btn"
              disabled={res.rows.length < PAGE}
              onClick={() => update({ offset: String(offset + PAGE) })}
            >
              הבא
            </button>
          </div>
        )}
      </section>

      {stats?.caveats?.length ? (
        <details className="abroad-method">
          <summary>לפני שמסכמים מספרים</summary>
          {stats.caveats.map((c, i) => (
            <p key={i}>{c}</p>
          ))}
        </details>
      ) : null}
    </>
  );
}

function PaymentsTab() {
  const [params, setParams] = useSearchParams();
  const q = params.get("pq") || "";
  const publisher = params.get("ppub") || "";
  const year = params.get("pyear") || "";
  const sort = params.get("psort") || "amount_desc";
  const offset = Math.max(0, Number(params.get("poffset") || 0) || 0);
  const [draft, setDraft] = useState(q);
  const [res, setRes] = useState<LawyerPaymentSearch | null>(null);
  const [err, setErr] = useState<string | null>(null);

  useEffect(() => {
    let alive = true;
    setErr(null);
    engagementsApi
      .payments({
        q: q || undefined,
        publisher: publisher || undefined,
        year_from: year ? Number(year) : undefined,
        year_to: year ? Number(year) : undefined,
        sort,
        limit: PAGE,
        offset,
      })
      .then((r) => alive && setRes(r))
      .catch((e) => alive && setErr(String(e.message || e)));
    return () => {
      alive = false;
    };
  }, [q, publisher, year, sort, offset]);

  const set = (patch: Record<string, string | null>) => {
    const p = new URLSearchParams(params);
    for (const [k, v] of Object.entries(patch)) {
      if (v) p.set(k, v);
      else p.delete(k);
    }
    setParams(p);
  };

  return (
    <section className="abroad-section">
      <p className="text-muted text-sm eng-note">
        הסנגוריה הציבורית והסיוע המשפטי מפרסמים, לצד דוחות ההתקשרויות, כמה שילמו לכל עורך דין
        פרטי ברבעון. אלה דוחות תשלום ולא דוחות התקשרות: כל דוח הוא הרבעון שלו בלבד, ולא מצטבר.
      </p>
      <form
        className="about-card eng-form"
        role="search"
        onSubmit={(e) => {
          e.preventDefault();
          set({ pq: draft.trim() || null, poffset: null });
        }}
      >
        <div className="eng-grid">
          <label className="eng-field">
            <span>שם עורך הדין או מספר חשבון</span>
            <input className="form-input" type="search" value={draft} onChange={(e) => setDraft(e.target.value)} />
          </label>
          <label className="eng-field">
            <span>גוף משלם</span>
            <select className="form-input" value={publisher} onChange={(e) => set({ ppub: e.target.value || null, poffset: null })}>
              <option value="">שניהם</option>
              <option value="הסנגוריה הציבורית">הסנגוריה הציבורית</option>
              <option value="הסיוע המשפטי">הסיוע המשפטי</option>
            </select>
          </label>
          <label className="eng-field">
            <span>שנה</span>
            <input
              className="form-input"
              type="number"
              min={2000}
              max={2100}
              value={year}
              onChange={(e) => set({ pyear: e.target.value || null, poffset: null })}
            />
          </label>
          <label className="eng-field">
            <span>מיון</span>
            <select className="form-input" value={sort} onChange={(e) => set({ psort: e.target.value, poffset: null })}>
              <option value="amount_desc">סכום — מהגבוה</option>
              <option value="amount_asc">סכום — מהנמוך</option>
              <option value="period_desc">רבעון — מהחדש</option>
            </select>
          </label>
          <button type="submit" className="btn btn-primary">חיפוש</button>
        </div>
      </form>
      {err && <div className="abroad-error" role="alert">{err}</div>}
      {!res && !err && <p className="text-muted">טוען…</p>}
      {res && (
        <>
          <p>
            <b>{fmt(res.total)}</b> שורות תשלום · <b>{fmt(res.payees)}</b> מוטבים · סך הכול{" "}
            <b>{money(res.amount_total, "ILS")}</b>
          </p>
          {res.rows.length > 0 && (
            <div className="abroad-table-wrap">
              <table className="abroad-table">
                <thead>
                  <tr>
                    <th scope="col">מוטב</th>
                    <th scope="col">גוף משלם</th>
                    <th scope="col" className="num">סכום</th>
                    <th scope="col">רבעון</th>
                    <th scope="col">תקנה</th>
                    <th scope="col">מקור</th>
                  </tr>
                </thead>
                <tbody>
                  {res.rows.map((r) => (
                    <tr key={r.id}>
                      <th scope="row">
                        <bdi>{r.payee_name || "—"}</bdi>
                        {r.payee_code && <div className="text-muted text-sm">חשבון {r.payee_code}</div>}
                      </th>
                      <td>{r.publisher || "—"}</td>
                      <td className="num">{money(r.amount, "ILS")}</td>
                      <td className="eng-nowrap">{period(r)}</td>
                      <td className="eng-nowrap">{r.budget_item || "—"}</td>
                      <td className="text-sm">
                        <div title={r.file_name}>שורה {r.source_row}</div>
                        <span className="eng-links">
                          {r.source_url && <ExtLink href={r.source_url}>הקובץ ב-gov.il</ExtLink>}
                          <ExtLink href={r.version_url}>גרסה {r.version_number ?? ""}</ExtLink>
                        </span>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
          {(res.rows.length === PAGE || offset > 0) && (
            <div className="eng-pager">
              <button type="button" className="btn btn-secondary abroad-btn" disabled={offset === 0}
                onClick={() => set({ poffset: offset - PAGE > 0 ? String(offset - PAGE) : null })}>
                הקודם
              </button>
              <span className="text-muted">{fmt(offset + 1)}–{fmt(offset + res.rows.length)}</span>
              <button type="button" className="btn btn-secondary abroad-btn" disabled={res.rows.length < PAGE}
                onClick={() => set({ poffset: String(offset + PAGE) })}>
                הבא
              </button>
            </div>
          )}
        </>
      )}
    </section>
  );
}

function FilesTab() {
  const [params, setParams] = useSearchParams();
  const status = params.get("status") || "";
  const [q, setQ] = useState(params.get("fq") || "");
  const [data, setData] = useState<{ files: EngagementFile[]; total: number } | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [open, setOpen] = useState<string | null>(null);
  const fq = params.get("fq") || "";

  useEffect(() => {
    let alive = true;
    engagementsApi
      .files({ status: status || undefined, q: fq || undefined, limit: 200 })
      .then((d) => alive && setData(d))
      .catch((e) => alive && setErr(String(e.message || e)));
    return () => {
      alive = false;
    };
  }, [status, fq]);

  const set = (k: string, v: string) => {
    const p = new URLSearchParams(params);
    if (v) p.set(k, v);
    else p.delete(k);
    setParams(p);
  };

  const showRows = (sha: string) => {
    const p = new URLSearchParams();
    p.set("file", sha);
    setParams(p);
  };

  return (
    <section className="abroad-section">
      <div className="abroad-section-head">
        <h2>קבצי המקור{data ? ` (${fmt(data.total)})` : ""}</h2>
        <form
          className="abroad-filters"
          onSubmit={(e) => {
            e.preventDefault();
            set("fq", q.trim());
          }}
        >
          <input className="form-input" placeholder="שם קובץ או משרד" value={q} onChange={(e) => setQ(e.target.value)} />
          <select className="form-input" value={status} onChange={(e) => set("status", e.target.value)} aria-label="מצב">
            <option value="">כל המצבים</option>
            {Object.entries(STATUS_LABEL).map(([k, l]) => (
              <option key={k} value={k}>{l}</option>
            ))}
          </select>
          <button type="submit" className="btn btn-secondary abroad-btn">סינון</button>
        </form>
      </div>
      {err && <div className="abroad-error" role="alert">{err}</div>}
      {!data && !err && <p className="text-muted">טוען…</p>}
      {data && (
        <div className="abroad-table-wrap">
          <table className="abroad-table">
            <thead>
              <tr>
                <th scope="col">קובץ</th>
                <th scope="col">גוף מפרסם</th>
                <th scope="col">דוח</th>
                <th scope="col">מצב</th>
                <th scope="col" className="num">שורות</th>
                <th scope="col">כותרות שלא מופו</th>
                <th scope="col">מקור</th>
              </tr>
            </thead>
            <tbody>
              {data.files.map((f) => (
                <Fragment key={f.file_sha256}>
                  <tr>
                    <th scope="row">
                      <button type="button" className="linkish" aria-expanded={open === f.file_sha256}
                        onClick={() => setOpen(open === f.file_sha256 ? null : f.file_sha256)}>
                        {f.file_name}
                      </button>
                      {!f.in_latest && <div><span className="abroad-tag">לא בגרסה האחרונה</span></div>}
                    </th>
                    <td>{f.publisher || "—"}</td>
                    <td className="eng-nowrap">{period(f)}</td>
                    <td className="text-sm">{STATUS_LABEL[f.status] || f.status}{f.error ? ` — ${f.error}` : ""}</td>
                    <td className="num">
                      {f.rows_loaded ? (
                        <button type="button" className="linkish" onClick={() => showRows(f.file_sha256)}>
                          {fmt(f.rows_loaded)}
                        </button>
                      ) : "0"}
                    </td>
                    <td className="text-sm">{f.unmapped_headers?.length ? f.unmapped_headers.join(" · ") : "—"}</td>
                    <td className="text-sm">
                      <span className="eng-links">
                        {f.source_url && <ExtLink href={f.source_url}>gov.il</ExtLink>}
                        <ExtLink href={f.version_url}>גרסה {f.version_number ?? ""}</ExtLink>
                      </span>
                    </td>
                  </tr>
                  {open === f.file_sha256 && (
                    <tr>
                      <td colSpan={7}>
                        {f.sheets.map((s) => (
                          <div key={s.name} className="eng-sheet">
                            <b>גיליון «{s.name}»</b> — {fmt(s.total_rows)} שורות בגיליון
                            {s.header_row ? `, כותרות בשורה ${s.header_row}, ${fmt(s.rows)} שורות נטענו` : ", לא נמצאה שורת כותרות"}
                            {s.mapped && (
                              <dl className="abroad-attrs">
                                {Object.entries(s.mapped).map(([k, h]) => (
                                  <div key={k}>
                                    <dt>{k}</dt>
                                    <dd>{h}</dd>
                                  </div>
                                ))}
                              </dl>
                            )}
                          </div>
                        ))}
                      </td>
                    </tr>
                  )}
                </Fragment>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}

function MappingTab() {
  const [schema, setSchema] = useState<Awaited<ReturnType<typeof engagementsApi.schema>> | null>(null);
  const [unmapped, setUnmapped] = useState<{ header: string; files: number }[] | null>(null);
  useEffect(() => {
    engagementsApi.schema().then(setSchema).catch(() => {});
    engagementsApi.unmapped().then((r) => setUnmapped(r.headers)).catch(() => {});
  }, []);
  return (
    <>
      <section className="abroad-section">
        <h2>טבלת המיפוי</h2>
        <p className="text-muted text-sm">
          כל עמודה בקובץ מקור מזוהה לפי הכותרת שלה, לא לפי המיקום שלה, ורק לפי הטבלה הזו. ההשוואה
          מתעלמת מסוג המירכאות, מרווחים כפולים ומנקודתיים בסוף. כותרת שאינה בטבלה נשמרת עם הערך שלה
          בשדה <code>extra</code>.
        </p>
        {schema && (
          <div className="abroad-table-wrap">
            <table className="abroad-table">
              <thead>
                <tr>
                  <th scope="col">שדה אחיד</th>
                  <th scope="col">משמעות</th>
                  <th scope="col">כותרות בקבצי המקור</th>
                </tr>
              </thead>
              <tbody>
                {schema.synonyms.map((s) => (
                  <tr key={s.field}>
                    <th scope="row"><code>{s.field}</code></th>
                    <td>{s.label}</td>
                    <td className="text-sm">{s.headers.join(" · ")}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
      {schema?.payment_synonyms && (
        <section className="abroad-section">
          <h2>טבלת המיפוי של דוחות התשלומים לעורכי דין</h2>
          <p className="text-muted text-sm">
            נקראת רק בקבצים של הסנגוריה הציבורית והסיוע המשפטי, ורק בגיליון שאינו דוח התקשרויות.
          </p>
          <div className="abroad-table-wrap">
            <table className="abroad-table">
              <tbody>
                {schema.payment_synonyms.map((s) => (
                  <tr key={s.field}>
                    <th scope="row"><code>{s.field}</code></th>
                    <td>{s.label}</td>
                    <td className="text-sm">{s.headers.join(" · ")}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      )}
      <section className="abroad-section">
        <h2>כותרות שלא מופו</h2>
        <p className="text-muted text-sm">
          הכותרות שמופיעות בקבצים ואין להן מקבילה בטבלת המיפוי, לפי מספר הקבצים. הערכים שלהן שמורים
          בשדה <code>extra</code> של כל שורה.
        </p>
        {unmapped && (
          <div className="abroad-table-wrap">
            <table className="abroad-table">
              <thead>
                <tr>
                  <th scope="col">כותרת</th>
                  <th scope="col" className="num">קבצים</th>
                </tr>
              </thead>
              <tbody>
                {unmapped.map((u) => (
                  <tr key={u.header}>
                    <th scope="row">{u.header}</th>
                    <td className="num">{fmt(u.files)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
      {schema && (
        <section className="abroad-section">
          <h2>עמודות הטבלה המאוחדת</h2>
          <p className="text-muted text-sm">
            הטבלה <code>over_engagements</code> זמינה גם בקונסולת ה-SQL (/data), יחד עם{" "}
            <code>over_engagement_files</code> — קובץ אחד לכל שורה, עם מפת הכותרות שלו.
          </p>
          <div className="abroad-table-wrap">
            <table className="abroad-table">
              <tbody>
                {schema.columns.map((c) => (
                  <tr key={c.name}>
                    <th scope="row"><code>{c.name}</code></th>
                    <td className="text-muted">{c.type}</td>
                    <td>{c.label}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      )}
    </>
  );
}

export default function EngagementsPage() {
  useDocumentTitle("דוחות התקשרויות");
  const [params, setParams] = useSearchParams();
  const urlTab = params.get("tab") as Tab | null;
  const tab: Tab = urlTab && TABS.some(([t]) => t === urlTab) ? urlTab : "search";
  const [stats, setStats] = useState<EngagementStats | null>(null);
  const [statsErr, setStatsErr] = useState<string | null>(null);

  useEffect(() => {
    engagementsApi.stats().then(setStats).catch((e) => setStatsErr(String(e.message || e)));
  }, []);

  const setTab = (t: Tab) => {
    const p = new URLSearchParams();
    if (t !== "search") p.set("tab", t);
    setParams(p);
  };

  return (
    <div>
      <div className="about-hero">
        <div className="container">
          <h1>דוחות התקשרויות</h1>
          <p className="rationale-hero-sub">
            דוחות ההתקשרויות הרבעוניים של משרדי הממשלה, מאלפי קובצי אקסל בפורמטים שונים, בטבלה אחת:
            מי קיבל כסף, על מה, כמה ובאיזה הליך. כל שורה מקושרת לקובץ המקורי ולשורה שלה בו.
          </p>
        </div>
      </div>

      <div className="abroad-page">
        {statsErr && (
          <div className="about-card">
            <p>{statsErr.includes("503") || statsErr.includes("נטענו") ? "הדוחות עדיין נטענים. הטעינה רצה ברקע, נסו שוב בעוד שעה." : statsErr}</p>
          </div>
        )}
        {stats && (
          <section className="abroad-counts" aria-label="סיכום">
            <div>
              <b>{fmt(stats.latest_rows)}</b>
              <span>התקשרויות (מהדוח האחרון של כל אחת) · {fmt(stats.rows)} הופעות בכל הדוחות</span>
            </div>
            <div><b>{fmt(stats.files_loaded)}</b><span>דוחות שנטענו, מתוך {fmt(stats.files)} קבצים</span></div>
            <div><b>{fmt(stats.publishers)}</b><span>גופים מפרסמים</span></div>
            <div>
              <b>{stats.year_min && stats.year_max ? <bdi dir="ltr">{stats.year_min}–{stats.year_max}</bdi> : "—"}</b>
              <span>
                שנות הדוחות ·{" "}
                <ExtLink href={stats.dataset_url}>גרסה {stats.version_number ?? ""} של המאגר</ExtLink>
              </span>
            </div>
          </section>
        )}

        <div className="eng-tabs" role="tablist">
          {TABS.map(([t, label]) => (
            <button
              key={t}
              type="button"
              role="tab"
              aria-selected={tab === t}
              className={tab === t ? "eng-tab is-active" : "eng-tab"}
              onClick={() => setTab(t)}
            >
              {label}
            </button>
          ))}
        </div>

        {!statsErr && tab === "search" && <SearchTab stats={stats} />}
        {!statsErr && tab === "payments" && <PaymentsTab />}
        {!statsErr && tab === "files" && <FilesTab />}
        {tab === "mapping" && <MappingTab />}

        <p className="text-muted text-sm">
          מקור: <ExtLink href="https://www.gov.il/he/Departments/DynamicCollectors/repository-of-answers?skip=0&Info=1">
            מאגר התשובות ב-gov.il
          </ExtLink>{" "}
          · <ExtLink href={stats?.dataset_url || "https://www.over.org.il/versions/50e48bde-f4db-4f0d-a724-754143791734"}>
            המאגר בגרסאות לעם
          </ExtLink>{" "}
          · נתונים מעובדים. המיפוי עלול לטעות, ולכן כל שורה מציגה גם את הכותרת המקורית שלה.
        </p>
      </div>
    </div>
  );
}
