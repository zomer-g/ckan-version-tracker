/** The published rows, one per offence, under the same filter. */
import {
  apiQuery, Failed, FilterBar, Ltr, num, PoliceNotes, tidy, useCrime, useFilter, WithOptions,
  type PoliceOptions, type Shown,
} from "./police";
import Answer from "./Answer";

export const ready = true;

interface Row {
  id: string; year: number; quarter: number; yeshuv: string | null; municipal: string | null;
  station: string | null; area_kod: number | null; grp: string; typ: string | null; withheld: string[];
}
interface SearchAnswer { rows_total: number; rows_in_download: number; cases: Shown; data: Row[]; csv_max: number }

const PAGE = 50;
const LAST_OFFSET = 100_000;   // what the API pages to; past it, the download

export default function TableTab() {
  return <WithOptions>{(o) => <View options={o} />}</WithOptions>;
}

function View({ options }: { options: PoliceOptions }) {
  const { filter, params, patch } = useFilter();
  const offset = Math.max(0, Number(params.get("offset")) || 0);
  const { data, error, loading, retry } = useCrime<SearchAnswer>(`search?${apiQuery(filter, { limit: PAGE, offset })}`);
  const go = (o: number) => patch({ offset: o > 0 ? String(o) : null });

  return (
    <section aria-label="שורות המקור">
      <FilterBar options={options} />
      <Answer options={options} filter={filter} />
      {error && <Failed text={error} retry={retry} />}
      {data && (
        <>
          <p style={{ margin: "0 0 0.6rem" }}>
            <strong><Ltr>{num(data.rows_total)}</Ltr></strong> שורות, <Ltr>{data.cases.label}</Ltr> תיקים. כל שורה היא עבירה אחת בתיק.
          </p>
          <p style={{ margin: "0 0 0.6rem" }}>
            <a className="btn-secondary" style={{ display: "inline-block", padding: "0.6rem 1rem" }}
              href={`/api/crime/search.csv?${apiQuery(filter)}`} download>הורדת השורות כ-CSV</a>
            {data.rows_in_download > data.csv_max && (
              <span className="text-muted" style={{ fontSize: "0.85rem", marginInlineStart: "0.6rem" }}>
                הקובץ מוגבל ל-<Ltr>{num(data.csv_max)}</Ltr> שורות. הקבצים המלאים בהמשך העמוד.
              </span>
            )}
          </p>
          <div className="scroll-region" tabIndex={0} role="region" aria-label="שורות העבירות" style={{ overflowX: "auto", opacity: loading ? 0.6 : 1 }}>
            <table className="crime-table" style={{ minWidth: 860, width: "100%", fontSize: "0.88rem" }}>
              <thead><tr>
                {["תקופה", "יישוב או רשות", "תחנה", "אזור סטטיסטי", "קבוצת עבירות", "סוג עבירה", "תיק"].map((h) => <th key={h} scope="col">{h}</th>)}
              </tr></thead>
              <tbody>
                {data.data.map((r, i) => (
                  <tr key={`${r.id}-${i}`}>
                    <td style={{ whiteSpace: "nowrap" }}>רבעון {r.quarter}, {r.year}</td>
                    <td>{r.yeshuv ?? r.municipal ?? "לא צוין"}</td>
                    <td>{r.station ?? "לא צוין"}</td>
                    <td>{r.withheld.includes("area") ? <Withheld /> : r.area_kod ? <Ltr>{r.area_kod}</Ltr> : "לא צוין"}</td>
                    <td>{r.grp}</td>
                    <td>{r.withheld.includes("type") ? <Withheld /> : r.typ && tidy(r.typ)}</td>
                    <td title={r.id}><Ltr><code>{r.id.slice(0, 8)}</code></Ltr></td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          {data.data.length === 0 && <p>אין שורות שמתאימות לסינון.</p>}
          <nav aria-label="דפדוף" style={{ display: "flex", gap: "0.6rem", alignItems: "center", flexWrap: "wrap", marginTop: "0.6rem" }}>
            <button type="button" className="btn-secondary" disabled={offset === 0} onClick={() => go(offset - PAGE)}>הקודם</button>
            <span>{data.data.length > 0 && <><Ltr>{num(offset + 1)}</Ltr> עד <Ltr>{num(offset + data.data.length)}</Ltr></>}</span>
            <button type="button" className="btn-secondary"
              disabled={offset + PAGE >= data.rows_total || offset + PAGE > LAST_OFFSET} onClick={() => go(offset + PAGE)}>הבא</button>
          </nav>
        </>
      )}
      {!data && !error && <p role="status">טוען…</p>}

      <h2 style={{ fontSize: "1.05rem", margin: "1.4rem 0 0.4rem" }}>הקבצים המלאים, לפי שנה</h2>
      <ul style={{ margin: 0, paddingInlineStart: "1.1rem", lineHeight: 1.9 }}>
        {options.years.map((y) => (
          <li key={y.year}>
            {y.dataset_id ? <a href={`/versions/${y.dataset_id}`}><Ltr>{y.year}</Ltr></a> : <Ltr>{y.year}</Ltr>}
            : <Ltr>{num(y.rows)}</Ltr> שורות, <Ltr>{num(y.cases)}</Ltr> תיקים. ל-<Ltr>{num(y.cases_without_area)}</Ltr> תיקים אין אזור סטטיסטי.
          </li>
        ))}
      </ul>
      <PoliceNotes options={options}>
        <li>&quot;לא מוצג כאן&quot;: אזור סטטיסטי מוצג רק בארבע קבוצות עבירה, ובעבירות נגד אדם לא מוצג סוג העבירה. בקובץ להורדה השורות מלאות.</li>
        <li>בקובץ להורדה הקודים הם ללא אפסים מובילים, ולכל קבוצה וסוג עבירה יש כתיב אחד.</li>
      </PoliceNotes>
    </section>
  );
}

function Withheld() {
  return <span className="text-muted">לא מוצג כאן</span>;
}
