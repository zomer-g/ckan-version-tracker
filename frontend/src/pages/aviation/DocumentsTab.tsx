import { useMemo } from "react";
import { useSearchParams } from "react-router-dom";
import { matches, n, useGet, type Doc, type Docs } from "./api";

const size = (b: string) => (Number(b) ? `${(Number(b) / 1e6).toLocaleString("he-IL", { maximumFractionDigits: 1 })} MB` : "");
const day = (d: string) => /^\d{4}-\d\d-\d\d$/.test(d) ? d.split("-").reverse().join(".") : d;

export default function DocumentsTab() {
  const [params, setParams] = useSearchParams();
  const { data, failed } = useGet<Docs>("documents");
  const q = params.get("q") ?? "";
  const groups = useMemo(() => {
    const out = new Map<string, Doc[]>();
    for (const d of data?.rows ?? []) {
      if (!matches(q, d.chapter, d.section, d.code, d.title)) continue;
      out.set(d.chapter, [...(out.get(d.chapter) ?? []), d]);
    }
    for (const rows of out.values()) {
      rows.sort((a, b) => b.effective.localeCompare(a.effective) || a.section.localeCompare(b.section, "he")
        || a.code.localeCompare(b.code, "he") || a.title.localeCompare(b.title, "he"));
    }
    // The current chapters first, the past updates last.
    return [...out].sort(([a], [b]) => Number(a === "עדכונים") - Number(b === "עדכונים") || a.localeCompare(b, "he"));
  }, [data, q]);

  if (failed) return <p role="alert">רשימת המסמכים לא נטענה. רעננו את העמוד בעוד רגע.</p>;
  if (!data) return <p>טוען מסמכים…</p>;
  return (
    <>
      <p>
        קובצי הפמ"ת (פרסום מידע תעופתי) הפנים-ארצי של רשות התעופה האזרחית: {n(data.rows.length)} קבצים.{" "}
        <a href={`/versions/${data.dataset_id}`}>המאגר, הגרסאות והעותקים השמורים</a>
      </p>
      <label>חיפוש מסמך<br />
        <input type="search" value={q} placeholder="הרצליה, א-17, מפה" onChange={(e) => setParams((p) => {
          if (e.target.value) p.set("q", e.target.value); else p.delete("q");
          return p;
        }, { replace: true })} />
      </label>
      {groups.length === 0 && <p>לא נמצאו מסמכים.</p>}
      {groups.map(([chapter, rows]) => (
        <details key={`${chapter}:${q !== ""}`} open={q !== ""} style={{ margin: "0.8rem 0" }}>
          <summary><strong>{chapter}</strong> ({n(rows.length)})</summary>
          <ul>
            {rows.map((d) => (
              <li key={d.url + d.title}>
                {d.section && <>{d.section} · </>}
                {/^https:\/\//.test(d.url) ? <a href={d.url} target="_blank" rel="noopener noreferrer">{d.title}<span className="sr-only"> (נפתח בחלון חדש)</span></a> : d.title}
                <small> {[d.format, size(d.bytes), d.effective && `בתוקף מ-${day(d.effective)}`, d.available === "לא" && "כבר לא באתר הרשות"].filter(Boolean).join(" · ")}</small>
              </li>
            ))}
          </ul>
        </details>
      ))}
    </>
  );
}
