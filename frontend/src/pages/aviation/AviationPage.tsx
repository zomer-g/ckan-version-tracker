/** תעופה לעם: the shell. The open tab and its filters are in the query string. */
import { useSearchParams } from "react-router-dom";
import { useDocumentTitle } from "../../hooks/useDocumentTitle";
import DocumentsTab from "./DocumentsTab";
import MapTab from "./MapTab";
import NotamsTab from "./NotamsTab";
import SourcesTab from "./SourcesTab";

const TABS = [
  { key: "map", label: "מפה", Tab: MapTab },
  { key: "notams", label: "הודעות NOTAM", Tab: NotamsTab },
  { key: "documents", label: 'מסמכי הפמ"ת', Tab: DocumentsTab },
  { key: "sources", label: "מקורות ובדיקה", Tab: SourcesTab },
];

export default function AviationPage() {
  useDocumentTitle("תעופה בישראל — הודעות NOTAM, אזורים אסורים ונתיבי טיסה");
  const [params, setParams] = useSearchParams();
  const active = TABS.find((t) => t.key === params.get("tab")) ?? TABS[0];
  return (
    <div className="container">
      <h1>תעופה לעם</h1>
      <p>אזורי טיסה, נתיבים, שדות תעופה והודעות NOTAM במקום אחד.</p>
      <p role="note" style={{ background: "var(--tint-bad-bg)", color: "var(--tint-bad-fg)", padding: "0.6rem 0.9rem", borderRadius: "var(--radius)" }}>
        <strong>לא לניווט ולא לתכנון טיסה.</strong> האזורים והנתיבים חולצו אוטומטית ולא אושרו בידי אדם, וייתכנו טעויות וחוסרים.
        הפרסומים הרשמיים של רשות התעופה האזרחית ושל רשות שדות התעופה הם הקובעים.
      </p>
      <div role="tablist" style={{ display: "flex", gap: "0.5rem", flexWrap: "wrap", margin: "1rem 0" }}>
        {TABS.map((t) => (
          <button
            key={t.key} type="button" role="tab" aria-selected={t === active}
            className={t === active ? "btn-primary" : "btn-secondary"}
            onClick={() => setParams({ tab: t.key })}
          >
            {t.label}
          </button>
        ))}
      </div>
      <active.Tab />
    </div>
  );
}
