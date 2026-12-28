/**
 * פשיעה לעם: the shell. Each tab is a file of its own, owned by one stage, and
 * shows up here once that file says `ready = true`. All state lives in the
 * query string, so a tab reads and writes only its own parameters.
 */
import { Link, useSearchParams } from "react-router-dom";
import { useDocumentTitle } from "../../hooks/useDocumentTitle";
import MapTab, { ready as mapReady } from "./MapTab";
import TrendTab, { ready as trendReady } from "./TrendTab";
import CompareTab, { ready as compareReady } from "./CompareTab";
import OutcomesTab, { ready as outcomesReady } from "./OutcomesTab";
import TableTab, { ready as tableReady } from "./TableTab";
import SourcesTab, { ready as sourcesReady } from "./SourcesTab";

const ALL = [
  { key: "map", label: "מפה", ready: mapReady, Tab: MapTab },
  { key: "trend", label: "מגמה", ready: trendReady, Tab: TrendTab },
  { key: "compare", label: "השוואה", ready: compareReady, Tab: CompareTab },
  { key: "outcomes", label: "אחרי התיק", ready: outcomesReady, Tab: OutcomesTab },
  { key: "table", label: "טבלה", ready: tableReady, Tab: TableTab },
  { key: "sources", label: "מקורות", ready: sourcesReady, Tab: SourcesTab },
];

export default function CrimePage() {
  useDocumentTitle("נתוני פשיעה לפי יישוב — מפה, מגמה והשוואה");
  const [params, setParams] = useSearchParams();
  const tabs = ALL.filter((t) => t.ready);
  const active = tabs.find((t) => t.key === params.get("tab")) ?? tabs[0];

  return (
    <div className="container">
      <h1>פשיעה לעם</h1>
      <p>תיקי חקירה שנפתחו, לא כלל העבירות. המספרים תלויים גם בנכונות לדווח ובפעילות המשטרה. <Link to="/projects/crime/guide">תיעוד: המקורות, העיבוד והמגבלות</Link></p>
      {active ? (
        <>
          <div role="tablist" style={{ display: "flex", gap: "0.5rem", flexWrap: "wrap", marginBottom: "1rem" }}>
            {tabs.map((t) => (
              <button
                key={t.key} type="button" role="tab" aria-selected={t.key === active.key}
                className={t.key === active.key ? "btn-primary" : "btn-secondary"}
                onClick={() => setParams((p) => { p.set("tab", t.key); return p; })}
              >
                {t.label}
              </button>
            ))}
          </div>
          <active.Tab />
        </>
      ) : <p>העמוד בבנייה.</p>}
    </div>
  );
}
