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

/** Denser than the site's 44px controls where there is a mouse; a touch screen keeps 44px. */
const CSS = `
  .crime-head { display: flex; flex-wrap: wrap; align-items: center; gap: 0.4rem 1.5rem; margin-top: 0.5rem }
  .crime-head h1 { margin: 0; font-size: 1.6rem }
  .crime-tabs { display: flex; flex-wrap: wrap; gap: 0.35rem }
  .crime-filters { display: flex; flex-wrap: wrap; gap: 0.5rem 0.6rem; align-items: end }
  .crime-filters > * { flex: 1 1 8.4rem; margin: 0; font-size: 0.8rem }
  .crime-filters > .crime-years { flex-basis: 11rem }
  @media (max-width: 640px) {
    .crime-page :is(.crime-tabs, .crime-time) button { padding-inline: 0.7rem }
  }
  @media (hover: hover) and (pointer: fine) {
    .crime-page :is(.crime-tabs, .crime-time) button { min-height: 36px; padding-block: 0.25rem }
    .crime-page .crime-filters :is(select, input), .crime-page .crime-time select { min-height: 36px !important; height: 36px }
  }`;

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
    <div className="container crime-page">
      <style>{CSS}</style>
      <div className="crime-head">
        <h1>פשיעה לעם</h1>
        {active && (
          <div role="tablist" className="crime-tabs">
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
        )}
      </div>
      <p style={{ margin: "0.5rem 0 0.7rem" }}>
        <strong>אלה נתוני אכיפה, לא מדד לפשיעה.</strong> הם סופרים תיקים שהמשטרה פתחה.{" "}
        <Link to="/projects/crime/enforcement">מה ההבדל</Link> · <Link to="/projects/crime/guide">תיעוד הנתונים</Link>
      </p>
      {active ? <active.Tab /> : <p>העמוד בבנייה.</p>}
    </div>
  );
}
