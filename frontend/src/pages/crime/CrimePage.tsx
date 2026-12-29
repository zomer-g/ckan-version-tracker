/**
 * פשיעה לעם: the shell. Each tab is a file of its own, owned by one stage, and
 * shows up here once that file says `ready = true`. All state lives in the
 * query string, so a tab reads and writes only its own parameters.
 */
import { useRef } from "react";
import { Link } from "react-router-dom";
import { useDocumentTitle } from "../../hooks/useDocumentTitle";
import { CopyButton } from "./Answer";
import { chosenNames, useCrime, useFilter, type PoliceOptions } from "./police";
import { CRIME_CSS } from "./styles";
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

const TITLE = "נתוני פשיעה לפי יישוב — מפה, מגמה והשוואה"; // Keep in sync with CRIME_TITLE in app/services/seo.py.

export default function CrimePage() {
  const { filter, params, patch } = useFilter();
  const options = useCrime<PoliceOptions>("police").data;
  const buttons = useRef<Record<string, HTMLButtonElement | null>>({});
  const tabs = ALL.filter((t) => t.ready);
  const active = tabs.find((t) => t.key === params.get("tab")) ?? tabs[0];

  const { place, offence } = chosenNames(options, filter);
  const about = ["map", "trend", "table"].includes(active.key) ? [place, offence].filter(Boolean).join(", ") : "";
  useDocumentTitle(about ? `${about}: ${active.label}, פשיעה לעם` : params.get("tab") ? `${active.label}, פשיעה לעם` : TITLE);

  // Arrows move between the tabs, Enter opens one: each tab loads its own data.
  const move = (e: React.KeyboardEvent, i: number) => {
    const to = { ArrowLeft: i + 1, ArrowRight: i - 1, Home: 0, End: tabs.length - 1 }[e.key];
    if (to === undefined) return;
    e.preventDefault();
    buttons.current[tabs[(to + tabs.length) % tabs.length].key]?.focus();
  };

  return (
    <div className="container crime-page">
      <style>{CRIME_CSS}</style>
      <div className="crime-head">
        <h1>פשיעה לעם</h1>
        <div role="tablist" aria-label="תצוגות" className="crime-tabs">
          {tabs.map((t, i) => (
            <button
              key={t.key} type="button" role="tab" id={`crime-tab-${t.key}`} aria-selected={t.key === active.key}
              aria-controls={t.key === active.key ? "crime-panel" : undefined} tabIndex={t.key === active.key ? 0 : -1}
              ref={(el) => { buttons.current[t.key] = el; }} onKeyDown={(e) => move(e, i)}
              className={t.key === active.key ? "btn-primary" : "btn-secondary"}
              onClick={() => patch({ tab: t.key }, true)}
            >
              {t.label}
            </button>
          ))}
        </div>
      </div>
      <div style={{ display: "flex", flexWrap: "wrap", gap: "0 1.5rem", margin: "0.5rem 0 0.7rem" }}>
        <p style={{ margin: 0 }}>
          <strong>אלה נתוני אכיפה, לא מדד לפשיעה.</strong> הם סופרים תיקי חקירה של המשטרה.{" "}
          <Link to="/projects/crime/enforcement">מה ההבדל</Link> · <Link to="/projects/crime/guide">תיעוד הנתונים</Link>
        </p>
        <CopyButton label="העתקת קישור לתצוגה הזאת" text={() => window.location.href} />
      </div>
      <div role="tabpanel" id="crime-panel" aria-labelledby={`crime-tab-${active.key}`}><active.Tab /></div>
    </div>
  );
}
