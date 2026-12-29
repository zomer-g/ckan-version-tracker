/**
 * פשיעה לעם: the shell. Each tab is a file of its own. All state lives in
 * the query string, so a tab reads and writes only its own parameters.
 */
import { useDocumentTitle } from "../../hooks/useDocumentTitle";
import { CopyButton } from "./Answer";
import CrimeHead, { VIEWS } from "./CrimeHead";
import { chosenNames, useCrime, useFilter, type PoliceOptions } from "./police";
import { CRIME_CSS } from "./styles";
import MapTab from "./MapTab";
import TrendTab from "./TrendTab";
import CompareTab from "./CompareTab";
import OutcomesTab from "./OutcomesTab";
import TableTab from "./TableTab";
import SourcesTab from "./SourcesTab";

const TABS: Record<(typeof VIEWS)[number]["key"], React.ComponentType> = {
  map: MapTab, trend: TrendTab, compare: CompareTab, outcomes: OutcomesTab, table: TableTab, sources: SourcesTab,
};

const TITLE = "נתוני פשיעה לפי יישוב — מפה, מגמה והשוואה"; // Keep in sync with CRIME_TITLE in app/services/seo.py.

export default function CrimePage() {
  const { filter, params } = useFilter();
  const options = useCrime<PoliceOptions>("police").data;
  const active = VIEWS.find((t) => t.key === params.get("tab")) ?? VIEWS[0];
  const Tab = TABS[active.key];

  const { place, offence } = chosenNames(options, filter);
  const about = ["map", "trend", "table"].includes(active.key) ? [place, offence].filter(Boolean).join(", ") : "";
  useDocumentTitle(about ? `${about}: ${active.label}, פשיעה לעם` : params.get("tab") ? `${active.label}, פשיעה לעם` : TITLE);

  return (
    <div className="container crime-page">
      <style>{CRIME_CSS}</style>
      <CrimeHead main active={active.key} />
      <div style={{ display: "flex", flexWrap: "wrap", gap: "0 1.5rem", margin: "0.5rem 0 0.7rem" }}>
        <p style={{ margin: 0 }}>
          <strong>אלה נתוני אכיפה, לא מדד לפשיעה.</strong> הם סופרים תיקי חקירה של המשטרה.
        </p>
        <CopyButton label="העתקת קישור לתצוגה הזאת" text={() => window.location.href} />
      </div>
      <Tab />
    </div>
  );
}
