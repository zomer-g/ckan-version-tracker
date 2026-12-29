/**
 * פשיעה לעם: the shell. Each tab is a file of its own. All state lives in
 * the query string, so a tab reads and writes only its own parameters.
 */
import { useSearchParams } from "react-router-dom";
import { useDocumentTitle } from "../../hooks/useDocumentTitle";
import CrimeHead from "./CrimeHead";
import MapTab from "./MapTab";
import TrendTab from "./TrendTab";
import CompareTab from "./CompareTab";
import OutcomesTab from "./OutcomesTab";
import TableTab from "./TableTab";
import SourcesTab from "./SourcesTab";

/** Denser than the site's 44px controls where there is a mouse; a touch screen keeps 44px. */
const CSS = `
  .crime-filters { display: flex; flex-wrap: wrap; gap: 0.5rem 0.6rem; align-items: end }
  .crime-filters > * { flex: 1 1 8.4rem; margin: 0; font-size: 0.8rem }
  .crime-filters > .crime-years { flex-basis: 11rem }
  @media (max-width: 640px) {
    .crime-page .crime-time button { padding-inline: 0.7rem }
  }
  @media (hover: hover) and (pointer: fine) {
    .crime-page .crime-time button { min-height: 36px; padding-block: 0.25rem }
    .crime-page .crime-filters :is(select, input), .crime-page .crime-time select { min-height: 36px !important; height: 36px }
  }`;

/** Keyed as in CrimeHead, which holds the labels and the order. */
const TABS: Record<string, React.ComponentType> = {
  map: MapTab, trend: TrendTab, compare: CompareTab, outcomes: OutcomesTab, table: TableTab, sources: SourcesTab,
};

export default function CrimePage() {
  useDocumentTitle("נתוני פשיעה לפי יישוב — מפה, מגמה והשוואה");
  const [params] = useSearchParams();
  const asked = params.get("tab") ?? "";
  const active = Object.keys(TABS).includes(asked) ? asked : "map";
  const Tab = TABS[active];

  return (
    <div className="container crime-page">
      <style>{CSS}</style>
      <CrimeHead main active={active} />
      <p style={{ margin: "0.5rem 0 0.7rem" }}>
        <strong>אלה נתוני אכיפה, לא מדד לפשיעה.</strong> הם סופרים תיקים שהמשטרה פתחה.
      </p>
      <Tab />
    </div>
  );
}
