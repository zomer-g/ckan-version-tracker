/**
 * The head shared by every page of פשיעה לעם: the project's name and its tabs.
 * The first tabs are views of /projects/crime (`?tab=`); the last two are pages
 * with an address of their own, so links to them and search results keep working.
 * All are links that carry the query string along, so the chosen place and
 * offence are still there after a look at the documentation.
 */
import { Link, useLocation } from "react-router-dom";

/** Denser than the site's 44px controls where there is a mouse; a touch screen keeps 44px. */
const CSS = `
  .crime-head { display: flex; flex-wrap: wrap; align-items: center; gap: 0.4rem 1.5rem; margin-top: 0.5rem }
  .crime-head :is(h1, .crime-name) { margin: 0; font-size: 1.6rem; font-weight: 700 }
  .crime-tabs { display: flex; flex-wrap: wrap; gap: 0.35rem }
  .crime-tabs a { display: inline-flex; align-items: center; min-height: 44px; padding: 0.25rem 1.25rem; font-size: 0.875rem; font-weight: 500; text-decoration: none }
  @media (max-width: 640px) { .crime-tabs a { padding-inline: 0.7rem } }
  @media (hover: hover) and (pointer: fine) { .crime-tabs a { min-height: 36px } }`;

const HOME = "/projects/crime";
export const VIEWS = [
  { key: "map", label: "מפה" },
  { key: "trend", label: "מגמה" },
  { key: "compare", label: "השוואה" },
  { key: "outcomes", label: "אחרי התיק" },
  { key: "victims", label: "נפגעי עבירה" },
  { key: "severe", label: "אלימות קשה" },
  { key: "table", label: "טבלה" },
  { key: "sources", label: "מקורות" },
] as const;
const PAGES = [
  { key: "enforcement", label: "פשיעה או אכיפה" },
  { key: "guide", label: "תיעוד הנתונים" },
];

/** `active`: the key of the open tab. `main`: the project's name is this page's h1. */
export default function CrimeHead({ active, main }: { active: string; main?: boolean }) {
  const { search } = useLocation();
  const view = (key: string) => {
    const p = new URLSearchParams(search);
    p.set("tab", key);
    return `${HOME}?${p}`;
  };
  const tab = (key: string, label: string, to: string) => (
    <Link key={key} to={to} aria-current={key === active ? "page" : undefined}
      className={key === active ? "btn-primary" : "btn-secondary"}>{label}</Link>
  );
  return (
    <div className="crime-head">
      <style>{CSS}</style>
      {main ? <h1>פשיעה לעם</h1> : <div className="crime-name">פשיעה לעם</div>}
      <nav className="crime-tabs" aria-label="לשוניות פשיעה לעם">
        {VIEWS.map((t) => tab(t.key, t.label, view(t.key)))}
        {PAGES.map((t) => tab(t.key, t.label, `${HOME}/${t.key}${search}`))}
      </nav>
    </div>
  );
}
