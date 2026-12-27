import { useState } from "react";
import { Link } from "react-router-dom";

import type { BuildingModelTag, ModelFacet } from "../api/client";
import { type Chosen, type FacetKey, count, toggled } from "../utils/modelFilters";

/** The category that is always in sight; the others open with a button. */
const FIRST = "basis";

function Values({ facet, chosen, onChange }: { facet: ModelFacet; chosen: Chosen; onChange: (c: Chosen) => void }) {
  const key = facet.id as FacetKey;
  return (
    <div role="group" aria-labelledby={`facet-${facet.id}`} className="model-facet">
      <h3 id={`facet-${facet.id}`}>{facet.name}</h3>
      <div className="model-chips">
        {facet.values.map((v) => {
          const on = !!chosen[key]?.includes(v.id);
          return (
            <button key={v.id} type="button" className="model-chip" aria-pressed={on} disabled={!v.n && !on}
              onClick={() => onChange(toggled(chosen, key, v.id))}>
              {v.name} <span className="model-chip-n">{v.n.toLocaleString("he-IL")}</span>
            </button>
          );
        })}
      </div>
    </div>
  );
}

export default function ModelFilters({ facets, chosen, onChange }: {
  facets: ModelFacet[]; chosen: Chosen; onChange: (c: Chosen) => void;
}) {
  const [open, setOpen] = useState(false);
  const first = facets.find((f) => f.id === FIRST);
  const rest = facets.filter((f) => f.id !== FIRST && f.values.length > 0);
  const hidden = count({ ...chosen, [FIRST]: [] });
  return (
    <section aria-label="סינון המודלים" className="model-filters">
      {first && <Values facet={first} chosen={chosen} onChange={onChange} />}
      {first?.values.some((v) => v.id === "no_plan") && (
        <p className="text-sm text-muted" style={{ margin: 0 }}>
          מודל שנבנה לא לפי תוכנית היתר: לא מצאנו תוכנית מתאימה. זה לא אומר שלבניין אין היתר.
        </p>
      )}
      <button type="button" className="btn-secondary" aria-expanded={open} aria-controls="model-more-filters"
        onClick={() => setOpen(!open)}>
        {open ? "פחות סינון" : "עוד סינון: יישוב, ועדה, שימוש, שנה ועוד"}{!open && hidden > 0 ? `. נבחרו: ${hidden}` : ""}
      </button>
      <div id="model-more-filters" hidden={!open}>
        {rest.map((f) => <Values key={f.id} facet={f} chosen={chosen} onChange={onChange} />)}
      </div>
    </section>
  );
}

/** What is chosen now, each to take off, and all of it together. */
export function ActiveFilters({ facets, chosen, q, onChange, onClear, onClearSearch }: {
  facets: ModelFacet[]; chosen: Chosen; q: string; onChange: (c: Chosen) => void; onClear: () => void; onClearSearch: () => void;
}) {
  if (!count(chosen) && !q) return null;
  const on = facets.flatMap((f) => f.values.filter((v) => chosen[f.id as FacetKey]?.includes(v.id)).map((v) => ({ f, v })));
  return (
    <div className="model-chips" role="group" aria-label="הסינון הפעיל">
      {q && <button type="button" className="model-chip" aria-label={`הסרת החיפוש ${q}`} onClick={onClearSearch}>
        חיפוש: <bdi>{q}</bdi> <span aria-hidden="true">×</span></button>}
      {on.map(({ f, v }) => (
        <button key={`${f.id} ${v.id}`} type="button" className="model-chip" aria-label={`הסרת הסינון ${f.name}: ${v.name}`}
          onClick={() => onChange(toggled(chosen, f.id as FacetKey, v.id))}>
          {v.name} <span aria-hidden="true">×</span>
        </button>
      ))}
      <button type="button" className="btn-secondary" onClick={onClear}>ניקוי הכול</button>
    </div>
  );
}

/** The model's categories, each a link to the list of all the models like it. */
export function ModelTags({ tags, to, only }: {
  tags: BuildingModelTag[]; to: (t: BuildingModelTag) => string; only?: readonly string[];
}) {
  const shown = only ? tags.filter((t) => only.includes(t.facet)) : tags;
  if (!shown.length) return null;
  return (
    <ul className="model-tags" aria-label="תגיות">
      {shown.map((t) => (
        <li key={`${t.facet} ${t.value}`}>
          <Link to={to(t)} className="tag-chip" title={t.facet_name}>
            <span className="sr-only">{t.facet_name}: </span>{t.label}</Link>
        </li>
      ))}
    </ul>
  );
}
