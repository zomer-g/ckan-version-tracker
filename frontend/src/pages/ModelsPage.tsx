import { useEffect, useState } from "react";
import { Link, useSearchParams } from "react-router-dom";

import { buildingModels, BuildingModelList } from "../api/client";
import BuildingFiles from "../components/BuildingFiles";
import ModelPicture from "../components/ModelPicture";
import ModelFilters, { ActiveFilters, ModelTags } from "../components/ModelFilters";
import { useDocumentTitle } from "../hooks/useDocumentTitle";
import { added, type Chosen, chosenOf, count, type FacetKey, listUrl, withChosen } from "../utils/modelFilters";

// Volume models of buildings, read from the permit plans in the cities'
// building files. Every model has its plan files to download, or says it was built
// without a plan. ?view=plans lists the building files with plans and no model yet. The map מפה לעם
// draws the same models (app/api/building_models.py). The search and the filters are in the
// address, so a filtered list is a link; the filters and their counts come with the list.

const PAGE = 60;
/** The categories a row shows; the place, the year and the file are in its text. */
const ROW_TAGS = ["basis", "system", "use", "permit", "storeys"];

export default function ModelsPage() {
  useDocumentTitle("מודלים של בניינים ותוכניות היתר");
  const [params, setParams] = useSearchParams();
  const city = params.get("city") || "";
  const q = params.get("q") || "";
  const files = params.get("view") === "plans";
  const page = Math.max(1, Number(params.get("page")) || 1);
  const [text, setText] = useState(q);
  const [data, setData] = useState<BuildingModelList | null>(null);
  const [error, setError] = useState(false);
  const asked = chosenOf(params);
  const askedKey = JSON.stringify(asked);
  // An older link has ?city=: which category it is, the server says.
  const chosen: Chosen = city && data ? { ...data.chosen, ...asked } : asked;

  useEffect(() => setText(q), [q]);
  useEffect(() => {
    if (files) return;
    let live = true;
    setError(false);
    buildingModels
      .list({ city, q, filters: JSON.parse(askedKey), limit: PAGE, offset: (page - 1) * PAGE })
      .then((d) => live && setData(d))
      .catch(() => live && setError(true));
    return () => { live = false; };
  }, [city, q, page, files, askedKey]);

  const go = (next: Record<string, string>) => {
    const p = new URLSearchParams(params);
    p.delete("page");
    for (const [k, v] of Object.entries(next)) v ? p.set(k, v) : p.delete(k);
    setParams(p);
  };
  const filter = (c: Chosen) => setParams(withChosen(params, c));
  const clear = () => setParams({});
  const show = (view: string) => setParams({ ...(q && { q }), ...(view && { view }) });
  const all = data?.cities.reduce((a, c) => a + c.n, 0) ?? 0;
  const pages = data ? Math.ceil(data.total / PAGE) : 0;

  return (
    <div className="container mt-3">
      <div className="page-header">
        <h1>מודלים של בניינים ותוכניות היתר</h1>
        <p className="text-muted" style={{ marginTop: "0.35rem", lineHeight: 1.7, maxWidth: "52rem" }}>
          מודלים תלת-ממדיים של בניינים, שנבנו לפי תוכניות ההיתר שבארכיוני הבניין של הערים ושל ועדות התכנון. לכל בניין
          אפשר להוריד את התוכניות ואת המודל. זה מודל נפח לפי התוכנית ולא מדידה של מה שנבנה, וייתכנו
          בו טעויות. חלק מהבניינים ביישובי העוטף נבנו בלי תוכנית, וזה כתוב בדף שלהם. יש כאן
          גם <Link to="/projects/models?use=bridge">גשרים ומחלפים</Link>, לפי תוכניות ממבא״ת. את כל המודלים רואים גם ב<a href="https://omap.org.il/?bm=on:1" target="_blank"
          rel="noopener noreferrer">מפה לעם<span className="sr-only"> (נפתח בחלון חדש)</span></a>.
        </p>
      </div>

      <nav className="flex mb-2" aria-label="מה להציג" style={{ gap: "0.5rem", flexWrap: "wrap" }}>
        <button type="button" className={files ? "btn-secondary" : "btn-primary"} aria-pressed={!files}
          onClick={() => show("")}>מודלים של בניינים</button>
        <button type="button" className={files ? "btn-primary" : "btn-secondary"} aria-pressed={files}
          onClick={() => show("plans")}>תוכניות של בניינים שעוד אין להם מודל</button>
      </nav>

      <form className="flex mb-2" role="search" style={{ gap: "0.5rem", alignItems: "end", flexWrap: "wrap" }}
        onSubmit={(e) => { e.preventDefault(); go({ q: text.trim() }); }}>
        <label className="text-sm" style={{ display: "grid", gap: "0.25rem", flex: "1 1 14rem" }}>
          {files ? "שם הבניין או מספר תיק" : "שם, כתובת, מספר תיק, ועדה, או גוש וחלקה"}
          <input type="search" value={text} maxLength={100} onChange={(e) => setText(e.target.value)} />
        </label>
        <button className="btn-primary" type="submit">חיפוש</button>
      </form>

      {files && <BuildingFiles city={city} q={q} page={page} onCity={(c) => go({ city: c })} onPage={(n) => go({ page: String(n) })} />}
      {!files && error && <p role="alert">הרשימה לא נטענה. נסו שוב בעוד רגע.</p>}
      {!files && !error && !data && <p className="text-muted" aria-live="polite">טוען…</p>}
      {!files && data && !error && (
        <>
          <ModelFilters facets={data.facets} chosen={chosen} onChange={filter} />
          <ActiveFilters facets={data.facets} chosen={chosen} q={q} onChange={filter} onClear={clear} onClearSearch={() => go({ q: "" })} />
          <p className="text-sm text-muted" role="status" style={{ margin: "0.75rem 0" }}>
            {data.total === 0 ? (all ? "אין מודלים שמתאימים לכל מה שנבחר." : "עדיין אין כאן מודלים.")
              : data.total === 1 ? "נמצא מודל אחד" : `${data.total.toLocaleString("he-IL")} מודלים`}
          </p>
          {data.total === 0 && all > 0 && (
            <div className="card" style={{ padding: "1rem" }}>
              <p style={{ marginTop: 0 }}>
                {q && count(chosen) ? "אפשר להסיר חלק מהסינון, או לחפש במילה אחרת." : q ? "אפשר לחפש במילה אחת, או במספר התיק בלבד." : "אפשר להסיר חלק מהסינון."}
              </p>
              <button type="button" className="btn-primary" onClick={clear}>הצגת כל המודלים</button>
            </div>
          )}
          <ul style={{ listStyle: "none", padding: 0, margin: "0.75rem 0", display: "grid", gap: "0.6rem",
            gridTemplateColumns: "repeat(auto-fill, minmax(min(100%, 17rem), 1fr))" }}>
            {data.items.map((m) => (
              <li key={m.id} className="card" style={{ padding: "0.8rem 1rem" }}>
                <Link to={`/projects/models/${m.id}`} tabIndex={-1} aria-hidden="true"><ModelPicture sketch={m.sketch} /></Link>
                <Link to={`/projects/models/${m.id}`} style={{ fontWeight: 600 }}>{m.name}</Link>
                <div className="text-sm text-muted" style={{ marginTop: "0.3rem" }}>
                  {m.place_name}{m.tik && <>, {m.tags.some((t) => t.facet === "system" && t.value === "mavat") ? "תוכנית" : "תיק"} <bdi>{m.tik}</bdi></>}
                  {m.year ? `, ${m.year}` : ""}
                  {" · "}
                  {m.no_plan ? "נבנה בלי תוכנית" : m.plans === 0 ? "בלי קובץ תוכנית" : m.plans === 1 ? "תוכנית אחת" : `${m.plans} תוכניות`}
                </div>
                <ModelTags tags={m.tags} only={ROW_TAGS}
                  to={(t) => listUrl(withChosen(params, added(chosen, t.facet as FacetKey, t.value)))} />
              </li>
            ))}
          </ul>
          {pages > 1 && (
            <nav className="flex" aria-label="עמודי הרשימה" style={{ gap: "0.75rem", alignItems: "center", justifyContent: "center" }}>
              <button type="button" disabled={page <= 1} onClick={() => go({ page: String(page - 1) })}>הקודם</button>
              <span className="text-sm">עמוד {page} מתוך {pages}</span>
              <button type="button" disabled={page >= pages} onClick={() => go({ page: String(page + 1) })}>הבא</button>
            </nav>
          )}
        </>
      )}
    </div>
  );
}
