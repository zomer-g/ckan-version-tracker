import { useEffect, useState } from "react";
import { Link, useSearchParams } from "react-router-dom";

import { buildingModels, BuildingModelList } from "../api/client";
import BuildingFiles from "../components/BuildingFiles";
import { useDocumentTitle } from "../hooks/useDocumentTitle";

// Volume models of buildings, read from the permit plans in the cities'
// building files. Every model has its plan files to download, or says it was built
// without a plan. ?view=plans lists the building files with plans and no model yet. The map מפה לעם
// draws the same models (app/api/building_models.py).

const PAGE = 60;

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

  useEffect(() => setText(q), [q]);
  useEffect(() => {
    if (files) return;
    let live = true;
    setError(false);
    buildingModels
      .list({ city, q, limit: PAGE, offset: (page - 1) * PAGE })
      .then((d) => live && setData(d))
      .catch(() => live && setError(true));
    return () => { live = false; };
  }, [city, q, page, files]);

  const go = (next: Record<string, string>) => {
    const p = new URLSearchParams(params);
    p.delete("page");
    for (const [k, v] of Object.entries(next)) v ? p.set(k, v) : p.delete(k);
    setParams(p);
  };
  const all = data?.cities.reduce((a, c) => a + c.n, 0) ?? 0;
  // A link to a whole committee's area (negev, hof-ashkelon) keeps its own line in the list.
  const places = data ? [...data.places, ...data.cities.filter((c) => c.id === city && !data.places.some((p) => p.id === city))] : [];
  const pages = data ? Math.ceil(data.total / PAGE) : 0;

  return (
    <div className="container mt-3">
      <div className="page-header">
        <h1>מודלים של בניינים ותוכניות היתר</h1>
        <p className="text-muted" style={{ marginTop: "0.35rem", lineHeight: 1.7, maxWidth: "52rem" }}>
          מודלים תלת-ממדיים של בניינים, שנבנו לפי תוכניות ההיתר שבארכיוני הבניין של הערים ושל ועדות התכנון. לכל בניין
          אפשר להוריד את התוכניות ואת המודל. זה מודל נפח לפי התוכנית ולא מדידה של מה שנבנה, וייתכנו
          בו טעויות. חלק מהבניינים ביישובי העוטף נבנו בלי תוכנית, וזה כתוב בדף שלהם. את כל המודלים רואים גם ב<a href="https://omap.org.il/?bm=on:1" target="_blank"
          rel="noopener noreferrer">מפה לעם<span className="sr-only"> (נפתח בחלון חדש)</span></a>.
        </p>
      </div>

      <nav className="flex mb-2" aria-label="מה להציג" style={{ gap: "0.5rem", flexWrap: "wrap" }}>
        <button type="button" className={files ? "btn-secondary" : "btn-primary"} aria-pressed={!files}
          onClick={() => go({ view: "", city: "" })}>מודלים של בניינים</button>
        <button type="button" className={files ? "btn-primary" : "btn-secondary"} aria-pressed={files}
          onClick={() => go({ view: "plans", city: "" })}>תוכניות של בניינים שעוד אין להם מודל</button>
      </nav>

      <form className="flex mb-2" role="search" style={{ gap: "0.5rem", alignItems: "end", flexWrap: "wrap" }}
        onSubmit={(e) => { e.preventDefault(); go({ q: text.trim() }); }}>
        {!files && <label className="text-sm" style={{ display: "grid", gap: "0.25rem" }}>
          עיר או יישוב
          <select value={city} onChange={(e) => go({ city: e.target.value })}>
            <option value="">כל המקומות{all ? ` (${all.toLocaleString("he-IL")})` : ""}</option>
            {places.map((c) => <option key={c.id} value={c.id}>{c.name} ({c.n.toLocaleString("he-IL")})</option>)}
          </select>
        </label>}
        <label className="text-sm" style={{ display: "grid", gap: "0.25rem", flex: "1 1 14rem" }}>
          שם הבניין או מספר תיק
          <input type="search" value={text} maxLength={100} onChange={(e) => setText(e.target.value)} />
        </label>
        <button className="btn-primary" type="submit">חיפוש</button>
      </form>

      {files && <BuildingFiles city={city} q={q} page={page} onCity={(c) => go({ city: c })} onPage={(n) => go({ page: String(n) })} />}
      {!files && error && <p role="alert">הרשימה לא נטענה. נסו שוב בעוד רגע.</p>}
      {!files && !error && !data && <p className="text-muted" aria-live="polite">טוען…</p>}
      {!files && data && !error && (
        <>
          <p className="text-sm text-muted" aria-live="polite">
            {data.total === 0 ? (all ? "לא נמצאו בניינים מתאימים." : "עדיין אין כאן מודלים.")
              : data.total === 1 ? "נמצא בניין אחד" : `${data.total.toLocaleString("he-IL")} בניינים`}
          </p>
          <ul style={{ listStyle: "none", padding: 0, margin: "0.75rem 0", display: "grid", gap: "0.6rem",
            gridTemplateColumns: "repeat(auto-fill, minmax(min(100%, 17rem), 1fr))" }}>
            {data.items.map((m) => (
              <li key={m.id} className="card" style={{ padding: "0.8rem 1rem" }}>
                <Link to={`/projects/models/${m.id}`} style={{ fontWeight: 600 }}>{m.name}</Link>
                <div className="text-sm text-muted" style={{ marginTop: "0.3rem" }}>
                  {m.place_name}{m.tik && <>, תיק <bdi>{m.tik}</bdi></>}
                  {m.year ? `, ${m.year}` : ""}
                  {" · "}
                  {m.no_plan ? "נבנה בלי תוכנית" : m.plans === 0 ? "בלי קובץ תוכנית" : m.plans === 1 ? "תוכנית אחת" : `${m.plans} תוכניות`}
                </div>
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
