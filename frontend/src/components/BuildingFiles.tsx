import { useEffect, useState } from "react";

import { buildingModels, type BuildingFileList } from "../api/client";
import ModelPlans from "./ModelPlans";

const PAGE = 30;

/** Building files whose plans are kept here and that have no model yet. */
export default function BuildingFiles({ city, q, page, onCity, onPage }: {
  city: string; q: string; page: number; onCity: (c: string) => void; onPage: (n: number) => void;
}) {
  const [data, setData] = useState<BuildingFileList | null>(null);
  const [error, setError] = useState(false);

  useEffect(() => {
    let live = true;
    setError(false);
    buildingModels.files({ city, q, limit: PAGE, offset: (page - 1) * PAGE })
      .then((d) => live && setData(d))
      .catch(() => live && setError(true));
    return () => { live = false; };
  }, [city, q, page]);

  if (error) return <p role="alert">הרשימה לא נטענה. נסו שוב בעוד רגע.</p>;
  if (!data) return <p className="text-muted" aria-live="polite">טוען…</p>;
  const all = data.places.reduce((a, p) => a + p.n, 0);
  const pages = Math.ceil(data.total / PAGE);
  return (
    <>
      <label className="text-sm" style={{ display: "inline-grid", gap: "0.25rem" }}>
        עיר או יישוב
        <select value={city} onChange={(e) => onCity(e.target.value)}>
          <option value="">כל המקומות{all ? ` (${all.toLocaleString("he-IL")})` : ""}</option>
          {city && !data.places.some((p) => p.id === city) && <option value={city}>המקום שנבחר (0)</option>}
          {data.places.map((p) => <option key={p.id} value={p.id}>{p.name} ({p.n.toLocaleString("he-IL")})</option>)}
        </select>
      </label>
      <p className="text-sm text-muted" aria-live="polite">
        {data.total === 0 ? (all ? "לא נמצאו תיקי בניין מתאימים." : "עדיין אין כאן תוכניות.")
          : data.total === 1 ? "נמצא תיק בניין אחד" : `${data.total.toLocaleString("he-IL")} תיקי בניין`}
      </p>
      <ul style={{ listStyle: "none", padding: 0, margin: "0.75rem 0", display: "grid", gap: "0.6rem" }}>
        {data.items.map((f) => (
          <li key={`${f.city} ${f.tik}`} className="card" style={{ padding: "0.8rem 1rem" }}>
            <h2 style={{ fontSize: "1rem", margin: 0 }}>{f.name}</h2>
            <p className="text-sm text-muted" style={{ margin: "0.3rem 0 0" }}>
              {f.place_name}
              {f.gush ? `, גוש ${f.gush}${f.helka ? ` חלקה ${f.helka}` : ""}` : ""}
              {" · "}
              <a href={f.source_url} target="_blank" rel="noopener noreferrer">
                {f.archive}, תיק <bdi>{f.tik}</bdi><span className="sr-only"> (נפתח בחלון חדש)</span></a>
            </p>
            <details style={{ marginTop: "0.5rem" }}>
              <summary>{f.plans.length === 1 ? "תוכנית אחת להורדה" : `${f.plans.length} תוכניות להורדה`}
                <span className="sr-only"> של {f.name}</span></summary>
              <div style={{ marginTop: "0.6rem" }}><ModelPlans plans={f.plans} missing={null} modelled={false} /></div>
            </details>
          </li>
        ))}
      </ul>
      {pages > 1 && (
        <nav className="flex" aria-label="עמודי הרשימה" style={{ gap: "0.75rem", alignItems: "center", justifyContent: "center" }}>
          <button type="button" disabled={page <= 1} onClick={() => onPage(page - 1)}>הקודם</button>
          <span className="text-sm">עמוד {page} מתוך {pages}</span>
          <button type="button" disabled={page >= pages} onClick={() => onPage(page + 1)}>הבא</button>
        </nav>
      )}
    </>
  );
}
