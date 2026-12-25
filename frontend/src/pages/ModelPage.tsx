import { useEffect, useState } from "react";
import { Link, useParams } from "react-router-dom";

import { buildingModels, BuildingModelDetail } from "../api/client";
import BuildingModelView from "../components/BuildingModelView";
import { useDocumentTitle } from "../hooks/useDocumentTitle";
import { modelGeoJSON } from "../utils/buildingModelDraw";

// One building: its model, the plans it was read from (always to download) and
// its file in the official archive.

const size = (n: number) =>
  n >= 1e6 ? `${(n / 1e6).toLocaleString("he-IL", { maximumFractionDigits: 1 })} מ"ב` : `${Math.ceil(n / 1e3)} ק"ב`;

function pagesText(p: number[] | null, total: number | null): string {
  if (total === 1) return "";
  if (!p?.length) return "העמוד שממנו נקרא המודל לא רשום";
  return p.length === 1 ? `המודל נקרא מעמוד ${p[0]}` : `המודל נקרא מעמודים ${p.join(", ")}`;
}

export default function ModelPage() {
  const { modelId = "" } = useParams();
  const [m, setM] = useState<BuildingModelDetail | null>(null);
  const [error, setError] = useState<"" | "missing" | "failed">("");
  useDocumentTitle(m ? m.name : "מודל של בניין");

  useEffect(() => {
    let live = true;
    setM(null);
    setError("");
    buildingModels.get(modelId)
      .then((d) => live && setM(d))
      .catch((e) => live && setError(e?.message === "אין כאן מודל בכתובת הזו." ? "missing" : "failed"));
    return () => { live = false; };
  }, [modelId]);

  if (error)
    return (
      <div className="container mt-3">
        <h1>{error === "missing" ? "הבניין לא נמצא" : "העמוד לא נטען"}</h1>
        <p role="alert">{error === "missing" ? "אין כאן מודל בכתובת הזו." : "נסו שוב בעוד רגע."}{" "}
          <Link to="/projects/models">לכל הבניינים</Link></p>
      </div>
    );
  if (!m) return <div className="container mt-3"><p className="text-muted" aria-live="polite">טוען…</p></div>;

  const saveModel = () => {
    const a = document.createElement("a");
    a.href = URL.createObjectURL(new Blob([JSON.stringify(modelGeoJSON(m.model, m.source_url))], { type: "application/geo+json" }));
    a.download = `${m.id}.geojson`;
    a.click();
    setTimeout(() => URL.revokeObjectURL(a.href), 30000);
  };
  const top = Math.max(...m.model.f.map((f) => f.t));

  return (
    <div className="container mt-3" style={{ maxWidth: "60rem" }}>
      <nav aria-label="מיקום באתר" className="text-sm">
        <Link to="/projects/models">מודלים של בניינים</Link>{" › "}
        <Link to={`/projects/models?city=${m.city}`}>{m.city_name}</Link>
      </nav>
      <div className="page-header">
        <h1>{m.name}</h1>
        <p className="text-muted">
          {m.city_name}, תיק <bdi>{m.tik}</bdi>{m.year ? `, שנת ${m.year}` : ""}. גובה הבניין לפי התוכנית:{" "}
          {top.toLocaleString("he-IL", { maximumFractionDigits: 1 })} מטר מעל קו האפס שלה.
        </p>
      </div>

      <BuildingModelView floors={m.model.f} name={m.name} />
      <p className="text-sm text-muted">מודל נפח לפי תוכנית הבניין, לא מדידה של מה שנבנה. ייתכנו טעויות.</p>
      <div className="flex" style={{ gap: "0.75rem", flexWrap: "wrap", alignItems: "center" }}>
        <button type="button" className="btn-primary" onClick={saveModel}>הורדת המודל (GeoJSON)</button>
        <a href={`https://omap.org.il/?bm=on:1#map=17.5/${m.lat}/${m.lng}/0/50`} target="_blank" rel="noopener noreferrer">
          הבניין במפה לעם<span className="sr-only"> (נפתח בחלון חדש)</span>
        </a>
      </div>

      <h2 style={{ marginTop: "1.75rem" }}>התוכניות</h2>
      {m.plans.length === 0 && (
        <p>אין כאן קובץ תוכנית לבניין הזה{m.missing_plan ? `: ${m.missing_plan}` : ""}. אפשר לחפש אותו בתיק הבניין בארכיון.</p>
      )}
      <ul style={{ listStyle: "none", padding: 0, display: "grid", gap: "0.6rem" }}>
        {m.plans.map((p) => (
          <li key={p.id} className="card" style={{ padding: "0.8rem 1rem", display: "flex", flexWrap: "wrap", gap: "0.5rem 1rem", justifyContent: "space-between", alignItems: "center" }}>
            <div>
              <strong>{p.name || "תוכנית"}</strong>
              <div className="text-sm text-muted">
                {[p.doc_no && `מסמך ${p.doc_no}`, p.doc_date, p.role, pagesText(p.used_pages, p.pages)].filter(Boolean).join(" · ")}
              </div>
            </div>
            <a href={p.download_url} className="btn-secondary" rel="nofollow"
              style={{ display: "inline-flex", alignItems: "center", padding: "0.4rem 1rem", textDecoration: "none" }}>
              הורדה ({p.ext.toUpperCase()}, {size(p.size)})<span className="sr-only"> של {p.name || "התוכנית"}{p.doc_no ? `, מסמך ${p.doc_no}` : ""}</span>
            </a>
          </li>
        ))}
      </ul>
      <p>
        מקור: <a href={m.source_url} target="_blank" rel="noopener noreferrer">
          {m.model.url && m.city === "jerusalem" ? "מינהל התכנון" : m.archive}, {m.model.url && m.city === "jerusalem" ? "תוכנית" : "תיק"} <bdi>{m.tik}</bdi>
          <span className="sr-only"> (נפתח בחלון חדש)</span></a>
      </p>
    </div>
  );
}
