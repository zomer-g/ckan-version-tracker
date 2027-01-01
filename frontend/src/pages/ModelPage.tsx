import { useEffect, useState } from "react";
import { Link, useParams } from "react-router-dom";

import { buildingModels, BuildingModelDetail } from "../api/client";
import BuildingModelView from "../components/BuildingModelView";
import { ModelTags } from "../components/ModelFilters";
import { isMavat } from "../utils/modelFilters";
import ModelPlans from "../components/ModelPlans";
import { useDocumentTitle } from "../hooks/useDocumentTitle";

// One building: its model, the plans it was read from (always to download) and
// its file in the official archive.

const REPORT_EMAIL = "guy@z-g.co.il";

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

  const mavat = isMavat(m.source_url);
  const bridge = m.model.f.some((f) => f.k === "deck");
  const top = Math.max(...m.model.f.map((f) => f.t));

  return (
    <div className="container mt-3" style={{ maxWidth: "60rem" }}>
      <nav aria-label="מיקום באתר" className="text-sm">
        <Link to="/projects/models">{bridge ? "מודלים של בניינים וגשרים" : "מודלים של בניינים"}</Link>{" › "}
        <Link to={`/projects/models?place=${m.place}`}>{m.place_name}</Link>
      </nav>
      <div className="page-header">
        <h1>{m.name}</h1>
        <p className="text-muted">
          {m.place_name}{m.tik && <>, {mavat ? "תוכנית" : "תיק"} <bdi>{m.tik}</bdi></>}{m.year ? `, שנת ${m.year}` : ""}.{" "}
          {bridge ? "הנקודה הגבוהה בגשר לפי התוכנית:" : m.no_plan ? "גובה הבניין, לפי הערכה:" : "גובה הבניין לפי התוכנית:"}{" "}
          {top.toLocaleString("he-IL", { maximumFractionDigits: 1 })} מטר מעל {bridge ? "הקרקע הנמוכה ביותר שמתחתיו" : m.no_plan ? "הקרקע" : "קו האפס שלה"}.
        </p>
        <ModelTags tags={m.tags} to={(t) => `/projects/models?${t.facet}=${t.value}`} />
      </div>

      <BuildingModelView floors={m.model.f} name={m.name} />
      {m.no_plan ? <p><strong>{m.note}</strong></p> : <p className="text-sm text-muted">{m.note}</p>}
      <div className="flex" style={{ gap: "0.75rem", flexWrap: "wrap", alignItems: "center" }}>
        <a href={m.geojson_url} download rel="nofollow" className="btn-primary"
          style={{ display: "inline-flex", alignItems: "center", padding: "0.5rem 1.1rem", textDecoration: "none" }}>
          הורדת המודל (GeoJSON)
        </a>
        <a href={bridge ? `https://omap.org.il/#map=16/${m.lat}/${m.lng}/0/60` : `https://omap.org.il/?bm=on:1#map=17.5/${m.lat}/${m.lng}/0/50`} target="_blank" rel="noopener noreferrer">
          {bridge ? "הגשר במפה לעם, עם המרווח מעל כל כביש שמתחתיו" : "הבניין במפה לעם"}<span className="sr-only"> (נפתח בחלון חדש)</span>
        </a>
      </div>

      {m.parcels.length > 0 && (
        <p>
          {bridge ? "הגשר עובר מעל" : "הבניין עומד על"}{" "}
          {m.parcels.map((p, i) => (
            <span key={p.parcel_key}>{i > 0 && ", "}
              <Link to={p.nadlan_url}>גוש {p.gush} חלקה {p.helka}</Link></span>
          ))}. שם גם הכתובות, העסקאות וכל המידע על החלקה, בנדל"ן לעם.
        </p>
      )}

      <h2 style={{ marginTop: "1.75rem" }}>{m.no_plan ? "המקורות" : "התוכניות"}</h2>
      {!m.no_plan && <ModelPlans plans={m.plans} missing={m.missing_plan} />}
      <p>
        מקור: <a href={m.source_url} target="_blank" rel="noopener noreferrer">
          {mavat ? "מינהל התכנון" : m.archive}, {m.no_plan ? "מפת הוועדה" : <>{mavat ? "תוכנית" : "תיק"} <bdi>{m.tik}</bdi></>}
          <span className="sr-only"> (נפתח בחלון חדש)</span></a>
      </p>
      {/* The address is written out too: a mailto link does nothing where no mail program is set. */}
      <p>
        <a href={`mailto:${REPORT_EMAIL}?subject=${encodeURIComponent(`טעות במודל ${bridge ? "גשר" : "בניין"}: ${m.name} (${m.id})`)}`}>
          דיווח על טעות או בקשת הסרה</a>, במייל אל <bdi style={{ whiteSpace: "nowrap" }}>{REPORT_EMAIL}</bdi>
      </p>
    </div>
  );
}
