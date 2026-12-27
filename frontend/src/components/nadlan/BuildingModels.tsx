/**
 * The 3D models of the buildings on a parcel (/projects/models): the model
 * itself, the permit plans it was read from, each to download, and the way to
 * the building's own page. A campus holds dozens on one parcel, so one is shown
 * at a time and the outlines are fetched only for that one.
 */
import { useEffect, useState } from "react";
import { Link } from "react-router-dom";

import { buildingModels, type BuildingFloor, type NadlanBuildingModel } from "../../api/client";
import { modelOptions, modelSummary, planFiles } from "../../utils/buildingModelNames";
import BuildingModelView from "../BuildingModelView";
import ModelPlans from "../ModelPlans";
import NadlanTile, { Ltr } from "./NadlanTile";

export function BuildingModelPicker({ models }: { models: NadlanBuildingModel[] }) {
  // The building under the clicked point comes first, so it is the one shown.
  const [id, setId] = useState(models[0].id);
  const m = models.find((x) => x.id === id) ?? models[0];
  const [got, setGot] = useState<{ id: string; floors: BuildingFloor[] | null } | null>(null);

  useEffect(() => {
    let cancelled = false;
    buildingModels.get(m.id)
      .then((d) => { if (!cancelled) setGot({ id: m.id, floors: d.model.f }); })
      .catch(() => { if (!cancelled) setGot({ id: m.id, floors: null }); });
    return () => { cancelled = true; };
  }, [m.id]);
  const now = got?.id === m.id ? got : null;

  return (
    <div>
      {models.length > 1 && (
        <label className="text-sm" style={{ display: "flex", gap: "0.6rem", alignItems: "center", marginBottom: "0.6rem", flexWrap: "wrap" }}>
          בניין ({models.length} בחלקה)
          <select value={m.id} onChange={(e) => setId(e.target.value)} style={{ flex: "1 1 14rem", minWidth: 0 }}>
            {modelOptions(models).map((x) => <option key={x.id} value={x.id}>{x.label}</option>)}
          </select>
        </label>
      )}
      {now?.floors ? <BuildingModelView key={m.id} floors={now.floors} name={m.name} height="min(24rem, 55vh)" />
        : <p className="text-sm text-muted" role="status">{now ? "המודל לא נטען. נסו שוב בעוד רגע." : "טוען את המודל…"}</p>}
      {m.no_plan ? <p><strong>{m.note}</strong></p> : <>
        <p className="text-sm text-muted">{m.note}</p>
        <h5 style={{ margin: "0.9rem 0 0.5rem", fontSize: "0.95rem" }}>התוכניות שלפיהן נבנה</h5>
        <ModelPlans plans={m.plans} missing={m.missing_plan} />
      </>}
      <div className="flex text-sm" style={{ gap: "0.4rem 1rem", flexWrap: "wrap", marginTop: "0.8rem" }}>
        <Link to={`/projects/models/${m.id}`}>עמוד הבניין</Link>
        <a href={`/api/building-models/${m.id}/geojson`} download rel="nofollow">הורדת המודל (GeoJSON)</a>
        <a href={m.source_url} target="_blank" rel="noopener noreferrer">
          מקור: {m.archive}{m.no_plan ? " (מפת הוועדה)" : <>, <bdi>{m.tik}</bdi></>}<span className="sr-only"> (נפתח בחלון חדש)</span>
        </a>
      </div>
    </div>
  );
}

/** The parcel card's tile; open from the start on the property being read. */
export default function BuildingModelsTile({ models, opened }: { models: NadlanBuildingModel[]; opened: boolean }) {
  const [open, setOpen] = useState(opened);
  useEffect(() => { if (opened) setOpen(true); }, [opened]);
  const files = planFiles(models);
  return (
    <NadlanTile
      title={models.length > 1 ? "מודלים תלת-ממדיים של הבניינים" : "מודל תלת-ממדי של הבניין"}
      badge={<Ltr>{models.length.toLocaleString("he-IL")}</Ltr>}
      label="מודלים של בניינים, לפי תוכניות ההיתר"
      open={open}
      onToggle={() => setOpen(!open)}
      expandLabel="המודל והתוכניות"
      detail={<BuildingModelPicker models={models} />}
    >
      <div className="nadlan-tile-clamp">{modelSummary(models)}</div>
      <div className="text-muted">{files === 0 ? "נבנה בלי תוכנית" : files === 1 ? "קובץ תוכנית אחד להורדה" : `${files.toLocaleString("he-IL")} קובצי תוכנית להורדה`}</div>
    </NadlanTile>
  );
}
