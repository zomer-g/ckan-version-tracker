/**
 * GovMap layers that left GovMap's catalog, and where they most likely went.
 *
 * The removal is a fact: the catalog was read and the layer id was not in it
 * (app/services/govmap_layer_index.py). The successor is NOT: it is matched
 * from names alone (same technical name, WFS name, or the same caption from
 * the same publisher), so wherever it is shown it is labelled "הערכה".
 *
 *   • GovmapLayerRemovedNotice — the dataset page of a tracked GovMap layer.
 *   • GovmapRemovedLayersPanel — the GovMap source page: every layer out now.
 */
import { useEffect, useState } from "react";
import { Link } from "react-router-dom";
import { publicApi, GovmapRemovedLayer } from "../api/client";

function formatDate(iso: string | null | undefined): string | null {
  if (!iso) return null;
  const d = new Date(iso);
  if (isNaN(d.getTime())) return null;
  const p = (n: number) => String(n).padStart(2, "0");
  return `${p(d.getDate())}.${p(d.getMonth() + 1)}.${d.getFullYear()}`;
}

/** The layer id a GovMap dataset tracks: its config, else ``lay=`` in its URL. */
export function govmapLayerIdOf(
  sourceType: string | null | undefined,
  sourceUrl: string | null | undefined,
  scraperConfig?: Record<string, unknown> | null,
): string | null {
  if (sourceType !== "govmap") return null;
  const fromCfg = scraperConfig?.["layer_id"];
  if (fromCfg != null && /^\d+$/.test(String(fromCfg))) return String(fromCfg);
  const m = /[?&]lay=(\d+)(?:$|[^0-9])/.exec(sourceUrl || "");
  return m ? m[1] : null;
}

const MATCH_LABEL: Record<string, string> = {
  technical_name: "אותו שם טכני",
  wfs_name: "אותו שם שירות (WFS)",
  caption: "אותו שם ואותו גוף מפרסם",
};

function basisParts(basis: string | null): { kind: string; match: string } | null {
  if (!basis) return null;
  const [kind, match] = basis.split(":");
  return { kind, match: MATCH_LABEL[match] ?? match };
}

export function EstimateTag() {
  return (
    <span
      title="ההתאמה נעשתה לפי שמות בלבד ואינה ודאית"
      style={{
        display: "inline-block",
        fontSize: "0.7rem",
        fontWeight: 700,
        padding: "0.05rem 0.45rem",
        borderRadius: 999,
        border: "1px dashed currentColor",
        marginInlineStart: "0.35rem",
        whiteSpace: "nowrap",
      }}
    >
      הערכה
    </span>
  );
}

function LayerLink({ id, caption, datasetId }: { id: string; caption: string | null; datasetId: string | null }) {
  return (
    <>
      «{caption || `שכבה ${id}`}»{" "}
      (<a href={`https://www.govmap.gov.il/?lay=${encodeURIComponent(id)}`} target="_blank" rel="noopener noreferrer">
        {id} ב-GovMap
      </a>
      {datasetId && (
        <>
          {" · "}
          <Link to={`/versions/${datasetId}`}>במעקב כאן</Link>
        </>
      )}
      )
    </>
  );
}

function SuccessorText({ l }: { l: GovmapRemovedLayer }) {
  const b = basisParts(l.successor_basis);
  if (!l.successor_id || !b) {
    return <span className="text-muted">לא נמצאה בקטלוג שכבה שמחליפה אותה.</span>;
  }
  const link = <LayerLink id={l.successor_id} caption={l.successor_caption} datasetId={l.successor_dataset_id} />;
  return (
    <span>
      {b.kind === "republished" ? (
        <>ככל הנראה פורסמה מחדש במזהה חדש: {link}</>
      ) : (
        <>ככל הנראה כפילות: שכבה באותו שם נשארה בקטלוג: {link}</>
      )}
      <EstimateTag />
      <span className="text-muted" style={{ display: "block", fontSize: "0.8em" }}>
        בסיס ההתאמה: {b.match}
        {b.kind === "republished" && l.successor_first_seen_at
          ? `; השכבה הופיעה בקטלוג ב-${formatDate(l.successor_first_seen_at)}`
          : ""}
        .
      </span>
    </span>
  );
}

/** Dataset page: "this layer left GovMap's catalog", with the estimate. */
export function GovmapLayerRemovedNotice({ layerId }: { layerId: string | null }) {
  const [layer, setLayer] = useState<GovmapRemovedLayer | null>(null);

  useEffect(() => {
    setLayer(null);
    if (!layerId) return;
    let live = true;
    publicApi
      .govmapRemovedLayers(layerId)
      .then((r) => live && setLayer(r.layers.find((l) => l.layer_id === layerId) ?? null))
      .catch(() => {});
    return () => {
      live = false;
    };
  }, [layerId]);

  if (!layer) return null;
  const since = formatDate(layer.removed_at);
  return (
    <div
      role="status"
      style={{
        marginTop: "0.6rem",
        padding: "0.6rem 0.85rem",
        borderRadius: 8,
        background: "var(--tint-note-bg)",
        border: "1px solid var(--tint-note-bd)",
        color: "var(--tint-note-fg)",
        fontSize: "0.85rem",
        lineHeight: 1.6,
        maxWidth: "46rem",
      }}
    >
      <strong style={{ display: "block", marginBottom: "0.15rem" }}>
        השכבה ירדה מקטלוג השכבות של GovMap{since ? ` — זוהה ב-${since}` : ""}
      </strong>
      <SuccessorText l={layer} />
    </div>
  );
}

/** GovMap source page: every layer out of the catalog now. */
export function GovmapRemovedLayersPanel() {
  const [layers, setLayers] = useState<GovmapRemovedLayer[] | null>(null);

  useEffect(() => {
    publicApi
      .govmapRemovedLayers()
      .then((r) => setLayers(r.layers))
      .catch(() => setLayers([]));
  }, []);

  if (!layers || layers.length === 0) return null;
  const republished = layers.filter((l) => l.successor_basis?.startsWith("republished")).length;
  const parallel = layers.filter((l) => l.successor_basis?.startsWith("parallel")).length;
  const none = layers.length - republished - parallel;

  return (
    <section className="card" style={{ marginBottom: "1.25rem" }} aria-labelledby="govmap-removed-h">
      <h2 id="govmap-removed-h" style={{ fontSize: "1.1rem", margin: "0 0 0.4rem" }}>
        שכבות שירדו מקטלוג GovMap
      </h2>
      <p className="text-sm" style={{ margin: "0 0 0.6rem", lineHeight: 1.6 }}>
        {layers.length} שכבות שהיו בקטלוג ואינן בו היום. לפי הערכה מבוססת שמות, {republished} מהן
        פורסמו מחדש במזהה חדש, ל-{parallel} נשארה שכבה באותו שם, ול-{none} לא נמצא תחליף.
        <EstimateTag />
      </p>
      <p className="text-muted text-sm" style={{ margin: "0 0 0.75rem", lineHeight: 1.6 }}>
        הירידה מהקטלוג היא עובדה שנמדדה בקריאת הקטלוג. השכבה המחליפה היא הערכה: היא נקבעת לפי
        שם טכני, שם שירות או שם זהה מאותו גוף מפרסם, ואינה מאושרת על ידי GovMap.
      </p>
      <div style={{ overflowX: "auto" }}>
        <table className="table" style={{ width: "100%", fontSize: "0.85rem" }}>
          <thead>
            <tr>
              <th>ירדה</th>
              <th>שכבה</th>
              <th>גוף מפרסם</th>
              <th>מה קרה לה</th>
            </tr>
          </thead>
          <tbody>
            {layers.map((l) => (
              <tr key={l.layer_id}>
                <td style={{ whiteSpace: "nowrap" }}>{formatDate(l.removed_at) ?? "—"}</td>
                <td>
                  <LayerLink id={l.layer_id} caption={l.caption} datasetId={l.dataset_id} />
                </td>
                <td>{l.publisher ?? "—"}</td>
                <td>
                  <SuccessorText l={l} />
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>
  );
}
