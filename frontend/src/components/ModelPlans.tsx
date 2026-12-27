import type { BuildingPlanFile } from "../api/client";

const size = (n: number) =>
  n >= 1e6 ? `${(n / 1e6).toLocaleString("he-IL", { maximumFractionDigits: 1 })} מ"ב` : `${Math.ceil(n / 1e3)} ק"ב`;

function pagesText(p: number[] | null, total: number | null): string {
  if (total === 1) return "";
  if (!p?.length) return "העמוד שממנו נקרא המודל לא רשום";
  return p.length === 1 ? `המודל נקרא מעמוד ${p[0]}` : `המודל נקרא מעמודים ${p.join(", ")}`;
}

/** The plan files a building model was read from, each to download. `modelled`: false for files no model was read from. */
export default function ModelPlans({ plans, missing, modelled = true }: { plans: BuildingPlanFile[]; missing: string | null; modelled?: boolean }) {
  if (!plans.length)
    return <p>אין כאן קובץ תוכנית לבניין הזה{missing ? `: ${missing}` : ""}. אפשר לחפש אותו בתיק הבניין בארכיון.</p>;
  return (
    <ul style={{ listStyle: "none", margin: 0, padding: 0, display: "grid", gap: "0.6rem" }}>
      {plans.map((p) => (
        <li key={p.id} className="card" style={{ padding: "0.8rem 1rem", display: "flex", flexWrap: "wrap", gap: "0.5rem 1rem", justifyContent: "space-between", alignItems: "center" }}>
          <div>
            <strong>{p.name || "תוכנית"}</strong>
            <div className="text-sm text-muted">
              {[p.doc_no && `מסמך ${p.doc_no}`, p.doc_date, p.role, modelled && pagesText(p.used_pages, p.pages)].filter(Boolean).join(" · ")}
            </div>
            {/^dwfx?$/.test(p.ext) && <div className="text-sm text-muted">קובץ שרטוט של Autodesk. נפתח באתר Autodesk Viewer או בתוכנה Design Review.</div>}
          </div>
          <a href={p.download_url} className="btn-secondary" rel="nofollow"
            style={{ display: "inline-flex", alignItems: "center", padding: "0.4rem 1rem", textDecoration: "none" }}>
            הורדה ({p.ext.toUpperCase()}, {size(p.size)})<span className="sr-only"> של {p.name || "התוכנית"}{p.doc_no ? `, מסמך ${p.doc_no}` : ""}</span>
          </a>
        </li>
      ))}
    </ul>
  );
}
