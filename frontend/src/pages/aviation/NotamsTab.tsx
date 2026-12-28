import { useMemo } from "react";
import { useSearchParams } from "react-router-dom";
import { matches, n, STATUS, useGet, utc, type Notam, type Notams, type NotamStatus } from "./api";

const TONE: Partial<Record<NotamStatus, [string, string]>> = {
  active: ["var(--tint-good-bg)", "var(--tint-good-fg)"],
  overdue: ["var(--tint-bad-bg)", "var(--tint-bad-fg)"],
};

function Item({ r }: { r: Notam }) {
  const [background, color] = TONE[r.status] ?? ["var(--surface-2)", "var(--text)"];
  const height = [r.lower_limit, r.upper_limit].filter(Boolean).join(" – ");
  return (
    <li className="card" style={{ marginBottom: "0.75rem", padding: "0.9rem" }}>
      <div style={{ display: "flex", flexWrap: "wrap", gap: "0.3rem 0.8rem", alignItems: "baseline" }}>
        <strong><bdi>{r.notam_id}</bdi></strong>
        <span style={{ background, color, padding: "0 0.5rem", borderRadius: 4, fontSize: "0.85rem" }}>{STATUS[r.status]}</span>
        <span><bdi>{r.location}</bdi> <bdi>{r.location_name}</bdi></span>
        {r.mentions_drones === "כן" && <span>מזכירה רחפנים</span>}
      </div>
      <div style={{ fontSize: "0.9rem", margin: "0.3rem 0" }}>
        <bdi>{utc(r.valid_from)}</bdi> עד {r.valid_to ? <bdi>{utc(r.valid_to)}</bdi> : "קבוע"}
        {r.estimated_end === "כן" && " (סיום משוער)"} · שעון UTC
        {r.schedule && <> · שעות: <bdi>{r.schedule}</bdi></>}
        {height && <> · גובה: <bdi>{height}</bdi></>}
        {r.refers_to && <> · מחליפה או מבטלת את <bdi>{r.refers_to}</bdi></>}
      </div>
      <p dir="ltr" lang="en" style={{ whiteSpace: "pre-line", textAlign: "left", margin: 0, overflowWrap: "anywhere" }}>{r.text}</p>
    </li>
  );
}

export default function NotamsTab() {
  const [params, setParams] = useSearchParams();
  const { data, failed } = useGet<Notams>("notams");
  const q = params.get("q") ?? "";
  const status = params.get("status") ?? "now";
  const drones = params.get("drones") === "1";
  const limit = Number(params.get("show")) || 50;
  const set = (k: string, v: string) => setParams((p) => {
    if (v) p.set(k, v); else p.delete(k);
    if (k !== "show") p.delete("show");
    return p;
  }, { replace: true });

  const rows = useMemo(() => (data?.rows ?? []).filter((r) =>
    (status === "all" || (status === "now" ? r.status === "active" || r.status === "overdue" : r.status === status))
    && (!drones || r.mentions_drones === "כן")
    && matches(q, r.notam_id, r.location, r.location_name, r.text)), [data, status, drones, q]);

  if (failed) return <p role="alert">ההודעות לא נטענו. רעננו את העמוד בעוד רגע.</p>;
  if (!data) return <p>טוען הודעות…</p>;
  return (
    <>
      <p>
        הודעות מאתר Aeroinfo של רשות שדות התעופה. העדכון האחרון ברשימה נשמר ב-<bdi>{utc(data.changed.replace(" ", "T"))}</bdi> UTC.
        האיסוף תלוי לפעמים באימות ידני, ולכן ייתכנו הפסקות.
      </p>
      <div style={{ display: "flex", flexWrap: "wrap", gap: "0.75rem", alignItems: "end", marginBottom: "1rem" }}>
        <label>חיפוש<br /><input type="search" value={q} placeholder="LLBG, DRONE, C2440/26" onChange={(e) => set("q", e.target.value)} /></label>
        <label>מצב<br />
          <select value={status} onChange={(e) => set("status", e.target.value === "now" ? "" : e.target.value)}>
            <option value="now">בתוקף עכשיו</option>
            <option value="future">עתידיות</option>
            <option value="ended">הסתיימו</option>
            <option value="replaced">הוחלפו או בוטלו</option>
            <option value="all">הכול</option>
          </select>
        </label>
        <label><input type="checkbox" checked={drones} onChange={(e) => set("drones", e.target.checked ? "1" : "")} /> רק הודעות שמזכירות רחפנים</label>
      </div>
      <p aria-live="polite"><strong>{n(rows.length)}</strong> מתוך {n(data.rows.length)} הודעות · <a href={`/versions/${data.dataset_id}`}>המאגר וכל הגרסאות</a></p>
      <ul style={{ listStyle: "none", padding: 0 }}>{rows.slice(0, limit).map((r) => <Item key={r.notam_id} r={r} />)}</ul>
      {rows.length > limit && <button type="button" className="btn-secondary" onClick={() => set("show", String(limit + 50))}>עוד הודעות</button>}
    </>
  );
}
