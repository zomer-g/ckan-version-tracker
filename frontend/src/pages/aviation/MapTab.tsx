/** The map: which layers are on is in the address (`on=`), so a view can be sent. */
import { lazy, Suspense, useEffect, useMemo, useState } from "react";
import { useSearchParams } from "react-router-dom";
import { get, n, useGet, type AreaFile, type LayerIndex, type Notams } from "./api";

const AviationMap = lazy(() => import("./AviationMap"));

export const COLORS: Record<string, string> = {
  notams: "#C2410C", restricted_areas: "#B91C1C", drone_prohibited_areas: "#A21CAF",
  drone_flying_areas: "#15803D", nature_areas: "#4D7C0F", lla_drone_activities: "#0F766E",
  airfields: "#111827", helipads: "#6D28D9", runways: "#374151", offshore_rigs: "#92400E",
  published_lines: "#BE123C", control_zones: "#1D4ED8", tma: "#0369A1", fir: "#475569",
  cvfr_points: "#0E7490", cvfr_routes: "#0891B2", light_aviation_points: "#B45309",
  light_aviation_routes: "#D97706", ifr_points: "#4338CA", ifr_routes: "#6366F1",
  herzliya_height: "#9F1239", herzliya_noise: "#7E22CE", natbag_height: "#BE185D", natbag_limits: "#C026D3", natbag_noise: "#5B21B6",
};
const PLANS = "מגבלות בנייה ורעש סביב שדות";
const GROUPS: [string, string[]][] = [
  ["מגבלות", ["restricted_areas", "nature_areas", "offshore_rigs", "published_lines"]],
  ["רחפנים", ["drone_prohibited_areas", "drone_flying_areas", "lla_drone_activities"]],
  ["שדות ומנחתים", ["airfields", "helipads", "runways"]],
  ["מרחב אווירי", ["control_zones", "tma", "fir"]],
  [PLANS, ["herzliya_height", "herzliya_noise", "natbag_height", "natbag_limits", "natbag_noise"]],
  ["נתיבים ונקודות", ["cvfr_routes", "cvfr_points", "light_aviation_routes", "light_aviation_points", "ifr_routes", "ifr_points"]],
];
const FIRST = ["notams", "restricted_areas", "airfields"];

export default function MapTab() {
  const [params, setParams] = useSearchParams();
  const index = useGet<LayerIndex>("layers");
  const notams = useGet<Notams>("notams");
  const [files, setFiles] = useState<Record<string, AreaFile>>({});
  const [failed, setFailed] = useState<string[]>([]);
  const raw = params.get("on");
  const on = useMemo(() => (raw === null ? FIRST : raw.split(",").filter(Boolean)), [raw]);
  const layers = useMemo(() => new Map(index.data?.layers.map((l) => [l.key, l])), [index.data]);

  useEffect(() => {
    let live = true;
    for (const key of on) {
      if (key === "notams" || !layers.has(key)) continue;
      get<AreaFile>(`layers/${key}.geojson`).then(
        (f) => {
          if (!live) return;
          setFiles((old) => (old[key] ? old : { ...old, [key]: f }));
          setFailed((old) => old.filter((k) => k !== key));
        },
        () => live && setFailed((old) => (old.includes(key) ? old : [...old, key])));
    }
    return () => { live = false; };
  }, [on, layers]);

  const live = useMemo(() => (notams.data?.rows ?? []).filter(
    (r) => r.geometry && (r.status === "active" || r.status === "overdue")), [notams.data]);
  const shown = useMemo(() => [...layers.keys()].filter((k) => on.includes(k) && files[k])
    .map((key) => ({ key, color: COLORS[key], file: files[key] })), [layers, on, files]);

  function toggle(key: string) {
    setParams((p) => {
      p.set("on", (on.includes(key) ? on.filter((k) => k !== key) : [...on, key]).join(","));
      return p;
    }, { replace: true });
  }
  const box = (key: string, label: string, count: string) => (
    <label key={key} style={{ display: "flex", gap: "0.45rem", alignItems: "baseline", padding: "0.2rem 0" }}>
      <input type="checkbox" checked={on.includes(key)} onChange={() => toggle(key)} />
      <span aria-hidden="true" style={{ width: 11, height: 11, borderRadius: 3, background: COLORS[key], flex: "none", border: "1px solid var(--border)" }} />
      <span>{label} <small style={{ opacity: 0.75 }}>({count})</small></span>
    </label>
  );

  return (
    <div style={{ display: "flex", flexWrap: "wrap", gap: "1rem", alignItems: "flex-start" }}>
      <div style={{ flex: "3 1 420px", minWidth: 0 }}>
        <Suspense fallback={<p>טוען מפה…</p>}>
          <AviationMap layers={shown} notams={on.includes("notams") ? live : []} notamColor={COLORS.notams} />
        </Suspense>
        <p style={{ fontSize: "0.88rem" }}>
          לחיצה על אזור, נתיב או נקודה מציגה פרטים, מצב הבדיקה וקישור למסמך המקור. קו מקווקו: הרשומה דורשת בדיקה.
          גבולות שמורות הטבע מעוגלים ל-10 מטר לצורך התצוגה.
        </p>
      </div>
      <div style={{ flex: "1 1 260px", maxWidth: 340 }}>
        <h2 style={{ fontSize: "1.05rem", marginTop: 0 }}>שכבות</h2>
        {notams.failed ? <p role="alert">הודעות NOTAM לא נטענו.</p>
          : box("notams", "הודעות NOTAM בתוקף עם מיקום", notams.data ? n(live.length) : "…")}
        {index.failed && <p role="alert">רשימת השכבות לא נטענה. רעננו את העמוד.</p>}
        {index.data && GROUPS.map(([title, keys]) => (
          <fieldset key={title} style={{ border: 0, padding: 0, margin: "0.7rem 0 0" }}>
            <legend style={{ fontWeight: 600, padding: 0 }}>{title}</legend>
            {keys.map((k) => layers.get(k)).filter((l) => !!l).map((l) => box(l.key, l.title, n(l.shapes)))}
            {title === PLANS && (
              <small>מתכניות של מינהל התכנון, לא מהפמ"ת. התכנית עצמה היא הקובעת, וייתכן שחלק מהמגבלות כבר אינן בתוקף.</small>
            )}
          </fieldset>
        ))}
        {failed.filter((k) => on.includes(k)).map((k) => (
          <p key={k} role="alert">השכבה "{layers.get(k)?.title}" לא נטענה.</p>
        ))}
      </div>
    </div>
  );
}
