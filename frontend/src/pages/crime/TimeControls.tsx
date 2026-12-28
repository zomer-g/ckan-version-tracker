/** The timeline under the map: a slider with play, or the two periods of before and after. */
import { useEffect, useState } from "react";
import { periodKey, periodName, type Period } from "./time";
import { Ltr } from "./police";

const BUTTON: React.CSSProperties = { minWidth: 44, minHeight: 44, direction: "ltr" };

export function TimeSlider({ periods, at, onAt }: { periods: Period[]; at: number; onAt: (i: number) => void }) {
  const [playing, setPlaying] = useState(false);
  const last = periods.length - 1;
  useEffect(() => {
    if (!playing) return;
    if (at >= last) { setPlaying(false); return; }
    const t = setTimeout(() => onAt(at + 1), periods[at].quarter ? 800 : 1200);
    return () => clearTimeout(t);
  }, [playing, at, last, onAt, periods]);

  const step = (i: number) => { setPlaying(false); onAt(Math.max(0, Math.min(last, i))); };
  const change = periods.findIndex((p, i) => i > 0 && p.source !== periods[i - 1].source);
  const pos = (i: number) => (last ? (100 * i) / last : 0);
  const firsts = periods.map((p, i) => ({ p, i })).filter(({ p }) => !p.quarter || p.quarter === 1);
  return (
    <div className="card" role="group" aria-label="ציר זמן" style={{ padding: "0.7rem 0.9rem", marginBottom: "0.6rem" }}>
      <div style={{ display: "flex", alignItems: "center", gap: "0.6rem", flexWrap: "wrap", justifyContent: "space-between" }}>
        <strong aria-live={playing ? "off" : "polite"} style={{ fontSize: "1.5rem", fontVariantNumeric: "tabular-nums" }}>{periodName(periods[at])}</strong>
        <div style={{ display: "flex", gap: "0.4rem", direction: "ltr" }}>
          <button type="button" className="btn-secondary" style={BUTTON} aria-label="התקופה הקודמת" disabled={at === 0} onClick={() => step(at - 1)}>‹</button>
          <button type="button" className="btn-primary" style={{ ...BUTTON, minWidth: 96 }}
            onClick={() => { if (!playing && at >= last) onAt(0); setPlaying(!playing); }}>{playing ? "עצירה" : "הפעלה"}</button>
          <button type="button" className="btn-secondary" style={BUTTON} aria-label="התקופה הבאה" disabled={at === last} onClick={() => step(at + 1)}>›</button>
        </div>
      </div>
      <div style={{ direction: "ltr", marginTop: "0.4rem" }}>
        <input type="range" min={0} max={last} step={1} value={at} aria-label="תקופה" aria-valuetext={periodName(periods[at])}
          onChange={(e) => step(Number(e.target.value))} style={{ width: "100%", height: 32, margin: 0 }} />
        {/* The thumb is 16px wide, so its centre runs from 8px to 100% - 8px. */}
        <div aria-hidden="true" style={{ position: "relative", height: "1.3rem", margin: "0 8px", fontSize: "0.75rem", color: "var(--text-muted)" }}>
          {firsts.map(({ p, i }, k) => (
            <span key={p.year} className={firsts.length > 8 && k % 3 ? "crime-tick-minor" : undefined}
              style={{ position: "absolute", left: `${pos(i)}%`, transform: "translateX(-50%)", fontWeight: p.year === periods[at].year ? 700 : 400 }}>{p.year}</span>
          ))}
          {change > 0 && <span style={{ position: "absolute", left: `${pos(change - 0.5)}%`, top: -34, height: 34, borderLeft: "2px dashed var(--text-muted)", pointerEvents: "none" }} />}
        </div>
      </div>
      <style>{"@media (max-width: 640px) { .crime-tick-minor { display: none } }"}</style>
      {change > 0 && (
        <div className="text-muted" style={{ fontSize: "0.82rem" }}>
          הקו המקווקו: שינוי מקור. עד <Ltr>{periods[change - 1].year}</Ltr> תשובות חופש מידע, מ-<Ltr>{periods[change].year}</Ltr> קובצי המשטרה.
        </div>
      )}
    </div>
  );
}

export function TwoPeriods({ periods, a, b, onPick }: {
  periods: Period[]; a: number; b: number; onPick: (a: number, b: number) => void;
}) {
  const field = (label: string, value: number, set: (i: number) => void) => (
    <label style={{ display: "flex", flexDirection: "column", gap: "0.2rem", fontSize: "0.85rem", flex: "1 1 9rem" }}>
      <span>{label}</span>
      <select value={value} onChange={(e) => set(Number(e.target.value))} style={{ padding: "0.35rem 0.5rem", minHeight: 40 }}>
        {periods.map((p, i) => <option key={periodKey(p)} value={i}>{periodName(p)}</option>)}
      </select>
    </label>
  );
  const crossed = periods[a].source !== periods[b].source;
  return (
    <div className="card" role="group" aria-label="לפני ואחרי" style={{ padding: "0.7rem 0.9rem", marginBottom: "0.6rem" }}>
      <div style={{ display: "flex", gap: "0.8rem", flexWrap: "wrap", alignItems: "end" }}>
        {field("לפני (צד שמאל)", a, (i) => onPick(i, b))}
        {field("אחרי (צד ימין)", b, (i) => onPick(a, i))}
        <button type="button" className="btn-secondary" style={{ minHeight: 40 }} onClick={() => onPick(b, a)}>החלפה ביניהם</button>
      </div>
      {crossed && <p style={{ margin: "0.5rem 0 0", fontSize: "0.85rem" }}>שתי התקופות ממקורות שונים: תשובות חופש מידע עד 2020 וקובצי המשטרה מ-2021. חלק מההבדל יכול לנבוע מכך.</p>}
    </div>
  );
}
