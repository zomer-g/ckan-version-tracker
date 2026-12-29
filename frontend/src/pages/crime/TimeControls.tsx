/** The timeline under the map: a slider with play, or the two periods of before and after. */
import { useEffect, useState } from "react";
import { periodKey, periodName, type Period } from "./time";
import { Ltr } from "./police";

const BUTTON: React.CSSProperties = { minWidth: 40, paddingInline: "0.6rem", direction: "ltr" };

export function TimeSlider({ periods, at, onAt, note }: { periods: Period[]; at: number; onAt: (i: number) => void; note?: string }) {
  const [playing, setPlaying] = useState(false);
  const last = periods.length - 1;
  useEffect(() => {
    if (!playing) return;
    // At the end this only waits: a replay sets the first period through the
    // address, which can arrive a render after `playing` does.
    const t = setTimeout(() => (at >= last ? setPlaying(false) : onAt(at + 1)), periods[at].quarter ? 800 : 1200);
    return () => clearTimeout(t);
  }, [playing, at, last, onAt, periods]);

  const step = (i: number) => { setPlaying(false); onAt(Math.max(0, Math.min(last, i))); };
  const change = periods.findIndex((p, i) => i > 0 && p.source !== periods[i - 1].source);
  const pos = (i: number) => (last ? (100 * i) / last : 0);
  const firsts = periods.map((p, i) => ({ p, i })).filter(({ p }) => !p.quarter || p.quarter === 1);
  return (
    <div role="group" aria-label="ציר זמן" style={{ display: "flex", flexWrap: "wrap", alignItems: "center", gap: "0.3rem 1rem" }}>
      <strong aria-live={playing ? "off" : "polite"} style={{ fontSize: "1.5rem", lineHeight: 1.2, minWidth: periods[at].quarter ? "10.5rem" : "3.6rem", fontVariantNumeric: "tabular-nums" }}>{periodName({ ...periods[at], partial: false })}</strong>
      <div style={{ display: "flex", gap: "0.3rem", direction: "ltr" }}>
        <button type="button" className="btn-secondary" style={BUTTON} aria-label="התקופה הקודמת" disabled={at === 0} onClick={() => step(at - 1)}>‹</button>
        <button type="button" className="btn-primary" style={{ ...BUTTON, minWidth: 84 }}
          onClick={() => { if (!playing && at >= last) onAt(0); setPlaying(!playing); }}>{playing ? "עצירה" : "הפעלה"}</button>
        <button type="button" className="btn-secondary" style={BUTTON} aria-label="התקופה הבאה" disabled={at === last} onClick={() => step(at + 1)}>›</button>
      </div>
      <div style={{ direction: "ltr", flex: "1 1 20rem", minWidth: 0 }}>
        <input type="range" min={0} max={last} step={1} value={at} aria-label="תקופה" aria-valuetext={periodName(periods[at])}
          onChange={(e) => step(Number(e.target.value))} style={{ display: "block", width: "100%", height: 28, margin: 0, padding: 0 }} />
        {/* The thumb is 16px wide, so its centre runs from 8px to 100% - 8px. */}
        <div aria-hidden="true" style={{ position: "relative", height: "1.2rem", margin: "0 8px", fontSize: "0.75rem", color: "var(--text-muted)" }}>
          {firsts.map(({ p, i }, k) => (
            <span key={p.year} className={firsts.length > 8 && k % 3 ? "crime-tick-minor" : undefined}
              style={{ position: "absolute", left: `${pos(i)}%`, transform: "translateX(-50%)", fontWeight: p.year === periods[at].year ? 700 : 400 }}>{p.year}</span>
          ))}
          {change > 0 && (
            <span title={`עד ${periods[change - 1].year} תשובות חופש מידע, מ-${periods[change].year} קובצי המשטרה`}
              style={{ position: "absolute", left: `${pos(change - 0.5)}%`, top: -28, height: 28, borderLeft: "2px dashed var(--text-muted)" }} />
          )}
        </div>
        <div style={{ direction: "rtl", fontSize: "0.8rem" }}>
          {change > 0 ? <>הקו המקווקו: עד <Ltr>{periods[change - 1].year}</Ltr> תשובות חופש מידע, מ-<Ltr>{periods[change].year}</Ltr> קובצי המשטרה.</> : note}
        </div>
      </div>
      <style>{"@media (max-width: 640px) { .crime-tick-minor { display: none } }"}</style>
    </div>
  );
}

export function TwoPeriods({ periods, a, b, sides, onPick }: {
  /** The two are drawn on two sides of a divider. */
  sides: boolean;
  periods: Period[]; a: number; b: number; onPick: (a: number, b: number) => void;
}) {
  const field = (label: string, value: number, set: (i: number) => void) => (
    <label style={{ display: "flex", alignItems: "center", gap: "0.5rem", fontSize: "0.85rem", flex: "0 1 18rem" }}>
      <span style={{ whiteSpace: "nowrap" }}>{label}</span>
      <select value={value} onChange={(e) => set(Number(e.target.value))} style={{ padding: "0.25rem 0.5rem", minWidth: 0 }}>
        {periods.map((p, i) => <option key={periodKey(p)} value={i}>{periodName(p)}</option>)}
      </select>
    </label>
  );
  const crossed = periods[a].source !== periods[b].source;
  return (
    <div role="group" aria-label="לפני ואחרי" style={{ display: "flex", gap: "0.4rem 1rem", flexWrap: "wrap", alignItems: "center" }}>
      {field(sides ? "לפני (צד שמאל)" : "מתקופה", a, (i) => onPick(i, b))}
      {field(sides ? "אחרי (צד ימין)" : "לתקופה", b, (i) => onPick(a, i))}
      <button type="button" className="btn-secondary" onClick={() => onPick(b, a)}>החלפה ביניהם</button>
      {crossed && <span style={{ fontSize: "0.82rem", flexBasis: "100%" }}>שתי התקופות ממקורות שונים: תשובות חופש מידע עד 2020 וקובצי המשטרה מ-2021. חלק מההבדל יכול לנבוע מכך.</span>}
    </div>
  );
}
