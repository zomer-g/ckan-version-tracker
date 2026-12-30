/**
 * The two charts of the tabs that do not count police cases (נפגעי עבירה and
 * אלימות קשה): lines over years, and horizontal bars. Both show the survey's
 * reliability mark: brackets round the number, a hollow point or bar.
 */
import { useEffect, useRef, useState } from "react";
import { Ltr } from "./police";

/** ok; low = the publisher prints it in brackets; hidden = too weak to publish; none = no case in the sample. */
export type Quality = "ok" | "low" | "hidden" | "none";
export interface Figure { value: number | null; quality: Quality }
export interface Line { key: string; name: string; color: string; points: (Figure | null)[] }

export const percent = (v: number) => `${v.toFixed(1)}%`;
export const count = (v: number) => v.toLocaleString("en-US");

/** The figure as text, in every place the tabs print one. */
export function say(f: Figure | null | undefined, format: (v: number) => string): string {
  if (!f || f.quality === "hidden") return "לא פורסם";
  if (f.quality === "none" || f.value === null) return "אין מקרים";
  return f.quality === "low" ? `(${format(f.value)})` : format(f.value);
}

export function Value({ f, format }: { f: Figure | null | undefined; format: (v: number) => string }) {
  const text = say(f, format);
  return f?.value == null ? <span className="text-muted">{text}</span> : <Ltr>{text}</Ltr>;
}

/** Round steps from zero up to at least the largest value. */
export function steps(max: number): number[] {
  const raw = Math.max(max, 0.1) / 4;
  const pow = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 2.5, 5, 10].map((m) => m * pow).find((s) => s >= raw * 0.999) ?? 10 * pow;
  return Array.from({ length: Math.ceil(max / step - 1e-9) + 1 }, (_, i) => +(i * step).toFixed(6));
}

/** Runs of neighbouring years that have a value: a line is not drawn across a missing one. */
export function runs(points: (Figure | null)[]): number[][] {
  const out: number[][] = [];
  points.forEach((p, i) => {
    if (p?.value == null) return;
    const last = out[out.length - 1];
    if (last && last[last.length - 1] === i - 1) last.push(i); else out.push([i]);
  });
  return out;
}

const H = 280, TOP = 16, BOTTOM = 30, AXIS = 52, RIGHT = 14;

export function LineChart({ lines, years, format, title }: {
  lines: Line[]; years: number[]; format: (v: number) => string; title: string;
}) {
  const box = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(640);
  const [active, setActive] = useState<number | null>(null);
  useEffect(() => {
    const el = box.current;
    if (!el) return;
    const ro = new ResizeObserver(([e]) => setWidth(Math.max(240, e.contentRect.width)));
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  const marks = steps(Math.max(0, ...lines.flatMap((l) => l.points.map((p) => p?.value ?? 0))));
  const top = marks[marks.length - 1];
  const slot = (width - AXIS - RIGHT) / years.length;
  const x = (i: number) => AXIS + slot * (i + 0.5);
  const y = (v: number) => TOP + (H - TOP - BOTTOM) * (1 - v / top);
  const shown = active ?? years.length - 1;

  return (
    <div ref={box} onMouseLeave={() => setActive(null)}>
      <ul className="crime-legend" aria-hidden="true">
        {lines.map((l) => (
          <li key={l.key}>
            <i style={{ background: l.color }} />{l.name}: <strong><Value f={l.points[shown]} format={format} /></strong>
          </li>
        ))}
        <li className="text-muted">שנת <Ltr>{years[shown]}</Ltr></li>
      </ul>
      <svg width={width} height={H} role="img" aria-label={`${title}. המספרים מופיעים בטבלה שמתחת לתרשים.`}
        style={{ display: "block", direction: "ltr" }}>
        {marks.map((m) => (
          <g key={m}>
            <line x1={AXIS} x2={width} y1={y(m)} y2={y(m)} stroke="var(--border)" />
            <text x={AXIS - 8} y={y(m) + 4} fontSize={12} textAnchor="end" fill="var(--text-muted)">{format(m)}</text>
          </g>
        ))}
        {active !== null && <line x1={x(active)} x2={x(active)} y1={TOP} y2={H - BOTTOM} stroke="var(--text-muted)" />}
        {lines.map((l) => runs(l.points).map((run) => (
          <polyline key={`${l.key}${run[0]}`} fill="none" stroke={l.color} strokeWidth={2} strokeLinejoin="round"
            points={run.map((i) => `${x(i)},${y(l.points[i]!.value!)}`).join(" ")} />
        )))}
        {lines.map((l) => l.points.map((p, i) => p?.value != null && (
          <circle key={`${l.key}${i}`} cx={x(i)} cy={y(p.value)} r={active === i ? 5.5 : 4.5} strokeWidth={2}
            fill={p.quality === "low" ? "var(--surface)" : l.color} stroke={p.quality === "low" ? l.color : "var(--surface)"} />
        )))}
        {years.map((n, i) => (
          <g key={n}>
            <text x={x(i)} y={H - 8} fontSize={12} textAnchor="middle" fill="var(--text-muted)">{slot >= 34 ? n : `'${String(n).slice(2)}`}</text>
            <rect x={x(i) - slot / 2} y={0} width={slot} height={H} fill="transparent"
              onMouseEnter={() => setActive(i)} onClick={() => setActive(i)} />
          </g>
        ))}
      </svg>
    </div>
  );
}

/** The numbers under a line chart, one row a series. */
export function YearTable({ lines, years, format, caption }: {
  lines: Omit<Line, "color">[]; years: number[]; format: (v: number) => string; caption: string;
}) {
  return (
    <div className="scroll-region" tabIndex={0} role="region" aria-label={caption} style={{ overflowX: "auto" }}>
      <table className="crime-table">
        <caption className="sr-only">{caption}</caption>
        <thead><tr><th scope="col">סוג</th>{years.map((y) => <th key={y} scope="col"><Ltr>{y}</Ltr></th>)}</tr></thead>
        <tbody>{lines.map((l) => (
          <tr key={l.key}>
            <th scope="row">{l.name}</th>
            {years.map((y, i) => <td key={y}><Value f={l.points[i]} format={format} /></td>)}
          </tr>
        ))}</tbody>
      </table>
    </div>
  );
}

export interface Bar extends Figure { key: string; name: string; color?: string }

export function Bars({ bars, format, max }: { bars: Bar[]; format: (v: number) => string; max?: number }) {
  const top = max ?? Math.max(1e-9, ...bars.map((b) => b.value ?? 0));
  return (
    <ul className="crime-bars">
      {bars.map((b) => (
        <li key={b.key}>
          <span>{/^\d+–\d+$/.test(b.name) ? <Ltr>{b.name}</Ltr> : b.name}</span>
          <span className="crime-bar">
            {b.value !== null && (
              <i aria-hidden="true" className={b.quality === "low" ? "low" : undefined}
                style={{ width: `${(100 * b.value) / top}%`, color: b.color ?? "var(--crime-1)" }} />
            )}
          </span>
          <b><Value f={b} format={format} /></b>
        </li>
      ))}
    </ul>
  );
}

export const SURVEY_CSS = `
  .crime-legend { list-style: none; display: flex; flex-wrap: wrap; gap: 0.2rem 1.2rem; margin: 0 0 0.5rem; padding: 0; font-size: 0.9rem }
  .crime-legend li { display: flex; align-items: center; gap: 0.35rem; margin: 0 }
  .crime-legend i { width: 12px; height: 12px; border-radius: 3px; flex: none }
  .crime-survey { display: grid; gap: 1rem }
  .crime-survey > * { min-width: 0; margin: 0 }
  .crime-survey h2 { margin: 0 0 0.3rem; font-size: 1.15rem }
  .crime-survey h3 { margin: 0.9rem 0 0.4rem; font-size: 1rem }
  .crime-survey .card > p { max-width: 80ch }
  .crime-survey .crime-table th[scope="row"] { min-width: 9rem }
  .crime-survey ul.text-sm { padding-inline-start: 1.25rem; margin: 0.8rem 0 0 }
  .crime-survey details { margin-top: 0.6rem }
  .crime-survey summary { cursor: pointer; min-height: 32px }
  .crime-pick { display: flex; flex-wrap: wrap; gap: 0.6rem; align-items: end; margin: 0.6rem 0 }
  .crime-pick label { display: grid; gap: 0.2rem; font-size: 0.85rem; min-width: 0; max-width: 100% }
  .crime-pick select { max-width: 100% }
  .crime-two { display: grid; gap: 0 2.5rem; grid-template-columns: repeat(auto-fit, minmax(min(100%, 21rem), 1fr)) }
  .crime-bars { list-style: none; margin: 0; padding: 0; display: grid; gap: 0.4rem; font-size: 0.9rem }
  .crime-bars li { display: grid; grid-template-columns: minmax(6rem, 34%) 1fr 5.2rem; align-items: center; gap: 0.6rem; margin: 0 }
  .crime-bar { display: block; height: 14px }
  .crime-bar i { display: block; height: 100%; min-width: 2px; background: currentColor; border-radius: 0; border-start-end-radius: 4px; border-end-end-radius: 4px; box-sizing: border-box }
  .crime-bar i.low { background: none; border: 2px solid currentColor }
`;
