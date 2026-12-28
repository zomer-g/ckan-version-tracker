/**
 * Columns over time for one series: one hue, one axis, time running left to
 * right as in the site's other charts. A period the reply covers in part is drawn as an outline,
 * and a hidden small number as a dash on the baseline. The table under the
 * chart carries the same numbers.
 */
import { useEffect, useRef, useState } from "react";
import type { Point } from "./outcomesApi";

const H = 260, TOP = 24, BOTTOM = 44, AXIS = 56;

/** Three to five round steps up to the largest value. */
function ticks(max: number): number[] {
  const raw = Math.max(max, 4) / 4;
  const pow = 10 ** Math.floor(Math.log10(raw));
  const step = Math.max(1, [1, 2, 2.5, 5, 10].map((m) => m * pow).find((s) => s >= raw && Number.isInteger(s)) ?? 10 * pow);
  return Array.from({ length: Math.ceil(max / step) + 1 }, (_, i) => i * step);
}

export default function OutcomesChart({ points, unit, title }: { points: Point[]; unit: string; title: string }) {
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

  const marks = ticks(Math.max(0, ...points.map((p) => p.count ?? 0)));
  const top = marks[marks.length - 1] || 1;
  const plot = H - TOP - BOTTOM;
  const y = (n: number) => TOP + plot * (1 - n / top);
  const slot = (width - AXIS) / points.length;
  const bar = Math.min(48, slot * 0.7);
  const x = (i: number) => AXIS + slot * (i + 0.5);
  const quarterly = points.some((p) => p.period.includes("רבעון"));
  const everyLabel = slot >= 44;
  const now = active === null ? null : points[active];
  const anyPartial = points.some((p) => p.partial);

  return (
    <div ref={box} style={{ position: "relative" }} onMouseLeave={() => setActive(null)}>
      <svg width={width} height={H} role="img" aria-label={`${title}. המספרים מופיעים ברשימה שאחרי התרשים.`}
        style={{ display: "block", direction: "ltr" }}>
        {marks.map((m) => (
          <g key={m}>
            <line x1={AXIS} x2={width} y1={y(m)} y2={y(m)} stroke="var(--border)" strokeWidth={1} />
            <text x={AXIS - 8} y={y(m) + 4} fontSize={12} textAnchor="end" fill="var(--text-muted)">{m.toLocaleString("en-US")}</text>
          </g>
        ))}
        {points.map((p, i) => {
          const left = x(i) - bar / 2, h = p.count === null ? 0 : plot * (p.count / top);
          const r = Math.min(4, h, bar / 2);
          const first = i === 0 || points[i - 1].period.slice(0, 4) !== p.period.slice(0, 4);
          return (
            <g key={p.start} onMouseEnter={() => setActive(i)} onClick={() => setActive(i)}>
              <rect x={x(i) - slot / 2} y={0} width={slot} height={H} fill="transparent" />
              {p.count === null
                ? <line x1={left} x2={left + bar} y1={y(0) - 3} y2={y(0) - 3} stroke="var(--text-muted)"
                    strokeWidth={2} strokeDasharray="3 3" />
                : <path
                    d={`M${left},${y(0)} v${-(h - r)} q0,${-r} ${r},${-r} h${bar - 2 * r} q${r},0 ${r},${r} v${h - r} z`}
                    fill={p.partial ? "var(--surface)" : "var(--primary)"} stroke="var(--primary)"
                    strokeWidth={p.partial ? 2 : 0} strokeDasharray={p.partial ? "4 3" : undefined}
                    opacity={active === null || active === i ? 1 : 0.55} />}
              {everyLabel && !quarterly && (
                <text x={x(i)} y={y(0) - h - 7} fontSize={12} textAnchor="middle" fill="var(--text)">
                  {p.count === null ? (p.label === "הוסתר במקור" ? "הוסתר" : "<5") : p.label}
                </text>
              )}
              {quarterly
                ? first && (
                  <text x={x(i) - slot / 2} y={H - 20} fontSize={12} textAnchor="start" fill="var(--text-muted)">
                    {p.period.slice(0, 4)}
                  </text>)
                : <text x={x(i)} y={H - 20} fontSize={12} textAnchor="middle" fill="var(--text-muted)">
                    {slot >= 30 ? p.period : `'${p.period.slice(2)}`}
                  </text>}
            </g>
          );
        })}
      </svg>
      <p aria-hidden="true" style={{ minHeight: "1.5rem", margin: 0 }}>
        {now
          ? <><strong>{now.label}</strong>{now.count !== null && ` ${unit}`} · {now.period}{now.partial && ` (חלקי, עד ${now.end.split("-").reverse().join(".")})`}</>
          : <span style={{ color: "var(--text-muted)" }}>
              {anyPartial ? "עמודה מקווקוות: תקופה חלקית. " : ""}העבירו את העכבר או הקישו על עמודה לפרטים.
            </span>}
      </p>
      <ul className="sr-only">
        {points.map((p) => <li key={p.start}>{p.period}{p.partial ? " (חלקי)" : ""}: {p.label}</li>)}
      </ul>
    </div>
  );
}
