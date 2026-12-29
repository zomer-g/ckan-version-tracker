/** The map's timeline: what /map/timeline answers, and one period of it. */
import type { Level, Shown } from "./police";

export interface Period {
  year: number; quarter: number | null; source: "foi" | "police"; partial: boolean; total: number | null;
}
/** ``counts``: a number, null for "not published", -1 for 1 to 4 cases. */
export interface TimelineItem {
  code: string; name: string; kind: "place" | "council"; counts: (number | null)[]; rates?: (number | null)[];
  /** Its council, for a settlement named on its own before 2014 only. */
  inside?: string;
}
export interface Timeline {
  level: Level; grain: "year" | "quarter"; yearly_only: boolean; periods: Period[]; items: TimelineItem[]; source: string;
}
export interface MapItem extends Shown {
  code: string; name: string; kind: "place" | "council"; population?: number | null; rate: number | null;
}

const SMALL = -1;
export const shown = (n: number): Shown =>
  n === SMALL ? { count: null, label: "פחות מ-5", small: true } : { count: n, label: n.toLocaleString("he-IL"), small: false };

export const periodKey = (p: Period) => (p.quarter ? `${p.year}-${p.quarter}` : String(p.year));
export const periodName = (p: Period) => (p.quarter ? `רבעון ${p.quarter}, ${p.year}` : `${p.year}${p.partial ? " (חלקית)" : ""}`);

/** The places that have a figure in period ``at``, by code. */
export function itemsAt(t: Timeline, at: number): Map<string, MapItem> {
  const out = new Map<string, MapItem>();
  for (const i of t.items) {
    const n = i.counts[at];
    if (n == null) continue;
    out.set(i.code, { code: i.code, name: i.name, kind: i.kind, rate: i.rates?.[at] ?? null, ...shown(n) });
  }
  return out;
}

/**
 * What each shape shows: its own figure, or that of the regional council its
 * cases are counted in. ``own`` are the places with figures of their own; which
 * of the two a shape shows is the same in every period.
 */
export function onShapes(items: Map<string, MapItem>, codes: string[], members: Record<string, number>, own: Set<string>): Map<string, MapItem> {
  const out = new Map<string, MapItem>();
  for (const c of codes) {
    const i = items.get(own.has(c) || !members[c] ? c : String(members[c]));
    if (i) out.set(c, i);
  }
  return out;
}

export const ownPlaces = (t: Timeline) => new Set(t.items.filter((i) => !i.inside).map((i) => i.code));

/** Every figure of every period, so that a colour means the same all along. */
export function allValues(t: Timeline, metric: "count" | "rate"): number[] {
  return t.items.filter((i) => !i.inside).flatMap((i) => (metric === "rate" ? i.rates ?? [] : i.counts)).filter((v): v is number => v != null && v > 0);
}

/** Fewer cases than this on either side, and a change in per cent says little. */
export const MIN_CHANGE = 50;

/** The change in per cent, or why there is none: "few" cases, or no figure on one side. */
export function percent(a: MapItem | undefined, b: MapItem | undefined, metric: "count" | "rate"): number | "few" | null {
  if (!a || !b) return null;
  if (Math.min(a.count ?? 0, b.count ?? 0) < MIN_CHANGE) return "few";
  const [x, y] = metric === "rate" ? [a.rate, b.rate] : [a.count, b.count];
  return x == null || y == null ? null : (100 * (y - x)) / x;
}

/** "+12 (+8%)"; null when one side is missing or is hidden as a small number. */
export function change(a: MapItem | undefined, b: MapItem | undefined, metric: "count" | "rate"): string | null {
  const x = metric === "rate" ? a?.rate : a?.count;
  const y = metric === "rate" ? b?.rate : b?.count;
  if (x == null || y == null) return null;
  const d = Math.round((y - x) * 100) / 100;
  const sign = d > 0 ? "+" : "";
  return `${sign}${d.toLocaleString("he-IL")}${x > 0 ? ` (${sign}${Math.round((100 * (y - x)) / x)}%)` : ""}`;
}
