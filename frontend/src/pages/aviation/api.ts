import { useEffect, useState } from "react";
import type { Feature, FeatureCollection, Geometry } from "geojson";

export type Check = "matched" | "review" | "unchecked";
export interface Layer {
  key: string; title: string; records: number; shapes: number;
  matched: number; review: number; unchecked: number;
  /** Only on the planning limits, which come from a tracked dataset and not from the AIP. */
  dataset_id?: string; plan?: string; source?: string; source_url?: string;
}
export interface LayerIndex { edition: string; effective_from: string; extracted: string; layers: Layer[] }
export type HeightRef = "amsl" | "ground" | "surface" | "pressure" | "unlimited";
export interface AreaProps {
  designator?: string; name?: string; kind?: string; lower?: string; upper?: string;
  lower_m?: number; upper_m?: number; lower_ref?: HeightRef; upper_ref?: HeightRef;
  elevation?: string; altitude?: string; limits_note?: string; activity_hours?: string; season?: string; applies_to?: string;
  exceptions?: string; coordination?: string; effective_from?: string; amendment?: string;
  source_title?: string; source_page?: number; source_url?: string;
  build_height?: string; base_m?: number; edge_m?: number; noise?: string; noise_from?: number;
  rule?: string; clause?: string; geometry_source?: string; warning?: string;
  review_reasons?: string; status: Check;
}
export type Area = Feature<Geometry | null, AreaProps>;
export type AreaFile = FeatureCollection<Geometry | null, AreaProps>;

export type NotamStatus = "active" | "future" | "overdue" | "ended" | "replaced";
export interface Notam {
  notam_id: string; series: string; notam_type: string; refers_to: string; created: string;
  location: string; location_name: string; valid_from: string; valid_to: string;
  permanent: string; estimated_end: string; schedule: string; lower_limit: string;
  upper_limit: string; mentions_drones: string; text: string; geometry_note: string;
  geometry: Geometry | null; status: NotamStatus;
}
export interface Notams { dataset_id: string; table: string; changed: string; rows: Notam[] }
export interface Doc {
  chapter: string; section: string; code: string; title: string; effective: string;
  format: string; bytes: string; available: string; url: string;
}
export interface Docs { dataset_id: string; table: string; rows: Doc[] }

export const CHECK: Record<Check, string> = {
  matched: "תואם למקור נוסף (הצלבה אוטומטית)",
  review: "דורש בדיקה",
  unchecked: "לא נבדק מול מקור נוסף",
};
export const STATUS: Record<NotamStatus, string> = {
  active: "בתוקף", future: "עתידית", overdue: "הסיום המשוער עבר, ייתכן שעדיין בתוקף",
  ended: "הסתיימה", replaced: "הוחלפה או בוטלה",
};

// One request per address for the life of the page: the tabs share them.
const asked = new Map<string, Promise<unknown>>();
export function get<T>(path: string): Promise<T> {
  let p = asked.get(path);
  if (!p) {
    p = fetch(`/api/aviation/${path}`).then((r) => {
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
      return r.json();
    });
    p.catch(() => asked.delete(path));
    asked.set(path, p);
  }
  return p as Promise<T>;
}

export function useGet<T>(path: string): { data: T | null; failed: boolean } {
  const [state, set] = useState<{ data: T | null; failed: boolean }>({ data: null, failed: false });
  useEffect(() => {
    let on = true;
    get<T>(path).then((data) => on && set({ data, failed: false }), () => on && set({ data: null, failed: true }));
    return () => { on = false; };
  }, [path]);
  return state;
}

export const n = (x: number) => x.toLocaleString("he-IL");

/** "2026-12-28T16:36Z" as 28.12.2026 16:36, still UTC. */
export function utc(t: string): string {
  const m = /^(\d{4})-(\d\d)-(\d\d)T(\d\d:\d\d)/.exec(t);
  return m ? `${m[3]}.${m[2]}.${m[1]} ${m[4]}` : t;
}

export function heights(a: { lower?: string; upper?: string }): string {
  const from = a.lower && (/^\d|^FL/.test(a.lower) ? `מ-${a.lower}` : `מ${a.lower}`);
  if (!a.upper) return from ? `${from}. הגבול העליון לא חולץ` : "";
  return [from, a.upper.startsWith("ללא") ? a.upper : `עד ${a.upper}`].filter(Boolean).join(" ");
}

export function matches(q: string, ...fields: (string | undefined)[]): boolean {
  const words = q.trim().toLowerCase().split(/\s+/).filter(Boolean);
  const all = fields.join(" ").toLowerCase();
  return words.every((w) => all.includes(w));
}
