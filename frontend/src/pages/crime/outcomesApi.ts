/** /api/crime/outcomes: types and calls, used by the "אחרי התיק" tab only. */
export interface Cell { count: number | null; label: string; small: boolean }
export interface Point extends Cell { period: string; start: string; end: string; partial: boolean }
export interface Topic {
  key: string; title: string; quarters: boolean; years: number[];
  measures: { key: string; label: string; unit: string }[];
  place_label: string | null; place_required: boolean;
  places: { value: string; name: string }[];
  notes: string[]; sources: { id: string; title: string; url: string }[];
}
export interface View {
  topic: string; measure: string; unit: string; points: Point[];
  table: { kind: "measure" | "group" | "type"; years: number[]; rows: { key: string; label: string; cells: (Cell | null)[] }[] };
}

const BASE = "/api/crime/outcomes";

async function get<T>(path: string): Promise<T> {
  const r = await fetch(BASE + path, { signal: AbortSignal.timeout(30_000) }).catch(() => null);
  if (r?.ok) return r.json();
  const detail = r && await r.json().then((j) => j.detail, () => null);
  throw new Error(typeof detail === "string" ? detail : "טעינת הנתונים נכשלה. נסו לרענן את העמוד.");
}

export const getTopics = () => get<{ topics: Topic[] }>("/topics").then((r) => r.topics);
export const getView = (q: Record<string, string>) => get<View>(`/series?${new URLSearchParams(q)}`);
export const downloadUrl = (topic: string, place: string, grain: string) =>
  `${BASE}/download.csv?${new URLSearchParams({ topic, place, grain })}`;
