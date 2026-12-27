/** Names for a list of models on one parcel. A whole kibbutz can stand on one
 *  parcel, dozens of its buildings with the same name and the same permit file. */
export interface Named { id: string; name: string; tik: string; year: number | null; plans: { id: string }[] }

const byId = (a: Named, b: Named) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0);

function group<T>(items: T[], key: (x: T) => string): Map<string, T[]> {
  const out = new Map<string, T[]>();
  for (const x of items) out.set(key(x), [...(out.get(key(x)) ?? []), x]);
  return out;
}

/** The picker's rows: buildings with a name of their own first, then those that
 *  share one, told apart by year, file and a number that never depends on which
 *  building was clicked. */
export function modelOptions(models: Named[]): { id: string; label: string }[] {
  const alone: { id: string; label: string }[] = [], shared: typeof alone = [];
  for (const [name, same] of group(models, (m) => m.name)) {
    if (same.length === 1) {
      alone.push({ id: same[0].id, label: `${name}${same[0].year ? `, ${same[0].year}` : ""}` });
      continue;
    }
    const files = [...group(same, (m) => m.tik).values()]
      .sort((a, b) => (a[0].year ?? 9999) - (b[0].year ?? 9999) || a[0].tik.localeCompare(b[0].tik));
    for (const file of files) {
      [...file].sort(byId).forEach((m, i) => shared.push({
        id: m.id,
        label: `${name}${m.year ? `, ${m.year}` : ""}, ${m.tik ? `תיק ${m.tik}` : "בלי תוכנית"}${file.length > 1 ? ` (${i + 1} מתוך ${file.length})` : ""}`,
      }));
    }
  }
  return [...alone, ...shared];
}

/** One line for the closed tile: each name once, those that repeat with a count. */
export function modelSummary(models: Named[], most = 6): string {
  const names = [...group(models, (m) => m.name)].sort((a, b) => a[1].length - b[1].length);
  const shown = names.length > most ? names.slice(0, most - 1) : names;
  const rest = names.slice(shown.length).reduce((n, [, l]) => n + l.length, 0);
  return [...shown.map(([name, l]) => (l.length > 1 ? `${name} (${l.length} בניינים)` : name)),
    ...(rest ? [`ועוד ${rest} בניינים`] : [])].join(" · ");
}

/** A plan that several models were read from is one file to download. */
export const planFiles = (models: Named[]): number => new Set(models.flatMap((m) => m.plans.map((p) => p.id))).size;
