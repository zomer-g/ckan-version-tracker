/** The filters of the building models' list, as they are kept in the page's address:
 *  ?basis=no_plan&use=home,education. The categories and their values come from the API. */
export const FACET_KEYS = ["basis", "place", "committee", "system", "use", "permit", "period", "storeys", "plan_file"] as const;
export type FacetKey = (typeof FACET_KEYS)[number];
export type Chosen = Partial<Record<FacetKey, string[]>>;

export function chosenOf(params: URLSearchParams): Chosen {
  const out: Chosen = {};
  for (const k of FACET_KEYS) {
    const vs = [...new Set((params.get(k) ?? "").split(",").map((v) => v.trim()).filter(Boolean))];
    if (vs.length) out[k] = vs;
  }
  return out;
}

/** The address with these filters. Any change goes back to the first page, and the
 *  older `city` gives way to the `place` or `committee` it stood for. */
export function withChosen(params: URLSearchParams, chosen: Chosen): URLSearchParams {
  const p = new URLSearchParams(params);
  for (const k of [...FACET_KEYS, "city", "page"]) p.delete(k);
  for (const k of FACET_KEYS) if (chosen[k]?.length) p.set(k, chosen[k]!.join(","));
  return p;
}

export function toggled(chosen: Chosen, facet: FacetKey, value: string): Chosen {
  const was = chosen[facet] ?? [];
  return { ...chosen, [facet]: was.includes(value) ? was.filter((v) => v !== value) : [...was, value] };
}

/** The list with one more value, for a tag on a row; a value that is there already stays. */
export function added(chosen: Chosen, facet: FacetKey, value: string): Chosen {
  return chosen[facet]?.includes(value) ? chosen : toggled(chosen, facet, value);
}

export const count = (chosen: Chosen): number => FACET_KEYS.reduce((n, k) => n + (chosen[k]?.length ?? 0), 0);

export const listUrl = (p: URLSearchParams): string => {
  const s = p.toString().replace(/%2C/g, ",");
  return `/projects/models${s ? `?${s}` : ""}`;
};

/** A plan of the planning administration, in any city: told by its address alone. */
export const isMavat = (url: string | null | undefined): boolean => /^https:\/\/mavat\.iplan\.gov\.il(\/|$)/i.test(url ?? "");
