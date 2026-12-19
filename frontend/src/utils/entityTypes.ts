// Column entity types from the table profiler (app/services/geo_columns.py).
// Kept in step with geo_columns.STRONG_HEURISTIC_TYPES / effective_entity.
import type { TableProfile } from "../api/client";

// Types the profiler's heuristic decides from the values themselves (or, for a
// statistical area, an unambiguous column name). They win over the LLM label:
// the LLM had no stat-area or code type to choose from when most profiles were
// written, and called StatisticArea a "locality".
export const STRONG_HEURISTIC_TYPES = ["stat_area", "settlement_code", "authority_code"];

// Same rule as geo_columns.STAT_AREA_NAME_PATTERN.
const STAT_AREA_NAME_RE = new RegExp(
  "statistic_?area|stat_?area|yishuv_?stat|tat_?rova|"
  + "(^|[^a-z])stat([^a-z]|$)|"
  + "(^|[^א-ת])סטטיסטי([^א-ת]|$)|"
  + "(^|[^א-ת])א[\"״׳']ס([^א-ת]|$)|"
  + "(^|[^א-ת])אג[\"״׳']ס([^א-ת]|$)",
  "i",
);

export function isStatAreaName(col: string): boolean {
  return STAT_AREA_NAME_RE.test(col || "");
}

// The entity type to act on for one column of a profile.
export function effectiveEntity(col: string, p: TableProfile): string | undefined {
  const guess = p.sql_profile?.columns?.[col]?.entity_guess?.guess;
  const llm = p.llm_enrichment?.columns?.[col]?.semantic_type;
  if (guess && STRONG_HEURISTIC_TYPES.includes(guess)) return guess;
  return llm || guess;
}

// A settlement (יישוב) or authority (רשות) NAME column — what the JOIN helpers
// heal with over_settlement()/over_authority(). Never a statistical area.
export function placeNameKind(col: string, p: TableProfile): "settlement" | "authority" | null {
  const t = effectiveEntity(col, p);
  if (t === "stat_area" || p.llm_enrichment?.columns?.[col]?.semantic_type === "stat_area"
      || isStatAreaName(col)) return null;
  if (t === "locality") return "settlement";
  if (t === "municipality") return "authority";
  return null;
}
