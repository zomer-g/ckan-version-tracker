"""Column-level rules for Israeli geographic keys: settlement, local authority,
statistical area (אזור סטטיסטי, א"ס) and their numeric codes.

Pure helpers with no database or app imports, so the table profiler
(entity types), the field flags (column-name flags) and their tests all read
the same rules without an import cycle.

Why a statistical area is its own type: a stat-area name ("העיר העתיקה מרכז
אזרחי") is not a settlement name, and its code (settlement_code * 10000 + area
number, no zero padding: Tel Aviv area 721 is 50000721, Ashdod area 122 is
700122) is not a settlement code. Classified as a settlement, the column was fed
to the settlement resolvers and the alias harvest, and the JOIN helpers offered
it as a place to join on.
"""
from __future__ import annotations

import re

# ── Column-name hints ─────────────────────────────────────────────────────────
# Statistical area. "stat" only as a whole token, so StatisticType, status and
# statistic_group (crime-type columns of the same police tables) stay out, while
# YISHUV_STAT11, stat_2022 and stat_area match. סטטיסטי only as a whole word:
# "קבוצה סטטיסטית" / "סטטיסטיקה" are not areas. א"ס / אג"ס need the quote — a
# bare "אס" is a common substring.
STAT_AREA_NAME_PATTERN = (
    r"statistic_?area|stat_?area|yishuv_?stat|tat_?rova|"
    r"(^|[^a-z])stat([^a-z]|$)|"
    r"(^|[^א-ת])סטטיסטי([^א-ת]|$)|"
    r"(^|[^א-ת])א[\"״׳']ס([^א-ת]|$)|"
    r"(^|[^א-ת])אג[\"״׳']ס([^א-ת]|$)"
)
STAT_AREA_NAME_RE = re.compile(STAT_AREA_NAME_PATTERN, re.I)

# Local authority (רשות מקומית / מועצה). The exclusions mirror field_flags'
# has_authority: לרשות/ברשות are "at the disposal of", pituach/nikuz are other
# bodies.
AUTHORITY_NAME_RE = re.compile(
    r"רשות|מועצה|municipal|authority|rashut|(^|[^a-z])muni([^a-z]|$)", re.I)
AUTHORITY_NAME_EXCLUDE_RE = re.compile(
    r"לרשות|ברשות|רשותם|pituach|nikuz|statusharashut|yachad", re.I)

# Settlement (יישוב). "רשות" moved to AUTHORITY_NAME_RE.
SETTLEMENT_NAME_RE = re.compile(
    r"יישוב|ישוב|עיר|locality|city|town|settlement|yishuv|yeshuv|ishuv|yshuv", re.I)
SETTLEMENT_NAME_EXCLUDE_RE = re.compile(r"עירוני|capacity|chishuv|hishuv", re.I)

# A code column. Must be present for a number column to become a settlement or
# authority code: small integers exist in every id column.
CODE_NAME_RE = re.compile(r"סמל|קוד|semel|kod|code|(^|[^a-z])sml", re.I)

# ── Filler values ─────────────────────────────────────────────────────────────
# Values publishers put in a place column that are not places. They are left
# out of the match rate's denominator, so a column that is mostly "מקום אחר"
# (the police tables: a crime outside any authority) still reads as a place
# column on the values that are places.
FILLER_VALUES = frozenset({
    "", "-", "--", "0", "אחר", "מקום אחר", "ישוב פלסטיני", "יישוב פלסטיני",
    "לא ידוע", "לא ידועה", "לא צוין", "לא מוגדר", "ללא", "אין", "כללי",
    "null", "none", "nan", "unknown", "n/a", "na", "other",
})

# ── Thresholds ────────────────────────────────────────────────────────────────
CODE_MIN_MATCH = 0.8       # share of distinct sampled codes that must exist
CODE_MIN_DISTINCT = 3      # fewer distinct values say nothing either way
STAT_SHAPE_MIN_MATCH = 0.95  # value-shape alone (no name hint) is held higher
STAT_SHAPE_MIN_DISTINCT = 10
NAME_MIN_MATCH = 0.5       # share of non-filler top values that must be names


def is_filler(value) -> bool:
    return str(value if value is not None else "").strip().lower() in FILLER_VALUES


def non_filler(values) -> list[str]:
    return [v for v in values if not is_filler(v)]


def as_code(value) -> int | None:
    """A cell as a non-negative integer code, or None. Accepts "5000", "5000.0",
    " 50000721 " and leading zeros; rejects fractions, signs and text."""
    s = str(value if value is not None else "").strip()
    if s.endswith(".0"):
        s = s[:-2]
    if not s.isdigit() or len(s) > 9:
        return None
    return int(s)


def stat_area_settlement(code: int | None) -> int | None:
    """The settlement code a stat-area code belongs to, or None when the code
    cannot be one (fewer than 5 digits: a settlement code plus a 4-digit area)."""
    if code is None or code < 10000:
        return None
    return code // 10000


def _distinct_codes(values) -> list[int]:
    out = {as_code(v) for v in values}
    out.discard(None)
    return sorted(out)


def code_match_rate(values, codes: set[int]) -> tuple[float, int]:
    """(share of the distinct codes in ``values`` found in ``codes``, n distinct)."""
    ds = _distinct_codes(values)
    if not ds:
        return 0.0, 0
    return sum(1 for c in ds if c in codes) / len(ds), len(ds)


def stat_area_shape_rate(values, settlement_codes: set[int], *,
                         min_digits: int = 5) -> tuple[float, int]:
    """(share of distinct codes that look like a stat-area code: at least
    ``min_digits`` digits, at most 8, and code // 10000 is a settlement code)."""
    ds = _distinct_codes(values)
    if not ds:
        return 0.0, 0
    ok = sum(1 for c in ds
             if min_digits <= len(str(c)) <= 8 and stat_area_settlement(c) in settlement_codes)
    return ok / len(ds), len(ds)


def name_match_rate(values, names: set[str], norm) -> tuple[float, int, int]:
    """(rate, hits, denominator) of top values whose ``norm`` form is in
    ``names``, filler values left out of the denominator."""
    vals = non_filler(values)
    if not vals:
        return 0.0, 0, 0
    hits = sum(1 for v in vals if norm(v) in names)
    return hits / len(vals), hits, len(vals)


def is_stat_area_name(col: str) -> bool:
    return bool(STAT_AREA_NAME_RE.search(col or ""))


def is_authority_name(col: str) -> bool:
    c = col or ""
    return bool(AUTHORITY_NAME_RE.search(c)) and not AUTHORITY_NAME_EXCLUDE_RE.search(c)


def is_settlement_name(col: str) -> bool:
    c = col or ""
    return bool(SETTLEMENT_NAME_RE.search(c)) and not SETTLEMENT_NAME_EXCLUDE_RE.search(c)


def is_code_name(col: str) -> bool:
    return bool(CODE_NAME_RE.search(col or ""))


# ── Entity types ──────────────────────────────────────────────────────────────
# Place types a JOIN can heal by name (over_settlement_code / over_authority_code).
PLACE_NAME_TYPES = ("locality", "municipality")
# Types the heuristic decides from the VALUES against the reference lists (or,
# for stat_area, an unambiguous column name). They override an LLM label: the
# LLM saw 8 values and had no stat-area or code type to choose from.
STRONG_HEURISTIC_TYPES = ("stat_area", "settlement_code", "authority_code")


def effective_entity(guess: str | None, llm_type: str | None) -> str | None:
    """The entity type a consumer should act on for one column: the LLM's
    semantic_type, unless the heuristic made a value-checked geographic call."""
    if guess in STRONG_HEURISTIC_TYPES:
        return guess
    return llm_type or guess
