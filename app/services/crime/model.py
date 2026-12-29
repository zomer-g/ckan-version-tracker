"""The contract every crime series shares (docs/crime-project/parallel-work.md).

A computed long table, one row per number. The publisher's rows are kept apart,
untouched; whatever is derived from them is said to be derived.
"""
UNITS = ("offence", "case", "suspect", "victim", "complaint", "incident",
         "arrest", "indictment", "ticket")
AREA_LEVELS = ("country", "district", "station", "authority", "settlement", "stat_area")
GRAINS = ("day", "month", "quarter", "year", "period")

COLUMNS = (
    "series",          # key of the series, unique across the project
    "unit",            # one of UNITS; different units are never added up
    "offence_group",   # the police's group name, as published; "" = all
    "offence_type",    # the police's type name, as published; "" = all
    "area_level",      # one of AREA_LEVELS
    "area_code",       # CBS settlement code, 8-digit area, station name; "" = unresolved
    "area_vintage",    # "2011" / "2022" for stat areas, else ""
    "place_raw",       # the place exactly as the source wrote it
    "period_start",    # ISO date, inclusive
    "period_end",      # ISO date, inclusive
    "grain",           # one of GRAINS
    "count",           # integer, or None when the source masked it
    "masked",          # True when the SOURCE hid a small number
    "source_id",       # key in the sources list
)

# Offence groups that may be shown per statistical area.
AREA_GROUPS = ("עבירות סדר ציבורי", "עבירות נגד גוף", "עבירות כלפי הרכוש", "עבירות מרמה")
# Shown per settlement and year at the finest, never per statistical area.
SENSITIVE_GROUPS = ("עבירות מין",)
SMALL_COUNT = 5
MIN_POPULATION = 1000


def shown_count(n: int | None) -> dict:
    """A count as pages and map layers show it: 1-4 becomes "פחות מ-5".

    Downloads of the publisher's own rows are not passed through this.
    """
    if n is None:
        return {"count": None, "label": "הוסתר במקור", "small": True}
    if 0 < n < SMALL_COUNT:
        return {"count": None, "label": f"פחות מ-{SMALL_COUNT}", "small": True}
    return {"count": n, "label": f"{n:,}", "small": False}


def round_rate(rate: float) -> float:
    """Two decimals under 10: rare offences would all fall on the same steps with one."""
    return round(rate, 2 if rate < 10 else 1)


def rate_per_1000(n: int | None, population: float | None) -> float | None:
    """None for small counts and for places under MIN_POPULATION residents."""
    if n is None or 0 < n < SMALL_COUNT or not population or population < MIN_POPULATION:
        return None
    return round_rate(1000 * n / population)


def allowed(group: str, area_level: str) -> bool:
    """May this offence group ("" = all groups) be shown at this level?"""
    if area_level == "stat_area":
        return group == "" or group in AREA_GROUPS
    return True
