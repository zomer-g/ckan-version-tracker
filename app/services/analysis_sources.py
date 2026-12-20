"""Tables without geometry that the analysis engine reads as sources.

The analysis engine (analysis_engine.py, /api/analysis/run) reads the map-layer
catalogue: a table is found there only when it has a PostGIS ``geom``. Some
tables are worth analysing without one: they name a place by its CBS code, and
a ``join`` by that code brings what the place has (population, a name, an
outline). This module is the short, fixed list of such tables, and what each
column that is a join key means.

A listed table:

* is read like a layer: from its ``current.`` view when it has one (rows in
  force only, ``last_seen IS NULL``), with its columns from the /api/tables
  catalogue, its licence fields from layer_licences (a government source: the
  source only, no licence);
* has no location (``geo: null``): ``within``, ``near`` and ``join_within`` on
  it are refused with a Hebrew message that says what to do instead. ``join``
  by a code works both ways, and ``join`` with ``"geometry": true`` gives its
  rows the outline of what they were joined to (a statistical area, say), so a
  count per area can still be drawn;
* is listed in ``/api/tables/geo/layers?with_tables=true`` with
  ``kind: "table"`` (never in the plain list: a map would ask it for tiles) and
  answers ``/api/tables/{table}/geo-info`` with ``gt: null`` and no tiles;
* carries ``keys``: {column: entity}, the profiler's entity types (PR #168,
  geo_columns): ``settlement_code`` (CBS settlement code, over_settlements.code),
  ``stat_area`` (settlement_code * 10000 + area, the CBS 2011 division:
  YISHUV_STAT11 of the stat-area layer below), ``stat_area_2022`` (the same
  form in the CBS 2022 division: YISHUV_STAT22 / YESHUV_STAT_2022),
  ``authority_code``, and
  ``case_id`` for a column that identifies a case (count it with ``distinct``).

Only tables listed here, never one a request names: a listed table is a known,
bounded read (the largest, a year of police cases, is ~424k rows and a count
per settlement with a type filter runs in ~1.6 s on production).

Why one source per year and no "all years" union: the five crime years are
~1.67M rows, ~640 MB; one pass over all of them did not finish inside the SQL
console's 10 s on production (19.12.2026), so it would not inside the engine's
12 s either. Each year is its own table (CLAUDE.md: one dataset per table);
compare years by running the same recipe on each.
"""
from __future__ import annotations

KIND = "table"

#: The police crime records (data.gov.il, israel-police): one row per offence
#: of a case, ``FictiveIDNumber`` the case. ``municipalKod`` is a police-internal
#: number, not an authority code, so it is not a key.
CRIME_KEYS = {
    "FictiveIDNumber": "case_id",
    "YeshuvKod": "settlement_code",
    "StatisticAreaKod": "stat_area",
}
CRIME_YEARS = {
    "append_crime_records_data_97dc679b": 2021,
    "append_crime_records_data_5fe1a12f": 2022,
    "append_crime_records_data_daa38036": 2023,
    "append_crime_records_data_a7958e37": 2024,
    "append_crime_records_data_69a37f7d": 2025,
}

SETTLEMENTS = "over_settlements"
#: The CBS 2011 statistical areas (a map layer, with geometry). Every
#: StatisticAreaKod of the crime tables is one of its YISHUV_STAT11 codes; only
#: about two thirds are in the 2022 division. It has no population.
STAT_AREAS_2011 = "append_cbs_pub_file_afb48290_5fa5cab4"
#: The CBS 2022 statistical areas with their 2024 population (a map layer,
#: ``Pop_Total``). 3,858 areas; every 2022 code of the crosswalk below is one.
STAT_AREAS_2022 = "append_cbs_pub_file_a74ad779_a13c151c"
#: The CBS crosswalk from the 2011 to the 2022 division (dataset 467188e7, the
#: CBS publication "מפתח מעבר א"ס 2011 לא"ס 2022"): one row per pair of a 2011
#: area and a 2022 area that share ground, ~2.9k rows. Every StatisticAreaKod of
#: the 2025 crime table is one of its 2011 codes (21.12.2026). A 2011 area can
#: map to several 2022 areas (1,945 -> 2,615), so a count moved through it is
#: an attribution, not a split: ``TypeChangeHeb`` says how the area changed.
#: Its first data row is the Hebrew header of the CBS sheet (``order`` is not
#: a number there); its codes match nothing, so a join drops it.
STAT_AREA_CROSSWALK = "append_cbs_pub_file_9d5efea1_467188e7_74c626c4"

TABLES: dict[str, dict] = {
    **{t: {"keys": CRIME_KEYS, "year": y, "group": "crime"} for t, y in CRIME_YEARS.items()},
    # The CBS settlements file: code, name, population (int). The reference a
    # code-keyed table joins to for its population.
    SETTLEMENTS: {"keys": {"code": "settlement_code",
                           "local_authority_code": "authority_code"}},
    STAT_AREA_CROSSWALK: {"keys": {"YISHUV_STAT11": "stat_area",
                                   "YESHUV_STAT_2022": "stat_area_2022",
                                   "LocalityCode2011": "settlement_code",
                                   "LocalityCode2022": "settlement_code"},
                          "group": "stat_areas"},
}

#: Join keys of map layers (they are analysed as layers already; only their
#: geo-info gains ``keys``).
LAYER_KEYS: dict[str, dict[str, str]] = {
    STAT_AREAS_2011: {"YISHUV_STAT11": "stat_area", "SEMEL_YISHUV": "settlement_code"},
    STAT_AREAS_2022: {"YISHUV_STAT22": "stat_area_2022", "SEMEL_YISHUV": "settlement_code"},
}


def is_source(table: str) -> bool:
    return table in TABLES


def keys(table: str) -> dict[str, str]:
    """{column: entity} of a listed table or layer; {} for any other."""
    spec = TABLES.get(table)
    if spec:
        return dict(spec["keys"])
    return dict(LAYER_KEYS.get(table) or {})


def compact(rec: dict, est: dict, lic: dict | None, fields: tuple) -> dict:
    """The catalogue row of a listed table, in the shape of
    geo_layers._compact, with ``kind: "table"``, ``geo: null`` and ``keys``."""
    n = est.get((rec["schema"], rec["table"]))
    if n is None and rec.get("est_rows"):
        n = int(rec["est_rows"])
    spec = TABLES.get(rec["table"]) or {}
    out = {
        "id": rec["table"],
        "title": rec.get("title") or rec["table"],
        "org": rec.get("organization") or "",
        "src": rec.get("source_type") or "",
        "url": rec.get("source_url") or "",
        "n": n,
        "mz": None,
        **(lic or {k: None for k in fields} | {"lic": "unknown"}),
        "kind": KIND,
        "geo": None,
        "keys": keys(rec["table"]),
    }
    if spec.get("year"):
        out["year"] = spec["year"]
    if spec.get("group"):
        out["group"] = spec["group"]
    return out
