"""The police's yearly case files as counts, in memory.

One file a year on data.gov.il (``crime_records_data``): a row per OFFENCE, with
the case it belongs to (``FictiveIDNumber``), the quarter, the settlement, the
statistical area (CBS 2011 division) and the station. A case with three offences
is three rows, so a case is counted by its distinct id, and a case with offences
in two groups counts in both: **groups and types never add up to the total**.
Quarters do add up to a year: no case is in two quarters of one place.

``police_build`` turns the yearly files into Parquet, one file of rows and one
cube per level; this module loads the cubes and answers from them.

    cube(level)  rows shaped as model.COLUMNS, by quarter

Every cube holds three depths, told apart by the empty string: all cases
(group "" and type ""), a group's cases (type ""), a type's cases. Take ONE
depth (``detail=``); adding depths counts the same case again.
"""
from __future__ import annotations

import json
import logging
import os
import tempfile
import threading

from app.services.crime import model

logger = logging.getLogger(__name__)

LEVELS = ("country", "settlement", "station", "stat_area")
DETAILS = ("total", "group", "type")
# No murder figures until the published sources agree with each other
# (docs/crime-project/parallel-work.md): this group has no breakdown by type.
UNTYPED_GROUPS = ("עבירות נגד אדם",)
SOURCE = "משטרת ישראל, נתוני פשיעה (data.gov.il). דרך גרסאות לעם"

_QUARTERS = (("01-01", "03-31"), ("04-01", "06-30"), ("07-01", "09-30"), ("10-01", "12-31"))
_lock = threading.Lock()
_state: dict = {"db": None, "manifest": None, "dir": None}


class NotReady(RuntimeError):
    """The cubes have not been built or fetched in this process yet."""


def data_dir() -> str:
    return os.environ.get("CRIME_POLICE_DIR") or os.path.join(tempfile.gettempdir(), "crime-police")


def station_areas() -> dict[str, str]:
    """Police station code -> the name of its area in GovMap's layer of station
    areas. A code that is not here has no polygon."""
    path = os.path.join(os.path.dirname(__file__), "police_stations.json")
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def load(directory: str | None = None) -> dict:
    """Open the build in ``directory``; returns its manifest.

    ``facts`` (one narrow row per offence, all integers) is held in memory and
    answers the page; the cubes and the full rows are read from their files."""
    import duckdb

    directory = directory or data_dir()
    path = os.path.join(directory, "manifest.json")
    if not os.path.exists(path):
        raise NotReady("the police cubes are not built yet")
    with open(path, encoding="utf-8") as fh:
        manifest = json.load(fh)
    db = duckdb.connect(config={"threads": 2, "memory_limit": "512MB"})
    for level in LEVELS:
        file = os.path.join(directory, f"cube_{level}.parquet").replace("'", "''")
        db.execute(f"CREATE VIEW cube_{level} AS SELECT * FROM read_parquet('{file}')")
    rows = os.path.join(directory, "rows.parquet").replace("'", "''")
    db.execute(f"CREATE VIEW rows AS SELECT * FROM read_parquet('{rows}')")
    db.execute("""
        CREATE TABLE stations AS SELECT row_number() OVER (ORDER BY name)::SMALLINT AS station_no, name
        FROM (SELECT DISTINCT station_area AS name FROM rows WHERE station_area IS NOT NULL)""")
    # A case without a settlement of its own is its regional council's (councils.py).
    from app.services.crime import councils
    raw = [r[0] for r in db.execute("SELECT DISTINCT municipal FROM rows WHERE yeshuv_code IS NULL "
                                    "AND municipal IS NOT NULL").fetchall()]
    db.execute("CREATE TABLE council_names (raw VARCHAR, code INTEGER)")
    db.execute("CREATE TABLE council_members (yeshuv INTEGER, code INTEGER)")
    for table, pairs in (("council_names", [(n, c) for n in raw if (c := councils.code_of(n))]),
                         ("council_members", list(councils.folded().items()))):
        if pairs:                       # one statement: a thousand single inserts take seconds
            db.execute(f"INSERT INTO {table} VALUES {', '.join(['(?, ?)'] * len(pairs))}",
                       [v for pair in pairs for v in pair])
    db.execute("""
        CREATE TABLE facts AS
        SELECT r.year, r.quarter, r.case_no, r.yeshuv_code::INTEGER AS yeshuv_code,
               r.area_kod::INTEGER AS area_kod, s.station_no,
               r.group_code::SMALLINT AS group_code, r.type_code::INTEGER AS type_code,
               coalesce(m.code, n.code) AS council
        FROM rows r LEFT JOIN stations s ON s.name = r.station_area
        LEFT JOIN council_members m ON m.yeshuv = r.yeshuv_code
        LEFT JOIN council_names n ON r.yeshuv_code IS NULL AND n.raw = r.municipal""")
    with _lock:
        _state.update(db=db, manifest=manifest, dir=directory)
    return manifest


def is_ready() -> bool:
    return _state["db"] is not None


def directory() -> str:
    """Where the loaded build lives (its geo_<level>.json are served from there)."""
    return _state["dir"] or data_dir()


def manifest() -> dict:
    if _state["manifest"] is None:
        load()
    return _state["manifest"]


def fetch(sql: str, params: list | tuple = ()) -> list[dict]:
    """One read of the loaded data. A cursor of its own, so calls from several
    threads do not meet on one connection."""
    if _state["db"] is None:
        load()
    cur = _state["db"].cursor()
    try:
        cur.execute(sql, list(params))
        names = [d[0] for d in cur.description]
        return [dict(zip(names, r)) for r in cur.fetchall()]
    finally:
        cur.close()


def cube(level: str, *, years: tuple[int, ...] | list[int] | None = None,
         detail: str | None = None, area_code: str | None = None) -> list[dict]:
    """Cases opened, by place, quarter and offence, as ``model.COLUMNS`` rows.

    ``level``: "stat_area" (CBS 2011 division), "settlement", "station", or
    "country". ``detail``: "total", "group" or "type"; None returns all three
    depths, which must not be added together.

    ``area_code`` is a settlement code or an area code without leading zeros,
    or the station area's name; "" when the source gave no code, and then
    ``place_raw`` says what it did give (a regional council, for instance).
    A few cases (about 1% in 2025) carry an area on one row and none on another,
    so in "stat_area" the "" rows also hold cases that some area already has.
    A quarter with no row is a quarter with no published case. Groups that may
    not be shown per statistical area are not in that cube at all.
    """
    if level not in LEVELS:
        raise ValueError(f"unknown level {level!r}, expected one of {LEVELS}")
    where, params = ["true"], []
    if years is not None:
        where.append(f"year IN ({', '.join('?' * len(years))})" if years else "false")
        params += [int(y) for y in years]
    if detail is not None:
        if detail not in DETAILS:
            raise ValueError(f"unknown detail {detail!r}, expected one of {DETAILS}")
        where.append({"total": "offence_group = ''",
                      "group": "offence_group <> '' AND offence_type = ''",
                      "type": "offence_type <> ''"}[detail])
    if area_code is not None:
        where.append("area_code = ?")
        params.append(str(area_code))
    sources = {int(y): v.get("source_id", "") for y, v in manifest()["years"].items()}
    vintage = "2011" if level == "stat_area" else ""
    out = []
    for r in fetch(f"SELECT * FROM cube_{level} WHERE {' AND '.join(where)} "
                   "ORDER BY area_code, place_raw, year, quarter, offence_group, offence_type",
                   params):
        start, end = _QUARTERS[r["quarter"] - 1]
        out.append(dict(zip(model.COLUMNS, (
            f"police_cases_{level}", "case", r["offence_group"], r["offence_type"], level,
            r["area_code"], vintage, r["place_raw"], f"{r['year']}-{start}",
            f"{r['year']}-{end}", "quarter", r["cases"], False, sources.get(r["year"], "")))))
    return out
