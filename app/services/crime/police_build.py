"""The yearly police files -> Parquet: the rows, and one cube per level.

``build(files, out)`` is the whole computation and needs no database: it reads
the files as the publisher's CSV columns, so it runs the same on production, on
a laptop and in the tests. Rows an unclosed quote swallowed are recovered here
too (services/csv_repair), so the counts are right even while a table still
holds the broken load.

Output in ``out``:

    rows.parquet            every published row; codes without leading zeros
    cube_<level>.parquet    distinct cases by place, quarter, group and type
    manifest.json           per year: rows, cases, last quarter, source
"""
from __future__ import annotations

import csv
import json
import logging
import os
import shutil
import time

from app.services import csv_repair
from app.services.crime import model, police

logger = logging.getLogger(__name__)

COLUMNS = ("FictiveIDNumber", "Year", "Quarter", "YeshuvKod", "Yeshuv", "PoliceDistrictKod",
           "PoliceDistrict", "PoliceMerhavKod", "PoliceMerhav", "PoliceStationKod",
           "PoliceStation", "municipalKod", "municipalName", "StatisticAreaKod",
           "StatisticArea", "StatisticGroupKod", "StatisticGroup", "StatisticTypeKod",
           "StatisticType")
NO_PLACE = "לא צוין"
_CSV = ("read_csv(?, header=true, all_varchar=true, delim=',', quote='\"', escape='\"', "
        "max_line_size=4000000, parallel=false)")


def _q(names) -> str:
    return ", ".join(f'"{n}"' for n in names)


def _in(names) -> str:
    return "(" + ", ".join("'" + n.replace("'", "''") + "'" for n in names) + ")"


def _read_year(db, path: str) -> int:
    """Append one file to ``raw``; returns how many rows were recovered."""
    db.execute(f"CREATE OR REPLACE TEMP TABLE f AS SELECT {_q(COLUMNS)} FROM {_CSV}", [path])
    broken = " OR ".join(f"contains(\"{c}\", chr(10))" for c in COLUMNS)
    held = db.execute(f"SELECT * FROM f WHERE {broken}").fetchall()
    recovered = 0
    if held:
        # Through a file, not one INSERT per row: a year holds 200,000 of these.
        fixed = path + ".fixed"
        with open(fixed, "w", encoding="utf-8", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(COLUMNS)
            for row in held:
                parts = csv_repair.split_swallowed(["" if v is None else v for v in row],
                                                   len(COLUMNS)) or [row]
                recovered += len(parts) - 1
                w.writerows(parts)
        db.execute(f"DELETE FROM f WHERE {broken}")
        db.execute(f"INSERT INTO f SELECT {_q(COLUMNS)} FROM {_CSV}", [fixed])
        os.remove(fixed)
    db.execute("INSERT INTO raw SELECT * FROM f")
    db.execute("DROP TABLE f")
    return recovered


# A place is its code; without one, what the source wrote instead. The name is
# the one in the newest file, so a place renamed between files is one place.
_PLACE = {
    "country": ("''", "'כל הארץ'"),
    "settlement": ("coalesce(yeshuv_code::VARCHAR, '')",
                   "CASE WHEN yeshuv_code IS NULL THEN coalesce(municipal, '{none}') END"),
    "station": ("coalesce(station_area, '')",
                "CASE WHEN station_area IS NULL THEN coalesce(station, '{none}') END"),
    "stat_area": ("coalesce(area_kod::VARCHAR, '')",
                  "CASE WHEN area_kod IS NULL THEN coalesce(yeshuv, municipal, '{none}') END"),
}
_NAME = {"settlement": "yeshuv", "station": "station", "stat_area": "area_name"}


def _cube_sql(level: str) -> list[str]:
    """Counted on integers (place, group, type, case number):
    distinct counts over text took minutes. Names are joined at the end."""
    code, raw = (x.replace("{none}", NO_PLACE) for x in _PLACE[level])
    allowed = f"g.grp IN {_in(model.AREA_GROUPS)}" if level == "stat_area" else "true"
    name = f"arg_max({_NAME[level]}, year)" if level in _NAME else "NULL::VARCHAR"
    counted = "year, quarter, count(DISTINCT case_no)::INTEGER AS cases FROM k GROUP BY"
    return [f"""
        CREATE OR REPLACE TEMP TABLE places AS
        SELECT row_number() OVER ()::INTEGER AS pid, * FROM (
            SELECT {code} AS area_code, {raw} AS raw_place, any_value(yeshuv_code) AS yeshuv_code,
                   {name} AS newest_name
            FROM rows GROUP BY ALL)""", f"""
        CREATE OR REPLACE TEMP TABLE k AS
        SELECT DISTINCT p.pid, r.year, r.quarter, r.group_code AS gk, r.type_code AS tk, r.case_no
        FROM (SELECT *, {code} AS area_code, {raw} AS raw_place FROM rows) r
        JOIN places p ON p.area_code = r.area_code
                     AND p.raw_place IS NOT DISTINCT FROM r.raw_place""", f"""
        CREATE OR REPLACE TEMP TABLE cube AS
        WITH c AS (
            SELECT pid, 0 AS depth, NULL::BIGINT AS gk, NULL::BIGINT AS tk, {counted} ALL
            UNION ALL SELECT pid, 1, gk, NULL, {counted} ALL
            UNION ALL SELECT pid, 2, gk, tk, {counted} ALL)
        SELECT p.area_code, coalesce(p.raw_place, p.newest_name, '') AS place_raw, p.yeshuv_code,
               c.year, c.quarter,
               CASE WHEN c.depth = 0 THEN '' ELSE g.grp END AS offence_group,
               CASE WHEN c.depth < 2 THEN '' ELSE t.typ END AS offence_type, c.cases
        FROM c JOIN places p USING (pid)
        LEFT JOIN group_names g ON g.group_code IS NOT DISTINCT FROM c.gk AND c.depth > 0
        LEFT JOIN type_names t ON t.type_code IS NOT DISTINCT FROM c.tk AND c.depth = 2
        WHERE (c.depth = 0 OR ({allowed}))
          AND (c.depth < 2 OR g.grp NOT IN {_in(police.UNTYPED_GROUPS)})
        ORDER BY 1, 2, 4, 5, 6, 7"""]


def build(files: dict[int, dict], out: str) -> dict:
    """``files``: year -> {"path": a CSV with COLUMNS, "source_id": ...}.
    Writes everything to ``out`` and returns the manifest. The directory is
    replaced as a whole at the end, so a reader never sees half a build."""
    import duckdb

    t0 = time.monotonic()
    tmp = out.rstrip("/\\") + ".new"
    shutil.rmtree(tmp, ignore_errors=True)
    os.makedirs(tmp)
    db = duckdb.connect(os.path.join(tmp, "work.db"),
                        config={"threads": 2, "memory_limit": "700MB",
                                "temp_directory": os.path.join(tmp, "spill")})
    try:
        db.execute(f"CREATE TABLE raw ({', '.join(f'{chr(34)}{c}{chr(34)} VARCHAR' for c in COLUMNS)})")
        recovered = {}
        for year in sorted(files):
            recovered[year] = _read_year(db, files[year]["path"])
            logger.info("crime police: read %s at %.0fs", year, time.monotonic() - t0)
        db.execute("CREATE TEMP TABLE stations (code BIGINT, name VARCHAR)")
        db.executemany("INSERT INTO stations VALUES (?, ?)",
                       [(int(k), v) for k, v in police.station_areas().items()])

        def text(c):
            return f"nullif(trim(\"{c}\"), '')"

        def code(c):  # "00005000", "5000" and "5000.0" are one code
            return f"try_cast(try_cast({text(c)} AS DOUBLE) AS BIGINT)"

        rows = os.path.join(tmp, "rows.parquet").replace("'", "''")
        # Group and type names: one spelling per code, the newest file's. A year
        # quotes ע"י in three ways.
        db.execute(f"""
            CREATE TEMP TABLE t AS (
                SELECT "FictiveIDNumber" AS id, {code('Year')}::SMALLINT AS year,
                       try_cast(right({text('Quarter')}, 1) AS TINYINT) AS quarter,
                       {code('YeshuvKod')} AS yeshuv_code, {text('Yeshuv')} AS yeshuv,
                       {text('PoliceDistrict')} AS district, {text('PoliceMerhav')} AS merhav,
                       {code('PoliceStationKod')} AS station_code, {text('PoliceStation')} AS station,
                       {code('municipalKod')} AS municipal_code, {text('municipalName')} AS municipal,
                       {code('StatisticAreaKod')} AS area_kod, {text('StatisticArea')} AS area_name,
                       {code('StatisticGroupKod')} AS group_code, {text('StatisticGroup')} AS g,
                       {code('StatisticTypeKod')} AS type_code, {text('StatisticType')} AS ty
                FROM raw)""")
        db.execute("DROP TABLE raw")
        for table, key, col in (("group_names", "group_code", "g AS grp"),
                                ("type_names", "type_code", "ty AS typ")):
            src, alias = col.split(" AS ")
            db.execute(f"CREATE TEMP TABLE {table} AS SELECT {key}, "
                       f"coalesce(arg_max({src}, year), '{NO_PLACE}') AS {alias} FROM t GROUP BY 1")
        # A case is an id within its year's file (three ids appear in two years).
        db.execute("CREATE TEMP TABLE case_ids AS SELECT row_number() OVER ()::INTEGER AS case_no, "
                   "year, id FROM (SELECT DISTINCT year, id FROM t)")
        db.execute("""
            CREATE TABLE rows AS
            SELECT t.* EXCLUDE (g, ty), gn.grp, tn.typ, s.name AS station_area, c.case_no
            FROM t JOIN case_ids c ON c.year = t.year AND c.id = t.id
                   LEFT JOIN group_names gn ON gn.group_code IS NOT DISTINCT FROM t.group_code
                   LEFT JOIN type_names tn ON tn.type_code IS NOT DISTINCT FROM t.type_code
                   LEFT JOIN stations s ON s.code = t.station_code""")
        db.execute("DROP TABLE t")
        db.execute(f"COPY (SELECT * FROM rows ORDER BY year, yeshuv_code, area_kod, quarter, id) "
                   f"TO '{rows}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 50000)")
        for level in police.LEVELS:
            path = os.path.join(tmp, f"cube_{level}.parquet").replace("'", "''")
            for sql in _cube_sql(level):
                db.execute(sql)
            db.execute(f"COPY cube TO '{path}' (FORMAT parquet, COMPRESSION zstd)")
            logger.info("crime police: cube %s at %.0fs", level, time.monotonic() - t0)
        years = {}
        for y, n, cases, q, area, settled in db.execute("""
                SELECT year, count(*), count(DISTINCT case_no), max(quarter),
                       count(DISTINCT case_no) FILTER (area_kod IS NOT NULL),
                       count(DISTINCT case_no) FILTER (yeshuv_code IS NOT NULL)
                FROM rows GROUP BY 1 ORDER BY 1""").fetchall():
            f = files.get(y, {})
            years[str(y)] = {"rows": n, "cases": cases, "quarters": q, "cases_with_area": area,
                             "cases_with_settlement": settled, "recovered": recovered.get(y, 0),
                             **{k: v for k, v in f.items() if k != "path"}}
    finally:
        db.close()
    manifest = {"years": years, "seconds": round(time.monotonic() - t0, 1)}
    os.remove(os.path.join(tmp, "work.db"))
    shutil.rmtree(os.path.join(tmp, "spill"), ignore_errors=True)
    with open(os.path.join(tmp, "manifest.json"), "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, ensure_ascii=False, indent=1)
    shutil.rmtree(out, ignore_errors=True)
    os.replace(tmp, out)
    return manifest


def main(spec_path: str, out: str) -> None:
    """``python -m app.services.crime.police_build spec.json out``: the build in
    a process of its own, so its memory goes back to the system when it ends."""
    with open(spec_path, encoding="utf-8") as fh:
        files = {int(y): v for y, v in json.load(fh).items()}
    print(json.dumps(build(files, out), ensure_ascii=True))


if __name__ == "__main__":
    import sys

    logging.basicConfig(level=logging.INFO)
    main(sys.argv[1], sys.argv[2])
