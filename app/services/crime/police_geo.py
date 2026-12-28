"""The shapes and the residents behind the police map, one file per level.

    geo_stat_area.json    the CBS 2011 areas, with their 2022 population
    geo_settlement.json   the same areas, joined per settlement
    geo_station.json      the police's station areas (GovMap)

Shapes are simplified to about ten metres: they are drawn, not measured. CBS
publishes population on the 2011 division for every year 2015-2022
(``cbs-pub_file``); 2022 is the last, and it is the one used for an area's rate.
A settlement's rate takes the residents of each year (``residents.py``).
"""
from __future__ import annotations

import json
import os

LEVELS = ("stat_area", "settlement", "station")
POPULATION_YEAR = 2022
# "שכבת אזורים סטטיסטיים 2011 - נתוני אוכלוסייה משנת 2022", dataset 72ab26e6.
STAT_AREA_TABLE = 'public."append_cbs_pub_file_903aed88_72ab26e6"'
STATION_TABLE = 'idx."govmap_24_62c3f626_b10742b8"'
_TOLERANCE = 0.0001


def population(v) -> int | None:
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


def stat_area_sql(pg: str) -> str:
    return f"""
        SELECT DISTINCT ON (btrim("YISHUV_STAT11"))
               btrim("YISHUV_STAT11") AS code, btrim("SEMEL_YESHUV") AS settlement_code,
               btrim("Shem_Yishuv") AS settlement, btrim("Main_Function_Txt") AS main_function,
               btrim("Pop_Total") AS population,
               {pg}.ST_AsGeoJSON({pg}.ST_SimplifyPreserveTopology(geom, {_TOLERANCE}), 5) AS geo
        FROM {STAT_AREA_TABLE}
        WHERE last_seen IS NULL AND geom IS NOT NULL
        ORDER BY btrim("YISHUV_STAT11"), first_seen DESC"""


def settlement_sql(pg: str) -> str:
    # The union closes the seams between a settlement's areas; the tiny buffer
    # is for areas whose shared border was digitised twice.
    return f"""
        SELECT btrim("SEMEL_YESHUV") AS code, max(btrim("Shem_Yishuv")) AS settlement,
               {pg}.ST_AsGeoJSON({pg}.ST_SimplifyPreserveTopology(
                   {pg}.ST_Union({pg}.ST_Buffer(geom, 0.00002)), {_TOLERANCE * 2}), 5) AS geo
        FROM {STAT_AREA_TABLE}
        WHERE last_seen IS NULL AND geom IS NOT NULL
        GROUP BY 1"""


def station_sql(pg: str) -> str:
    return f"""
        SELECT btrim(tahananame) AS code, max(btrim(merhavname)) AS merhav,
               max(btrim(mahozname)) AS district,
               {pg}.ST_AsGeoJSON({pg}.ST_SimplifyPreserveTopology(
                   {pg}.ST_Union(geom), {_TOLERANCE * 2}), 5) AS geo
        FROM {STATION_TABLE}
        WHERE geom IS NOT NULL
          AND _first_seen >= (SELECT max(_first_seen) - interval '6 hours' FROM {STATION_TABLE})
        GROUP BY 1"""


def write(out: str, stat_areas: list[dict], settlements: list[dict], stations: list[dict]) -> dict:
    """Rows of the three queries -> the three files. Returns rows per level."""
    residents: dict[str, int] = {}
    for r in stat_areas:
        p = population(r.get("population"))
        if p is not None:
            residents[r["settlement_code"]] = residents.get(r["settlement_code"], 0) + p

    def save(level, rows, props):
        features = [{"type": "Feature", "properties": props(r), "geometry": json.loads(r["geo"])}
                    for r in rows if r.get("code") and r.get("geo")]
        with open(os.path.join(out, f"geo_{level}.json"), "w", encoding="utf-8") as fh:
            json.dump({"type": "FeatureCollection", "features": features}, fh,
                      ensure_ascii=False, separators=(",", ":"))
        return len(features)

    return {
        "stat_area": save("stat_area", stat_areas, lambda r: {
            "code": r["code"], "name": f"{r['settlement']}, אזור {int(r['code']) % 10000}",
            "settlement": r["settlement_code"], "use": r.get("main_function") or "",
            "population": population(r.get("population"))}),
        "settlement": save("settlement", settlements, lambda r: {
            "code": r["code"], "name": r["settlement"], "settlement": r["code"],
            "population": residents.get(r["code"])}),
        "station": save("station", stations, lambda r: {
            "code": r["code"], "name": r["code"], "merhav": r.get("merhav") or "",
            "population": None}),
    }
