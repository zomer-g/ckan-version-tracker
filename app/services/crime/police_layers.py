"""Two small map layers from the police cubes, in SQL with their shapes.

    over_crime_stat_area   cases per CBS statistical area (2011 division)
    over_crime_station     cases per police station area (GovMap)

A row per place that has cases, a column per year, the groups of the newest
full year, and a rate where the place has 1,000 residents. They are ordinary
``over_*`` tables, so /data, /api/tables/geo/layers and the tiles serve them
with no code of their own. 1-4 cases are NULL here, 0 is none: a layer is a
page, not a download (docs/crime-project/parallel-work.md).

Rebuilt when the edition of the police files changes (police_refresh); the
table's comment holds the edition it was built from.
"""
from __future__ import annotations

import logging

from app.services.crime import model, police, police_geo, police_query

logger = logging.getLogger(__name__)

GROUP_KEYS = {"עבירות כלפי הרכוש": "property", "עבירות נגד גוף": "bodily",
              "עבירות סדר ציבורי": "public_order", "עבירות מרמה": "fraud"}
_NOTE = ("תיקי חקירה לפי השנה שבה התרחשה העבירה, ולא לפי מועד פתיחת התיק. נספר כל מזהה תיק שונה. תיק עם עבירות משתי קבוצות נספר בשתיהן, ולכן "
         "הקבוצות אינן מסתכמות לסך. ערך ריק הוא 1 עד 4 תיקים. במרכזי ערים נרשמים גם תיקים "
         "של מבקרים, ולכן השיעור לתושב שם גבוה.")
LAYERS = {
    "over_crime_stat_area": {
        "level": "stat_area",
        "title": "פשיעה: תיקי חקירה לפי אזור סטטיסטי (חלוקת 2011)",
        "description": _NOTE + " השיעור ל-1,000 תושבים מחושב לפי אוכלוסיית 2022, רק באזור שיש בו "
                               "1,000 תושבים ומעלה. לרבים מהתיקים אין אזור במקור.",
        "owner": "משטרת ישראל; הלמ\"ס",
    },
    "over_crime_station": {
        "level": "station",
        "title": "פשיעה: תיקי חקירה לפי אזור תחנת משטרה",
        "description": _NOTE,
        "owner": "משטרת ישראל; מפ\"י",
    },
}
LOCK_KEY = 88_094


def is_layer(table: str | None) -> bool:
    return table in LAYERS


def _shown(n: int) -> int | None:
    return model.shown_count(n)["count"]


def rows(level: str) -> tuple[list[tuple[str, str]], list[tuple]]:
    """(columns with their SQL types, rows) of one layer, without the shape."""
    years = sorted(police_query.years())
    full = police_query.last_full_year()
    cols = [("code", "text"), ("name", "text")]
    if level == "stat_area":
        cols += [("settlement_code", "integer"), ("main_function", "text"),
                 (f"population_{police_geo.POPULATION_YEAR}", "integer")]
    cols += [(f"cases_{y}", "integer") for y in years]
    cols += [(f"{key}_{full}", "integer") for key in GROUP_KEYS.values()]
    if level == "stat_area":
        cols.append((f"rate_{full}", "numeric"))

    col = police_query.LEVEL_COLUMN[level]
    code = "s.name" if level == "station" else f"f.{col}::VARCHAR"
    join = "JOIN stations s USING (station_no)" if level == "station" else ""
    base = f"FROM facts f {join} WHERE f.{col} IS NOT NULL"
    total = {(r["code"], r["year"]): r["n"] for r in police.fetch(
        f"SELECT {code} AS code, year, count(DISTINCT case_no) AS n {base} GROUP BY 1, 2")}
    names = police_query.names()["groups"]
    group = {(r["code"], names.get(r["group_code"])): r["n"] for r in police.fetch(
        f"SELECT {code} AS code, group_code, count(DISTINCT case_no) AS n {base} AND year = ? "
        "GROUP BY 1, 2", [full])}
    places = police_query.places(level)
    out = []
    for c in sorted({k[0] for k in total}):
        p = places.get(c) or {}
        row: list = [c, p.get("name") or c]
        if level == "stat_area":
            row += [int(c) // 10000, p.get("use") or None, p.get("population")]
        row += [_shown(total.get((c, y), 0)) for y in years]
        row += [_shown(group.get((c, g), 0)) for g in GROUP_KEYS]
        if level == "stat_area":
            row.append(model.rate_per_1000(total.get((c, full), 0), p.get("population")))
        out.append(tuple(row))
    return cols, out


def captions(columns: list[str]) -> dict[str, str]:
    """Hebrew captions of the columns, for the popup and /data."""
    fixed = {"code": "קוד", "name": "שם", "settlement_code": "סמל יישוב", "main_function": "שימוש עיקרי"}
    heads = {"population": "תושבים", "cases": "תיקים", "rate": "תיקים ל-1,000 תושבים",
             **{key: f"תיקים, {g}" for g, key in GROUP_KEYS.items()}}
    out = {}
    for c in columns:
        head, _, year = c.rpartition("_")
        if c in fixed:
            out[c] = fixed[c]
        elif head in heads:
            out[c] = f"{heads[head]}, {year}"
    return out


def statements(table: str, cols: list[tuple[str, str]], pg: str, sig: str,
               role: str | None) -> tuple[list[str], list[str]]:
    """(build, swap): ``<table>__new`` from the temporary ``crime_stage``, then
    in place of the live table."""
    names = ", ".join(f's."{c}"' for c, _ in cols)
    if LAYERS[table]["level"] == "stat_area":
        shape = (f'SELECT DISTINCT ON (btrim("YISHUV_STAT11")) btrim("YISHUV_STAT11") AS code, geom '
                 f'FROM {police_geo.STAT_AREA_TABLE} WHERE last_seen IS NULL AND geom IS NOT NULL '
                 'ORDER BY btrim("YISHUV_STAT11"), first_seen DESC')
    else:
        src = police_geo.STATION_TABLE
        shape = (f"SELECT btrim(tahananame) AS code, {pg}.ST_Union(geom) AS geom FROM {src} "
                 "WHERE geom IS NOT NULL AND _first_seen >= "
                 f"(SELECT max(_first_seen) - interval '6 hours' FROM {src}) GROUP BY 1")
    build = [
        f"DROP TABLE IF EXISTS public.{table}__new",
        f"CREATE TABLE public.{table}__new AS SELECT {names}, g.geom::{pg}.geometry(Geometry, 4326) AS geom "
        f"FROM crime_stage s JOIN ({shape}) g USING (code)",
        f"CREATE INDEX {table}__new_geom ON public.{table}__new USING gist (geom)",
        f"COMMENT ON TABLE public.{table}__new IS '{sig}'",
        f"ANALYZE public.{table}__new",
    ]
    if role:
        build.append(f'GRANT SELECT ON public.{table}__new TO "{role}"')
    swap = [
        f"DROP TABLE IF EXISTS public.{table}",
        f"ALTER TABLE public.{table}__new RENAME TO {table}",
        f"ALTER INDEX public.{table}__new_geom RENAME TO {table}_geom",
    ]
    return build, swap


async def ensure(sig: str) -> dict[str, int]:
    """Write the layers whose table is not of this edition. Returns rows written."""
    import asyncio

    from app.services import append_store, data_catalog, postgis_schema
    from app.services.index_mirror import _readonly_role

    pool = await append_store.get_pool()
    pg, written = postgis_schema.qschema(), {}
    for table, spec in LAYERS.items():
        cols, data = await asyncio.to_thread(rows, spec["level"])
        async with pool.acquire() as conn:
            async with conn.transaction():
                # One process at a time: at a deploy the old one is still up.
                if not await conn.fetchval("SELECT pg_try_advisory_xact_lock($1)", LOCK_KEY):
                    continue
                if await conn.fetchval("SELECT obj_description(to_regclass($1), 'pg_class')",
                                       f"public.{table}") == sig:
                    continue
                await conn.execute("SET LOCAL statement_timeout = '300s'")
                await conn.execute("CREATE TEMP TABLE crime_stage ("
                                   + ", ".join(f'"{c}" {t}' for c, t in cols) + ") ON COMMIT DROP")
                await conn.copy_records_to_table("crime_stage", records=data,
                                                 columns=[c for c, _ in cols])
                build, swap = statements(table, cols, pg, sig, _readonly_role())
                for stmt in build:
                    await conn.execute(stmt)
                await conn.execute("SET LOCAL lock_timeout = '30s'")
                for stmt in swap:
                    await conn.execute(stmt)
                written[table] = await conn.fetchval(f"SELECT count(*) FROM public.{table}")
    if written:
        logger.info("crime police: layers %s", written)
        data_catalog.invalidate_catalog_cache()
        from app.api import geo_layers
        geo_layers.clear_caches()
    return written
