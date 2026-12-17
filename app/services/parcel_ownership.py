"""Ownership per parcel (גוש+חלקה), with the parcel's polygon, by bounding box.

The land registry's ownership register (סוג בעלות בנכסים הרשומים בפנקסי
המקרקעין, ~2.9 M rows) is per SUB-parcel and has no geometry. A map wants one
row per parcel with its outline. Joining the register to the parcel layer at
request time means thousands of lookups per box and runs past any timeout, so
the per-parcel answer is computed once a day into a small table:

    over_re_parcel_ownership   gush, helka → ownership, types[], subparcels

``ownership`` is the single type when every sub-parcel has the same one, and
"מעורב" when they differ (empty values are ignored). The outline comes from
חלקות shape (the cadastre layer) at read time, through its GiST index.

The rebuild writes a new table and swaps it in by rename inside one
transaction, so a reader always sees a complete table.
"""
from __future__ import annotations

import json
import logging

from app.services import append_store, postgis_schema
from app.services.append_store import _qi

logger = logging.getLogger(__name__)
_X = postgis_schema.qschema

TABLE = "over_re_parcel_ownership"
#: סוג בעלות בנכסים הרשומים בפנקסי המקרקעין (data.gov.il, ministry_of_justice).
OWNERSHIP_TABLE = "append_tabu_asset_c3432698"
#: חלקות shape (israel_mapping_center) — the parcel polygons.
PARCELS_SHAPE_TABLE = "append_shape_ff3176b1"
MIXED = "מעורב"
MAX_FEATURES = 2_000
BUILD_TIMEOUT_S = 30 * 60

_NUM = "'^[0-9]{1,9}$'"


def build_sql(target: str) -> str:
    """The aggregation into ``target`` (one row per גוש+חלקה)."""
    src = f"public.{_qi(OWNERSHIP_TABLE)}"
    return f"""
        CREATE TABLE public.{_qi(target)} AS
        SELECT btrim("גוש")::int AS gush, btrim("חלקה")::int AS helka,
               CASE WHEN count(DISTINCT NULLIF(btrim("סוג בעלות"), '')) = 1
                    THEN min(NULLIF(btrim("סוג בעלות"), ''))
                    WHEN count(DISTINCT NULLIF(btrim("סוג בעלות"), '')) > 1
                    THEN '{MIXED}' END AS ownership,
               array_agg(DISTINCT NULLIF(btrim("סוג בעלות"), ''))
                 FILTER (WHERE NULLIF(btrim("סוג בעלות"), '') IS NOT NULL) AS types,
               count(*)::int AS subparcels
        FROM {src}
        WHERE last_seen IS NULL
          AND btrim("גוש") ~ {_NUM} AND btrim("חלקה") ~ {_NUM}
        GROUP BY 1, 2"""


async def build() -> dict:
    """Rebuild the table from the register's rows in force today."""
    tmp = TABLE + "_new"
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        if not await conn.fetchval("SELECT to_regclass($1)", f"public.{OWNERSHIP_TABLE}"):
            return {"status": "no_source"}
        await conn.execute(f"DROP TABLE IF EXISTS public.{_qi(tmp)}")
        await conn.execute(build_sql(tmp), timeout=BUILD_TIMEOUT_S)
        await conn.execute(
            f"CREATE UNIQUE INDEX ON public.{_qi(tmp)} (gush, helka)",
            timeout=BUILD_TIMEOUT_S)
        async with conn.transaction():
            await conn.execute(f"DROP TABLE IF EXISTS public.{_qi(TABLE)}")
            await conn.execute(f"ALTER TABLE public.{_qi(tmp)} RENAME TO {_qi(TABLE)}")
        from app.services.index_mirror import _readonly_role
        role = _readonly_role()
        if role:
            try:
                await conn.execute(f"GRANT SELECT ON public.{_qi(TABLE)} TO {_qi(role)}")
            except Exception:  # noqa: BLE001
                logger.debug("parcel ownership: grant failed", exc_info=True)
        n = await conn.fetchval(f"SELECT count(*) FROM public.{_qi(TABLE)}")
    logger.info("parcel ownership rebuilt: %s parcels", n)
    return {"status": "ok", "parcels": int(n)}


def bbox_sql() -> str:
    env = f"{_X()}.ST_MakeEnvelope($1, $2, $3, $4, 4326)"
    shp = f"public.{_qi(PARCELS_SHAPE_TABLE)}"
    return f"""
        WITH p AS MATERIALIZED (
            SELECT DISTINCT ON ("GUSH_NUM", "PARCEL")
                   "GUSH_NUM", "PARCEL", geom
            FROM {shp}
            WHERE last_seen IS NULL
              AND geom OPERATOR({_X()}.&&) {env}
              AND {_X()}.ST_Intersects(geom, {env})
              AND "GUSH_NUM" ~ {_NUM} AND "PARCEL" ~ {_NUM}
            ORDER BY "GUSH_NUM", "PARCEL", first_seen DESC
        )
        SELECT p."GUSH_NUM"::int AS gush, p."PARCEL"::int AS helka,
               o.ownership, o.types, o.subparcels,
               {_X()}.ST_AsGeoJSON(p.geom, 7) AS g
        FROM p
        LEFT JOIN public.{_qi(TABLE)} o
               ON o.gush = p."GUSH_NUM"::int AND o.helka = p."PARCEL"::int
        ORDER BY 1, 2
        LIMIT $5 OFFSET $6"""


async def features_in_bbox(box: tuple[float, float, float, float], *,
                           limit: int = 500, offset: int = 0) -> dict | None:
    """Parcels meeting ``box`` with their ownership. None before the first build."""
    limit = max(1, min(int(limit), MAX_FEATURES))
    offset = max(0, int(offset))
    async with append_store.public_read() as conn:
        if not await conn.fetchval("SELECT to_regclass($1)", f"public.{TABLE}"):
            return None
        rows = await conn.fetch(bbox_sql(), *box, limit + 1, offset)
    feats = [{
        "type": "Feature", "id": f"{r['gush']}/{r['helka']}",
        "geometry": json.loads(r["g"]) if r["g"] else None,
        "properties": {"gush": r["gush"], "helka": r["helka"],
                       "ownership": r["ownership"], "types": list(r["types"] or []),
                       "subparcels": r["subparcels"]},
    } for r in rows[:limit]]
    return {"features": feats, "more": len(rows) > limit}
