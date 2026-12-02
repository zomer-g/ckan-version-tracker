"""Building floors: cadastre parcels that have a floor count, as map tiles.

    GET /api/buildings/floors/{z}/{x}/{y}.geojson

One z 15 tile of parcels (Survey of Israel cadastre) whose assets in the assets
gazetteer (גזטיר הנכסים) carry a floor count, each with that count, so a 3D map
can raise the parcel to its building height. Answered at z 15 only, so a tile
is a stable URL that caches.

Rows come from ``over_re_parcel_gazetteer`` (the gazetteer rolled up per
parcel, see nadlan_index.build_gazetteer): ``floors_max`` is the highest
``BuildingFloors`` of the parcel's assets. The gazetteer knows a parcel by
גוש/חלקה only, not by its building, so a parcel with several buildings rises
to its tallest one.

The shape table keeps every version of a parcel that is still in force, so a
parcel can appear more than once; each parcel keeps its newest shape (by
SYS_DATE, as the parcel spine does). It joins the gazetteer on the exact
``parcel_key`` (גוש, suffix, חלקה), so a suffixed block never borrows another
block's floors and no parcel comes back twice. The feature id is the suffix-less
"gush-parcel", the same as ``gp_key`` and the price map's parcel id.

A parcel that crosses a tile edge comes back whole in every tile it touches,
with the same id: the client keeps one copy.

Measured on the production database (2.12.2026), warm, through the GiST index
on the shape table: the densest Tel Aviv tile (x 19549, y 13297) returns 1,290
parcels in 0.14 s.
"""
from __future__ import annotations

import json
import time

from fastapi import APIRouter, HTTPException, Path, Request, Response

from app.rate_limit import limiter
from app.services import append_store, postgis_schema

router = APIRouter(prefix="/api/buildings", tags=["buildings"])

ZOOM = 15
SHAPES = "current.append_shape_ff3176b1"
GAZ = "public.over_re_parcel_gazetteer"
TOL = 0.000004  # simplify tolerance in degrees, as the price map's parcels
MAX_FEATURES = 8000
_TIMEOUT_MS = 20000
_TTL = 24 * 3600.0  # the gazetteer is rebuilt rarely
_CACHE_MAX = 4000
_cache: dict[str, tuple[float, bytes]] = {}
CACHE_CONTROL = "public, max-age=604800, stale-while-revalidate=86400"

# property name in the feature -> gazetteer column
PROPS = {"f": "floors_max", "y0": "building_year_min", "y1": "building_year_max",
         "d": "n_dwellings"}


def build_sql(pg: str) -> str:
    """The query for one tile. Arguments: $1 z, $2 x, $3 y."""
    return f"""
    WITH bx AS (SELECT {pg}.ST_Transform({pg}.ST_TileEnvelope($1, $2, $3), 4326) AS g),
    a AS (
        SELECT DISTINCT ON (k) k, geom FROM (
            SELECT public.over_parcel_key(s."GUSH_NUM", s."GUSH_SUFFI", s."PARCEL") AS k,
                   s.geom, s."SYS_DATE" AS sd
            FROM {SHAPES} s, bx
            WHERE s.geom OPERATOR({pg}.&&) bx.g AND {pg}.ST_Intersects(s.geom, bx.g)
        ) s
        WHERE k IS NOT NULL
        ORDER BY k, sd DESC NULLS LAST
    )
    SELECT split_part(a.k, '-', 1) || '-' || split_part(a.k, '-', 3) AS id,
           g.floors_max, g.building_year_min, g.building_year_max, g.n_dwellings,
           {pg}.ST_AsGeoJSON({pg}.ST_SimplifyPreserveTopology(a.geom, {TOL}), 6) AS geom
    FROM a JOIN {GAZ} g ON g.parcel_key = a.k
    WHERE g.floors_max IS NOT NULL
    ORDER BY 1
    LIMIT {MAX_FEATURES + 1}"""


def feature(r: dict) -> dict | None:
    if not r.get("geom") or r.get("floors_max") is None:
        return None
    props: dict = {"id": r["id"]}
    for name, col in PROPS.items():
        if r.get(col) is not None:
            props[name] = int(r[col])
    return {"type": "Feature", "id": r["id"], "geometry": json.loads(r["geom"]),
            "properties": props}


async def _fetch(sql: str, *args) -> list[dict]:
    pool = await append_store.get_readonly_pool()
    async with pool.acquire() as conn:
        async with conn.transaction(readonly=True):
            await conn.execute(f"SET LOCAL statement_timeout = {_TIMEOUT_MS}")
            rows = await conn.fetch(sql, *args)
    return [dict(r) for r in rows]


@router.get("/floors/{z}/{x}/{y}.geojson")
@limiter.limit("240/minute")
async def floors_tile(
    request: Request,
    z: int = Path(..., ge=0, le=22),
    x: int = Path(..., ge=0),
    y: int = Path(..., ge=0),
):
    """Parcels in one z 15 tile with the floor count of their buildings."""
    if z != ZOOM:
        raise HTTPException(status_code=400, detail=f"served at z {ZOOM} only")
    if x >= 2 ** z or y >= 2 ** z:
        raise HTTPException(status_code=400, detail="tile out of range")
    key = f"{z}/{x}/{y}"
    hit = _cache.get(key)
    if hit and time.monotonic() - hit[0] < _TTL:
        body = hit[1]
    else:
        rows = await _fetch(build_sql(postgis_schema.qschema()), z, x, y)
        feats = [f for f in (feature(r) for r in rows[:MAX_FEATURES]) if f]
        body = json.dumps({
            "type": "FeatureCollection", "features": feats,
            "capped": len(rows) > MAX_FEATURES,
            "source": "גזטיר הנכסים; המרכז למיפוי ישראל, שכבת החלקות. דרך גרסאות לעם",
        }, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        if len(_cache) >= _CACHE_MAX:
            for k in sorted(_cache, key=lambda k: _cache[k][0])[: _CACHE_MAX // 4]:
                _cache.pop(k, None)
        _cache[key] = (time.monotonic(), body)
    return Response(body, media_type="application/geo+json",
                    headers={"Cache-Control": CACHE_CONTROL,
                             "Access-Control-Allow-Origin": "*"})
