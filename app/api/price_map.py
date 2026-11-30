"""מפת מחירים — the Tax Authority register's median price per sqm, per area.

    GET /api/deals/price-map/{level}/{z}/{x}/{y}.geojson?kind=apt&years=3

One map tile of areas, each with the median normalised price per sqm of the
deals inside it and the change against the period before. Four divisions:

* ``hood``   — neighbourhoods (Survey of Israel, GovMap layer 22), tile z 12
* ``stat``   — CBS 2022 statistical areas, tile z 12
* ``gush``   — registration blocks (sub-gush shapes), tile z 13
* ``parcel`` — parcels (Survey of Israel cadastre), tile z 15

Each level answers at one zoom only, so a tile is a stable URL that caches. An
area that crosses a tile edge comes back whole in every tile it touches, with
the same id: the client keeps one copy. Its median is over the whole area, not
the part inside the tile, so the copies agree.

The register has no point and no area per deal, only גוש/חלקה. ``gush`` and
``parcel`` join on those directly; ``hood`` and ``stat`` take the parcels whose
centroid falls inside the area (``over_re_parcels``, as deals_query does for
its neighbourhood and statistical-area filters).

Price per sqm is normalised by the share sold (deals_query.PPSQM_NORM): the
register's area is the whole asset's while the amount pays for the share only.
Values outside 3,000 to 300,000 ₪ per sqm and assets under 20 sqm are dropped
as not a sale of a home at market price. Median, never mean, and always beside
its count: one row can be a flat or a whole building.
"""
from __future__ import annotations

import datetime
import json
import time

from fastapi import APIRouter, HTTPException, Path, Query, Request, Response

from app.rate_limit import limiter
from app.services import append_store, postgis_schema, price_map_index
from app.services.price_map_index import TABLE as PPSQM_TABLE

router = APIRouter(prefix="/api/deals/price-map", tags=["deals"])

# level -> tile zoom, polygon table, id and name expressions, simplify tolerance
# in degrees, and the column that orders versions. A layer can hold the same
# area twice (two loads both still current), so each id keeps its newest row.
LEVELS: dict[str, dict] = {
    "hood": {
        "z": 12,
        "table": "idx.govmap_22_bd519a1c_f6a7046f",
        "id": 's."objectId"::text',
        "name": "concat_ws(', ', nullif(btrim(s.fname), ''), nullif(btrim(s.setl_name), ''))",
        "tol": 0.00004,
        "seen": "_first_seen",
        # every load of the layer is a full snapshot with new objectIds, and
        # the index keeps them all: only the latest load is the map as it is
        "where": "s._first_seen >= (SELECT max(_first_seen) - interval '6 hours' "
                 "FROM idx.govmap_22_bd519a1c_f6a7046f)",
    },
    "stat": {
        "z": 12,
        "table": "current.append_cbs_pub_file_42a1e1f0_693e114c",
        "id": 'btrim(s."YISHUV_STAT_2022")',
        "name": "concat_ws(' ', btrim(s.\"SHEM_YISHUV\"), 'אזור', "
                "nullif(regexp_replace(btrim(s.\"STAT_2022\"), '\\.0+$', ''), ''))",
        "tol": 0.00004,
    },
    "gush": {
        "z": 13,
        "table": "current.append_subgushallshape_aa29e909",
        "id": "concat_ws('-', btrim(s.\"GUSH_NUM\"), btrim(s.\"GUSH_SUFFI\"), btrim(s.\"SUB_GUSH_I\"))",
        "name": "'גוש ' || btrim(s.\"GUSH_NUM\")",
        "tol": 0.00001,
    },
    "parcel": {
        "z": 15,
        "table": "current.append_shape_ff3176b1",
        "id": "btrim(s.\"GUSH_NUM\") || '-' || btrim(s.\"PARCEL\")",
        "name": "'גוש ' || btrim(s.\"GUSH_NUM\") || ' חלקה ' || btrim(s.\"PARCEL\")",
        "tol": 0.000004,
    },
}

# kinds as sets of price_map_index kind codes: 1 flat, 2 house, 3 "מגורים"
KINDS: dict[str, tuple[int, ...]] = {"apt": (1,), "house": (2,), "res": (1, 2, 3)}

MAX_FEATURES = 6000
_TIMEOUT_MS = 20000
_TTL = 6 * 3600.0
_CACHE_MAX = 4000
_cache: dict[str, tuple[float, bytes]] = {}

CAVEATS = [
    "חציון המחיר למ\"ר מנורמל לפי החלק הנמכר (שווי / (שטח × חלק)), מתוך מאגר "
    "עסקאות הנדל\"ן של רשות המסים כפי שפורסם, בלי תיקון.",
    "שכונות ואזורים סטטיסטיים: לפי החלקות שמרכזן בתוך האזור. גושים וחלקות: לפי "
    "הגוש והחלקה הרשומים בעסקה.",
    "עסקאות שמחירן למ\"ר מחוץ ל-3,000 עד 300,000 ש\"ח, או ששטחן קטן מ-20 מ\"ר, אינן נספרות.",
]


def periods(years: int, today: datetime.date | None = None) -> tuple[int, int, int]:
    """(start of the previous period, start of this one, today) as YYYYMMDD."""
    today = today or datetime.date.today()

    def back(n: int) -> datetime.date:
        try:
            return today.replace(year=today.year - n)
        except ValueError:  # 29 Feb
            return today.replace(year=today.year - n, day=28)
    return (int(back(2 * years).strftime("%Y%m%d")), int(back(years).strftime("%Y%m%d")),
            int(today.strftime("%Y%m%d")))


def build_sql(level: str, pg: str) -> str:
    """The query for one tile. Arguments: $1 z, $2 x, $3 y, $4 kind codes
    (smallint[]), $5 previous-period start, $6 period start, $7 today (all
    YYYYMMDD ints).

    Deals come from the compact price_map_index table, read per (גוש, חלקה)
    pair, or per גוש, through a LATERAL index probe. ``OFFSET 0`` keeps the
    planner from flattening it into a join that scans by date instead."""
    L = LEVELS[level]
    if level == "gush":
        # one price per block number, shared by all its sub-gush shapes
        area_cols = 'btrim(s."GUSH_NUM") AS g, NULL::text AS h'
        pairs = "SELECT DISTINCT a.g AS k, a.g, NULL::text AS h FROM a"
        match = "t.gush = pr.g"
        key = "a.g"
    elif level == "parcel":
        area_cols = 'btrim(s."GUSH_NUM") AS g, btrim(s."PARCEL") AS h'
        pairs = "SELECT DISTINCT a.id AS k, a.g, a.h FROM a"
        match = "t.gush = pr.g AND t.chelka = pr.h"
        key = "a.id"
    else:
        # the parcels whose centroid falls inside the area
        area_cols = "NULL::text AS g, NULL::text AS h"
        pairs = f"""SELECT DISTINCT a.id AS k, r.gush::text AS g, r.parcel::text AS h
            FROM a JOIN public.over_re_parcels r
              ON r.centroid OPERATOR({pg}.&&) a.geom AND {pg}.ST_Contains(a.geom, r.centroid)"""
        match = "t.gush = pr.g AND t.chelka = pr.h"
        key = "a.id"
    return f"""
    WITH bx AS (SELECT {pg}.ST_Transform({pg}.ST_TileEnvelope($1, $2, $3), 4326) AS g),
    a AS (
        SELECT DISTINCT ON (1) {L['id']} AS id, {L['name']} AS name, s.geom, {area_cols}
        FROM {L['table']} s, bx
        WHERE s.geom OPERATOR({pg}.&&) bx.g AND {pg}.ST_Intersects(s.geom, bx.g)
          {"AND " + L["where"] if L.get("where") else ""}
        ORDER BY 1, s.{L.get("seen", "first_seen")} DESC
        LIMIT {MAX_FEATURES + 1}
    ),
    pr AS ({pairs}),
    d AS (
        SELECT pr.k, q.v, q.d FROM pr CROSS JOIN LATERAL (
            SELECT t.v, t.d FROM public.{PPSQM_TABLE} t
            WHERE {match}
              AND t.kind = ANY($4::smallint[]) AND t.d >= $5 AND t.d <= $7
            OFFSET 0) q
    ),
    m AS (
        SELECT k,
               count(*) FILTER (WHERE d >= $6) AS n,
               percentile_cont(0.5) WITHIN GROUP (ORDER BY v) FILTER (WHERE d >= $6) AS med,
               count(*) FILTER (WHERE d < $6) AS n0,
               percentile_cont(0.5) WITHIN GROUP (ORDER BY v) FILTER (WHERE d < $6) AS med0
        FROM d GROUP BY k
    )
    SELECT a.id, a.name, m.n, m.med, m.n0, m.med0,
           {pg}.ST_AsGeoJSON({pg}.ST_SimplifyPreserveTopology(a.geom, {L['tol']}), 6) AS geom
    FROM a LEFT JOIN m ON m.k = {key}"""


def feature(r: dict) -> dict | None:
    if not r.get("geom"):
        return None
    n, n0 = int(r.get("n") or 0), int(r.get("n0") or 0)
    med = round(float(r["med"])) if r.get("med") is not None and n else None
    med0 = round(float(r["med0"])) if r.get("med0") is not None and n0 else None
    props = {"id": r["id"], "name": r.get("name") or "", "n": n, "med": med, "n0": n0}
    # the change only where both periods stand on enough deals to mean anything
    if med and med0 and n >= 5 and n0 >= 5:
        props["chg"] = round((med / med0 - 1) * 100, 1)
    return {"type": "Feature", "id": r["id"], "geometry": json.loads(r["geom"]), "properties": props}


async def _fetch(sql: str, *args) -> list[dict]:
    pool = await append_store.get_readonly_pool()
    async with pool.acquire() as conn:
        async with conn.transaction(readonly=True):
            await conn.execute(f"SET LOCAL statement_timeout = {_TIMEOUT_MS}")
            rows = await conn.fetch(sql, *args)
    return [dict(r) for r in rows]


@router.get("/{level}/{z}/{x}/{y}.geojson")
@limiter.limit("240/minute")
async def price_map_tile(
    request: Request,
    level: str = Path(..., pattern="^(hood|stat|gush|parcel)$"),
    z: int = Path(..., ge=0, le=20),
    x: int = Path(..., ge=0),
    y: int = Path(..., ge=0),
    kind: str = Query("apt", pattern="^(apt|house|res)$"),
    years: int = Query(3, ge=1, le=5),
):
    """Areas in one tile with the median price per sqm of their deals."""
    L = LEVELS[level]
    if z != L["z"]:
        raise HTTPException(status_code=422, detail=f"level {level} is served at z {L['z']} only")
    if x >= 2 ** z or y >= 2 ** z:
        raise HTTPException(status_code=422, detail="tile out of range")
    p0, p1, today = periods(years)
    key = f"{level}/{z}/{x}/{y}/{kind}/{years}/{today}"
    hit = _cache.get(key)
    if hit and time.monotonic() - hit[0] < _TTL:
        body = hit[1]
    else:
        if not await price_map_index.ready():
            raise HTTPException(status_code=503, headers={"Retry-After": "60"},
                                detail="נתוני המחירים בהכנה. נסו שוב בעוד דקה.")
        rows = await _fetch(build_sql(level, postgis_schema.qschema()),
                            z, x, y, list(KINDS[kind]), p0, p1, today)
        feats = [f for f in (feature(r) for r in rows[:MAX_FEATURES]) if f]
        body = json.dumps({
            "type": "FeatureCollection", "features": feats,
            "level": level, "kind": kind, "years": years,
            "period": [str(p1), str(today)], "previous": [str(p0), str(p1)],
            "capped": len(rows) > MAX_FEATURES,
            "source": "רשות המסים, מאגר עסקאות הנדל\"ן; מפ\"י; הלמ\"ס. דרך גרסאות לעם",
            "caveats": CAVEATS,
        }, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        if len(_cache) >= _CACHE_MAX:
            for k in sorted(_cache, key=lambda k: _cache[k][0])[: _CACHE_MAX // 4]:
                _cache.pop(k, None)
        _cache[key] = (time.monotonic(), body)
    return Response(body, media_type="application/geo+json",
                    headers={"Cache-Control": "public, max-age=21600"})
