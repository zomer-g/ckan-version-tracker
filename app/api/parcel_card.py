"""כרטיס נכס: everything OVER knows about one parcel, in one answer.

    GET /api/nadlan/card?lat=&lon=           the parcel under a map click
    GET /api/nadlan/card?gush=&helka=        or by גוש/חלקה (&suffix=)

Built for a map that opens a card when a building is clicked (topo-il): one
request per click instead of the five or six the nadlan family would need, and
an answer that caches. Sections, each ``null`` when its source has nothing:

* ``parcel``: identity (גוש, חלקה, settlement, addresses, מיקוד), the parcel
  polygon (simplified) and how the link was made, from the nadlan envelope.
* ``building``: the assets gazetteer rolled up per parcel (floors, years,
  dwellings, assets).
* ``deals``: the newest deals of the parcel from the Tax Authority register,
  the yearly median normalised price per sqm of its home deals over ten years,
  and the last three years' median for the parcel, its CBS 2022 statistical
  area and its settlement (``over_re_ppsqm``, as the price map).
* ``area``: the statistical area (2022 identity and population, 2011
  socio-economic cluster) and crime cases in the 2011 area against its
  neighbourhood, the areas within a kilometre, its settlement, its
  socio-economic cluster and the country, with a trend (services/crime_index).

* ``building_models``: the 3D models of the buildings on the parcel, each with its
  permit plan files (/projects/models), the clicked building first.

A section that fails is ``null`` and named in ``unavailable``; the rest still
answers. Cached in memory per parcel for six hours and sent with
``Cache-Control`` for the same; a point is resolved to its parcel first, so
clicks on the same building share one cache entry.
"""
from __future__ import annotations

import asyncio
import datetime
import json
import logging
import time

from fastapi import APIRouter, HTTPException, Query, Request, Response

from app.api.nadlan import NADLAN_PER_CALLER
from app.rate_limit import limiter
from app.services import building_model_links, crime_index, nadlan_query, postgis_schema, price_map_index
from app.services.nadlan_index import STAT_AREA_SRC, _t

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/nadlan", tags=["nadlan"])

NEAR_M = 30.0  # a click between parcels (a road edge, a yard) takes the nearest within this
RECENT = 15
YEARS = 10
HOME_KINDS = [1, 2, 3]  # price_map_index kind codes: flat, house, "מגורים"
_TTL = 6 * 3600.0
_CACHE_MAX = 3000
_cache: dict[str, tuple[float, bytes]] = {}
_city_cache: dict[tuple[int, int], tuple[float, dict]] = {}
CACHE_CONTROL = "public, max-age=21600, stale-while-revalidate=3600"

CAVEATS = [
    "עסקאות: מאגר עסקאות הנדל\"ן של רשות המסים, לפי גוש וחלקה (ללא תת-גוש). "
    "מחיר למ\"ר מנורמל לפי החלק הנמכר; חציון של עסקאות מגורים בלבד.",
    "בניין: גזטיר הנכסים, ברמת החלקה. בחלקה עם כמה בניינים מוצגת הקומה הגבוהה מביניהם.",
    "פשיעה: תיקים (לא עבירות; בתיק אחד יכולות להיות כמה עבירות) לפי האזור "
    "הסטטיסטי של המשטרה (חלוקת 2011 של הלמ\"ס). מספר התושבים לאזור הוא אומדן, "
    "סכום אזורי 2022 שבתוכו (2024), ומשמש לכל השנים. באזורי מסחר ובילוי השיעור "
    "לתושב גבוה מטבעו. 15% בערך מהתיקים אינם משויכים לאזור. ההשוואה: השכונה, "
    "האזורים בטווח קילומטר, היישוב, האזורים באותו אשכול חברתי-כלכלי וכל הארץ. "
    "המגמה מ-2023: בקבצים של 2021-2022 פורסמו כמחצית מהתיקים.",
]


def _since(years: int, today: datetime.date | None = None) -> int:
    today = today or datetime.date.today()
    try:
        d = today.replace(year=today.year - years)
    except ValueError:
        d = today.replace(year=today.year - years, day=28)
    return int(d.strftime("%Y%m%d"))


def _med(v) -> int | None:
    return round(float(v)) if v is not None else None


PARCEL_SERIES_SQL = """
    SELECT d / 10000 AS y, count(*) AS n,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY v) AS med
    FROM public.over_re_ppsqm
    WHERE gush = $1 AND chelka = $2 AND kind = ANY($3::smallint[]) AND d >= $4
    GROUP BY 1 ORDER BY 1"""


def area_median_sql(pg: str) -> str:
    """Median of the home deals of the parcels whose centroid lies in one CBS
    2022 area. Arguments: $1 YISHUV_STAT_2022, $2 kinds, $3 since."""
    return f"""
    WITH a AS (
        SELECT geom FROM {_t(STAT_AREA_SRC)}
        WHERE btrim("YISHUV_STAT_2022") = $1 AND last_seen IS NULL AND geom IS NOT NULL
        ORDER BY first_seen DESC LIMIT 1
    ),
    pr AS (
        SELECT DISTINCT r.gush::text AS g, r.parcel::text AS h
        FROM a JOIN public.over_re_parcels r
          ON r.centroid OPERATOR({pg}.&&) a.geom AND {pg}.ST_Contains(a.geom, r.centroid)
    )
    SELECT count(*) AS n, percentile_cont(0.5) WITHIN GROUP (ORDER BY q.v) AS med
    FROM pr CROSS JOIN LATERAL (
        SELECT t.v FROM public.over_re_ppsqm t
        WHERE t.gush = pr.g AND t.chelka = pr.h AND t.kind = ANY($2::smallint[]) AND t.d >= $3
        OFFSET 0) q"""


CITY_MEDIAN_SQL = """
    WITH pr AS (SELECT DISTINCT gush::text AS g, parcel::text AS h
                FROM public.over_re_parcels WHERE settlement_code = $1)
    SELECT count(*) AS n, percentile_cont(0.5) WITHIN GROUP (ORDER BY q.v) AS med
    FROM pr CROSS JOIN LATERAL (
        SELECT t.v FROM public.over_re_ppsqm t
        WHERE t.gush = pr.g AND t.chelka = pr.h AND t.kind = ANY($2::smallint[]) AND t.d >= $3
        OFFSET 0) q"""


async def _city_median(code: int, since3: int) -> dict:
    key = (code, since3)
    hit = _city_cache.get(key)
    if hit and time.monotonic() - hit[0] < 24 * 3600:
        return hit[1]
    rows = await nadlan_query._fetch(CITY_MEDIAN_SQL, code, HOME_KINDS, since3)
    out = {"n": int(rows[0]["n"] or 0), "med": _med(rows[0]["med"])} if rows else {"n": 0, "med": None}
    if len(_city_cache) > 2000:
        _city_cache.clear()
    _city_cache[key] = (time.monotonic(), out)
    return out


async def deals_section(env: dict) -> dict | None:
    ident = env["identity"]
    gush, helka = ident["gush"], ident["helka"]
    recent, total = await nadlan_query.parcel_deals(gush, helka, limit=RECENT)
    out: dict = {"total": total, "recent": [
        {k: d.get(k) for k in ("date", "amount", "nature", "area_sqm", "rooms",
                               "year_built", "portion", "price_per_sqm_normalized",
                               "sub_parcel")}
        for d in recent]}
    if not await price_map_index.ready():
        out["series"] = None
        return out
    since10, since3 = _since(YEARS), _since(3)
    series = await nadlan_query._fetch(PARCEL_SERIES_SQL, str(gush), str(helka),
                                       HOME_KINDS, since10)
    out["series"] = [{"year": int(r["y"]), "n": int(r["n"]), "med": _med(r["med"])}
                     for r in series]
    p3 = await nadlan_query._fetch(
        """SELECT count(*) AS n, percentile_cont(0.5) WITHIN GROUP (ORDER BY v) AS med
           FROM public.over_re_ppsqm WHERE gush = $1 AND chelka = $2
             AND kind = ANY($3::smallint[]) AND d >= $4""",
        str(gush), str(helka), HOME_KINDS, since3)
    out["median_3y"] = {"parcel": {"n": int(p3[0]["n"] or 0), "med": _med(p3[0]["med"])}}
    sa = (env.get("stat_area") or {}).get("yishuv_stat")
    if sa:
        a3 = await nadlan_query._fetch(area_median_sql(postgis_schema.qschema()),
                                       str(sa), HOME_KINDS, since3)
        out["median_3y"]["stat_area"] = {"n": int(a3[0]["n"] or 0), "med": _med(a3[0]["med"])}
    code = (ident.get("settlement") or {}).get("code")
    if code:
        out["median_3y"]["settlement"] = await _city_median(int(code), since3)
    return out


async def area_section(env: dict) -> dict | None:
    sa = env.get("stat_area")
    if not sa:
        return None
    out = {k: sa.get(k) for k in ("code", "yishuv_stat", "population", "population_year",
                                  "main_function", "rova", "tat_rova")}
    out["socio"] = sa.get("socio")
    k11 = (sa.get("socio") or {}).get("yishuv_stat")
    out["crime"] = None
    if k11:
        idx = await crime_index.index()
        if idx:
            out["crime"] = crime_index.area_card(idx, int(k11))
    return out


def building_section(env: dict) -> dict | None:
    g = ((env.get("sources") or {}).get("gazetteer") or {}).get("fields") or {}
    if not g:
        return None
    return {k: g.get(k) for k in ("floors_max", "building_year_min", "building_year_max",
                                  "n_dwellings", "n_assets", "n_subparcels", "apartments_est")}


def parcel_section(env: dict, near_m: float | None) -> dict:
    ident = env["identity"]
    legal = ((env.get("sources") or {}).get("parcels") or {}).get("fields") or {}
    return {
        "id": ident["gp_key"],
        "key": env["parcel_key"],
        "gush": ident["gush"], "gush_suffix": ident["gush_suffix"], "helka": ident["helka"],
        "settlement": ident.get("settlement"),
        "legal_area": legal.get("legal_area"), "status": legal.get("status"),
        "point": ident.get("point"),
        "streets": ident.get("streets") or [],
        "addresses": [{k: a.get(k) for k in ("street", "house", "suffix", "entrance", "zip7")}
                      for a in (ident.get("addresses") or [])[:20]],
        "zip7": ident.get("zip7") or [],
        "zip5": ident.get("zip5") or [],
        "near_m": near_m,
        "match": env.get("match"),
        "geometry": json.loads(env["geometry"]) if env.get("geometry") else None,
    }


async def build_card(env: dict, near_m: float | None, models: list | None = None) -> dict:
    deals, area = await asyncio.gather(deals_section(env), area_section(env),
                                       return_exceptions=True)
    unavailable = []
    for name, v in (("deals", deals), ("area", area)):
        if isinstance(v, BaseException):
            logger.warning("parcel card: %s failed: %s", name, v)
            unavailable.append(name)
    if models is None:
        unavailable.append("building_models")
    return {
        "parcel": parcel_section(env, near_m),
        "building": building_section(env),
        "deals": None if isinstance(deals, BaseException) else deals,
        "area": None if isinstance(area, BaseException) else area,
        "building_models": models,
        "unavailable": unavailable,
        "processed": True,
        "caveats": CAVEATS,
        "source": "גרסאות לעם (over.org.il): מפ\"י, גזטיר הנכסים, דואר ישראל, "
                  "רשות המסים, הלמ\"ס, משטרת ישראל",
    }


def _respond(body: bytes) -> Response:
    return Response(body, media_type="application/json",
                    headers={"Cache-Control": CACHE_CONTROL})


@router.get("/card")
@limiter.limit("60/minute")
@limiter.shared_limit(NADLAN_PER_CALLER, scope="nadlan")
async def nadlan_card(
    request: Request,
    lat: float | None = Query(None, ge=29.0, le=34.0),
    lon: float | None = Query(None, ge=33.0, le=36.5),
    gush: int | None = Query(None, ge=1, le=99_999_999),
    helka: int | None = Query(None, ge=0, le=99_999_999),
    suffix: int | None = Query(None, ge=0, le=999),
):
    """One parcel's card: identity, building, deals and its area."""
    if not await nadlan_query.is_ready():
        raise HTTPException(status_code=503, headers={"Retry-After": "60"},
                            detail="נדל\"ן לעם עדיין לא נבנה.")
    near_m = None
    if gush is not None and helka is not None:
        parcels = await nadlan_query.by_gush_helka(gush, helka, suffix)
    elif lat is not None and lon is not None:
        parcels = await nadlan_query.by_point(lat, lon, 0)
        if not parcels:
            parcels = await nadlan_query.by_point(lat, lon, NEAR_M, 1)
            if parcels:
                near_m = round(float(parcels[0].get("distance_m") or 0), 1)
    else:
        raise HTTPException(status_code=422, detail="נדרשים lat ו-lon, או gush ו-helka")
    if not parcels:
        body = json.dumps({"parcel": None, "miss": "לא נמצאה חלקה רשומה בנקודה הזו."},
                          ensure_ascii=False).encode("utf-8")
        return _respond(body)
    p = parcels[0]
    # Read before the cache: a new model shows at once, not six hours later.
    point = (lat, lon) if gush is None or helka is None else None
    try:
        models = (await building_model_links.for_parcels([p["parcel_key"]], point))[p["parcel_key"]]
    except Exception as e:  # noqa: BLE001 — the rest of the card still answers
        logger.warning("parcel card: building models failed: %s", e)
        models = None
    stamp = "|".join(f"{m['id']}@{m['updated_at']}{m.get('at_point', '')}" for m in models or [])
    key = f"{p['parcel_key']}/{datetime.date.today():%Y%m%d}/{near_m}/{models is None}/{stamp}"
    hit = _cache.get(key)
    if hit and time.monotonic() - hit[0] < _TTL:
        return _respond(hit[1])
    env = (await nadlan_query.property_envelope([p], with_geometry=True, with_models=False))[0]
    card = await build_card(env, near_m, models)
    body = json.dumps(card, ensure_ascii=False, separators=(",", ":"), default=str).encode("utf-8")
    if len(_cache) >= _CACHE_MAX:
        for k in sorted(_cache, key=lambda k: _cache[k][0])[: _CACHE_MAX // 4]:
            _cache.pop(k, None)
    _cache[key] = (time.monotonic(), body)
    return _respond(body)
