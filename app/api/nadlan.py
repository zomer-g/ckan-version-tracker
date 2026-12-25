"""Public read API for "נדל"ן לעם" — the property-level spatial crosswalk.

One question, four ways in. Whichever spatial identity the caller has — a point
on the map (optionally with a radius), a postal code, an address, or a
gush/helka — the answer comes back in the SAME envelope, carrying that property's
identity in every other codespace plus a per-source block linking to that
source's untouched full row on /data.

Endpoints (all public, rate-limited):
    GET /api/nadlan/stats                      hero counters + coverage
    GET /api/nadlan/lookup?…&fields=           ONE endpoint, any identifier in,
                                               any subset of the answer out
    GET /api/nadlan/resolve?q=                 omnibox — sniffs the mode
    GET /api/nadlan/parcel/{gush}/{helka}      by גוש/חלקה (?suffix=)
    GET /api/nadlan/parcel/{g}/{h}/geometry    the polygon, as GeoJSON
    GET /api/nadlan/parcel/{g}/{h}/deals       that parcel's מיסוי מקרקעין deals
    GET /api/nadlan/parcel/{g}/{h}/models      the 3D models of the buildings on
                                               it, with their permit plan files
    GET /api/nadlan/point?lat=&lon=&radius_m=  by map point / radius
    GET /api/nadlan/zip/{zip}                  by מיקוד (5 or 7 digits)
    GET /api/nadlan/address?city=&street=&…    by כתובת
    GET /api/nadlan/streets?q=&settlement=     street autocomplete
    GET /api/nadlan/layers                     the information cubes on offer
    GET /api/nadlan/parcel/{g}/{h}/layers      the same, with hit counts for
                                               one parcel (one bbox probe)
    GET /api/nadlan/parcel/{g}/{h}/layer/{id}  ONE cube for one parcel, fetched
                                               when the reader opens it

Beside the four identities, every answer also carries the two layers that
DESCRIBE the property rather than identify it: its CBS statistical area (א"ס),
resolved by putting the parcel centroid inside an area polygon, and a summary of
the מיסוי מקרקעין deals reported on its גוש/חלקה. Both are on by default and
both can be switched off.

Conventions follow app/api/ocal.py: ``request: Request`` first (slowapi needs
it), an explicit ``@limiter.limit`` on every route, ``_require_ready()`` → 503
before the index has been built, and a ``{"data": …, "query": …}`` envelope.

The data here is DERIVED — the crosswalk between four sources, not any one of
them — so every response carries ``processed: true`` and the coverage caveats
travel with it rather than being left for the UI to remember.
"""
import asyncio
import logging

import asyncpg
from fastapi import APIRouter, HTTPException, Path, Query, Request, Response

from app.rate_limit import NADLAN_PER_HOUR, limiter
from app.services import (building_model_links, nadlan_layers, nadlan_query, nadlan_search, nadlan_sources,
                          nadlan_text)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/nadlan", tags=["nadlan"])

# Every route also counts against ONE bucket per caller for the whole family,
# so a client cannot multiply its rate by spreading a sweep over the routes.
# A person on the site opens a parcel in ~5-15 calls (envelope, geometry, deals,
# layers, a card or two); 300/minute is far above that and far below the
# 1,277/minute a sweep reached on 25.11. Signed-in callers get the usual multiple.
NADLAN_PER_CALLER = "300/minute;" + NADLAN_PER_HOUR

# Stated on every response so a caller cannot mistake the crosswalk for a
# primary source. Each is a measured limit, not a guess — see docs/nadlan.md.
CAVEATS = [
    # Israeli postal reality: only the big cities get a zip per street+house.
    # Everywhere else has ONE zip for the whole locality — a weaker fact, and
    # flagged as such (`zip_level`) rather than passed off as the doorway's own.
    "מיקוד ברמת הכתובת קיים ל-91 יישובים בלבד; בשאר היישובים יש מיקוד אחד "
    "לכל היישוב (בשדה zip_level מסומן locality).",
    "גזטיר הנכסים מקשר גוש-חלקה לרחוב בלבד — לא למספר בית.",
    # A municipal address layer is not obliged to publish a POINT. Measured on
    # the seven layers merged so far: four are ST_Point, two are single-part
    # ST_MultiPoint (whose centroid is that same point, so nothing is lost),
    # and one publishes ST_MultiLineString — segments of at most 12.7 m, 3.2 m
    # on average, so its centroid is within about six metres of either end.
    # Close enough to place a house on its parcel, not close enough to call a
    # doorway, and the reader is told which rather than left to assume.
    "מיקום של כתובת מגיע ממרשם הכתובות, משכבת כתובות של הרשות המקומית או "
    "מ-GovMap, ולכל כתובת מצוין מאיזה מהם (בשדה point_source; רשות מקומית: "
    "municipal_ ומזהה השכבה). כשרשות מקומית מפרסמת קו במקום נקודה, המיקום הוא "
    "מרכז הקו — של הכתובת, לא של פתח הבניין.",
    # The share used to be quoted here as a fixed 42%. It went stale within
    # weeks as points arrived (17.9% by 2026-11-06), and the live figure is in
    # /api/nadlan/stats — so this says what it means, not how much.
    "כתובת שאין לה מיקום אינה משויכת לחלקה. השיעור העדכני מופיע בנתוני הכיסוי.",
    # The deal register is keyed on גוש+חלקה with no suffix, exactly like the
    # gazetteer — so it inherits the same ambiguity, and says so.
    "עסקאות מיסוי מקרקעין מקושרות לפי גוש וחלקה בלבד (המאגר אינו מפרסם תת-גוש), "
    "ולכן בחלקות שחולקות מספר ייתכן שאותן עסקאות יוצגו ביותר מחלקה אחת.",
    # ...and the א"ס is two different divisions, which must not read as one.
    "האזור הסטטיסטי נקבע לפי מרכז החלקה בתוך שכבת האזורים הסטטיסטיים של הלמ\"ס "
    "לשנת 2022; המדד החברתי-כלכלי מתפרסם רק על חלוקת 2011, ולכן הוא מחושב בנפרד "
    "ומסומן בשנת החלוקה שלו.",
    "מודל של בניין מוצג בחלקה שבה עומד לפחות עשירית משטחו. הוא נבנה לפי תוכנית ההיתר "
    "ואינו מדידה של מה שנבנה, ומיקומו עשוי לסטות במטרים אחדים.",
]


# Declared once: the same two switches appear on every mode, and a switch that
# meant something slightly different on one of them would be a trap.
_STAT_AREA = Query(True, description='לצרף את האזור הסטטיסטי (א"ס) לכל תוצאה')
_DEALS = Query(True, description="לצרף סיכום עסקאות מיסוי מקרקעין לכל תוצאה")


async def _require_ready() -> None:
    if not await nadlan_query.is_ready():
        raise HTTPException(
            status_code=503,
            detail="נדל\"ן לעם עדיין לא נבנה (האינדקס המוצלב טרם הופק).")


async def _models_at(lat: float, lon: float) -> list[dict] | None:
    try:
        return await building_model_links.at_point(lat, lon)
    except Exception as e:  # noqa: BLE001 — the parcels still answer
        logger.warning("nadlan: building models at a point unavailable: %s", e)
        return None


def _envelope(mode: str, parsed: dict, data: list, **extra) -> dict:
    return {"query": {"mode": mode, **parsed}, "data": data,
            "count": len(data), "processed": True, "caveats": CAVEATS, **extra}


@router.get("/stats")
@limiter.limit("60/minute")
@limiter.shared_limit(NADLAN_PER_CALLER, scope="nadlan")
async def nadlan_stats(request: Request):
    """Hero counters and the published coverage percentages."""
    await _require_ready()
    return await nadlan_query.stats()


@router.get("/parcel/{gush}/{helka}")
@limiter.limit("120/minute")
@limiter.shared_limit(NADLAN_PER_CALLER, scope="nadlan")
async def nadlan_parcel(
    request: Request,
    gush: int = Path(..., ge=1, le=99_999_999),
    helka: int = Path(..., ge=0, le=99_999_999),
    suffix: int | None = Query(None, ge=0, le=999, description="תת-גוש"),
    geometry: bool = Query(False, description="לצרף את פוליגון החלקה לכל תוצאה"),
    stat_area: bool = _STAT_AREA,
    deals: bool = _DEALS,
):
    await _require_ready()
    parcels = await nadlan_query.by_gush_helka(gush, helka, suffix)
    data = await nadlan_query.property_envelope(
        parcels, with_geometry=geometry, with_stat_area=stat_area, with_deals=deals)
    return _envelope("gush_helka", {"gush": gush, "helka": helka, "suffix": suffix}, data)


@router.get("/parcel/{gush}/{helka}/geometry")
@limiter.limit("30/minute")
@limiter.shared_limit(NADLAN_PER_CALLER, scope="nadlan")
async def nadlan_parcel_geometry(
    request: Request,
    gush: int = Path(..., ge=1, le=99_999_999),
    helka: int = Path(..., ge=0, le=99_999_999),
    suffix: int = Query(0, ge=0, le=999),
):
    """The parcel polygon as GeoJSON — the only response that touches the 4.58 GB
    source table, so it is the most tightly rate-limited route here."""
    await _require_ready()
    row = await nadlan_query.parcel_geometry(gush, suffix, helka)
    if not row:
        raise HTTPException(status_code=404, detail="לא נמצאה חלקה כזו")
    return {"gush": gush, "gush_suffix": suffix, "helka": helka,
            "geojson": row["geojson"], "legal_area": row.get("legal_area"),
            "status_text": row.get("status_text"), "processed": True}


@router.get("/parcel/{gush}/{helka}/deals")
@limiter.limit("120/minute")
@limiter.shared_limit(NADLAN_PER_CALLER, scope="nadlan")
async def nadlan_parcel_deals(
    request: Request,
    gush: int = Path(..., ge=1, le=99_999_999),
    helka: int = Path(..., ge=0, le=99_999_999),
    sub_parcel: str | None = Query(None, max_length=3, description="תת-חלקה"),
    limit: int = Query(50, ge=1, le=nadlan_query.MAX_DEALS),
    offset: int = Query(0, ge=0, le=100_000),
):
    """Every deal reported on this גוש/חלקה, newest first.

    The envelope carries only a SUMMARY because a parcel in a condo tower holds
    hundreds of deals (1,850 on the busiest one measured). This is the full list,
    paged — the same split the polygon already uses. ``sub_parcel`` narrows to
    one תת-חלקה, which in such a tower is the single apartment: the only grain
    at which a price series means anything."""
    await _require_ready()
    data, total = await nadlan_query.parcel_deals(
        gush, helka, limit=limit, offset=offset,
        sub_parcel=sub_parcel.zfill(3) if sub_parcel else None)
    return {"query": {"gush": gush, "helka": helka, "sub_parcel": sub_parcel},
            "data": data, "count": len(data), "total": total,
            "limit": limit, "offset": offset, "processed": True,
            "caveats": CAVEATS}


@router.get("/parcel/{gush}/{helka}/models")
@limiter.limit("60/minute")
@limiter.shared_limit(NADLAN_PER_CALLER, scope="nadlan")
async def nadlan_parcel_models(
    request: Request,
    gush: int = Path(..., ge=1, le=99_999_999),
    helka: int = Path(..., ge=0, le=99_999_999),
    suffix: int | None = Query(None, ge=0, le=999, description="תת-גוש"),
    floors: bool = Query(False, description="לצרף את המודל עצמו: קומות, מתארים וגבהים"),
):
    """The 3D models of the buildings on this parcel, each with its permit plan
    files and a link to download every one. The same models the envelope carries
    in ``building_models``; ``floors`` adds the geometry."""
    await _require_ready()
    parcel = await _parcel_or_404(gush, helka, suffix)
    key = parcel["parcel_key"]
    data = (await building_model_links.for_parcels([key], floors=floors))[key]
    return {"parcel_key": key, "data": data, "count": len(data), "processed": True}


@router.get("/parcel/{gush}/{helka}/source/{source}")
@limiter.limit("60/minute")
@limiter.shared_limit(NADLAN_PER_CALLER, scope="nadlan")
async def nadlan_parcel_source(
    request: Request,
    gush: int = Path(..., ge=1, le=99_999_999),
    helka: int = Path(..., ge=0, le=99_999_999),
    source: str = Path(..., pattern=r"^(gazetteer|parcels|postal|stat_area)$"),
    suffix: int | None = Query(None, ge=0, le=999, description="תת-גוש"),
    limit: int = Query(50, ge=1, le=nadlan_sources.MAX_ROWS),
    offset: int = Query(0, ge=0, le=100_000),
):
    """One source's own rows for this parcel — the gazetteer's assets one by
    one, the parcel's full row, its zip codes, its statistical area — with
    Hebrew captions, paged. The envelope carries only each source's summary;
    this is the detail behind it, read when a source card is opened."""
    await _require_ready()
    parcel = await _parcel_or_404(gush, helka, suffix)
    return {**await nadlan_sources.source_rows(source, parcel, limit=limit, offset=offset),
            "parcel_key": parcel["parcel_key"], "processed": False}


@router.get("/layers")
@limiter.limit("60/minute")
@limiter.shared_limit(NADLAN_PER_CALLER, scope="nadlan")
async def nadlan_layers_catalog(request: Request):
    """Every information cube a parcel can be opened into, and whether this
    deployment holds the table behind it."""
    await _require_ready()
    return {"data": await nadlan_layers.catalog(), "processed": True}


async def _parcel_or_404(gush: int, helka: int, suffix: int | None) -> dict:
    parcel = await nadlan_layers.parcel_row(gush, helka, suffix)
    if not parcel:
        raise HTTPException(status_code=404, detail="לא נמצאה חלקה כזו")
    return parcel


@router.get("/parcel/{gush}/{helka}/layers")
@limiter.limit("60/minute")
@limiter.shared_limit(NADLAN_PER_CALLER, scope="nadlan")
async def nadlan_parcel_layers(
    request: Request,
    gush: int = Path(..., ge=1, le=99_999_999),
    helka: int = Path(..., ge=0, le=99_999_999),
    suffix: int | None = Query(None, ge=0, le=999, description="תת-גוש"),
):
    """The cube catalog for ONE parcel, each spatial cube carrying how many
    features it would return. The counts are one UNION of GiST probes; nothing
    is read until a cube is opened."""
    await _require_ready()
    parcel = await _parcel_or_404(gush, helka, suffix)
    return {"parcel_key": parcel["parcel_key"],
            "data": await nadlan_layers.parcel_catalog(parcel), "processed": True}


@router.get("/parcel/{gush}/{helka}/registers")
@limiter.limit("120/minute")
@limiter.shared_limit(NADLAN_PER_CALLER, scope="nadlan")
async def nadlan_parcel_registers(
    request: Request,
    gush: int = Path(..., ge=1, le=99_999_999),
    helka: int = Path(..., ge=0, le=99_999_999),
    suffix: int | None = Query(None, ge=0, le=999, description="תת-גוש"),
    rows: int = Query(0, ge=0, le=5, description="שורות ראשונות לכל מאגר (0 עד 5)"),
):
    """The גוש/חלקה registers that name this parcel — the ``reg_…`` cubes of
    /layers alone, without its spatial probes: one index read. Each with
    ``hits`` (rows naming the parcel or its block), ``hits_parcel`` /
    ``hits_gush``, ``has_geometry``, ``last_date`` (the latest date among
    those rows), ``summary`` (the register as a whole) and ``built_at``; only
    registers with a hit, the latest ``last_date`` first. ``rows`` adds each
    one's first rows. A parcel that does not exist answers ``data: []``."""
    from app.services import nadlan_registers as nr
    from app.services.append_store import PublicReadBusy

    async def answer():
        # No readiness probe and no spatial probe: the parcel and its links are
        # two index reads through the registers' own gate (nadlan_registers).
        try:
            parcel = await nr.parcel_row(gush, helka, suffix)
        except asyncpg.exceptions.UndefinedTableError:
            await _require_ready()          # not built on this deployment: its 503
            raise
        if not parcel:
            return {"parcel_key": None, "data": [], "processed": True}
        data = await nr.parcel_registers(int(parcel["gush"]), int(parcel["parcel"]), rows=rows)
        return {"parcel_key": parcel["parcel_key"], "data": data, "processed": True}

    if rows:
        return await answer()     # first rows read the source tables: not in the budget
    try:
        return await asyncio.wait_for(answer(), nr.BUDGET_S)
    except TimeoutError as e:
        raise PublicReadBusy("registers took longer than its budget") from e


@router.get("/parcel/{gush}/{helka}/layer/{cube_id}")
@limiter.limit("60/minute")
@limiter.shared_limit(NADLAN_PER_CALLER, scope="nadlan")
async def nadlan_parcel_layer(
    request: Request,
    gush: int = Path(..., ge=1, le=99_999_999),
    helka: int = Path(..., ge=0, le=99_999_999),
    cube_id: str = Path(..., max_length=40, pattern=r"^[a-z0-9_]+$"),
    suffix: int | None = Query(None, ge=0, le=999, description="תת-גוש"),
    year: str | None = Query(None, max_length=4, pattern=r"^[0-9]{4}$",
                             description="שנה (לקוביית הפשיעה)"),
):
    """One information cube for one parcel — fetched on demand, never with the
    lookup, because there are dozens of cubes and a lookup returns up to 200
    parcels."""
    await _require_ready()
    if not await nadlan_layers.find_cube(cube_id):
        raise HTTPException(status_code=404, detail="קובייה לא מוכרת")
    parcel = await _parcel_or_404(gush, helka, suffix)
    body = await nadlan_layers.parcel_cube(cube_id, parcel, year)
    return {**body, "processed": True}


@router.get("/ownership/features")
@limiter.limit("30/minute")
@limiter.shared_limit(NADLAN_PER_CALLER, scope="nadlan")
async def nadlan_ownership_features(
    request: Request,
    bbox: str = Query(..., description="min_lon,min_lat,max_lon,max_lat (WGS84)"),
    limit: int = Query(500, ge=1, le=2000),
    offset: int = Query(0, ge=0, le=1_000_000),
):
    """Parcels inside a bounding box, one row per גוש+חלקה with its polygon
    (חלקות shape) and its ownership from the land registry: the type when every
    sub-parcel shares it, "מעורב" when they differ, null when the register has
    no row for the parcel. ``types`` lists the distinct types. Rebuilt daily."""
    from app.api.tables import _parse_bbox
    from app.services import parcel_ownership
    try:
        box = _parse_bbox(bbox)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    res = await parcel_ownership.features_in_bbox(box, limit=limit, offset=offset)
    if res is None:
        raise HTTPException(status_code=503, headers={"Retry-After": "3600"},
                            detail="טבלת הבעלויות עוד נבנית; נסו שוב בעוד שעה")
    return {"type": "FeatureCollection", "features": res["features"],
            "bbox": list(box), "limit": limit, "offset": offset, "more": res["more"],
            "processed": True}


@router.get("/layer/{cube_id}/features")
@limiter.limit("30/minute")
@limiter.shared_limit(NADLAN_PER_CALLER, scope="nadlan")
async def nadlan_layer_features(
    request: Request,
    cube_id: str = Path(..., max_length=40, pattern=r"^[a-z0-9_]+$"),
    bbox: str = Query(..., description="min_lon,min_lat,max_lon,max_lat (WGS84)"),
    limit: int = Query(500, ge=1, le=2000),
    offset: int = Query(0, ge=0, le=1_000_000),
):
    """A crosswalk layer's features inside a bounding box, as a GeoJSON
    FeatureCollection — the bbox read of /api/tables/{t}/features for the
    national layers that are too large to mirror (רצף גבולות / מגרשי תב"ע of
    רמ"י), whose outlines live only in the crosswalk.

    Only features that touch a registered parcel are kept, so this is the layer
    as the property index sees it. ``more: true`` says another page exists."""
    from app.api.tables import _parse_bbox
    from app.services import nadlan_layer_links
    await _require_ready()
    try:
        box = _parse_bbox(bbox)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    c = nadlan_layers.cube(cube_id)
    if not c:
        raise HTTPException(status_code=404, detail="קובייה לא מוכרת")
    gens = await nadlan_layer_links.current_generations()
    ds = next((d for d in c.get("datasets") or [] if d in gens), None)
    if ds is None:
        raise HTTPException(status_code=404,
                            detail="לשכבה הזו אין טבלת קישורים, נסו /api/tables/{table}/features")
    res = await nadlan_layer_links.features_in_bbox(ds, box, limit=limit, offset=offset)
    if res is None or not res["with_geom"]:
        raise HTTPException(status_code=503, headers={"Retry-After": "3600"},
                            detail="הגאומטריה של השכבה עוד נבנית; נסו שוב בעוד שעה")
    st = res["state"]
    return {"type": "FeatureCollection", "features": res["features"],
            "cube": cube_id, "dataset_id": ds, "version_number": st.get("version_number"),
            "bbox": list(box), "limit": limit, "offset": offset, "more": res["more"],
            # The same flag under the ArcGIS name /api/tables/{t}/features uses, so
            # one client loop pages both. ``numberReturned`` likewise.
            "exceededTransferLimit": res["more"], "numberReturned": len(res["features"]),
            "labels": {**(st.get("labels") or {}), "area_m2": 'שטח (מ"ר)'},
            "processed": True}


@router.get("/layer/{cube_id}/tiles/{z}/{x}/{y}.mvt")
@limiter.limit("300/minute")
async def nadlan_layer_tile(
    request: Request,
    cube_id: str = Path(..., max_length=40, pattern=r"^[a-z0-9_]+$"),
    z: int = Path(..., ge=0, le=16),
    x: int = Path(..., ge=0),
    y: int = Path(..., ge=0),
):
    """One Mapbox Vector Tile of a crosswalk layer (today ``taba_plots``): source
    layer ``f``, properties as text (kvuz_yeud, migrash, kvuz_trg, ...). Empty
    (204) below zoom 12. Outlines under one pixel are dropped, the rest simplified;
    a tile with more than 4000 keeps the largest and adds the point layer
    ``_over`` with ``capped=1``. Same cache and concurrency bounds as
    /api/tables/{t}/tiles."""
    from app.api import geo_layers
    from app.services import nadlan_layer_links as links
    if x >= 2 ** z or y >= 2 ** z:
        raise HTTPException(status_code=422, detail="tile out of range")
    if cube_id not in links.TILE_PROPS:
        raise HTTPException(status_code=404, detail="לשכבה הזו אין אריחים")
    if z < links.TILE_MIN_ZOOM:
        return Response(status_code=204, headers={**geo_layers.CACHE_HEADERS,
                                                  "X-Min-Zoom": str(links.TILE_MIN_ZOOM)})
    await _require_ready()
    c = nadlan_layers.cube(cube_id)
    gens = await links.current_generations()
    ds = next((d for d in (c or {}).get("datasets") or [] if d in gens), None)
    if ds is None:
        raise HTTPException(status_code=404, detail="לשכבה הזו אין טבלת קישורים")
    st = gens[ds]
    key = f"nadlan/{cube_id}/{st.get('generation')}/{z}/{x}/{y}"
    body = geo_layers._tiles.get(key)
    if body is None:
        try:
            await asyncio.wait_for(geo_layers._slots.acquire(), geo_layers.WAIT_S)
        except asyncio.TimeoutError:
            raise HTTPException(status_code=503, headers={"Retry-After": "10"},
                                detail="busy, try again shortly")
        try:
            body = geo_layers._tiles.get(key)
            if body is None:
                body = await links.tile_mvt(cube_id, ds, z, x, y, timeout_ms=geo_layers.TIMEOUT_MS)
                if body is None:
                    raise HTTPException(status_code=503, headers={"Retry-After": "3600"},
                                        detail="הגאומטריה של השכבה עוד נבנית; נסו שוב בעוד שעה")
                geo_layers._tiles.put(key, body)
        except HTTPException:
            raise
        except Exception as e:  # noqa: BLE001
            logger.warning("nadlan tile %s failed: %s", key, e)
            raise HTTPException(status_code=503, headers={"Retry-After": "30"},
                                detail="tile failed") from e
        finally:
            geo_layers._slots.release()
    if not body:
        return Response(status_code=204, headers=geo_layers.CACHE_HEADERS)
    return Response(body, media_type="application/vnd.mapbox-vector-tile",
                    headers=geo_layers.CACHE_HEADERS)


@router.get("/point")
@limiter.limit("60/minute")
@limiter.shared_limit(NADLAN_PER_CALLER, scope="nadlan")
async def nadlan_point(
    request: Request,
    lat: float = Query(..., ge=29.0, le=34.0, description="קו רוחב (WGS84)"),
    lon: float = Query(..., ge=33.0, le=36.5, description="קו אורך (WGS84)"),
    radius_m: float = Query(0, ge=0, le=nadlan_query.MAX_RADIUS_M),
    limit: int = Query(50, ge=1, le=nadlan_query.MAX_LIMIT),
    geometry: bool = Query(False, description="לצרף את פוליגון החלקה לכל תוצאה"),
    stat_area: bool = _STAT_AREA,
    deals: bool = _DEALS,
):
    """radius_m=0 answers "which parcel is this point inside"; anything larger
    returns the parcels whose centre lies within that many metres.

    A radius of 0 that finds nothing widens ONCE, to 150 m, and says so in
    ``radius_used``/``widened``: parcels do not tile the country, and in a lot of
    it a tap lands between them — 94 of 150 random points inside Dimona's own
    envelope are inside a parcel, against 149 of 150 in Tel Aviv."""
    await _require_ready()
    parcels, used = await nadlan_query.by_point_or_near(lat, lon, radius_m, limit)
    data = await nadlan_query.property_envelope(
        parcels, with_geometry=geometry, with_stat_area=stat_area, with_deals=deals,
        point=(lat, lon))
    # Open ground: nothing under the point and nothing within the fallback
    # either. Say what was tried — an empty list on a map reads as a broken map.
    extra = {} if data else {"miss": {
        "reason": "no_parcel_near",
        "message": (
            "לא נמצאה חלקה רשומה בנקודה הזו"
            + (f" ואף לא ברדיוס {nadlan_query.POINT_FALLBACK_RADIUS_M:.0f} מ׳"
               if not radius_m else f" ברדיוס {radius_m:.0f} מ׳")
            + ". חלקות אינן מרצפות את השטח: כבישים, שטחים פתוחים וקרקע שאינה "
              "מוסדרת נמצאים ביניהן. נסו נקודה קרובה יותר לבינוי, או רדיוס גדול יותר."),
        "radius_tried_m": used or (radius_m or nadlan_query.POINT_FALLBACK_RADIUS_M),
    }}
    # The building under the point, also where no parcel is registered.
    return _envelope("point", {"lat": lat, "lon": lon, "radius_m": radius_m,
                               "radius_used": used, "widened": used > radius_m},
                     data, building_models=await _models_at(lat, lon), **extra)


@router.get("/zip/{zip_code}")
@limiter.limit("120/minute")
@limiter.shared_limit(NADLAN_PER_CALLER, scope="nadlan")
async def nadlan_zip(
    request: Request,
    zip_code: str = Path(..., min_length=5, max_length=7),
    geometry: bool = Query(False, description="לצרף את פוליגון החלקה לכל תוצאה"),
    stat_area: bool = _STAT_AREA,
    deals: bool = _DEALS,
):
    await _require_ready()
    if not zip_code.isdigit() or len(zip_code) not in (5, 7):
        raise HTTPException(status_code=422, detail="מיקוד חייב להיות 5 או 7 ספרות")
    addrs, parcels = await nadlan_query.by_zip(zip_code)
    data = await nadlan_query.property_envelope(
        parcels, addresses=addrs, with_geometry=geometry,
        with_stat_area=stat_area, with_deals=deals)
    return _envelope("zip", {"zip": zip_code}, data, addresses=addrs)


@router.get("/address")
@limiter.limit("120/minute")
@limiter.shared_limit(NADLAN_PER_CALLER, scope="nadlan")
async def nadlan_address(
    request: Request,
    city: str = Query(..., min_length=1, max_length=100),
    street: str = Query(..., min_length=1, max_length=120),
    number: str | None = Query(None, max_length=40),
    geometry: bool = Query(False, description="לצרף את פוליגון החלקה לכל תוצאה"),
    stat_area: bool = _STAT_AREA,
    deals: bool = _DEALS,
):
    await _require_ready()
    addrs, parcels = await nadlan_query.by_address(city, street, number)
    data = await nadlan_query.property_envelope(
        parcels, addresses=addrs, with_geometry=geometry,
        with_stat_area=stat_area, with_deals=deals)
    if number:
        # One house on several parcels means its rows disagree about where it
        # is; say which parcel the better-placed rows point to, and put it first.
        data = nadlan_query.rank_address_results(data)
    # An empty list is the one answer a person cannot act on: it does not say
    # whether the town, the spelling or the street itself is the problem, and
    # each of those is a different next move.
    # `addrs` is passed in on purpose: an address that matched and simply has
    # no parcel behind it is the COMMON empty answer, not a miss, and the reader
    # is owed what we do hold about it rather than a blank screen.
    extra = ({} if data else
             {"miss": await nadlan_query.explain_address_miss(
                 city, street, addrs, number=number)})
    return _envelope("address", {"city": city, "street": street, "number": number},
                     data, addresses=addrs, **extra)


@router.get("/streets")
@limiter.limit("120/minute")
@limiter.shared_limit(NADLAN_PER_CALLER, scope="nadlan")
async def nadlan_streets(
    request: Request,
    q: str = Query(..., min_length=1, max_length=80),
    settlement: int | None = Query(None, ge=1, le=99_999),
    limit: int = Query(20, ge=1, le=50),
):
    await _require_ready()
    return {"data": await nadlan_query.suggest_streets(q, settlement, limit)}


@router.get("/resolve")
@limiter.limit("60/minute")
@limiter.shared_limit(NADLAN_PER_CALLER, scope="nadlan")
async def nadlan_resolve(
    request: Request,
    q: str = Query(..., min_length=1, max_length=200),
    radius_m: float = Query(0, ge=0, le=nadlan_query.MAX_RADIUS_M),
):
    """The omnibox: one free-text box onto whichever mode the text implies.

    Ambiguity is surfaced rather than resolved by guessing — a bare 5-digit
    number is a legitimate ZIP5 *and* a legitimate gush, so both readings come
    back in ``alternatives`` and the caller can offer the choice."""
    await _require_ready()
    sniff = nadlan_text.sniff_mode(q)
    mode, parsed = sniff["mode"], sniff["parsed"]

    if mode == "point":
        parcels = await nadlan_query.by_point(parsed["lat"], parsed["lon"], radius_m)
        data = await nadlan_query.property_envelope(parcels)
    elif mode == "gush_helka":
        parcels = await nadlan_query.by_gush_helka(parsed["gush"], parsed["helka"])
        data = await nadlan_query.property_envelope(parcels)
    elif mode == "zip":
        addrs, parcels = await nadlan_query.by_zip(parsed["zip"])
        data = await nadlan_query.property_envelope(parcels, addresses=addrs)
    elif mode == "gush":
        parcels = await nadlan_query.by_gush_helka(parsed["gush"], 0)
        data = await nadlan_query.property_envelope(parcels)
    else:
        # Free-text address: the resolver needs the parts, which the client's
        # address form supplies. Say so rather than guessing at a split.
        return _envelope("address_text", parsed, [],
                         hint="השתמשו ב-/api/nadlan/address עם city/street/number",
                         alternatives=sniff["alternatives"])

    return _envelope(mode, parsed, data, alternatives=sniff["alternatives"])


@router.get("/search")
@limiter.limit("60/minute")
@limiter.shared_limit(NADLAN_PER_CALLER, scope="nadlan")
async def nadlan_search_route(
    request: Request,
    q: str = Query(..., min_length=1, max_length=200,
                   description="כל דבר: כתובת, גוש/חלקה, מיקוד, נקודה, מספר מכרז רמ\"י, "
                               "מספר תכנית או שם"),
):
    """The general search box: every reading of ``q`` run side by side —
    properties (point / gush-helka / zip / address), RMI tenders, plans
    (מבא"ת and גבולות תב"ע) and streets. Ambiguity is shown, not guessed away."""
    await _require_ready()
    res = await nadlan_search.search(q)
    return {**res, "processed": True, "caveats": CAVEATS}


# ── one endpoint for all of it ────────────────────────────────────────────────
async def _by_mode(mode: str, parsed: dict, radius_m: float, limit: int,
                   geometry: bool, stat_area: bool, deals: bool,
                   models: bool = True) -> list[dict]:
    """Run whichever mode the caller's parameters chose.

    The four modes reach the database differently and then converge on ONE
    envelope builder, which is the whole point of the project: the answer must
    not depend on which identity you happened to hold."""
    addrs: list[dict] | None = None
    if mode == "point":
        parcels = await nadlan_query.by_point(parsed["lat"], parsed["lon"],
                                              radius_m, limit)
    elif mode == "gush_helka":
        parcels = await nadlan_query.by_gush_helka(parsed["gush"], parsed["helka"],
                                                   parsed.get("suffix"))
    elif mode == "gush":
        parcels = await nadlan_query.by_gush_helka(parsed["gush"], 0)
    elif mode == "zip":
        addrs, parcels = await nadlan_query.by_zip(parsed["zip"])
    elif mode == "address":
        addrs, parcels = await nadlan_query.by_address(
            parsed["city"], parsed["street"], parsed.get("number"))
    else:
        return []
    return await nadlan_query.property_envelope(
        parcels[:limit], addresses=addrs, with_geometry=geometry,
        with_stat_area=stat_area, with_deals=deals, with_models=models,
        point=(parsed["lat"], parsed["lon"]) if mode == "point" else None)


@router.get("/lookup")
@limiter.limit("60/minute")
@limiter.shared_limit(NADLAN_PER_CALLER, scope="nadlan")
async def nadlan_lookup(
    request: Request,
    q: str | None = Query(None, max_length=200,
                          description="טקסט חופשי — נקודה, מיקוד או גוש/חלקה"),
    lat: float | None = Query(None, ge=29.0, le=34.0),
    lon: float | None = Query(None, ge=33.0, le=36.5),
    radius_m: float = Query(0, ge=0, le=nadlan_query.MAX_RADIUS_M),
    gush: int | None = Query(None, ge=1, le=99_999_999),
    helka: int | None = Query(None, ge=0, le=99_999_999),
    suffix: int | None = Query(None, ge=0, le=999, description="תת-גוש"),
    zip_code: str | None = Query(None, alias="zip", min_length=5, max_length=7),
    city: str | None = Query(None, max_length=100),
    street: str | None = Query(None, max_length=120),
    number: str | None = Query(None, max_length=40),
    fields: str = Query(",".join(nadlan_query.DEFAULT_FIELDS),
                        description="אילו חלקים להחזיר, מופרדים בפסיק, או all"),
    limit: int = Query(50, ge=1, le=nadlan_query.MAX_LIMIT),
):
    """Any identifier in, any subset of the answer out.

    This is the whole project as one call: give it whichever identity you hold —
    a point, a כתובת, a מיקוד or a גוש/חלקה — and ask with ``fields`` for
    whichever of the others you need, including the CBS statistical area and the
    deal history. The four dedicated endpoints remain, and return exactly the
    same envelope; this one exists so a caller does not have to know which of
    them to call.

    ``fields`` is validated, never ignored: a name that is not part of the
    envelope is a 422 rather than a silently missing block.
    """
    await _require_ready()

    wanted = {f.strip() for f in fields.split(",") if f.strip()}
    if "all" in wanted:
        wanted = set(nadlan_query.FIELDS)
    unknown = sorted(wanted - set(nadlan_query.FIELDS))
    if unknown:
        raise HTTPException(
            status_code=422,
            detail=f"שדות לא מוכרים: {', '.join(unknown)}. "
                   f"אפשריים: {', '.join(nadlan_query.FIELDS)}")

    # Explicit parameters beat the free-text box: a caller that named a גוש and
    # a חלקה has said what it means, and sniffing over that could only get it
    # wrong. ``q`` is the fallback, not the default.
    if city and street:
        mode, parsed = "address", {"city": city, "street": street, "number": number}
    elif gush is not None and helka is not None:
        mode, parsed = "gush_helka", {"gush": gush, "helka": helka, "suffix": suffix}
    elif zip_code:
        if not zip_code.isdigit() or len(zip_code) not in (5, 7):
            raise HTTPException(status_code=422, detail="מיקוד חייב להיות 5 או 7 ספרות")
        mode, parsed = "zip", {"zip": zip_code}
    elif lat is not None and lon is not None:
        mode, parsed = "point", {"lat": lat, "lon": lon}
    elif gush is not None:
        mode, parsed = "gush", {"gush": gush}
    elif q:
        sniff = nadlan_text.sniff_mode(q)
        mode, parsed = sniff["mode"], sniff["parsed"]
        # sniff_mode calls free text "address" with only {"text": ...}; the
        # address mode needs city/street, so reading it as one was a KeyError
        # and a 500 for anyone typing an address into q.
        if mode == "address_text" or (mode == "address" and "city" not in parsed):
            return _envelope("address_text", {**parsed, "fields": sorted(wanted)}, [],
                             hint="כתובת חופשית — השתמשו ב-city/street/number",
                             alternatives=sniff["alternatives"])
    else:
        raise HTTPException(
            status_code=422,
            detail="נדרש מזהה אחד לפחות: q, lat+lon, gush+helka, zip או city+street")

    data = await _by_mode(mode, parsed, radius_m, limit,
                          geometry="geometry" in wanted,
                          stat_area="stat_area" in wanted,
                          deals="deals" in wanted, models="building_models" in wanted)
    extra = ({"building_models": await _models_at(parsed["lat"], parsed["lon"])}
             if mode == "point" and "building_models" in wanted else {})
    return _envelope(mode, {**parsed, "fields": sorted(wanted)},
                     [nadlan_query.project_property(d, wanted) for d in data], **extra)
