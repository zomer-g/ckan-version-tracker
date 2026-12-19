"""Analysis recipes run on OVER's PostGIS, for omap.org.il's analysis workspace.

    POST /api/analysis/run    {"steps": [...], "geometry"?: "point"|"shape"}
                              -> {columns, rows, geo, credits, n, truncated, ms, cache}
    GET  /api/analysis/ops    the steps, aggregates and limits this server accepts

Only an API key with the ``analysis`` scope (app/services/api_keys.py) may call
these. omap's server holds that key and calls from the server only; anonymous
callers, site logins and keys of other scopes get 403. The recipe is compiled
by app/services/analysis_engine.py into one parameterised SELECT; the contract
is docs/analysis-api.md.

Load bounds: a statement timeout (TIMEOUT_MS) in a read-only transaction on the
least-privilege read-only pool; at most HEAVY_RUNS statements running site-wide
(the rest wait up to WAIT_S, then 503 Retry-After); at most MAX_OUT rows out;
and finished answers cached in process (CACHE_TTL, CACHE_BYTES) under a hash
of the recipe and the versions of the tables it reads, so the same question
asked again, by anyone, costs nothing until a table changes.
"""
import asyncio
import dataclasses
import json
import logging
import time
from collections import OrderedDict

import asyncpg
from fastapi import APIRouter, Body, Depends, HTTPException, Request, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.api import geo_layers
from app.database import get_db, release_connection
from app.rate_limit import limiter
from app.services import analysis_engine as E
from app.services import (analysis_sources, append_store, geo_subdivide, osm_layers,
                          postgis_schema)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/analysis", tags=["analysis"])

SCOPE = "analysis"
TIMEOUT_MS = 12000
HEAVY_RUNS = 2
WAIT_S = 10.0
RETRY_AFTER = 10
CACHE_TTL = 3600.0
CACHE_BYTES = 32 * 1024 * 1024
MAX_BODY_CHARS = 200_000
NO_STORE = {"Cache-Control": "no-store"}

_runs = asyncio.Semaphore(HEAVY_RUNS)

JOIN_TOO_LARGE = (
    f"החיבור המרחבי (join_within) לא הסתיים תוך {TIMEOUT_MS // 1000} שניות: יש יותר מדי "
    "שורות לבדוק מול השטחים. צמצמו לאזור לפני החיבור: שלב within עם bbox או polygon "
    "(למשל עיר או מחוז), או סננו את השכבה (filter) לפני join_within.")


BUILD_RETRY_AFTER = 60
JOIN_BUILDING = (
    "שכבת השטחים מוכנה כעת לחיבור ארצי מהיר (עותק מפורק ומאונדקס שנבנה פעם אחת לכל "
    "גרסה). נסו שוב בעוד דקה.")


def require_analysis_key(request: Request):
    """403 unless the request carries a verified API key with the analysis
    scope. The key middleware has already refused bad keys (401) and keys of
    other scopes (403); this refuses the callers it lets through: anonymous
    ones and site logins."""
    p = getattr(request.state, "api_key", None)
    if p is None or SCOPE not in p.scopes:
        raise HTTPException(status_code=403, detail=(
            "נקודת הקצה הזו פתוחה רק למפתח API עם הרשאת analysis "
            "(X-API-Key או Authorization: Bearer over_...)."))
    return p


class _Cache:
    """LRU of finished answers (JSON bytes), bounded by total bytes."""

    def __init__(self, max_bytes: int):
        self.max, self.size = max_bytes, 0
        self.d: OrderedDict[str, tuple[float, bytes]] = OrderedDict()

    def get(self, key: str) -> bytes | None:
        hit = self.d.get(key)
        if not hit:
            return None
        if time.monotonic() - hit[0] > CACHE_TTL:
            self.size -= len(self.d.pop(key)[1])
            return None
        self.d.move_to_end(key)
        return hit[1]

    def put(self, key: str, body: bytes) -> None:
        if len(body) > self.max // 8:
            return
        if key in self.d:
            self.size -= len(self.d.pop(key)[1])
        self.d[key] = (time.monotonic(), body)
        self.size += len(body)
        while self.size > self.max and self.d:
            _, (_, b) = self.d.popitem(last=False)
            self.size -= len(b)

    def clear(self) -> None:
        self.d.clear()
        self.size = 0


_cache = _Cache(CACHE_BYTES)


async def resolve_tables(ids: list[str], db: AsyncSession) -> dict[str, E.Table]:
    """Each id looked up in the map-layer catalogue (geo_layers): the relation
    to read (the current view when there is one), its columns and captions,
    the credit line, and the version the cache key follows.

    A table without geometry is found only when services/analysis_sources
    lists it (``geo`` False: the crime years, the settlements reference)."""
    out = {}
    for tid in ids:
        spatial = True
        try:
            if analysis_sources.is_source(tid):
                rec, compact = await geo_layers._table_record(tid, db)
                spatial = False
            else:
                rec, compact = await geo_layers._record(tid, db)
        except HTTPException:
            raise E.RecipeError(
                f"אין שכבה {tid} בקטלוג /api/tables/geo/layers?with_tables=true") from None
        cols = {}
        for c in rec.get("columns") or []:
            name = c.get("name")
            if not name or name.lower() in geo_layers.HIDDEN:
                continue
            cols[name] = (E.kind_of(c.get("type")), c.get("alias") or name)
        title = compact.get("title") or tid
        org = compact.get("org") or ""
        credit = compact.get("credit") or (f"{title} ({org})" if org else title)
        version = json.dumps([rec.get("version_id"), list(geo_layers._signature(rec, compact))],
                             default=str)
        out[tid] = E.Table(id=tid, relation=geo_layers._source(rec), columns=cols,
                           credit=credit, version=version, title=title, geo=spatial)
    return out


def join_targets(recipe) -> list[str]:
    """The layers a recipe's join_within steps read (pure; the recipe is checked)."""
    out = []
    for st in recipe.get("steps") or []:
        if isinstance(st, dict) and st.get("op") == "join_within":
            tid = E.clean_table_id(st.get("from"), 0)
            if tid not in out:
                out.append(tid)
    return out


async def use_subdivided(recipe, tables: dict[str, E.Table]) -> None:
    """Point each join_within at its layer's subdivided copy when one is built
    for the layer's current version; otherwise leave the layer itself and, for
    a listed layer, start building the copy in the background
    (app/services/geo_subdivide.py). Never raises."""
    for tid in join_targets(recipe):
        t = tables.get(tid)
        if t is None or tid not in geo_subdivide.layers():
            continue
        try:
            rel = await geo_subdivide.lookup(tid, t.version)
        except Exception as e:  # noqa: BLE001
            logger.debug("subdivided lookup %s: %s", tid, e)
            rel = None
        if rel:
            # a copy, never the caller's (or a cached) Table changed in place
            tables[tid] = dataclasses.replace(t, subdivided=rel)
        else:
            geo_subdivide.build_soon(tid, t.relation, list(t.columns), t.version,
                                     postgis_schema.qschema())


async def warm_subdivided() -> None:
    """At boot: build (or confirm) the copy of every listed layer. Never raises."""
    from app.database import background_session
    try:
        async with background_session() as db:
            tables = {}
            for tid in sorted(geo_subdivide.layers()):
                try:
                    tables.update(await resolve_tables([tid], db))
                except E.RecipeError:
                    logger.info("geo_subdiv: %s is not in the map catalogue", tid)
        for tid, t in tables.items():
            try:
                await geo_subdivide.build(tid, t.relation, list(t.columns), t.version,
                                          postgis_schema.qschema())
            except Exception as e:  # noqa: BLE001 — one layer must not stop the rest
                logger.warning("geo_subdiv: %s not built: %s", tid, e)
    except Exception as e:  # noqa: BLE001
        logger.warning("geo_subdiv warm failed: %s", e)


async def execute(plan: E.Plan) -> list:
    """Run the plan's statement: read-only pool, read-only transaction, under
    the statement timeout. Patched out in tests."""
    pool = await append_store.get_readonly_pool()
    async with pool.acquire() as conn:
        async with conn.transaction(readonly=True):
            await conn.execute(f"SET LOCAL statement_timeout = {int(TIMEOUT_MS)}")
            return await conn.fetch(plan.sql, *plan.params)


def _error(status: int, detail: str, code: str, headers: dict | None = None) -> Response:
    return Response(geo_layers._dumps({"detail": detail, "error": code}), status_code=status,
                    media_type="application/json", headers={**NO_STORE, **(headers or {})})


@router.post("/run")
@limiter.limit("60/minute")
async def run_recipe(
    request: Request,
    _key=Depends(require_analysis_key),
    body: dict = Body(...),
    db: AsyncSession = Depends(get_db),
):
    """Run one recipe. See docs/analysis-api.md for the steps and the answer."""
    t0 = time.monotonic()
    recipe = {"steps": body.get("steps")}
    try:
        shape = E.geometry_mode(body.get("geometry"))
        if shape:
            recipe["geometry"] = "shape"     # part of the cache key
        if len(json.dumps(recipe, ensure_ascii=False, default=str)) > MAX_BODY_CHARS:
            raise E.RecipeError("המתכון גדול מדי")
        ids = E.table_ids(recipe)
        tables = await resolve_tables(ids, db)
        await release_connection(db)
        await use_subdivided(recipe, tables)
        plan = E.compile_recipe(recipe, tables, postgis_schema.qschema(), shape=shape)
    except E.RecipeError as e:
        return _error(422, str(e), "bad_recipe")

    key = E.cache_key(recipe, tables)
    hit = _cache.get(key)
    if hit is not None:
        out = json.loads(hit)
        out.update(ms=int((time.monotonic() - t0) * 1000), cache="hit")
        return Response(geo_layers._dumps(out), media_type="application/json", headers=NO_STORE)

    try:
        await asyncio.wait_for(_runs.acquire(), WAIT_S)
    except TimeoutError:
        return _error(503, f"כבר רצים {HEAVY_RUNS} ניתוחים. נסו שוב בעוד כמה שניות.", "busy",
                      {"Retry-After": str(RETRY_AFTER)})
    try:
        records = await execute(plan)
    except asyncpg.exceptions.QueryCanceledError:
        if plan.spatial_join:
            # A spatial join over a whole national layer: every row is tested
            # against large (TOASTed) area polygons, ~0.3-0.6 ms a row on the
            # production database, so a million rows cannot finish in time.
            # Nothing a retry changes: say what will (docs/analysis-api.md).
            building = [t for t in join_targets(recipe) if geo_subdivide.is_building(t)]
            if building:
                # The layer's subdivided copy is being built right now; once it
                # is, the same join answers in seconds. Say when to come back.
                return _error(503, JOIN_BUILDING, "join_building",
                              {"Retry-After": str(BUILD_RETRY_AFTER)})
            return _error(422, JOIN_TOO_LARGE, "join_too_large")
        return _error(504, f"הניתוח ארך יותר מ-{TIMEOUT_MS // 1000} שניות. צמצמו אזור, "
                           "סננו קודם, או קבצו.", "timeout")
    except asyncpg.PostgresError as e:
        logger.warning("analysis run failed: %s: %s", type(e).__name__, e)
        return _error(422, "מסד הנתונים לא הצליח להריץ את הניתוח (למשל גאומטריה פגומה "
                           "בשכבה). נסו שכבה או שדה אחרים.", "db_error")
    finally:
        _runs.release()

    out = E.answer(plan, records)
    # OpenStreetMap layers: the result needs the credit; raw rows mixed with
    # other data are an ODbL derivative database (app/services/osm_layers.py).
    notes = osm_layers.licence_notes(ids)
    if notes:
        out["licence_notes"] = notes
    _cache.put(key, geo_layers._dumps(out))
    out.update(ms=int((time.monotonic() - t0) * 1000), cache="miss")
    return Response(geo_layers._dumps(out), media_type="application/json", headers=NO_STORE)


@router.get("/ops")
async def ops(_key=Depends(require_analysis_key)):
    """What this server accepts: steps, filter operators, aggregates, limits."""
    return {
        "steps": list(E.STEP_OPS),
        "filter_ops": sorted(E.OPS),
        "aggs": sorted(E.AGGS),
        "options": ["geometry:shape", "join:geometry"],
        # tables without geometry the engine reads too (kind "table", geo null):
        # list them with /api/tables/geo/layers?with_tables=true
        "tables": sorted(analysis_sources.TABLES),
        "limits": {"steps": E.MAX_STEPS, "rows_out": E.MAX_OUT, "tables": E.MAX_TABLES,
                   "timeout_ms": TIMEOUT_MS, "heavy_runs": HEAVY_RUNS,
                   "polygon_points": E.MAX_RING, "list_values": E.MAX_LIST,
                   "shape_tolerance_deg": E.SHAPE_TOLERANCE, "shape_digits": E.SHAPE_DIGITS,
                   "shape_ring_points": E.SHAPE_RING_POINTS,
                   "shape_bytes": E.SHAPE_MAX_BYTES},
        # area_edge: a Polygon/MultiPolygon row is measured from its edge
        "near": {"modes": list(E.NEAR_MODES), "max_within_m": E.NEAR_MAX, "area_edge": True},
    }
