"""Map layers for outside web maps: a compact catalogue and vector tiles.

    GET /api/tables/geo/layers?q=&limit=         every table with a PostGIS geom
    GET /api/tables/{table}/geo-info             geometry type, extent, min zoom
    GET /api/tables/{table}/tiles/{z}/{x}/{y}.mvt  Mapbox Vector Tile of one tile
    GET /api/tables/geo/search?q=&bbox=&tables=&limit=  features by name, from
                                                 the index in services/geo_names

Written for topo-il (topo-il-zomerg.xhostd.app), which lets its users search
OVER's map layers and draw any of them, straight from the browser. A web map
asks for a layer the way a map does: one tile at a time, only where the user
looks, and the same tile again and again. So the expensive path is built to be
cheap per request and bounded in total:

* **The catalogue is one cacheable document.** /geo/layers is the /api/tables
  catalog cut down to the ~1,400 tables that carry ``geom`` and to the five
  fields a search list shows (about 40 KB gzipped). A client fetches it once and
  searches it locally, so typing costs OVER nothing. ``?q=`` is there for
  callers that want the server to filter.
* **Tiles, not bboxes.** A tile is a stable URL: browsers, Cloudflare and the
  in-process cache below all reuse it. ST_AsMVTGeom clips each geometry to the
  tile and snaps it to a 4096 grid, so a 50,000-vertex polygon costs a tile
  its few hundred visible vertices, not the whole ring.
* **A minimum zoom per layer.** From the table's row estimate (pg_class
  reltuples, no count(*)): a small layer shows from the whole country, a
  million-row one only at street level. Below it a tile is answered empty (204)
  without touching the database. geo-info tells the client the same number so
  it never asks.
* **A cap per tile.** At most MAX_FEATURES rows per tile (an index probe with
  ``&&`` and LIMIT). A capped tile carries a one-point layer ``_over`` with
  ``capped=1``, so the client can say "too dense here, zoom in".
* **Bounded work.** A small semaphore limits concurrent tile queries in this
  process (the rest wait briefly, then get 503 Retry-After); a statement
  timeout; property values truncated; a byte-bounded LRU of finished tiles;
  ``Cache-Control: public`` on everything; a per-IP rate limit; and the routes
  live under /api/tables, so the per-IP daily data budget meters them too.

GovMap index tables (schema ``idx``) accumulate every row ever seen (see
index_mirror), so a layer can include features since removed at the source.
Dataset tables with a ``current.`` view are drawn from that view.

**A new layer shows within minutes.** The list follows the /api/tables catalog:
it is rebuilt whenever data_catalog.invalidate_catalog_cache() runs (a new
table, a geometry column added, a dataset removed; see catalog_generation), and
in any case after LIST_TTL, the same 5 minutes the catalog itself is cached.
Browsers keep it for 5 minutes too. An admin can flush every geo cache by hand
with ``POST /api/tables/geo/cache/clear``.

**No request waits for that rebuild.** It takes seconds (the whole catalog and
the licences), so a request that finds the list expired is answered from the
list in hand while one rebuild runs in the background; only a table missing
from that list waits for the new one (it may be new). geo-info is cached per
table under a signature (source relation and row estimate), not wiped when the
catalog moves, and warmed in the background after each rebuild.
"""

import asyncio
import logging
import re
import time
from collections import OrderedDict

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request, Response
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.dependencies import get_admin_user
from app.database import get_db, release_connection
from app.rate_limit import limiter
from app.services import (analysis_engine, analysis_sources, append_store, data_catalog,
                          layer_licences, layer_styles, postgis_schema)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/tables", tags=["tables"])

MAX_FEATURES = 2000        # per tile
MAX_PROPS = 30             # properties per feature
PROP_CHARS = 200           # characters per property value
MAX_Z = 16
TIMEOUT_MS = 8000
CONCURRENCY = 4            # tile queries at once in this process
WAIT_S = 6.0               # how long a tile waits for a slot before 503
TILE_TTL = 6 * 3600.0
TILE_CACHE_BYTES = 64 * 1024 * 1024
LIST_TTL = 300.0           # the data catalog's own TTL; see data_catalog
INFO_TTL = 6 * 3600.0
CACHE_HEADERS = {"Cache-Control": "public, max-age=21600"}
# The list changes when a source adds a layer, so browsers and Cloudflare keep it
# briefly; stale-while-revalidate still answers at once from the old copy.
LIST_HEADERS = {"Cache-Control": "public, max-age=300, stale-while-revalidate=3600"}

# Columns that are bookkeeping or duplicate the geometry, never shown.
HIDDEN = {"geom", "geometry_wkt", "_row_hash", "_first_seen", "first_seen",
          "last_seen", "_last_seen", "shape_length", "shape_area", "shape_leng", "shape__area",
          "shape__length", "shape_le_1", "x", "y", "e_ord", "n_ord"}


def min_zoom(rows: int | None) -> int:
    """The lowest zoom a layer of ``rows`` rows is served at. Unknown size is
    treated as large-ish. A z5 tile covers all of Israel, a z13 tile ~5 km."""
    if rows is None or rows < 0:
        return 11
    if rows <= 3000:
        return 5
    if rows <= 20000:
        return 8
    if rows <= 100000:
        return 10
    if rows <= 400000:
        return 12
    if rows <= 1500000:
        return 13
    return 14


# ── the compact catalogue ───────────────────────────────────────────────────

_list_cache: dict = {"t": 0.0, "gen": -1, "layers": None, "by_table": None, "by_id": None,
                     # analysis tables without geometry (services/analysis_sources)
                     "tables": None, "table_rows": None}
_list_lock = asyncio.Lock()


async def _row_estimates() -> dict[tuple[str, str], int]:
    """{(schema, table): reltuples} for every table in idx and public. One
    catalogue query; -1 (never analysed) comes back as missing."""
    pool = await append_store.get_readonly_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT n.nspname AS s, c.relname AS t, c.reltuples::bigint AS r "
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname IN ('idx', 'public') AND c.relkind IN ('r', 'p')")
    return {(r["s"], r["t"]): int(r["r"]) for r in rows if r["r"] is not None and r["r"] >= 0}


def _compact(rec: dict, est: dict, lic: dict | None = None) -> dict:
    n = est.get((rec["schema"], rec["table"]))
    if n is None and rec.get("est_rows"):
        n = int(rec["est_rows"])
    out = {
        "id": rec["table"],
        "title": rec.get("title") or rec["table"],
        "org": rec.get("organization") or "",
        "src": rec.get("source_type") or "",
        "url": rec.get("source_url") or "",
        "n": n,
        "mz": min_zoom(n),
        # Where the layer came from and under which licence (layer_licences):
        # lic, lic_url, credit, owner, open_twin. A site embedding the map shows
        # only layers whose lic allows it.
        **(lic or {k: None for k in layer_licences.FIELDS} | {"lic": "unknown"}),
    }
    return out


def _list_fresh() -> bool:
    """The cached list is still good: built within LIST_TTL and since the last
    catalog invalidation."""
    return (_list_cache["layers"] is not None
            and _list_cache["gen"] == data_catalog.catalog_generation()
            and time.monotonic() - _list_cache["t"] < LIST_TTL)


_refresh_task: asyncio.Task | None = None


async def _layers(db: AsyncSession, *, stale_ok: bool = False
                  ) -> tuple[list[dict], dict[str, dict]]:
    """(compact list, {table: catalog record}) of every table with geom.

    Rebuilding the list costs seconds (the whole /api/tables catalog plus the
    licences). With ``stale_ok`` a request that finds the list expired, or
    built before the last catalog invalidation, gets the list it has at once
    and the rebuild runs in the background, once; only a process with no list
    at all waits. Callers that need the current list (the names index, an
    admin edit) leave ``stale_ok`` off."""
    if _list_fresh():
        return _list_cache["layers"], _list_cache["by_table"]
    if stale_ok and _list_cache["layers"] is not None:
        _schedule_refresh()
        return _list_cache["layers"], _list_cache["by_table"]
    return await _rebuild(db)


def _schedule_refresh() -> None:
    global _refresh_task
    if _refresh_task is None or _refresh_task.done():
        _refresh_task = asyncio.get_running_loop().create_task(_refresh_in_background())


async def _refresh_in_background() -> None:
    from app.database import background_session
    try:
        async with background_session() as db:
            await _rebuild(db)
    except Exception:  # noqa: BLE001: the old list keeps serving; next request retries
        logger.exception("geo layers: background rebuild failed")


async def prime() -> None:
    """Build the list (and so start warming geo-info) at boot, so the first
    map request after a deploy does not wait for it."""
    if append_store.is_configured() and _list_cache["layers"] is None:
        await _refresh_in_background()


async def _rebuild(db: AsyncSession) -> tuple[list[dict], dict[str, dict]]:
    async with _list_lock:
        if _list_fresh():
            return _list_cache["layers"], _list_cache["by_table"]
        gen = data_catalog.catalog_generation()
        catalog = await data_catalog.build_catalog(db)
        await release_connection(db)
        geo = [r for r in catalog
               if any(c.get("name") == "geom" for c in (r.get("columns") or []))]
        geo_ids = {r["table"] for r in geo}
        tabs: dict[str, dict] = {}
        for r in catalog:
            # analysis sources without geometry (services/analysis_sources):
            # listed only on request, never drawn
            if (analysis_sources.is_source(r["table"]) and r.get("schema") == "public"
                    and r["table"] not in geo_ids and r["table"] not in tabs):
                tabs[r["table"]] = r
        try:
            est = await _row_estimates()
        except Exception:  # noqa: BLE001: sizes are a nicety; the list still works
            logger.exception("geo layers: row estimates failed")
            est = {}
        try:
            lics = await layer_licences.resolve_all(geo + list(tabs.values()))
        except Exception:  # noqa: BLE001: a licence is metadata; the list still works
            logger.exception("geo layers: licences failed")
            lics = {}
        layers = [_compact(r, est, lics.get(r["table"])) for r in geo]
        layers += await _parcelref_layers(catalog)
        layers.sort(key=lambda d: d["title"])
        by_table = {r["table"]: r for r in geo}
        table_rows = sorted((analysis_sources.compact(r, est, lics.get(t), layer_licences.FIELDS)
                             for t, r in tabs.items()), key=lambda d: d["title"])
        _list_cache.update(t=time.monotonic(), gen=gen, layers=layers, by_table=by_table,
                           by_id={d["id"]: d for d in layers + table_rows},
                           tables=tabs, table_rows=table_rows)
        # A table that left the list takes its geo-info with it. The others
        # keep theirs: each entry carries the signature it was computed for
        # (_signature) and is recomputed only when that changed.
        for t in [t for t in _info_cache if t not in by_table and t not in tabs]:
            _info_cache.pop(t, None)
        _schedule_warm()
        return layers, by_table


async def _parcelref_layers(catalog: list[dict]) -> list[dict]:
    """The registers drawn on the parcels (services/parcelref): one compact
    row each, ``kind: "parcel_join"``, with the owner and licence fields of the
    source dataset (a government source: the source only, no licence)."""
    from app.services import parcelref
    try:
        metas = await parcelref.layers()
    except Exception:  # noqa: BLE001: the table layers are the list; these are extra
        logger.exception("geo layers: parcelref layers failed")
        return []
    if not metas:
        return []
    by_src = {f"{r.get('schema')}.{r.get('table')}": r for r in catalog}
    by_ds: dict[str, dict] = {}
    for r in catalog:
        if r.get("dataset_id"):
            by_ds.setdefault(r["dataset_id"], r)
    recs = {m["dataset_id"]: by_src.get(m["tbl"]) or by_ds.get(m["dataset_id"]) for m in metas}
    try:
        lics = await layer_licences.resolve_all([r for r in recs.values() if r])
    except Exception:  # noqa: BLE001: a licence is metadata
        logger.exception("geo layers: parcelref licences failed")
        lics = {}
    out = []
    for m in metas:
        rec = recs.get(m["dataset_id"])
        out.append(parcelref.compact(m, rec, lics.get(rec["table"]) if rec else None,
                                     layer_licences.FIELDS))
    return out


def search(layers: list[dict], q: str, limit: int) -> list[dict]:
    """Every word of ``q`` must appear in the title, organisation or table id.
    Titles that start with the query come first."""
    words = [w for w in q.lower().split() if w]
    if not words:
        return layers[:limit]
    hits = []
    for d in layers:
        hay = f"{d['title']} {d['org']} {d['id']}".lower()
        if all(w in hay for w in words):
            hits.append((0 if d["title"].lower().startswith(words[0]) else 1, d))
    hits.sort(key=lambda h: h[0])
    return [d for _, d in hits[:limit]]


@router.get("/geo/layers")
@limiter.limit("30/minute")
async def geo_layers(
    request: Request,
    q: str | None = Query(None, max_length=100),
    limit: int = Query(0, ge=0, le=2000),
    with_tables: bool = Query(False),
    db: AsyncSession = Depends(get_db),
):
    """Every map layer (table with a PostGIS ``geom``), compact: ``id`` (the
    table), ``title``, ``org``, ``src`` (govmap, ckan, ...), ``url`` (the
    source), ``n`` (row estimate, may be null), ``mz`` (the minimum zoom its
    tiles are served at) and the licence: ``lic``, ``lic_url``, ``credit``,
    ``owner``, ``open_twin`` (see /api/tables/geo/licences for the codes).
    With ``q``, only matching layers.

    ``with_tables=true`` adds the analysis sources without geometry
    (services/analysis_sources: the police crime years, the settlements
    reference): ``kind: "table"``, ``geo: null``, ``mz: null``, ``keys``
    {column: entity}. They have no tiles; /api/analysis/run reads them."""
    layers, _ = await _layers(db, stale_ok=True)
    if with_tables:
        layers = layers + (_list_cache.get("table_rows") or [])
    out = search(layers, q, limit or 2000) if q else (layers[:limit] if limit else layers)
    return Response(
        _dumps({"layers": out, "total": len(layers), "max_features_per_tile": MAX_FEATURES}),
        media_type="application/json",
        headers=LIST_HEADERS)


@router.get("/geo/licences")
@limiter.limit("30/minute")
async def geo_licences(request: Request, db: AsyncSession = Depends(get_db)):
    """The licence report: how many layers of each ``lic``, the ``unknown``
    ones by organisation, the GovMap layers with an open twin, and what each
    code means."""
    layers, _ = await _layers(db, stale_ok=True)
    return Response(_dumps(layer_licences.report(layers)), media_type="application/json",
                    headers=LIST_HEADERS)


@router.post("/geo/licences/refresh")
async def geo_licences_refresh(_=Depends(get_admin_user)):
    """Admin: re-read data.gov.il's catalogue now (each dataset's licence, the
    organisation names, the open twins) instead of waiting for the daily
    catalog watch, and rebuild the layer list."""
    out = await layer_licences.refresh_digest()
    data_catalog.invalidate_catalog_cache()
    clear_caches()
    return out


class LicenceOverride(BaseModel):
    """Fields to pin for one table; a field left out keeps the computed value,
    one sent as null or "" clears it. ``clear: true`` drops the override."""
    lic: str | None = None
    lic_url: str | None = None
    credit: str | None = None
    owner: str | None = None
    open_twin: str | None = None
    note: str | None = None
    clear: bool = False


@router.put("/{table}/licence")
async def set_table_licence(table: str, body: LicenceOverride,
                            db: AsyncSession = Depends(get_db), _=Depends(get_admin_user)):
    """Admin: override the licence fields of one map layer (a source checked
    by hand, a twin found by a person). Kept across rebuilds."""
    rec, _c = await _record(table, db)
    await release_connection(db)
    manual = None
    if not body.clear:
        manual = body.model_dump(exclude_unset=True, exclude={"clear"})
        lic = manual.get("lic")
        if lic and not (lic in layer_licences.LICENCE_CODES or layer_licences.is_open(lic)):
            raise HTTPException(status_code=422, detail=f"unknown lic {lic!r}")
        if not manual:
            raise HTTPException(status_code=422, detail="nothing to set")
    await layer_licences.set_manual(rec["schema"], rec["table"], manual)
    data_catalog.invalidate_catalog_cache()
    clear_caches()
    return {"table": table, "manual": manual}


def clear_caches() -> None:
    """Forget the layer list, every geo-info and every cached tile."""
    _list_cache.update(t=0.0, gen=-1, layers=None, by_table=None, by_id=None,
                       tables=None, table_rows=None)
    _info_cache.clear()
    _tiles.clear()


@router.post("/geo/cache/clear")
async def geo_cache_clear(_=Depends(get_admin_user)):
    """Admin: rebuild the map-layer list, geo-info and tiles on the next request
    (and the /api/tables catalog with them), instead of waiting for the TTLs.
    Browsers that already hold the list keep it until its max-age runs out."""
    data_catalog.invalidate_catalog_cache()
    clear_caches()
    return {"cleared": True}


# ── OpenStreetMap layers (app/services/osm_layers.py) ───────────────────────

@router.get("/geo/osm-tags")
@limiter.limit("30/minute")
async def geo_osm_tags(request: Request):
    """The OSM themes (table, Hebrew title, which tags fill it), the Hebrew tag
    catalogue (``amenity=pharmacy`` → בית מרקחת), the Hebrew column captions and
    the licence. Static: changes only with a deploy."""
    from app.services import osm_layers
    return Response(_dumps(osm_layers.tag_catalogue()), media_type="application/json",
                    headers=CACHE_HEADERS)


@router.get("/geo/osm/status")
async def geo_osm_status(_=Depends(get_admin_user)):
    """Admin: the newest OSM load and whether one is running now."""
    from app.services import osm_layers
    return {"running": osm_layers._state["running"], "last_run": osm_layers._state["last"],
            "latest_ok": await osm_layers.latest_load()}


@router.post("/geo/osm/refresh")
async def geo_osm_refresh(_=Depends(get_admin_user)):
    """Admin: download and load the OSM extract now, in the background, instead
    of waiting for the weekly job. Poll /geo/osm/status."""
    from app.services import osm_layers
    if osm_layers._state["running"]:
        return {"started": False, "reason": "already_running"}
    asyncio.get_running_loop().create_task(osm_layers.run_weekly())
    return {"started": True}


# ── one layer ───────────────────────────────────────────────────────────────

# {table: (computed at, signature, {gt, bbox})}
_info_cache: dict[str, tuple[float, tuple, dict]] = {}


def _source(rec: dict) -> str:
    """The relation tiles are read from: the current view when there is one."""
    cur = rec.get("current_table")
    if cur:
        return cur
    return f"{append_store._qi(rec['schema'])}.{append_store._qi(rec['table'])}"


def _labels(rec: dict, columns: list[str]) -> dict[str, str]:
    """{column: alias} for the columns a tile carries that have a caption.
    GovMap layers name their fields value0, value1, ...; the captions (column
    aliases) are what a popup should show."""
    by = {c.get("name"): c.get("alias") for c in (rec.get("columns") or [])}
    return {c: by[c] for c in columns if by.get(c)}


def _columns(rec: dict) -> list[str]:
    names = [c.get("name") for c in (rec.get("columns") or []) if c.get("name")]
    return [c for c in names if c.lower() not in HIDDEN][:MAX_PROPS]


async def _record(table: str, db: AsyncSession) -> tuple[dict, dict]:
    stale = not _list_fresh()
    _, by_table = await _layers(db, stale_ok=True)
    rec = by_table.get(table)
    if rec is None and stale:
        # Not in the list we have, which is older than the catalog: the table
        # may be new. Wait for the current list rather than answer 404.
        _, by_table = await _layers(db)
        rec = by_table.get(table)
    if rec is None:
        raise HTTPException(status_code=404, detail="Unknown table, or a table without geometry")
    return rec, _compact_of(rec)


async def _table_record(table: str, db: AsyncSession) -> tuple[dict, dict]:
    """(catalog record, compact row) of an analysis table without geometry
    (services/analysis_sources), or 404. Like _record: a list older than the
    catalog is rebuilt before the answer is no."""
    if not analysis_sources.is_source(table):
        raise HTTPException(status_code=404, detail="Unknown analysis table")
    stale = not _list_fresh()
    await _layers(db, stale_ok=True)
    rec = (_list_cache.get("tables") or {}).get(table)
    if rec is None and stale:
        await _layers(db)
        rec = (_list_cache.get("tables") or {}).get(table)
    if rec is None:
        raise HTTPException(status_code=404, detail="Unknown analysis table")
    compact = (_list_cache.get("by_id") or {}).get(table) \
        or analysis_sources.compact(rec, {}, None, layer_licences.FIELDS)
    return rec, compact


def _compact_of(rec: dict) -> dict:
    return (_list_cache.get("by_id") or {}).get(rec["table"]) or _compact(rec, {})


def _signature(rec: dict, compact: dict) -> tuple:
    """What a cached geo-info was computed for. The row estimate moves when a
    load adds or drops rows (and ANALYZE refreshes the extent estimate with
    it), so a table whose data changed is recomputed and the others keep
    theirs across catalog rebuilds."""
    return (rec["schema"], _source(rec), compact.get("n"))


def _cached_info(rec: dict, compact: dict) -> dict | None:
    hit = _info_cache.get(rec["table"])
    if (hit and time.monotonic() - hit[0] < INFO_TTL
            and hit[1] == _signature(rec, compact)):
        return hit[2]
    return None


async def _compute_info(rec: dict, compact: dict) -> dict:
    """``gt`` and ``bbox`` of one layer, cached under its signature.

    ``geom`` columns are untyped (GEOMETRY, SRID 4326 in geometry_columns), so
    the type is read from a row. ``geom IS NOT NULL LIMIT 1`` stops at the
    first row that has one: measured on production at one page for GovMap
    layers (pg_stats null_frac 0)."""
    table = rec["table"]
    ext = postgis_schema.qschema()
    gt, bbox = None, None
    pool = await append_store.get_readonly_pool()
    async with pool.acquire() as conn:
        async with conn.transaction(readonly=True):
            await conn.execute(f"SET LOCAL statement_timeout = {TIMEOUT_MS}")
            try:
                gt = await conn.fetchval(
                    f"SELECT {ext}.GeometryType(geom) FROM {_source(rec)} "
                    f"WHERE geom IS NOT NULL LIMIT 1")
            except Exception:  # noqa: BLE001
                logger.warning("geo-info: geometry type of %s failed", table)
        kinds = None
        if gt is not None:
            try:
                kinds = await _kinds(conn, rec, compact.get("n"))
            except Exception:  # noqa: BLE001: a nicety; geo-info works without it
                logger.warning("geo-info: column kinds of %s failed", table)
    if rec["schema"] in ("idx", "public"):
        try:
            async with pool.acquire() as conn:
                box = await conn.fetchval(
                    f"SELECT {ext}.ST_EstimatedExtent($1, $2, 'geom')::text",
                    rec["schema"], rec["table"])
            bbox = _parse_box(box)
        except Exception:  # noqa: BLE001: no statistics yet
            bbox = None
    info = {"gt": gt, "bbox": bbox}
    if kinds:
        info["kinds"] = kinds
    if gt is not None:
        # No geometry type means no row has geom yet (a load still filling
        # it) or the query failed: ask again next time rather than for 6 h.
        _info_cache[table] = (time.monotonic(), _signature(rec, compact), info)
    return info


KIND_SAMPLE = 1000   # rows read to tell a number or date column stored as text


async def _kinds(conn, rec: dict, n: int | None) -> dict:
    """{column: {k, nd[, year]}} for the columns a tile carries: the real kind
    of each (number, date, category, text, empty; analysis_engine.classify)
    from the first KIND_SAMPLE rows, and its distinct count from the planner's
    statistics (pg_stats, no scan) or, without them, from the sample. Runs in
    geo-info's read-only transaction, under its statement timeout."""
    cols = _columns(rec)
    if not cols:
        return {}
    sel = ", ".join(f"t.{append_store._qi(c)}::text AS c{i}" for i, c in enumerate(cols))
    rows = await conn.fetch(f"SELECT {sel} FROM {_source(rec)} t LIMIT {KIND_SAMPLE}")
    stats = {r["attname"]: r["n_distinct"] for r in await conn.fetch(
        "SELECT attname, n_distinct FROM pg_stats WHERE schemaname = $1 AND tablename = $2",
        rec["schema"], rec["table"])}
    types = {c.get("name"): c.get("type") for c in (rec.get("columns") or [])}
    out = {}
    for i, c in enumerate(cols):
        nd = analysis_engine.distinct_estimate(stats.get(c), n)
        out[c] = analysis_engine.classify([r[f"c{i}"] for r in rows], distinct=nd,
                                          catalog_type=types.get(c))
    return out


# ── warming ─────────────────────────────────────────────────────────────────
# After each list rebuild, geo-info is computed in the background for every
# layer that has none (new, changed, or past INFO_TTL), so a map's first
# request for a layer finds it ready. Two queries a layer, WARM_CONCURRENCY at
# a time, pausing while tiles are busy: a trickle, not a burst.

WARM = True
WARM_CONCURRENCY = 2
_warm_task: asyncio.Task | None = None


def _schedule_warm() -> None:
    global _warm_task
    if not WARM or not append_store.is_configured():
        return
    if _warm_task is not None and not _warm_task.done():
        return
    try:
        _warm_task = asyncio.get_running_loop().create_task(_warm())
    except RuntimeError:
        pass


async def _warm() -> int:
    by_table = _list_cache["by_table"] or {}
    todo = [rec for rec in list(by_table.values())
            if _cached_info(rec, _compact_of(rec)) is None]
    sem = asyncio.Semaphore(WARM_CONCURRENCY)
    done = 0

    async def one(rec: dict) -> None:
        nonlocal done
        async with sem:
            while _slots.locked():        # tiles first
                await asyncio.sleep(0.5)
            try:
                await _compute_info(rec, _compact_of(rec))
                done += 1
            except Exception:  # noqa: BLE001: the request path will try again
                logger.debug("geo-info warm: %s failed", rec.get("table"), exc_info=True)

    t0 = time.monotonic()
    await asyncio.gather(*(one(r) for r in todo))
    if todo:
        logger.info("geo-info warm: %d/%d layers in %.1fs", done, len(todo),
                    time.monotonic() - t0)
    return done


@router.get("/{table}/geo-info")
@limiter.limit("60/minute")
async def geo_info(table: str, request: Request, db: AsyncSession = Depends(get_db)):
    """What a map needs before asking for tiles: ``gt`` (geometry type of a
    sample row), ``bbox`` (estimated extent, WGS84, may be null), ``mz``, ``n``,
    the property names a tile carries (``props``) with their captions
    (``labels``) and their real kinds (``kinds``: {column: {k, nd, year?}},
    k = number | date | category | text | empty, nd = distinct values; see
    analysis_engine.classify), the tile URL template and, for a layer whose scrape shipped
    its style, ``renderer``, ``domains`` and ``legend`` (see layer_styles),
    and the licence fields the catalogue row carries (``lic``, ``lic_url``,
    ``credit``, ``owner``, ``open_twin``; see layer_licences)."""
    from app.services import parcelref
    if parcelref.is_layer(table):
        return await _parcelref_info(table, db)
    if analysis_sources.is_source(table):
        return await _table_info(table, db)
    rec, compact = await _record(table, db)
    await release_connection(db)
    info = _cached_info(rec, compact) or await _compute_info(rec, compact)
    keys = analysis_sources.keys(table)
    body = {
        **compact, **info,
        "props": _columns(rec),
        "labels": _labels(rec, _columns(rec)),
        # join keys {column: entity} (settlement_code, stat_area, ...), for
        # the few layers services/analysis_sources knows
        **({"keys": keys} if keys else {}),
        # How the publisher colours the layer and the text behind its codes,
        # when the scrape shipped them (layer_styles): ``renderer`` as in the
        # source, ``domains`` {field: {code: name}}, ``legend`` {t, f, c}.
        **(await _style(rec)),
        "max_features_per_tile": MAX_FEATURES,
        "tiles": f"/api/tables/{table}/tiles/{{z}}/{{x}}/{{y}}.mvt",
        "maxzoom": MAX_Z,
    }
    return Response(_dumps(body), media_type="application/json", headers=CACHE_HEADERS)


async def _parcelref_layer(table: str, db: AsyncSession) -> tuple[dict, dict]:
    """(meta, compact row) of a parcelref layer, or 404."""
    from app.services import parcelref
    meta = await parcelref.find(table)
    if meta is None:
        raise HTTPException(status_code=404, detail="Unknown parcel layer")
    layers, _ = await _layers(db, stale_ok=True)
    await release_connection(db)
    compact = next((d for d in layers if d["id"] == table), None) \
        or parcelref.compact(meta, None, None, layer_licences.FIELDS)
    return meta, compact


async def _parcelref_info(table: str, db: AsyncSession) -> Response:
    from app.services import parcelref
    meta, compact = await _parcelref_layer(table, db)
    body = {**compact, **parcelref.info(meta),
            "tiles": f"/api/tables/{table}/tiles/{{z}}/{{x}}/{{y}}.mvt",
            "maxzoom": MAX_Z}
    return Response(_dumps(body), media_type="application/json", headers=CACHE_HEADERS)


async def _table_info(table: str, db: AsyncSession) -> Response:
    """geo-info of an analysis table without geometry: what a recipe needs
    (props, labels, kinds, keys), ``gt``/``bbox`` null, no tiles."""
    rec, compact = await _table_record(table, db)
    await release_connection(db)
    info = _cached_info(rec, compact)
    if info is None:
        info = {"gt": None, "bbox": None}
        try:
            pool = await append_store.get_readonly_pool()
            async with pool.acquire() as conn:
                async with conn.transaction(readonly=True):
                    await conn.execute(f"SET LOCAL statement_timeout = {TIMEOUT_MS}")
                    info["kinds"] = await _kinds(conn, rec, compact.get("n"))
            _info_cache[table] = (time.monotonic(), _signature(rec, compact), info)
        except Exception:  # noqa: BLE001: a nicety; the answer works without it
            logger.warning("geo-info: column kinds of %s failed", table)
    body = {**compact, **info,
            "props": _columns(rec),
            "labels": _labels(rec, _columns(rec)),
            "keys": analysis_sources.keys(table),
            "analysis": "/api/analysis/run"}
    return Response(_dumps(body), media_type="application/json", headers=CACHE_HEADERS)


async def _style(rec: dict) -> dict:
    st = await layer_styles.load(rec["schema"], rec["table"])
    if not st:
        return {}
    out = {"renderer": st["renderer"], "domains": st["domains"]}
    if st.get("domains_from_renderer"):
        out["domains_from_renderer"] = st["domains_from_renderer"]
    if st.get("legend"):
        out["legend"] = st["legend"]
    return out


def _parse_box(raw: str | None) -> list[float] | None:
    """``BOX(minx miny,maxx maxy)`` -> [minx, miny, maxx, maxy]."""
    if not raw or not raw.startswith("BOX("):
        return None
    try:
        a, b = raw[4:-1].split(",")
        x0, y0 = (float(v) for v in a.split())
        x1, y1 = (float(v) for v in b.split())
        return [round(x0, 5), round(y0, 5), round(x1, 5), round(y1, 5)]
    except ValueError:
        return None


# ── tiles ───────────────────────────────────────────────────────────────────

class _TileCache:
    """LRU of finished tiles, bounded by total bytes."""

    def __init__(self, max_bytes: int):
        self.max = max_bytes
        self.size = 0
        self.d: OrderedDict[str, tuple[float, bytes]] = OrderedDict()

    def get(self, key: str) -> bytes | None:
        hit = self.d.get(key)
        if not hit:
            return None
        if time.monotonic() - hit[0] > TILE_TTL:
            self.size -= len(hit[1])
            del self.d[key]
            return None
        self.d.move_to_end(key)
        return hit[1]

    def clear(self) -> None:
        self.d.clear()
        self.size = 0

    def put(self, key: str, body: bytes) -> None:
        if len(body) > self.max // 8:
            return
        old = self.d.pop(key, None)
        if old:
            self.size -= len(old[1])
        self.d[key] = (time.monotonic(), body)
        self.size += len(body)
        while self.size > self.max and self.d:
            _, (_, b) = self.d.popitem(last=False)
            self.size -= len(b)


_tiles = _TileCache(TILE_CACHE_BYTES)
_slots = asyncio.Semaphore(CONCURRENCY)


def tile_sql(source: str, columns: list[str], ext: str) -> str:
    """One tile as MVT. $1 z, $2 x, $3 y, $4 row cap (+1 to detect capping).

    The && filter is against the tile envelope in 4326, the GiST index's own
    operator and SRID; ST_AsMVTGeom then clips in 3857. The ``_over`` layer is
    one point at the tile centre with ``capped`` when the cap was hit."""
    qi = append_store._qi
    props = "".join(f", left(t.{qi(c)}::text, {PROP_CHARS}) AS {qi(c)}" for c in columns)
    return (
        f"WITH b AS (SELECT {ext}.ST_TileEnvelope($1, $2, $3) AS e), "
        f"rows AS (SELECT t.geom{props} FROM {source} t, b "
        f"WHERE t.geom OPERATOR({ext}.&&) {ext}.ST_Transform(b.e, 4326) LIMIT $4), "
        f"n AS (SELECT count(*) AS c FROM rows), "
        f"q AS (SELECT {ext}.ST_AsMVTGeom({ext}.ST_Transform(r.geom, 3857), b.e, 4096, 64, true) AS g"
        f"{''.join(', r.' + qi(c) for c in columns)} "
        f"FROM (SELECT * FROM rows LIMIT $4 - 1) r, b), "
        f"m AS (SELECT {ext}.ST_AsMVTGeom({ext}.ST_Centroid(b.e), b.e) AS g, 1 AS capped "
        f"FROM b, n WHERE n.c >= $4) "
        f"SELECT (SELECT coalesce({ext}.ST_AsMVT(q.*, 'f', 4096, 'g'), ''::bytea) FROM q "
        f"WHERE q.g IS NOT NULL) || "
        f"(SELECT coalesce({ext}.ST_AsMVT(m.*, '_over', 4096, 'g'), ''::bytea) FROM m)"
    )


@router.get("/{table}/tiles/{z}/{x}/{y}.mvt")
@limiter.limit("300/minute")
async def geo_tile(
    table: str,
    request: Request,
    z: int = Path(..., ge=0, le=MAX_Z),
    x: int = Path(..., ge=0),
    y: int = Path(..., ge=0),
    db: AsyncSession = Depends(get_db),
):
    """One Mapbox Vector Tile: source layer ``f`` with the features (at most
    MAX_FEATURES, properties as text) and, when capped, ``_over``. Empty (204)
    below the layer's minimum zoom."""
    if x >= 2 ** z or y >= 2 ** z:
        raise HTTPException(status_code=422, detail="tile out of range")
    from app.services import parcelref
    if parcelref.is_layer(table):
        meta, compact = await _parcelref_layer(table, db)
        built = meta["built_at"].isoformat() if meta.get("built_at") else ""

        def make_sql() -> str:
            return parcelref.tile_sql(meta, z, postgis_schema.qschema())
        cap = 0                # the SQL carries its own caps
    else:
        rec, compact = await _record(table, db)
        await release_connection(db)
        built = ""

        def make_sql() -> str:
            return tile_sql(_source(rec), _columns(rec), postgis_schema.qschema())
        cap = MAX_FEATURES + 1
    if z < compact["mz"]:
        return Response(status_code=204, headers={**CACHE_HEADERS, "X-Min-Zoom": str(compact["mz"])})
    # a parcelref layer's tiles change with each nightly build
    key = f"{table}/{built}/{z}/{x}/{y}" if built else f"{table}/{z}/{x}/{y}"
    body = _tiles.get(key)
    if body is None:
        try:
            await asyncio.wait_for(_slots.acquire(), WAIT_S)
        except asyncio.TimeoutError:
            raise HTTPException(status_code=503, headers={"Retry-After": "10"},
                                detail="busy, try again shortly")
        try:
            body = _tiles.get(key)
            if body is None:
                sql = make_sql()
                args = (z, x, y, cap) if cap else (z, x, y)
                pool = await append_store.get_readonly_pool()
                async with pool.acquire() as conn:
                    async with conn.transaction(readonly=True):
                        await conn.execute(f"SET LOCAL statement_timeout = {TIMEOUT_MS}")
                        body = bytes(await conn.fetchval(sql, *args) or b"")
                _tiles.put(key, body)
        except HTTPException:
            raise
        except Exception as e:  # noqa: BLE001
            logger.warning("geo tile %s failed: %s", key, e)
            raise HTTPException(status_code=503, headers={"Retry-After": "30"},
                                detail="tile failed") from e
        finally:
            _slots.release()
    if not body:
        return Response(status_code=204, headers=CACHE_HEADERS)
    return Response(body, media_type="application/vnd.mapbox-vector-tile", headers=CACHE_HEADERS)


# ── feature search ──────────────────────────────────────────────────────────
#
# GET /api/tables/geo/search?q=&bbox=&tables=&limit=
#
# Reads only the derived name index (app/services/geo_names.py), never the
# layers themselves: a btree range on the normalised name for prefixes, then
# the trigram index for substrings. Each step is capped at SEARCH_CANDIDATES
# rows and runs under its own short statement timeout, so a common substring
# costs a bounded scan; when a cap or a timeout cut a step short the answer
# says ``partial: true``. The rows found are ranked here.

SEARCH_TIMEOUT_MS = 2500      # for all steps of one search together
SEARCH_CANDIDATES = 1000
SEARCH_MAX_LIMIT = 50
SEARCH_MAX_TABLES = 200
SEARCH_TTL = 600.0
SEARCH_CACHE_ITEMS = 2000
SEARCH_HEADERS = {"Cache-Control": "public, max-age=600"}
SEARCH_META_TTL = 600.0
COLLAPSE_DEG = 0.05        # same layer and name within ~5 km: one result
_TABLE_RE = re.compile(r"[A-Za-z0-9_]{1,63}")

_search_cache: OrderedDict[str, tuple[float, bytes]] = OrderedDict()
_meta_cache: dict = {"t": 0.0, "by_lid": None, "by_table": None, "grant_t": float("-inf")}
# the search re-grants the read-only role at most this often (see _search_meta)
GRANT_RETRY_S = 600.0


def parse_bbox(raw: str | None) -> tuple[float, float, float, float] | None:
    """``w,s,e,n`` in WGS84 degrees, or None. 422 when malformed."""
    if raw is None or not raw.strip():
        return None
    try:
        w, s, e, n = (float(v) for v in raw.split(","))
    except ValueError:
        raise HTTPException(status_code=422, detail="bbox must be w,s,e,n in degrees")
    if not (-180 <= w <= e <= 180 and -90 <= s <= n <= 90):
        raise HTTPException(status_code=422, detail="bbox must be w,s,e,n with w<=e and s<=n")
    return (w, s, e, n)


def parse_tables(raw: str | None) -> list[str] | None:
    """Comma-separated table ids (at most SEARCH_MAX_TABLES), or None."""
    if raw is None or not raw.strip():
        return None
    ids = list(dict.fromkeys(t.strip() for t in raw.split(",") if t.strip()))
    if len(ids) > SEARCH_MAX_TABLES:
        raise HTTPException(status_code=422,
                            detail=f"at most {SEARCH_MAX_TABLES} tables")
    if not all(_TABLE_RE.fullmatch(t) for t in ids):
        raise HTTPException(status_code=422, detail="invalid table id")
    return ids


def _like_escape(s: str) -> str:
    return s.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def prefix_bounds(nq: str) -> tuple[str, str]:
    """[lo, hi) of every string that starts with ``nq``, for the
    text_pattern_ops btree (~>=~ / ~<~ work in a generic plan, LIKE 'x%' with
    a parameter does not)."""
    return nq, nq[:-1] + chr(ord(nq[-1]) + 1)


def search_sqls(lids: bool, bbox: bool, trgm: bool) -> list[tuple[str, str]]:
    """[(step, sql)]. Parameters: $1 lo, $2 hi, $3 '%q%' pattern, then $4 the
    layer ids when ``lids``, then w, s, e, n when ``bbox``. Every step reads
    the index only and is capped."""
    from app.services import geo_names as gn
    k = gn.norm_expr("n.name")
    base = (f"SELECT n.lid, n.ci, n.name, n.lng, n.lat, n.w, n.s, n.e, n.n, {k} AS k "
            f"FROM public.{gn.NAMES_TABLE} n WHERE ")
    extra = ""
    i = 4
    if lids:
        extra += f" AND n.lid = ANY(${i}::int[])"
        i += 1
    box = (f" AND n.lng BETWEEN ${i} AND ${i + 2} AND n.lat BETWEEN ${i + 1} AND ${i + 3}"
           if bbox else "")
    cap = f" LIMIT {SEARCH_CANDIDATES}"
    steps = [("prefix", base + f"{k} OPERATOR(pg_catalog.~>=~) $1 AND "
                               f"{k} OPERATOR(pg_catalog.~<~) $2 AND $3::text IS NOT NULL" + extra + cap)]
    if trgm:
        like = f"{k} LIKE $3 AND $1::text IS NOT NULL AND $2::text IS NOT NULL"
        if bbox:
            steps.append(("contains_in_view", base + like + extra + box + cap))
        steps.append(("contains", base + like + extra + cap))
    return steps


def rank(rows: list[dict], nq: str, bbox, limit: int) -> list[dict]:
    """Best first: inside the view (when there is one), then exact, prefix,
    word start, substring; then shorter names. One result per layer and name
    within COLLAPSE_DEG (the index keeps one entry per ~2 km cell, so a long
    street would otherwise fill the list)."""
    def tier(k: str) -> int:
        if k == nq:
            return 0
        if k.startswith(nq):
            return 1
        if f" {nq}" in k:
            return 2
        return 3

    def inside(r) -> bool:
        if not bbox:
            return True
        w, s, e, n = bbox
        return w <= r["lng"] <= e and s <= r["lat"] <= n

    seen: dict[tuple, dict] = {}
    for r in rows:
        key = (r["lid"], r["ci"], r["k"], r["lng"], r["lat"])
        seen.setdefault(key, r)
    ordered = sorted(seen.values(), key=lambda r: (
        not inside(r), tier(r["k"]), len(r["k"]), r["k"], r["lid"], r["lng"], r["lat"]))
    out: list[dict] = []
    kept: dict[tuple, list[dict]] = {}
    for r in ordered:
        near = kept.setdefault((r["lid"], r["k"]), [])
        if any(abs(o["lng"] - r["lng"]) <= COLLAPSE_DEG and abs(o["lat"] - r["lat"]) <= COLLAPSE_DEG
               for o in near):
            continue
        near.append(r)
        out.append(r)
        if len(out) >= limit:
            break
    return out


async def _search_meta() -> tuple[dict, dict]:
    """({lid: layer row}, {table_id: lid}) of the name index, cached."""
    from app.services import geo_names as gn
    now = time.monotonic()
    if _meta_cache["by_lid"] is not None and now - _meta_cache["t"] < SEARCH_META_TTL:
        return _meta_cache["by_lid"], _meta_cache["by_table"]
    sql = (f"SELECT lid, table_id, title, cols, captions FROM public.{gn.LAYERS_TABLE} "
           f"WHERE entries > 0")
    pool = await append_store.get_readonly_pool()
    try:
        async with pool.acquire() as conn:
            rows = await conn.fetch(sql)
    except Exception as e:  # noqa: BLE001
        # The read-only role lost (or never got) its grant on the index: every
        # search would answer empty. Re-grant on the read/write pool, at most
        # once per GRANT_RETRY_S, and read again.
        if "permission denied" not in str(e) or now - _meta_cache["grant_t"] < GRANT_RETRY_S:
            raise
        _meta_cache["grant_t"] = now
        logger.warning("geo search: read-only role refused on the name index; re-granting")
        if not await gn.grant_readonly():
            raise
        async with pool.acquire() as conn:
            rows = await conn.fetch(sql)
    by_lid = {r["lid"]: dict(r) for r in rows}
    by_table = {r["table_id"]: r["lid"] for r in rows}
    _meta_cache.update(t=time.monotonic(), by_lid=by_lid, by_table=by_table)
    return by_lid, by_table


def _result(r: dict, meta: dict) -> dict:
    cols, caps = list(meta.get("cols") or []), list(meta.get("captions") or [])
    ci = r["ci"]
    col = (caps[ci] if ci < len(caps) and caps[ci] else (cols[ci] if ci < len(cols) else ""))
    box = None
    if r["w"] is not None:
        box = [round(r["w"], 5), round(r["s"], 5), round(r["e"], 5), round(r["n"], 5)]
    return {"t": meta["table_id"], "title": meta.get("title") or meta["table_id"],
            "name": r["name"], "col": col,
            "lng": round(r["lng"], 5), "lat": round(r["lat"], 5), "bbox": box}


def _search_cache_get(key: str) -> bytes | None:
    hit = _search_cache.get(key)
    if not hit:
        return None
    if time.monotonic() - hit[0] > SEARCH_TTL:
        del _search_cache[key]
        return None
    _search_cache.move_to_end(key)
    return hit[1]


def _search_cache_put(key: str, body: bytes) -> None:
    _search_cache[key] = (time.monotonic(), body)
    _search_cache.move_to_end(key)
    while len(_search_cache) > SEARCH_CACHE_ITEMS:
        _search_cache.popitem(last=False)


@router.get("/geo/search")
@limiter.limit("30/minute")
async def geo_search(
    request: Request,
    q: str = Query(..., max_length=200),
    bbox: str | None = Query(None, max_length=120),
    tables: str | None = Query(None, max_length=20000),
    limit: int = Query(20, ge=1, le=SEARCH_MAX_LIMIT),
):
    """Find features by the text of their name columns, across every map layer
    (or the ``tables`` given). ``q``: 2 to 60 characters; case, niqqud, quotes,
    geresh and hyphens are ignored. ``bbox`` (w,s,e,n): features inside it come
    first. Each result: ``t`` table id, ``title`` layer title, ``name`` the
    matched value, ``col`` its column caption, ``lng``/``lat`` a point on the
    feature, ``bbox`` for features larger than a point. ``partial`` is true
    when a cap or a timeout cut the search short."""
    from app.services import geo_names as gn
    q = q.strip()
    if not (2 <= len(q) <= 60):
        raise HTTPException(status_code=422, detail="q must be 2 to 60 characters")
    nq = gn.normalize(q)
    if len(nq) < 2:
        raise HTTPException(status_code=422, detail="q must hold at least 2 letters or digits")
    box = parse_bbox(bbox)
    ids = parse_tables(tables)
    key = f"{nq}|{box}|{','.join(sorted(ids)) if ids else ''}|{limit}"
    body = _search_cache_get(key)
    if body is not None:
        return Response(body, media_type="application/json", headers=SEARCH_HEADERS)

    partial = False
    found: list[dict] = []
    try:
        by_lid, by_table = await _search_meta()
    except Exception as e:  # noqa: BLE001: index not built yet
        logger.info("geo search: index not available: %s", e)
        return Response(_dumps({"results": [], "partial": True}),
                        media_type="application/json", headers={"Cache-Control": "no-store"})
    lids = None
    if ids is not None:
        lids = [by_table[t] for t in ids if t in by_table]
        if not lids:
            body = _dumps({"results": [], "partial": False})
            _search_cache_put(key, body)
            return Response(body, media_type="application/json", headers=SEARCH_HEADERS)
    lo, hi = prefix_bounds(nq)
    params: list = [lo, hi, f"%{_like_escape(nq)}%"]
    if lids is not None:
        params.append(lids)
    if box:
        params.extend(box)
    trgm = len(nq) >= 3
    try:
        await asyncio.wait_for(_slots.acquire(), WAIT_S)
    except asyncio.TimeoutError:
        raise HTTPException(status_code=503, headers={"Retry-After": "10"},
                            detail="busy, try again shortly")
    try:
        pool = await append_store.get_readonly_pool()
        async with pool.acquire() as conn:
            deadline = time.monotonic() + SEARCH_TIMEOUT_MS / 1000
            for step, sql in search_sqls(lids is not None, bool(box), trgm):
                left_ms = int((deadline - time.monotonic()) * 1000)
                if len(found) >= SEARCH_CANDIDATES * 2 or left_ms < 200:
                    partial = True
                    break
                try:
                    async with conn.transaction(readonly=True):
                        await conn.execute(f"SET LOCAL statement_timeout = {left_ms}")
                        rows = await conn.fetch(sql, *_bind(sql, params))
                except asyncio.CancelledError:
                    raise
                except Exception as e:  # noqa: BLE001: a timeout ends the search, not the answer
                    logger.info("geo search step %s failed: %s", step, e)
                    partial = True
                    break
                if len(rows) >= SEARCH_CANDIDATES:
                    partial = True
                found.extend(dict(r) for r in rows)
    finally:
        _slots.release()
    top = rank(found, nq, box, limit)
    results = [_result(r, by_lid[r["lid"]]) for r in top if r["lid"] in by_lid]
    body = _dumps({"results": results, "partial": partial})
    if not partial or results:
        _search_cache_put(key, body)
    return Response(body, media_type="application/json", headers=SEARCH_HEADERS)


def _bind(sql: str, params: list) -> list:
    """The leading parameters a statement uses: up to its highest $n."""
    hi = max((int(m) for m in re.findall(r"\$(\d+)", sql)), default=0)
    return params[:hi]


def _dumps(obj) -> bytes:
    import json
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
