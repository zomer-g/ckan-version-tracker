"""Subdivided, indexed copies of polygon layers, for ``join_within`` at national scale.

``join_within`` tests every row's point against the polygons of another layer.
On a national area layer that is slow for a reason the GiST index cannot fix:
the polygons are large (the 2022 statistical areas average 3.6 KB, the largest
449 KB, stored TOASTed), so each ``ST_Intersects`` detoasts and walks a whole
outline, 0.3 to 0.6 ms a point on production. 173,755 bus stops against the
municipalities cannot finish inside the API's 12 seconds, and the run ends in
the 422 ``join_too_large`` (#148).

The fix is the standard one: cut each polygon into pieces of at most
``MAX_VERTICES`` vertices (``ST_Subdivide``) and index the pieces. A point then
meets one or two small pieces whose boxes are tight, instead of one huge
outline whose box overlaps half the country's points.

The pieces are built ONCE PER VERSION of the layer, not per query, in a schema
of their own::

    geo_subdiv.s_<hash of layer id and version>   (the layer's columns, geom piece)
    geo_subdiv._copies                            (layer, version, relname, counts)

``version`` is the catalogue's version string for the layer (the one the
analysis cache key follows, analysis.resolve_tables), so a layer that changes
gets a new copy, and until the new copy is ready ``join_within`` reads the
layer itself: never a stale answer, only a slower one. The previous copy is
kept one generation (a process may still hold its name for CACHE_TTL), older
ones are dropped.

Only the layers in ``LAYERS`` (and ``ANALYSIS_SUBDIVIDE_LAYERS``, comma
separated) get a copy: each copy is a table, and an arbitrary caller must not
be able to make the server build one.

Who builds: at boot (``warm``, app/main.py), and in the background the first
time a recipe joins a listed layer whose copy is missing or out of date. A
Postgres advisory lock keeps two containers from building the same copy.
"""
from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import time

from app.services import append_store

logger = logging.getLogger(__name__)

SCHEMA = "geo_subdiv"
REGISTRY = "_copies"
MAX_VERTICES = 128          # pieces stay under ~2 KB, so they are stored inline, not TOASTed
CACHE_TTL = 60.0            # how long a process trusts what it read from _copies
BUILD_TIMEOUT_MS = 600_000

# The municipalities (GovMap layer 125) and the 2022 statistical areas.
LAYERS = frozenset({
    "govmap_125_eddf0e6e_53d1b1e3",
    "append_cbs_pub_file_42a1e1f0_693e114c",
    "govmap_23_d882fbdb_493df16d",      # the 2011 areas, docs/analysis-api.md's example
})

_seen: dict[str, tuple[float, str, str]] = {}   # layer -> (read at, version, relname)
_building: set[str] = set()
_tasks: set = set()                             # keeps the background builds referenced


def layers() -> frozenset[str]:
    extra = {x.strip() for x in os.environ.get("ANALYSIS_SUBDIVIDE_LAYERS", "").split(",")}
    return LAYERS | {x for x in extra if x}


def _qi(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def relname(layer: str, version: str) -> str:
    """The copy's table name: short, fixed width, changes with the version (pure)."""
    h = hashlib.sha1(f"{layer}|{version}".encode("utf-8")).hexdigest()[:24]
    return f"s_{h}"


def relation(name: str) -> str:
    return f"{_qi(SCHEMA)}.{_qi(name)}"


def build_sql(source: str, columns: list[str], target: str, ext: str) -> list[str]:
    """The statements that fill ``target`` from ``source`` (pure).

    Only the layer's area rows (Polygon / MultiPolygon) are cut; an invalid
    outline is made valid first, since ST_Subdivide refuses one. The pieces
    carry the row's columns, so join_within reads them as it would the layer."""
    cols = ", ".join(f"t.{_qi(c)}" for c in columns if c != "geom")
    g = (f"CASE WHEN {ext}.ST_IsValid(t.geom) THEN t.geom "
         f"ELSE {ext}.ST_CollectionExtract({ext}.ST_MakeValid(t.geom), 3) END")
    sel = f"{cols}, " if cols else ""
    return [
        f"CREATE TABLE {target} AS SELECT {sel}"
        f"{ext}.ST_Subdivide({g}, {MAX_VERTICES}) AS geom FROM {source} t "
        f"WHERE t.geom IS NOT NULL "
        f"AND {ext}.GeometryType(t.geom) IN ('POLYGON', 'MULTIPOLYGON')",
        f"CREATE INDEX ON {target} USING gist (geom)",
        f"ANALYZE {target}",
    ]


def registry_sql() -> list[str]:
    return [
        f"CREATE SCHEMA IF NOT EXISTS {_qi(SCHEMA)}",
        f"CREATE TABLE IF NOT EXISTS {relation(REGISTRY)} ("
        "layer text PRIMARY KEY, version text NOT NULL, relname text NOT NULL, "
        "previous text, source_rows bigint, pieces bigint, build_ms bigint, "
        "built_at timestamptz NOT NULL DEFAULT now())",
    ]


async def _ensure_registry(conn, role: str | None) -> None:
    for s in registry_sql():
        await conn.execute(s)
    if role:
        await conn.execute(f"GRANT USAGE ON SCHEMA {_qi(SCHEMA)} TO {_qi(role)}")
        await conn.execute(f"GRANT SELECT ON {relation(REGISTRY)} TO {_qi(role)}")


async def lookup(layer: str, version: str) -> str | None:
    """The copy to read for ``layer`` at ``version``, or None (read the layer
    itself). Trusts what it read for CACHE_TTL; never raises."""
    if layer not in layers():
        return None
    hit = _seen.get(layer)
    if hit and time.monotonic() - hit[0] < CACHE_TTL:
        return relation(hit[2]) if hit[1] == version else None
    try:
        pool = await append_store.get_pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                f"SELECT version, relname FROM {relation(REGISTRY)} WHERE layer = $1", layer)
    except Exception as e:  # noqa: BLE001 — no registry yet: read the layer
        logger.debug("geo_subdiv lookup %s: %s", layer, e)
        row = None
    if row is None:
        _seen.pop(layer, None)
        return None
    _seen[layer] = (time.monotonic(), row["version"], row["relname"])
    return relation(row["relname"]) if row["version"] == version else None


async def build(layer: str, source: str, columns: list[str], version: str, ext: str) -> dict:
    """Build the copy of ``layer`` at ``version`` unless it exists. Returns what
    was done. One container at a time per layer (advisory lock)."""
    _building.add(layer)
    try:
        return await _build(layer, source, columns, version, ext)
    finally:
        _building.discard(layer)


async def _build(layer: str, source: str, columns: list[str], version: str, ext: str) -> dict:
    from app.services.index_mirror import _readonly_role

    role = _readonly_role()
    name = relname(layer, version)
    target = relation(name)
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        await _ensure_registry(conn, role)
        got = await conn.fetchval("SELECT pg_try_advisory_lock(hashtext($1))", "geo_subdiv:" + layer)
        if not got:
            return {"layer": layer, "skipped": "another process is building it"}
        try:
            row = await conn.fetchrow(
                f"SELECT version, relname, previous FROM {relation(REGISTRY)} WHERE layer = $1",
                layer)
            if row and row["version"] == version:
                return {"layer": layer, "skipped": "up to date", "relname": row["relname"]}
            t0 = time.monotonic()
            async with conn.transaction():
                await conn.execute(f"SET LOCAL statement_timeout = {BUILD_TIMEOUT_MS}")
                await conn.execute(f"DROP TABLE IF EXISTS {target}")
                for s in build_sql(source, columns, target, ext):
                    await conn.execute(s, timeout=BUILD_TIMEOUT_MS / 1000)   # past the pool's 180 s
                if role:
                    await conn.execute(f"GRANT SELECT ON {target} TO {_qi(role)}")
                pieces = await conn.fetchval(f"SELECT count(*) FROM {target}")
                rows = await conn.fetchval(f"SELECT count(*) FROM {source} t WHERE t.geom IS NOT NULL")
                ms = int((time.monotonic() - t0) * 1000)
                await conn.execute(
                    f"INSERT INTO {relation(REGISTRY)} "
                    "(layer, version, relname, previous, source_rows, pieces, build_ms, built_at) "
                    "VALUES ($1, $2, $3, $4, $5, $6, $7, now()) "
                    "ON CONFLICT (layer) DO UPDATE SET version = EXCLUDED.version, "
                    "relname = EXCLUDED.relname, previous = EXCLUDED.previous, "
                    "source_rows = EXCLUDED.source_rows, pieces = EXCLUDED.pieces, "
                    "build_ms = EXCLUDED.build_ms, built_at = now()",
                    layer, version, name, row["relname"] if row else None, rows, pieces, ms)
                # Keep the copy just replaced (a process may still read it for
                # CACHE_TTL); the one before it goes.
                if row and row["previous"] and row["previous"] != name:
                    await conn.execute(f"DROP TABLE IF EXISTS {relation(row['previous'])}")
            _seen.pop(layer, None)
            logger.info("geo_subdiv: %s -> %s (%s rows, %s pieces, %d ms)",
                        layer, name, rows, pieces, ms)
            return {"layer": layer, "relname": name, "source_rows": rows, "pieces": pieces,
                    "build_ms": ms}
        finally:
            await conn.execute("SELECT pg_advisory_unlock(hashtext($1))", "geo_subdiv:" + layer)


def is_building(layer: str) -> bool:
    return layer in _building


def build_soon(layer: str, source: str, columns: list[str], version: str, ext: str) -> None:
    """Start ``build`` in the background, once per layer at a time."""
    if layer not in layers() or layer in _building:
        return
    _building.add(layer)        # at once, so a second request does not start another

    async def go():
        try:
            await build(layer, source, columns, version, ext)
        except Exception as e:  # noqa: BLE001 — the layer itself still answers
            logger.warning("geo_subdiv: %s not built: %s", layer, e)
        finally:
            _building.discard(layer)
    try:
        _tasks.add(t := asyncio.get_running_loop().create_task(go()))
        t.add_done_callback(_tasks.discard)
    except RuntimeError:
        _building.discard(layer)
