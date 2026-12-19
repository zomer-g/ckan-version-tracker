"""``parcelref_<id8>``: the גוש/חלקה registers as map layers.

The registers of נדל"ן לעם (``nadlan_registers``) are matched to the ground by
the cadastral NUMBERS a row names, not by a geometry of its own: most of them
have none. Their links (``over_re_register_links``: source row → גוש, חלקה) say
which parcels a register talks about, and the cadastre has every parcel's
polygon. This module draws one from the other: a map layer per register,
listed in ``/api/tables/geo/layers`` with ``kind: "parcel_join"``, with its own
``geo-info`` and vector tiles, under the id ``parcelref_<id8>`` (the first
eight hex digits of the dataset id, as ``reg_<id8>`` is its cube).

A layer is not a table. Nothing of it shows in the SQL console as a layer, and
the analysis engine and ``/features`` do not read it.

What is built (nightly, right after the links; ``build``), each into a new
table that replaces the old one with a RENAME, so a reader sees one or the other:

    over_re_parcelref        one row per (register, גוש, חלקה) it names
                             (``helka`` NULL: rows that name the block only):
                             ``n`` rows, ``d`` the latest date, ``cls`` the
                             class where the register has one, ``x`` the latest
                             row's fields (PROFILES), ``pt`` the parcel's point
                             (over_re_parcels.centroid) or the block's
    over_re_ownership        סוג בעלות בטאבו, one row per parcel (``parcel_key``):
                             ``cls`` smallint (OWNERSHIP_CLASSES); a parcel whose
                             sub-parcels differ is מעורב. No polygon is copied:
                             tiles join it to the parcel shape by its key
    over_re_parcelref_gush   one row per (register, גוש): parcels, rows, the
                             latest date, the commonest class, a point — what a
                             low zoom draws
    over_re_parcelref_meta   one row per layer: counts (placed by parcel, by
                             block, unplaced), bbox, classes

The ownership register (2.9M rows, 1.08M parcels) is not copied into
``over_re_parcelref``: its own table holds it once.

Tiles, by zoom (``zooms``):

* from ``POLYGON_Z`` (14): the parcel polygons (the cadastre's shape layer) and,
  for rows that name only a block, the block's polygon (גושים shape), ``lvl``
  ``parcel`` / ``gush``;
* from ``pz`` up to 14: one point per parcel (``pt``), merged per tile cell;
* from ``mz`` up to ``pz``: one point per block (``over_re_parcelref_gush``),
  merged per tile cell. A small register has ``pz`` = ``mz``: its parcels are
  points at every zoom.

Points are merged on a ``GRID`` × ``GRID`` grid of the tile: a cell with one
feature keeps it as it is, a cell with several becomes one point (``lvl``
``cluster``, ``k`` parcels, ``n`` rows summed, ``d`` the latest, ``cls`` the
commonest). So a point tile carries at most GRID² features whatever the zoom,
and what a tile scans is bounded by the block table below ``pz``.
"""
from __future__ import annotations

import asyncio
import json
import logging
import re
import time

from app.services import append_store, postgis_schema
from app.services.append_store import _qi

logger = logging.getLogger(__name__)

PREFIX = "parcelref_"
KIND = "parcel_join"

TABLE = "over_re_parcelref"
GUSH_TABLE = "over_re_parcelref_gush"
META_TABLE = "over_re_parcelref_meta"
OWNERSHIP_TABLE = "over_re_ownership"
ALL_TABLES = (TABLE, GUSH_TABLE, META_TABLE, OWNERSHIP_TABLE)

#: The cadastre's parcel polygons and its block polygons, current rows.
SHAPES = ("current", "append_shape_ff3176b1")
BLOCKS = ("current", "append_subgushallshape_aa29e909")

#: Layers are served from here on as polygons, below as points.
POLYGON_Z = 14
#: A register with at most this many parcels has its parcels as points at
#: every zoom, read by its dataset id (no spatial index needed for it).
SMALL = 50_000
#: Point cells per tile side.
GRID = 64
#: Polygon features per tile (a z14 tile in Tel Aviv holds ~5,600 parcels).
MAX_POLYGONS = 6000
#: Characters per property value in a tile (``summary`` has its own).
PROP_CHARS = 200
BUILD_TIMEOUT = "30min"
BUILD_TIMEOUT_S = 30 * 60

#: סוג בעלות בטאבו: the value as written → the code stored in over_re_ownership.
OWNERSHIP_ID8 = "c3432698"
OWNERSHIP_CLASSES = {1: "פרטית", 2: "מדינה", 3: "רשות מקומית", 4: "מעורב", 5: "אחר"}
MIXED = 4

#: Registers drawn even when the field-flags recompute does not mark them
#: גוש/חלקה (``nadlan_registers.ALWAYS`` keeps them linked).
VERDICTS_ID8 = "9628311a"

#: What a register adds to the plain counts. ``cls``: the column whose value
#: classes the parcel (the latest row's, ``cls_mode: latest``); ``fields``: the
#: latest row's columns carried by every parcel, (property, column, caption,
#: characters). Names in state-published records are shown, never filtered.
PROFILES: dict[str, dict] = {
    VERDICTS_ID8: {
        "cls": "Data.PsakDinType", "cls_label": "סוג ההחלטה", "cls_mode": "latest",
        "fields": [
            ("folder", "Data.FolderNum", "מספר תיק", PROP_CHARS),
            ("office", "Data.Office", "לשכה", PROP_CHARS),
            ("url", "attachment_url", "פסק הדין (קובץ)", 500),
            ("summary", "Data.DocSummary.Description_text", "תקציר", 300),
            ("prosecutors", "Data.Prosecuters", "תובעים", PROP_CHARS),
            ("defendants", "Data.Defendants", "נתבעים", PROP_CHARS),
            ("representatives", "Data.Representatives", "מייצגים", PROP_CHARS),
        ],
        # attachment_url may hold the decision and its source, "; "-separated
        "split": {"url": "; "},
    },
    OWNERSHIP_ID8: {"cls": "סוג בעלות", "cls_label": "סוג בעלות", "cls_mode": "mixed",
                    "fields": []},
}

#: Captions of what every tile feature carries.
LABELS = {
    "n": "מספר רשומות",
    "d": "תאריך אחרון",
    "lvl": "רמת השיבוץ",
    "k": "מספר חלקות",
    "gush": "גוש",
    "helka": "חלקה",
}
LVL_LABELS = {"parcel": "חלקה", "gush": "גוש (הרשומה אינה מציינת חלקה)",
              "cluster": "כמה חלקות או גושים"}

#: A fixed colour per class value, in order of frequency (legend ``uv``).
PALETTE = ["#1f77b4", "#d62728", "#2ca02c", "#ff7f0e", "#9467bd", "#8c564b",
           "#e377c2", "#7f7f7f", "#bcbd22", "#17becf"]
OWNERSHIP_COLOURS = {"פרטית": "#2ca02c", "מדינה": "#1f77b4", "רשות מקומית": "#ff7f0e",
                     "מעורב": "#9467bd", "אחר": "#7f7f7f"}


def id8(dataset_id: str) -> str:
    return dataset_id.replace("-", "")[:8].lower()


def layer_id(dataset_id: str) -> str:
    return PREFIX + id8(dataset_id)


def is_layer(table: str) -> bool:
    return table.startswith(PREFIX)


def _t(pair: tuple[str, str]) -> str:
    return f"{_qi(pair[0])}.{_qi(pair[1])}"


def _lit(s: str) -> str:
    return "'" + str(s).replace("'", "''") + "'"


# ── zooms ────────────────────────────────────────────────────────────────────
def zooms(parcels: int | None) -> tuple[int, int]:
    """(mz, pz) for a register naming ``parcels`` parcels: the lowest zoom it
    is served at, and the zoom its parcels become points (below it, blocks).
    A small register (the supervisors' verdicts, ~700 parcels) is seen from z8;
    the ownership register (1.08M parcels) from z10, its parcels from z13."""
    p = parcels or 0
    mz = 8 if p <= 20_000 else 9 if p <= 200_000 else 10
    pz = mz if p <= SMALL else 11 if p <= 200_000 else 13
    return mz, min(pz, POLYGON_Z)


# ── building ─────────────────────────────────────────────────────────────────
def _int_sql(expr: str) -> str:
    from app.services.nadlan_registers import _int_sql as f
    return f(expr)


def ownership_case(col: str) -> str:
    """The ownership value as its code (OWNERSHIP_CLASSES); NULL otherwise."""
    whens = " ".join(f"WHEN {_lit(v)} THEN {k}" for k, v in OWNERSHIP_CLASSES.items())
    return f"(CASE btrim(({col})::text) {whens} END)"


def ownership_label_sql(col: str) -> str:
    whens = " ".join(f"WHEN {k} THEN {_lit(v)}" for k, v in OWNERSHIP_CLASSES.items())
    return f"(CASE {col} {whens} END)"


def ownership_sql(source: str, gush_col: str, helka_col: str, cls_col: str,
                  current_only: bool, target: str) -> str:
    """over_re_ownership from the register (pure): one row per parcel of the
    cadastre the register names; ``cls`` the one value of its rows (its
    sub-parcels), or MIXED when they differ."""
    cur = "WHERE s.last_seen IS NULL" if current_only else ""
    return f"""
        CREATE TABLE {target} AS
        SELECT p.parcel_key, p.gush, p.parcel AS helka,
               (CASE WHEN count(DISTINCT x.c) > 1 THEN {MIXED} ELSE min(x.c) END)::smallint AS cls,
               count(*)::int AS n
        FROM (SELECT {_int_sql('s.' + _qi(gush_col))} AS g,
                     {_int_sql('s.' + _qi(helka_col))} AS h,
                     {ownership_case('s.' + _qi(cls_col))} AS c
              FROM {source} s {cur}) x
        JOIN public.{_qi('over_re_parcels')} p ON p.gush = x.g AND p.parcel = x.h
        GROUP BY p.parcel_key, p.gush, p.parcel"""


def parcelref_insert_sql(target: str, ext: str) -> str:
    """The generic rows of over_re_parcelref (pure). $1 dataset ids, $2 their
    tables: one table per register (the one with the most links)."""
    from app.services.nadlan_registers import LINKS_TABLE
    return f"""
        INSERT INTO {target} (dataset_id, gush, helka, n, d, pt)
        SELECT a.dataset_id, a.gush, a.helka, a.n, a.d,
               CASE WHEN a.helka IS NULL THEN coalesce(gp.pt, (
                      SELECT {ext}.ST_Centroid({ext}.ST_Collect(p.centroid))
                      FROM public.over_re_parcels p WHERE p.gush = a.gush))
                    ELSE (SELECT p.centroid FROM public.over_re_parcels p
                          WHERE p.gush = a.gush AND p.parcel = a.helka
                          ORDER BY p.gush_suffix LIMIT 1) END AS pt
        FROM (SELECT l.dataset_id, l.gush, l.helka, count(DISTINCT l.row_hash)::int AS n,
                     max(l.d) FILTER (WHERE l.d <= current_date) AS d
              FROM public.{_qi(LINKS_TABLE)} l
              JOIN unnest($1::text[], $2::text[]) AS c(ds, tbl)
                ON l.dataset_id = c.ds AND l.tbl = c.tbl
              GROUP BY 1, 2, 3) a
        LEFT JOIN _pr_gush_pt gp ON a.helka IS NULL AND gp.gush = a.gush"""


def gush_points_sql(ext: str) -> str:
    """A point per block (the largest piece of its polygon), into a temp table."""
    return f"""
        CREATE TEMP TABLE _pr_gush_pt ON COMMIT DROP AS
        SELECT DISTINCT ON (g) g AS gush, {ext}.ST_PointOnSurface(geom) AS pt
        FROM (SELECT NULLIF(substring(b."GUSH_NUM"::text from '^[0-9]{{1,9}}'), '')::int AS g,
                     b.geom
              FROM {_t(BLOCKS)} b WHERE b.geom IS NOT NULL) x
        WHERE g IS NOT NULL
        ORDER BY g, {ext}.ST_Area(geom) DESC"""


def profile_update_sql(target: str, profile: dict, source: str, row_hash: str | None) -> str:
    """Fill ``cls`` and ``x`` of one register from its latest row per parcel
    (pure). $1 dataset id, $2 its table."""
    from app.services.nadlan_registers import LINKS_TABLE
    rh = f"s.{_qi(row_hash)}::text" if row_hash else "md5(s::text)"
    cls = f"left(btrim(s.{_qi(profile['cls'])}::text), {PROP_CHARS})" if profile.get("cls") \
        else "NULL::text"
    split = profile.get("split") or {}

    def val(k: str, col: str, chars: int) -> str:
        v = f"btrim(s.{_qi(col)}::text)"
        if k in split:
            v = f"btrim(split_part({v}, {_lit(split[k])}, 1))"
        return f"left(NULLIF({v}, ''), {chars})"
    pairs = ", ".join(f"{_lit(k)}, {val(k, col, chars)}"
                      for k, col, _cap, chars in profile.get("fields") or [])
    x = f"jsonb_strip_nulls(jsonb_build_object({pairs}))" if pairs else "NULL::jsonb"
    return f"""
        UPDATE {target} t SET cls = u.cls, x = u.x
        FROM (SELECT DISTINCT ON (l.gush, l.helka) l.gush, l.helka, {cls} AS cls, {x} AS x
              FROM public.{_qi(LINKS_TABLE)} l JOIN {source} s ON {rh} = l.row_hash
              WHERE l.dataset_id = $1 AND l.tbl = $2
              ORDER BY l.gush, l.helka, l.d DESC NULLS LAST, l.row_hash) u
        WHERE t.dataset_id = $1 AND t.gush = u.gush
          AND t.helka IS NOT DISTINCT FROM u.helka"""


def gush_insert_sql(target: str, src: str, ext: str) -> str:
    """over_re_parcelref_gush from over_re_parcelref (pure)."""
    return f"""
        INSERT INTO {target} (dataset_id, gush, k, n, d, cls, pt)
        SELECT r.dataset_id, r.gush,
               count(*) FILTER (WHERE r.helka IS NOT NULL)::int, sum(r.n)::int, max(r.d),
               mode() WITHIN GROUP (ORDER BY r.cls),
               coalesce({ext}.ST_Centroid({ext}.ST_Collect(r.pt) FILTER (WHERE r.helka IS NOT NULL)),
                        (min(r.pt::text) FILTER (WHERE r.helka IS NULL))::{ext}.geometry)
        FROM {src} r WHERE r.pt IS NOT NULL
        GROUP BY r.dataset_id, r.gush"""


def ownership_gush_sql(target: str, src: str, ds: str, ext: str) -> str:
    return f"""
        INSERT INTO {target} (dataset_id, gush, k, n, d, cls, pt)
        SELECT {_lit(ds)}, o.gush, count(*)::int, sum(o.n)::int, NULL::date,
               {ownership_label_sql('mode() WITHIN GROUP (ORDER BY o.cls)')},
               {ext}.ST_Centroid({ext}.ST_Collect(p.centroid))
        FROM {src} o JOIN public.over_re_parcels p ON p.parcel_key = o.parcel_key
        GROUP BY o.gush"""


def meta_sql(target: str, src: str, ext: str) -> str:
    """Per register: parcels and blocks named and placed, rows by how they
    were placed (pure). $1 dataset ids, $2 tables, $3 source rows."""
    from app.services.nadlan_registers import LINKS_TABLE
    return f"""
        INSERT INTO {target} (dataset_id, tbl, parcels, placed, gushes, placed_gushes,
                              rows_parcel, rows_gush, source_rows, bbox, classes, built_at)
        SELECT c.ds, c.tbl,
               (SELECT count(*) FROM {src} r WHERE r.dataset_id = c.ds AND r.helka IS NOT NULL),
               (SELECT count(*) FROM {src} r WHERE r.dataset_id = c.ds AND r.helka IS NOT NULL
                  AND r.pt IS NOT NULL),
               (SELECT count(*) FROM {src} r WHERE r.dataset_id = c.ds AND r.helka IS NULL),
               (SELECT count(*) FROM {src} r WHERE r.dataset_id = c.ds AND r.helka IS NULL
                  AND r.pt IS NOT NULL),
               rp.n, rg.n, c.total,
               (SELECT ARRAY[{ext}.ST_XMin(e), {ext}.ST_YMin(e), {ext}.ST_XMax(e), {ext}.ST_YMax(e)]
                FROM (SELECT {ext}.ST_Extent(r.pt) AS e FROM {src} r
                      WHERE r.dataset_id = c.ds) z WHERE e IS NOT NULL),
               (SELECT jsonb_agg(jsonb_build_object('v', v, 'n', m) ORDER BY m DESC)
                FROM (SELECT r.cls AS v, count(*) AS m FROM {src} r
                      WHERE r.dataset_id = c.ds AND r.cls IS NOT NULL
                      GROUP BY r.cls ORDER BY m DESC LIMIT 50) q),
               now()
        FROM unnest($1::text[], $2::text[], $3::bigint[]) AS c(ds, tbl, total)
        LEFT JOIN LATERAL (
            SELECT count(DISTINCT l.row_hash)::bigint AS n FROM public.{_qi(LINKS_TABLE)} l
            WHERE l.dataset_id = c.ds AND l.tbl = c.tbl AND l.helka IS NOT NULL
              AND EXISTS (SELECT 1 FROM public.over_re_parcels p
                          WHERE p.gush = l.gush AND p.parcel = l.helka)) rp ON true
        LEFT JOIN LATERAL (
            SELECT count(DISTINCT l.row_hash)::bigint AS n FROM public.{_qi(LINKS_TABLE)} l
            WHERE l.dataset_id = c.ds AND l.tbl = c.tbl AND l.helka IS NULL
              AND EXISTS (SELECT 1 FROM {src} r WHERE r.dataset_id = c.ds AND r.gush = l.gush
                          AND r.helka IS NULL AND r.pt IS NOT NULL)
              AND NOT EXISTS (
                  SELECT 1 FROM public.{_qi(LINKS_TABLE)} l2
                  WHERE l2.dataset_id = c.ds AND l2.tbl = c.tbl AND l2.row_hash = l.row_hash
                    AND l2.helka IS NOT NULL AND EXISTS (
                        SELECT 1 FROM public.over_re_parcels p
                        WHERE p.gush = l2.gush AND p.parcel = l2.helka))) rg ON true"""


def _ddl(name: str, ext: str) -> dict[str, str]:
    return {
        TABLE: f"""CREATE TABLE {name} (
            dataset_id text NOT NULL, gush integer NOT NULL, helka integer,
            n integer NOT NULL, d date, cls text, x jsonb,
            pt {ext}.geometry(Point, 4326))""",
        GUSH_TABLE: f"""CREATE TABLE {name} (
            dataset_id text NOT NULL, gush integer NOT NULL, k integer NOT NULL,
            n integer NOT NULL, d date, cls text, pt {ext}.geometry(Point, 4326))""",
        META_TABLE: f"""CREATE TABLE {name} (
            dataset_id text PRIMARY KEY, tbl text NOT NULL, parcels bigint, placed bigint,
            gushes bigint, placed_gushes bigint, rows_parcel bigint, rows_gush bigint,
            source_rows bigint, bbox double precision[], classes jsonb,
            built_at timestamptz)""",
    }


def _indexes(name: str, base: str, large: list[str]) -> list[str]:
    """Indexes of a new table. Each name carries the build's suffix, so it
    never collides with the live table's; ``_swap`` renames them after it."""
    ix = {
        TABLE: [f"CREATE INDEX {_qi(base + '_k')} ON {name} (dataset_id, gush, helka)"]
        + [f"CREATE INDEX {_qi(base + '_pt_' + id8(ds))} ON {name} "
           f"USING gist (pt) WHERE dataset_id = {_lit(ds)}" for ds in large],
        GUSH_TABLE: [f"CREATE INDEX {_qi(base + '_k')} ON {name} (dataset_id, gush)"],
        OWNERSHIP_TABLE: [f"ALTER TABLE {name} ADD PRIMARY KEY (parcel_key)",
                          f"CREATE INDEX {_qi(base + '_gh')} ON {name} (gush, helka)"],
        META_TABLE: [],
    }
    return ix[base.rsplit("__", 1)[0]]


_building = False


def is_building() -> bool:
    return _building


async def _registers(conn) -> list[dict]:
    """One linked table per register: ``ok`` with parcels (or always drawn),
    the table with the most links when a dataset has several (the same rows
    in two formats)."""
    from app.services.nadlan_registers import TABLES_TABLE
    rows = await conn.fetch(
        f"SELECT dataset_id, tbl, title, links, parcels, unplaced_rows, row_hash_col, "
        f"gush_col, helka_col FROM public.{_qi(TABLES_TABLE)} "
        f"WHERE status = 'ok' AND links > 0 ORDER BY dataset_id, links DESC, tbl")
    out: dict[str, dict] = {}
    for r in rows:
        r = dict(r)
        if r["dataset_id"] in out:
            continue
        if not (r.get("parcels") or 0) and id8(r["dataset_id"]) != VERDICTS_ID8:
            continue
        out[r["dataset_id"]] = r
    return list(out.values())


async def build() -> dict:
    """Rebuild the four tables from the links, each into a new table swapped
    in by RENAME at the end (one transaction for the swap)."""
    global _building
    if _building:
        return {"status": "busy"}
    _building = True
    t0 = time.monotonic()
    ext = postgis_schema.qschema()
    suffix = "__new"
    try:
        pool = await append_store.get_pool()
        async with pool.acquire() as conn:
            regs = await _registers(conn)
            own = next((r for r in regs if id8(r["dataset_id"]) == OWNERSHIP_ID8), None)
            plain = [r for r in regs if r is not own]
            large = [r["dataset_id"] for r in plain if (r.get("parcels") or 0) > SMALL]
            names = {t: f"public.{_qi(t + suffix)}" for t in ALL_TABLES}
            for t in ALL_TABLES:
                await conn.execute(f"DROP TABLE IF EXISTS {names[t]}")
            async with conn.transaction():
                await conn.execute(f"SET LOCAL statement_timeout = '{BUILD_TIMEOUT}'")
                await conn.execute(gush_points_sql(ext))
                for t in (TABLE, GUSH_TABLE, META_TABLE):
                    await conn.execute(_ddl(names[t], ext)[t])
                await conn.execute(parcelref_insert_sql(names[TABLE], ext),
                                   [r["dataset_id"] for r in plain], [r["tbl"] for r in plain],
                                   timeout=BUILD_TIMEOUT_S)
                for r in plain:
                    prof = PROFILES.get(id8(r["dataset_id"]))
                    if not prof:
                        continue
                    schema, table = r["tbl"].split(".", 1)
                    await conn.execute(
                        profile_update_sql(names[TABLE], prof, f"{_qi(schema)}.{_qi(table)}",
                                           r.get("row_hash_col")),
                        r["dataset_id"], r["tbl"], timeout=BUILD_TIMEOUT_S)
                await conn.execute(gush_insert_sql(names[GUSH_TABLE], names[TABLE], ext),
                                   timeout=BUILD_TIMEOUT_S)
                totals = []
                for r in plain:
                    linked = await conn.fetchval(
                        "SELECT count(DISTINCT row_hash) FROM public.over_re_register_links "
                        "WHERE dataset_id = $1 AND tbl = $2", r["dataset_id"], r["tbl"],
                        timeout=BUILD_TIMEOUT_S)
                    totals.append((linked or 0) + (r.get("unplaced_rows") or 0))
                await conn.execute(meta_sql(names[META_TABLE], names[TABLE], ext),
                                   [r["dataset_id"] for r in plain], [r["tbl"] for r in plain],
                                   totals, timeout=BUILD_TIMEOUT_S)
                if own:
                    await _build_ownership(conn, own, names, ext)
                else:
                    await conn.execute(f"CREATE TABLE {names[OWNERSHIP_TABLE]} "
                                       f"(parcel_key text, gush integer, helka integer, "
                                       f"cls smallint, n integer)")
                for t in ALL_TABLES:
                    for stmt in _indexes(names[t], t + suffix, large):
                        await conn.execute(stmt, timeout=BUILD_TIMEOUT_S)
            for t in ALL_TABLES:
                await conn.execute(f"ANALYZE {names[t]}", timeout=BUILD_TIMEOUT_S)
            await _swap(conn, suffix)
        invalidate_cache()
        stats = {"layers": len(regs), "ownership": bool(own),
                 "seconds": round(time.monotonic() - t0, 1)}
        logger.info("parcelref build: %s", stats)
        return stats
    finally:
        _building = False


async def _build_ownership(conn, own: dict, names: dict, ext: str) -> None:
    schema, table = own["tbl"].split(".", 1)
    source = f"{_qi(schema)}.{_qi(table)}"
    cols = {r["column_name"] for r in await conn.fetch(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = $1 AND table_name = $2", schema, table)}
    await conn.execute(ownership_sql(source, own["gush_col"], own["helka_col"],
                                     PROFILES[OWNERSHIP_ID8]["cls"], "last_seen" in cols,
                                     names[OWNERSHIP_TABLE]), timeout=BUILD_TIMEOUT_S)
    await conn.execute(ownership_gush_sql(names[GUSH_TABLE], names[OWNERSHIP_TABLE],
                                          own["dataset_id"], ext), timeout=BUILD_TIMEOUT_S)
    linked = await conn.fetchval(
        "SELECT count(DISTINCT row_hash) FROM public.over_re_register_links "
        "WHERE dataset_id = $1 AND tbl = $2", own["dataset_id"], own["tbl"],
        timeout=BUILD_TIMEOUT_S)
    O = names[OWNERSHIP_TABLE]
    await conn.execute(f"""
        INSERT INTO {names[META_TABLE]} (dataset_id, tbl, parcels, placed, gushes, placed_gushes,
                                         rows_parcel, rows_gush, source_rows, bbox, classes,
                                         built_at)
        SELECT $1, $2, count(*), count(*), 0, 0, sum(o.n), 0, $3::bigint,
               (SELECT ARRAY[{ext}.ST_XMin(e), {ext}.ST_YMin(e), {ext}.ST_XMax(e), {ext}.ST_YMax(e)]
                FROM (SELECT {ext}.ST_Extent(g.pt) AS e FROM {names[GUSH_TABLE]} g
                      WHERE g.dataset_id = $1) z WHERE e IS NOT NULL),
               (SELECT jsonb_agg(jsonb_build_object('v', {ownership_label_sql('q.c')}, 'n', q.m)
                                 ORDER BY q.m DESC)
                FROM (SELECT cls AS c, count(*) AS m FROM {O} WHERE cls IS NOT NULL
                      GROUP BY cls) q),
               now()
        FROM {O} o""", own["dataset_id"], own["tbl"],
        (linked or 0) + (own.get("unplaced_rows") or 0), timeout=BUILD_TIMEOUT_S)


async def _swap(conn, suffix: str) -> None:
    """Put the new tables in place of the old, and grant the read-only role."""
    from app.services.index_mirror import _readonly_role
    role = _readonly_role()
    async with conn.transaction():
        for t in ALL_TABLES:
            await conn.execute(f"DROP TABLE IF EXISTS public.{_qi(t)}")
            await conn.execute(f"ALTER TABLE public.{_qi(t + suffix)} RENAME TO {_qi(t)}")
            for (name,) in await conn.fetch(
                    "SELECT indexname FROM pg_indexes WHERE schemaname = 'public' "
                    "AND tablename = $1 AND indexname LIKE $2", t, f"{t}{suffix}%"):
                await conn.execute(f"ALTER INDEX public.{_qi(name)} RENAME TO "
                                   f"{_qi(name.replace(t + suffix, t, 1))}")
            if role:
                await conn.execute(f"GRANT SELECT ON public.{_qi(t)} TO {_qi(role)}")


# ── the layer list ───────────────────────────────────────────────────────────
_LIST_TTL = 300.0
_list: tuple[float, list[dict]] | None = None
_lock = asyncio.Lock()


def invalidate_cache() -> None:
    global _list
    _list = None


async def layers() -> list[dict]:
    """The meta rows (one per layer), with the register's title, cached.
    [] before the first build, or when the read fails."""
    global _list
    if _list and time.monotonic() - _list[0] < _LIST_TTL:
        return _list[1]
    async with _lock:
        if _list and time.monotonic() - _list[0] < _LIST_TTL:
            return _list[1]
        from app.services.nadlan_registers import TABLES_TABLE
        try:
            pool = await append_store.get_readonly_pool()
            async with pool.acquire() as conn:
                rows = [dict(r) for r in await conn.fetch(
                    f"SELECT m.*, t.title, t.date_col, t.last_date, t.unplaced_rows "
                    f"FROM public.{_qi(META_TABLE)} m "
                    f"LEFT JOIN public.{_qi(TABLES_TABLE)} t "
                    f"  ON t.dataset_id = m.dataset_id AND t.tbl = m.tbl "
                    f"WHERE coalesce(m.placed, 0) + coalesce(m.placed_gushes, 0) > 0 "
                    f"ORDER BY t.title")]
        except Exception as e:  # noqa: BLE001 — the other layers go on without these
            logger.info("parcelref: layer list unavailable: %s", e)
            return _list[1] if _list else []
        for r in rows:
            if isinstance(r.get("classes"), str):
                r["classes"] = json.loads(r["classes"])
        _list = (time.monotonic(), rows)
        return rows


def compact(meta: dict, rec: dict | None, lic: dict | None, fields: tuple) -> dict:
    """The catalogue row of one layer, in the shape of geo_layers._compact,
    plus ``kind``, ``dataset_id`` and ``source_table``. ``rec`` is the source
    dataset's catalogue record, ``lic`` its resolved licence fields (a
    government source: source only, no licence or terms)."""
    rec = rec or {}
    mz, pz = zooms(meta.get("placed"))
    ds = meta["dataset_id"]
    out = {
        "id": layer_id(ds),
        "title": meta.get("title") or rec.get("title") or layer_id(ds),
        "org": rec.get("organization") or "",
        "src": rec.get("source_type") or "",
        "url": rec.get("source_url") or "",
        "n": int(meta.get("placed") or 0),
        "mz": mz,
        **(lic or {k: None for k in fields} | {"lic": "unknown"}),
        "kind": KIND,
        "dataset_id": ds,
        "source_table": meta["tbl"],
    }
    return out


# ── geo-info ─────────────────────────────────────────────────────────────────
def legend(meta: dict) -> dict | None:
    prof = PROFILES.get(id8(meta["dataset_id"]))
    classes = meta.get("classes") or []
    if not prof or not prof.get("cls") or not classes:
        return None
    own = id8(meta["dataset_id"]) == OWNERSHIP_ID8
    return {"t": "uv", "f": "cls", "c": [
        {"v": c["v"], "l": c["v"], "n": c["n"],
         "c": (OWNERSHIP_COLOURS.get(c["v"]) if own else None) or PALETTE[i % len(PALETTE)],
         "d": False}
        for i, c in enumerate(classes)]}


def props(meta: dict) -> list[str]:
    prof = PROFILES.get(id8(meta["dataset_id"])) or {}
    out = ["n", "d", "lvl", "k", "gush", "helka"]
    if prof.get("cls"):
        out.append("cls")
    out += [f[0] for f in prof.get("fields") or []]
    return out


def labels(meta: dict) -> dict[str, str]:
    prof = PROFILES.get(id8(meta["dataset_id"])) or {}
    out = dict(LABELS)
    if prof.get("cls"):
        out["cls"] = prof["cls_label"]
    for k, _col, cap, _n in prof.get("fields") or []:
        out[k] = cap
    return out


def info(meta: dict) -> dict:
    """What geo-info adds for a parcelref layer (pure)."""
    mz, pz = zooms(meta.get("placed"))
    bbox = meta.get("bbox")
    out = {
        "gt": "Polygon",
        "gt_low": "Point",
        "bbox": [round(float(v), 5) for v in bbox] if bbox else None,
        "mz": mz,
        "pz": pz,
        "polygon_z": POLYGON_Z,
        "props": props(meta),
        "labels": labels(meta),
        "domains": {"lvl": LVL_LABELS},
        "counts": {
            "parcels": meta.get("parcels"), "parcels_placed": meta.get("placed"),
            "gushes": meta.get("gushes"), "gushes_placed": meta.get("placed_gushes"),
            "rows": meta.get("source_rows"), "rows_by_parcel": meta.get("rows_parcel"),
            "rows_by_gush": meta.get("rows_gush"),
            "rows_unplaced": max(0, (meta.get("source_rows") or 0)
                                 - (meta.get("rows_parcel") or 0)
                                 - (meta.get("rows_gush") or 0)),
        },
        "last_date": meta["last_date"].isoformat() if meta.get("last_date") else None,
        "date_col": meta.get("date_col"),
        "built_at": meta["built_at"].isoformat() if meta.get("built_at") else None,
        "max_features_per_tile": MAX_POLYGONS,
        "point_grid": GRID,
    }
    lg = legend(meta)
    if lg:
        out["legend"] = lg
    return out


# ── tiles ────────────────────────────────────────────────────────────────────
def _fields(meta: dict) -> list[tuple[str, int]]:
    prof = PROFILES.get(id8(meta["dataset_id"])) or {}
    return [(k, chars) for k, _c, _cap, chars in prof.get("fields") or []]


def _mvt(rows_sql: str, cols: list[str], ext: str, cap: int) -> str:
    """Wrap a rows query (``g`` already in tile space) as MVT ``f``, plus the
    one-point ``_over`` layer with ``capped`` when ``cap`` was reached."""
    sel = ", ".join(["q.g"] + [f"q.{_qi(c)}" for c in cols])
    return (
        f"WITH b AS (SELECT {ext}.ST_TileEnvelope($1, $2, $3) AS e), "
        f"b4 AS (SELECT {ext}.ST_Transform(b.e, 4326) AS g FROM b), "
        f"q AS ({rows_sql}), "
        f"n AS (SELECT count(*) AS c FROM q), "
        f"m AS (SELECT {ext}.ST_AsMVTGeom({ext}.ST_Centroid(b.e), b.e) AS g, 1 AS capped "
        f"FROM b, n WHERE n.c >= {cap}) "
        f"SELECT (SELECT coalesce({ext}.ST_AsMVT(t.*, 'f', 4096, 'g'), ''::bytea) FROM "
        f"(SELECT {sel} FROM q WHERE q.g IS NOT NULL LIMIT {cap - 1}) t) || "
        f"(SELECT coalesce({ext}.ST_AsMVT(m.*, '_over', 4096, 'g'), ''::bytea) FROM m)")


def _shape_key_sql(ext: str) -> str:
    """The current parcel polygons in the tile, newest shape per parcel key."""
    return (f"SELECT DISTINCT ON (k) k, geom FROM ("
            f"SELECT public.over_parcel_key(s.\"GUSH_NUM\", s.\"GUSH_SUFFI\", s.\"PARCEL\") AS k, "
            f"s.geom, s.\"SYS_DATE\" AS sd FROM {_t(SHAPES)} s, b4 "
            f"WHERE s.geom OPERATOR({ext}.&&) b4.g) s0 "
            f"WHERE k IS NOT NULL ORDER BY k, sd DESC NULLS LAST")


def polygon_tile_sql(meta: dict, ext: str) -> str:
    """Polygons (z >= POLYGON_Z), pure: the parcels the register names, and
    the blocks of rows that name only a block (drawn first, beneath)."""
    ds = _lit(meta["dataset_id"])
    flds = _fields(meta)
    # Simplified to half a tile pixel first (keeping collapsed parcels as a
    # point): on the densest z14 tile of Tel Aviv (5,644 parcels, 81k
    # vertices) this cut the tile from 3.2 s to 0.7 s on production.
    tol = "(360.0 / power(2, $1) / 8192)"
    mvtg = (f"{ext}.ST_AsMVTGeom({ext}.ST_Transform({ext}.ST_Simplify(z.geom, {tol}, true), 3857), "
            f"b.e, 4096, 64, true)")
    if id8(meta["dataset_id"]) == OWNERSHIP_ID8:
        rows = (f"SELECT {mvtg} AS g, o.n, NULL::text AS d, 'parcel'::text AS lvl, 1 AS k, "
                f"o.gush, o.helka, {ownership_label_sql('o.cls')} AS cls "
                f"FROM ({_shape_key_sql(ext)}) z "
                f"JOIN public.{_qi(OWNERSHIP_TABLE)} o ON o.parcel_key = z.k, b")
        return _mvt(rows, ["n", "d", "lvl", "k", "gush", "helka", "cls"], ext, MAX_POLYGONS + 1)
    xs = "".join(f", left(r.x->>{_lit(k)}, {n}) AS {_qi(k)}" for k, n in flds)
    common = f"r.n, r.d::text AS d, r.cls{xs}"
    blocks = (f"SELECT 0 AS o, {mvtg} AS g, {common}, 'gush'::text AS lvl, 0 AS k, "
              f"r.gush, NULL::int AS helka FROM "
              f"(SELECT bl.geom, NULLIF(substring(bl.\"GUSH_NUM\"::text from '^[0-9]{{1,9}}'), "
              f"'')::int AS gush FROM {_t(BLOCKS)} bl, b4 "
              f"WHERE bl.geom OPERATOR({ext}.&&) b4.g) z "
              f"JOIN public.{_qi(TABLE)} r ON r.dataset_id = {ds} AND r.gush = z.gush "
              f"AND r.helka IS NULL, b")
    parcels = (f"SELECT 1 AS o, {mvtg} AS g, {common}, 'parcel'::text AS lvl, 1 AS k, "
               f"r.gush, r.helka FROM ({_shape_key_sql(ext)}) z "
               f"JOIN public.{_qi(TABLE)} r ON r.dataset_id = {ds} "
               f"AND r.gush = split_part(z.k, '-', 1)::int "
               f"AND r.helka = split_part(z.k, '-', 3)::int, b")
    rows = f"SELECT * FROM ({blocks} UNION ALL {parcels}) u ORDER BY o"
    cols = ["n", "d", "cls", *[k for k, _ in flds], "lvl", "k", "gush", "helka"]
    return _mvt(rows, cols, ext, MAX_POLYGONS + 1)


def point_tile_sql(meta: dict, z: int, ext: str) -> str:
    """Points (z < POLYGON_Z), pure: parcels from ``pz``, blocks below it,
    merged per tile cell (GRID × GRID)."""
    ds_raw = meta["dataset_id"]
    ds = _lit(ds_raw)
    mz, pz = zooms(meta.get("placed"))
    flds = _fields(meta)
    own = id8(ds_raw) == OWNERSHIP_ID8
    xcols = [k for k, _ in flds]
    xs = "".join(f", left(s.x->>{_lit(k)}, {n}) AS {_qi(k)}" for k, n in flds)
    if z < pz:
        # one point per block
        src = (f"SELECT s.pt, s.n, s.k, s.d, s.cls, NULL::jsonb AS x, "
               f"CASE WHEN s.k = 0 THEN 'gush' ELSE 'cluster' END AS lvl, s.gush, "
               f"NULL::int AS helka FROM public.{_qi(GUSH_TABLE)} s, b4 "
               f"WHERE s.dataset_id = {ds} AND s.pt OPERATOR({ext}.&&) b4.g")
    elif own:
        src = (f"SELECT p.centroid AS pt, o.n, 1 AS k, NULL::date AS d, "
               f"{ownership_label_sql('o.cls')} AS cls, NULL::jsonb AS x, 'parcel'::text AS lvl, "
               f"o.gush, o.helka FROM public.over_re_parcels p "
               f"JOIN public.{_qi(OWNERSHIP_TABLE)} o ON o.parcel_key = p.parcel_key, b4 "
               f"WHERE p.centroid OPERATOR({ext}.&&) b4.g")
    else:
        src = (f"SELECT s.pt, s.n, CASE WHEN s.helka IS NULL THEN 0 ELSE 1 END AS k, s.d, "
               f"s.cls, s.x, CASE WHEN s.helka IS NULL THEN 'gush' ELSE 'parcel' END AS lvl, "
               f"s.gush, s.helka FROM public.{_qi(TABLE)} s, b4 "
               f"WHERE s.dataset_id = {ds} AND s.pt OPERATOR({ext}.&&) b4.g")
    cell = 4096 // GRID
    xsel = "".join(f", CASE WHEN c.m = 1 THEN left(c.x->>{_lit(k)}, {n}) END AS {_qi(k)}"
                   for k, n in flds)
    rows = (
        f"SELECT CASE WHEN c.m = 1 THEN c.g1 ELSE {ext}.ST_SnapToGrid(c.gc, 1) END AS g, "
        f"c.n, c.k, c.d::text AS d, c.cls{xsel}, "
        f"CASE WHEN c.m = 1 THEN c.lvl ELSE 'cluster' END AS lvl, "
        f"CASE WHEN c.m = 1 THEN c.gush END AS gush, CASE WHEN c.m = 1 THEN c.helka END AS helka "
        f"FROM (SELECT count(*) AS m, sum(p.k)::int AS k, sum(p.n)::int AS n, max(p.d) AS d, "
        f"mode() WITHIN GROUP (ORDER BY p.cls) AS cls, min(p.lvl) AS lvl, "
        f"min(p.gush) AS gush, min(p.helka) AS helka, "
        f"(array_agg(p.g))[1] AS g1, {ext}.ST_Centroid({ext}.ST_Collect(p.g)) AS gc, "
        f"(array_agg(p.x))[1] AS x "
        f"FROM (SELECT {ext}.ST_AsMVTGeom({ext}.ST_Transform(s.pt, 3857), b.e, 4096, 64, true) AS g, "
        f"s.* FROM ({src}) s, b) p WHERE p.g IS NOT NULL "
        f"GROUP BY floor({ext}.ST_X(p.g) / {cell}), floor({ext}.ST_Y(p.g) / {cell})) c")
    cols = ["n", "k", "d", "cls", *xcols, "lvl", "gush", "helka"]
    # the grid bounds the features: (GRID + 2)² cells with the buffer
    return _mvt(rows, cols, ext, (GRID + 2) ** 2 + 1)


def tile_sql(meta: dict, z: int, ext: str) -> str:
    return polygon_tile_sql(meta, ext) if z >= POLYGON_Z else point_tile_sql(meta, z, ext)


_ID8 = re.compile(r"[0-9a-f]{8}")


def parse_id(table: str) -> str | None:
    """The id8 of a ``parcelref_<id8>`` name, or None."""
    if not is_layer(table):
        return None
    tail = table[len(PREFIX):]
    return tail if _ID8.fullmatch(tail) else None


async def find(table: str) -> dict | None:
    key = parse_id(table)
    if not key:
        return None
    return next((m for m in await layers() if id8(m["dataset_id"]) == key), None)
