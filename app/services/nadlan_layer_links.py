"""נדל"ן לעם — the parcel crosswalk for GovMap layers too large to mirror.

The cubes (``nadlan_layers``) answer a spatial question against the layer's own
PostGIS table. That works for every layer the ``idx`` mirror holds — and the
mirror's size gate (``index_mirror_max_csv_mb``) keeps out exactly the national
planning layers a property question needs: מבא"ת's blue lines, the רצף layers of
רמ"י, משהב"ש plots. Raising the gate is not an option on a container that peaks
at 7.7 of its 8 GB: the gate exists because a big first load is what kills it.

So for those layers the LAYER is never stored. What is stored is the answer to
the only question the property page asks of it — which features touch which
parcel — computed once per layer version:

    over_re_layer_features   one row per feature that touches ANY parcel: its
                             attributes (no geometry), keyed by a content hash,
                             and the ARRAY of parcels it touches (GIN-indexed)

Why an array per feature and not a row per (parcel, feature) pair: a plan can
cover a whole city. Measured on a synthetic metro with 1.1 M parcels, 11,000
plans already made 10 M pairs — at ~200 bytes a pair with its index, מבא"ת
alone would have cost gigabytes. A GIN posting list stores the same pairs at a
couple of bytes each, and ``parcels @> ARRAY[key]`` is still an index lookup.

How it is computed, and why it costs constant memory however large the layer:

1. The version's index CSV ("נתוני הסורק", attributes + ``geometry_wkt``) is
   read as a STREAM straight from R2 — not downloaded, not loaded. Nothing ever
   holds more than one batch.
2. Each batch (bounded by rows AND bytes, as the mirror's are) is COPYed into a
   temporary table, and Postgres finds the parcels whose centroid lies inside
   each polygon (or within the cube's radius) through the GiST index that
   already covers all 1.1 M parcel centroids. Only the matches are written.
3. Every row carries a ``generation``. A build writes a NEW generation and only
   flips ``over_re_layer_link_state.generation`` when it has finished, so a
   reader never sees a half-built layer, and the previous generation is deleted
   only after the flip.

The geometry itself is not kept, so the page can list a plan's details but not
draw its outline. That is the price of not storing a 1.09 M-polygon layer.
"""
from __future__ import annotations

import asyncio
import codecs
import csv
import hashlib
import io
import json
import logging
import time
import uuid

from app.config import settings
from app.services import append_store, column_aliases
from app.services import postgis_schema
from app.services.append_store import _qi
from app.services.index_mirror import (
    CSV_RESOURCE_KEY, GEOM_SRID, ITM_SRID, WKT_COLUMN,
    classify_wkt_crs, index_csv_value,
)
from app.services.nadlan_index import PARCELS_TABLE
from app.services.storage_client import is_storage_value, key_of, storage_client

logger = logging.getLogger(__name__)

# Asked per statement: PostGIS may move schemas (see postgis_schema).
_X = postgis_schema.qschema

FEATURES_TABLE = "over_re_layer_features"
STATE_TABLE = "over_re_layer_link_state"
ALL_TABLES = (FEATURES_TABLE, STATE_TABLE)

#: A batch is bounded by rows and by bytes, whichever trips first — the same
#: rule as the mirror's COPY batches, for the same reason: a blue-line polygon
#: can be tens of KB of WKT, so a row count alone is not a memory bound.
BATCH_ROWS = 1_000
BATCH_BYTES = 8 * 1024 * 1024

#: Longest attribute value stored. A feature row is a summary for a card, not
#: an archive — the full row stays one click away in the version's files.
MAX_ATTR_CHARS = 400

# Bookkeeping and GIS plumbing — never what a reader opens a cube for.
# Compared lower-case; mirrors nadlan_layers._NOISE_COLS.
_NOISE = {
    "_id", "_row_hash", "_first_seen", "row_hash", "first_seen", "last_seen",
    WKT_COLUMN, "geom", "objectid", "object_id", "fid", "ogc_fid", "gid",
    "globalid", "global_id", "shape", "shape_area", "shape_length", "shape_leng",
    "shape__area", "shape__length", "shape_le_1", "st_area(shape)",
    "st_length(shape)", "symbol", "symbolid", "symbol_id",
}

csv.field_size_limit(10**8)

_DDL = [
    f"""
    CREATE TABLE IF NOT EXISTS public.{_qi(STATE_TABLE)} (
        dataset_id      text PRIMARY KEY,
        generation      integer,          -- the generation readers use
        version_number  integer,          -- the layer version it was built from
        building        integer,          -- a generation in progress, else NULL
        status          text,
        features_read   bigint,
        features_linked bigint,
        links           bigint,
        labels          jsonb,            -- {{machine_name: hebrew caption}}
        started_at      timestamptz,
        finished_at     timestamptz,
        duration_ms     bigint,
        note            text
    )
    """,
    f"""
    CREATE TABLE IF NOT EXISTS public.{_qi(FEATURES_TABLE)} (
        dataset_id   text      NOT NULL,
        generation   integer   NOT NULL,
        feature_key  text      NOT NULL,
        attrs        jsonb     NOT NULL,
        parcels      text[]    NOT NULL,   -- every parcel the feature touches
        distances    real[],               -- radius layers only, aligned to parcels
        PRIMARY KEY (dataset_id, generation, feature_key)
    )
    """,
    # The read path: "which features touch this parcel" is a GIN lookup.
    f"""CREATE INDEX IF NOT EXISTS {_qi(FEATURES_TABLE + '_parcels_gin')}
        ON public.{_qi(FEATURES_TABLE)} USING gin (parcels)""",
]


def _geom_ddl() -> list[str]:
    """Built per call, not at import: PostGIS's schema is asked per statement."""
    return [
        # The feature's own outline (WGS84), for the bbox read (features_in_bbox).
        # Added after the fact: a generation built before it has NULLs here and
        # ``with_geom`` false in the state, which makes refresh_stale rebuild it.
        f"""ALTER TABLE public.{_qi(FEATURES_TABLE)}
            ADD COLUMN IF NOT EXISTS geom {_X()}.geometry""",
        f"""CREATE INDEX IF NOT EXISTS {_qi(FEATURES_TABLE + '_geom_gist')}
            ON public.{_qi(FEATURES_TABLE)} USING gist (geom)""",
        f"""ALTER TABLE public.{_qi(STATE_TABLE)}
            ADD COLUMN IF NOT EXISTS with_geom boolean""",
    ]


async def ensure_tables() -> None:
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        for stmt in _DDL + _geom_ddl():
            await conn.execute(stmt)
    from app.services.index_mirror import _readonly_role
    role = _readonly_role()
    if role:
        async with pool.acquire() as conn:
            for t in ALL_TABLES:
                try:
                    await conn.execute(f"GRANT SELECT ON public.{_qi(t)} TO {_qi(role)}")
                except Exception:  # noqa: BLE001 — a missing role must not fail a build
                    logger.debug("layer links: grant on %s failed", t, exc_info=True)


# ── reading a layer ──
def feature_key(row: list[str]) -> str:
    """A content hash of the source row. Stable across rebuilds of the same
    version, and the same feature in two versions only collides if it is
    byte-identical — in which case it IS the same feature."""
    h = hashlib.md5()
    for v in row:
        h.update((v or "").encode("utf-8"))
        h.update(b"\x1f")
    return h.hexdigest()


def attrs_of(header: list[str], row: list[str], keep: list[int]) -> dict:
    out = {}
    for i in keep:
        v = (row[i] if i < len(row) else "") or ""
        v = v.strip()
        if not v or v.lower() in ("null", "none", "nan"):
            continue
        out[header[i]] = v if len(v) <= MAX_ATTR_CHARS else v[:MAX_ATTR_CHARS] + "…"
    return out


def iter_csv_batches(lines, *, batch_rows: int = BATCH_ROWS,
                     batch_bytes: int = BATCH_BYTES):
    """Yield ``(header, [(key, wkt, attrs_json), ...])`` batches from an
    iterable of CSV text lines. Pure: the caller decides where lines come from
    (an R2 stream in production, a list in tests).

    Rows without geometry are skipped — a feature that cannot be placed cannot
    touch a parcel. The header is yielded with every batch so the caller never
    has to keep state between them."""
    reader = csv.reader(lines)
    header = next(reader, None)
    if not header:
        return
    header = [h.strip() for h in header]
    if WKT_COLUMN not in header:
        raise ValueError(f"index CSV has no {WKT_COLUMN} column")
    wi = header.index(WKT_COLUMN)
    keep = [i for i, h in enumerate(header) if h and h.lower() not in _NOISE]
    batch: list[tuple[str, str, str]] = []
    nbytes = 0
    for row in reader:
        wkt = (row[wi] if wi < len(row) else "") or ""
        if not wkt.strip():
            continue
        batch.append((feature_key(row), wkt,
                      json.dumps(attrs_of(header, row, keep), ensure_ascii=False)))
        nbytes += len(wkt)
        if len(batch) >= batch_rows or nbytes >= batch_bytes:
            yield header, batch
            batch, nbytes = [], 0
    if batch:
        yield header, batch


def _r2_lines(r2_value: str):
    """The object's text, line by line, read as a stream. Runs in a worker
    thread — boto3 is blocking — and never holds the whole object."""
    client = storage_client._get_client()
    body = client.get_object(Bucket=settings.s3_bucket, Key=key_of(r2_value))["Body"]
    try:
        reader = codecs.getreader("utf-8-sig")(body, errors="replace")
        # csv needs newline-preserving lines; StreamReader iteration keeps them.
        yield from reader
    finally:
        body.close()


async def _next(gen):
    """Advance a blocking generator on a worker thread; None at the end."""
    return await asyncio.to_thread(next, gen, None)


# ── reading a GeoParquet layer ──
# The two largest layers (רצף מגרשי תב"ע, 1.09 M plots / 627 MB; משהב"ש plots)
# are published as GPKG + GeoParquet only. A Parquet file is read one row group
# at a time — 2,000 rows in the scraper's files — through ranged GETs, so the
# file is never downloaded, and memory holds one row group and one read-ahead.
PARQUET_RESOURCE_KEY = "_parquet"
READ_AHEAD = 4 * 1024 * 1024


def parquet_value(mappings: dict | None) -> str | None:
    v = (mappings or {}).get(PARQUET_RESOURCE_KEY)
    if isinstance(v, list):
        v = v[0] if v else None
    return v if (v and is_storage_value(v)) else None


def layer_source(mappings: dict | None) -> tuple[str, str] | None:
    """``("csv", value)`` or ``("parquet", value)`` — the index CSV when the
    version has one (it is what the mirror and the console read), else the
    GeoParquet — or None."""
    if index_csv_value(mappings):
        return "csv", index_csv_value(mappings)
    if parquet_value(mappings):
        return "parquet", parquet_value(mappings)
    return None


class R2RangeFile(io.RawIOBase):
    """A seekable, read-only view of one R2 object over ranged GETs, for
    pyarrow. Reads are rounded up to ``READ_AHEAD`` and the last block kept, so
    the many small reads of a Parquet footer and column chunks cost a handful
    of requests. Blocking: use it from a worker thread."""

    def __init__(self, r2_value: str, client=None):
        self._client = client or storage_client._get_client()
        self._key = key_of(r2_value)
        head = self._client.head_object(Bucket=settings.s3_bucket, Key=self._key)
        self.size = int(head["ContentLength"])
        self._pos = 0
        self._buf_start, self._buf = 0, b""

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self._pos

    def seek(self, offset, whence=io.SEEK_SET):
        base = {io.SEEK_SET: 0, io.SEEK_CUR: self._pos, io.SEEK_END: self.size}[whence]
        self._pos = max(0, base + offset)
        return self._pos

    def _fetch(self, start: int, length: int) -> bytes:
        end = min(self.size, start + length) - 1
        body = self._client.get_object(Bucket=settings.s3_bucket, Key=self._key,
                                       Range=f"bytes={start}-{end}")["Body"]
        try:
            return body.read()
        finally:
            body.close()

    def read(self, n=-1):
        if n is None or n < 0:
            n = self.size - self._pos
        n = min(n, self.size - self._pos)
        if n <= 0:
            return b""
        lo = self._pos - self._buf_start
        if not (0 <= lo and lo + n <= len(self._buf)):
            self._buf_start = self._pos
            self._buf = self._fetch(self._pos, max(n, READ_AHEAD))
            lo = 0
        out = self._buf[lo:lo + n]
        self._pos += len(out)
        return out

    def readinto(self, b):
        data = self.read(len(b))
        b[:len(data)] = data
        return len(data)


def parquet_srid(schema_metadata: dict | None) -> int:
    """The SRID of a GeoParquet's primary geometry column: 4326 for CRS84 /
    WGS 84 (and when the file says nothing — the spec's default), ITM for an
    Israeli grid. Anything else is refused rather than guessed."""
    geo = (schema_metadata or {}).get(b"geo")
    if not geo:
        return GEOM_SRID
    meta = json.loads(geo)
    col = meta.get("columns", {}).get(meta.get("primary_column") or "geometry", {})
    crs = col.get("crs")
    if crs is None:
        return GEOM_SRID
    text = json.dumps(crs)
    if any(t in text for t in ("CRS84", "WGS 84", '"code": 4326')):
        return GEOM_SRID
    if any(t in text for t in ('"code": 2039', '"code": 6991', "Israeli TM", "Israel 1993")):
        return ITM_SRID
    raise ValueError(f"unsupported GeoParquet CRS: {text[:120]}")


def iter_parquet_batches(pf, *, batch_rows: int = BATCH_ROWS,
                         batch_bytes: int = BATCH_BYTES):
    """Yield ``(header, [(key, wkb, attrs_json), ...])`` batches from a
    ``pyarrow.parquet.ParquetFile``, one row group at a time — the same shape
    as ``iter_csv_batches`` with WKB in place of WKT."""
    meta = json.loads((pf.schema_arrow.metadata or {}).get(b"geo") or b"{}")
    gcol = meta.get("primary_column") or "geometry"
    names = pf.schema_arrow.names
    if gcol not in names:
        raise ValueError(f"GeoParquet has no {gcol} column")
    header = [n for n in names if n != gcol]
    keep = [i for i, h in enumerate(header) if h and h.lower() not in _NOISE]
    batch: list[tuple[str, bytes, str]] = []
    nbytes = 0
    for rg in range(pf.metadata.num_row_groups):
        table = pf.read_row_group(rg)
        geoms = table.column(gcol).to_pylist()
        cols = [table.column(h).to_pylist() for h in header]
        for r, wkb in enumerate(geoms):
            if not wkb:
                continue
            row = ["" if c[r] is None else str(c[r]) for c in cols]
            h = hashlib.md5(wkb)
            for v in row:
                h.update(v.encode("utf-8"))
                h.update(b"\x1f")
            batch.append((h.hexdigest(), bytes(wkb),
                          json.dumps(attrs_of(header, row, keep), ensure_ascii=False)))
            nbytes += len(wkb)
            if len(batch) >= batch_rows or nbytes >= batch_bytes:
                yield header, batch
                batch, nbytes = [], 0
        del table, geoms, cols
    if batch:
        yield header, batch


def _r2_parquet(r2_value: str):
    import pyarrow.parquet as pq
    return pq.ParquetFile(R2RangeFile(r2_value), pre_buffer=False)


# ── which version, which labels ──
async def latest_version(dataset_id: str) -> tuple[int, dict] | None:
    """``(version_number, resource_mappings)`` of the newest version that
    carries an index CSV or a GeoParquet (``layer_source``), or None. Looks
    back five versions: משהב"ש plots has a GeoParquet only in an older one."""
    from sqlalchemy import select

    from app.database import async_session
    from app.models.version_index import VersionIndex
    async with async_session() as db:
        rows = (await db.execute(
            select(VersionIndex.version_number, VersionIndex.resource_mappings)
            .where(VersionIndex.tracked_dataset_id == uuid.UUID(dataset_id))
            .order_by(VersionIndex.version_number.desc()).limit(5)
        )).all()
    for vnum, mappings in rows:
        if layer_source(mappings):
            return int(vnum), mappings or {}
    return None


# ── the build ──
_build_lock = asyncio.Lock()


def is_building() -> bool:
    return _build_lock.locked()


def _match_sql(radius_m: float) -> str:
    """The parcels each feature of the batch touches.

    Reads the batch's MATERIALISED ``g`` column, never the WKT. Written as a
    subquery over ``try_geom(wkt)`` the planner inlines the function into the
    join filter and re-parses the polygon once per candidate parcel (measured:
    1,215 parses per feature in a dense city) — and a re-parsed geometry is a
    new datum every time, so PostGIS's prepared-geometry cache, which is what
    makes testing thousands of points against ONE polygon cheap, never hits."""
    p = f"public.{_qi(PARCELS_TABLE)}"
    if radius_m <= 0:
        return f"""
            SELECT f.feature_key, p.parcel_key, 0::real AS distance_m
            FROM _layer_batch f
            JOIN {p} p
              ON p.centroid OPERATOR({_X()}.&&) f.g
             AND {_X()}.ST_Intersects(f.g, p.centroid)
            WHERE f.g IS NOT NULL"""
    deg = max(radius_m, 1.0) / 90_000.0
    return f"""
        SELECT f.feature_key, p.parcel_key,
               {_X()}.ST_Distance(f.g::{_X()}.geography, p.centroid::{_X()}.geography)::real
                 AS distance_m
        FROM _layer_batch f
        JOIN {p} p
          ON p.centroid OPERATOR({_X()}.&&) {_X()}.ST_Expand(f.g, {deg})
         AND {_X()}.ST_DWithin(f.g::{_X()}.geography, p.centroid::{_X()}.geography, {radius_m})
        WHERE f.g IS NOT NULL"""


async def build(dataset_id: str, *, radius_m: float = 0.0,
                force: bool = False) -> dict:
    """Compute the crosswalk for one layer's latest version. Never raises; the
    outcome is in the returned dict and in ``over_re_layer_link_state``."""
    if _build_lock.locked():
        return {"dataset_id": dataset_id, "status": "busy",
                "note": "another layer is being built; one at a time"}
    async with _build_lock:
        try:
            return await _build(dataset_id, radius_m=radius_m, force=force)
        except Exception as e:  # noqa: BLE001 — recorded, never propagated
            logger.exception("layer links: build of %s failed", dataset_id)
            await _set_state(dataset_id, status="failed", building=None,
                             note=f"{type(e).__name__}: {e}"[:500], finished=True)
            return {"dataset_id": dataset_id, "status": "failed", "note": str(e)[:500]}


async def _set_state(dataset_id: str, *, finished: bool = False, **fields) -> None:
    """Upsert one layer's state row; ``finished`` also stamps finished_at."""
    pool = await append_store.get_pool()
    cols = list(fields)
    sets = [f"{_qi(c)} = ${i + 2}" for i, c in enumerate(cols)]
    if finished:
        sets.append("finished_at = now()")
    vals = [json.dumps(v, ensure_ascii=False) if c == "labels" and v is not None else v
            for c, v in fields.items()]
    async with pool.acquire() as conn:
        await conn.execute(
            f"INSERT INTO public.{_qi(STATE_TABLE)} (dataset_id) VALUES ($1) "
            f"ON CONFLICT (dataset_id) DO NOTHING", dataset_id)
        if sets:
            await conn.execute(
                f"UPDATE public.{_qi(STATE_TABLE)} SET {', '.join(sets)} "
                f"WHERE dataset_id = $1", dataset_id, *vals)


async def get_state(dataset_id: str | None = None) -> list[dict]:
    try:
        async with append_store.readonly_txn() as conn:
            rows = await conn.fetch(
                f"SELECT * FROM public.{_qi(STATE_TABLE)} "
                + ("WHERE dataset_id = $1 " if dataset_id else "")
                + "ORDER BY dataset_id", *([dataset_id] if dataset_id else []))
    except Exception:  # noqa: BLE001 — table not created yet
        return []
    out = []
    for r in rows:
        d = dict(r)
        if isinstance(d.get("labels"), str):
            d["labels"] = json.loads(d["labels"])
        out.append(d)
    return out


def _count(tag) -> int:
    """Rows affected, from an asyncpg command tag ("INSERT 0 412")."""
    try:
        return int(str(tag).rsplit(" ", 1)[-1])
    except (ValueError, AttributeError):
        return 0


async def _is_parquet_only(dataset_id: str) -> bool:
    from sqlalchemy import select

    from app.database import async_session
    from app.models.tracked_dataset import TrackedDataset
    from app.services.storage_client import is_parquet_only
    async with async_session() as db:
        return is_parquet_only((await db.execute(
            select(TrackedDataset.scraper_config)
            .where(TrackedDataset.id == uuid.UUID(dataset_id))
        )).scalar_one_or_none())


async def _build(dataset_id: str, *, radius_m: float, force: bool) -> dict:
    if await _is_parquet_only(dataset_id):
        # The build copies every feature of the layer into SQL.
        return {"dataset_id": dataset_id, "status": "parquet_only",
                "note": "this layer's rows are kept only as Parquet"}
    await ensure_tables()
    latest = await latest_version(dataset_id)
    if latest is None:
        await _set_state(dataset_id, status="no_index_csv", finished=True,
                         note="no recent version carries an index CSV or a GeoParquet")
        return {"dataset_id": dataset_id, "status": "no_index_csv"}
    vnum, mappings = latest
    [state] = await get_state(dataset_id) or [{}]
    if (not force and state.get("version_number") == vnum and state.get("generation")
            and state.get("with_geom")):
        return {"dataset_id": dataset_id, "status": "current", "version_number": vnum}

    gen = int(state.get("generation") or 0) + 1
    labels = {}
    try:
        labels = await column_aliases._bundle_dictionary(
            column_aliases._doc_values(mappings))
    except Exception:  # noqa: BLE001 — captions are a nicety
        logger.info("layer links: no captions for %s", dataset_id, exc_info=True)
    await _set_state(dataset_id, status="building", building=gen, features_read=0,
                     features_linked=0, links=0, note=None, finished_at=None)
    t0 = time.monotonic()
    pool = await append_store.get_pool()
    read = linked = links = batches = 0
    kind, value = layer_source(mappings)
    if kind == "parquet":
        pf = await asyncio.to_thread(_r2_parquet, value)
        srid = parquet_srid(pf.schema_arrow.metadata)
        geom_col = "wkb"
        srid_expr = f"{_X()}.ST_GeomFromWKB(wkb, {srid})"
        if srid != GEOM_SRID:
            srid_expr = f"{_X()}.ST_Transform({srid_expr}, {GEOM_SRID})"
        gen_iter = iter_parquet_batches(pf, batch_rows=BATCH_ROWS, batch_bytes=BATCH_BYTES)
    else:
        geom_col = "wkt"
        srid_expr = None     # read off the first row: the CSV says nothing
        gen_iter = iter_csv_batches(_r2_lines(value),
                                    batch_rows=BATCH_ROWS, batch_bytes=BATCH_BYTES)
    async with pool.acquire() as conn:
        await conn.execute(f"UPDATE public.{_qi(STATE_TABLE)} SET started_at = now() "
                           f"WHERE dataset_id = $1", dataset_id)
        # Rows of this generation left by a build a restart cut short: it never
        # flipped, so no reader uses them, and starting clean keeps the counts true.
        await conn.execute(f"DELETE FROM public.{_qi(FEATURES_TABLE)} "
                           f"WHERE dataset_id = $1 AND generation = $2",
                           dataset_id, gen, timeout=1800)
        await conn.execute(f"""CREATE TEMP TABLE IF NOT EXISTS _layer_batch (
                                  feature_key text, wkt text, wkb bytea,
                                  attrs text, g {_X()}.geometry)""")
        try:
            while True:
                item = await _next(gen_iter)
                if item is None:
                    break
                _header, batch = item
                read += len(batch)
                if srid_expr is None:
                    crs = classify_wkt_crs(batch[0][1])
                    if crs == "itm":
                        srid_expr = (f"{_X()}.ST_Transform(idx.try_geom(wkt, {ITM_SRID}), "
                                     f"{GEOM_SRID})")
                    elif crs == "degrees":
                        srid_expr = f"idx.try_geom(wkt, {GEOM_SRID})"
                    else:
                        raise ValueError(f"cannot tell the CRS of the geometry "
                                         f"({batch[0][1][:60]!r})")
                async with conn.transaction():
                    await conn.execute("TRUNCATE _layer_batch")
                    await conn.copy_records_to_table(
                        "_layer_batch", records=batch,
                        columns=["feature_key", geom_col, "attrs"])
                    # Parse each polygon ONCE, then drop the text: the join
                    # below must see a stored geometry (see _match_sql).
                    await conn.execute(f"UPDATE _layer_batch SET g = {srid_expr}, "
                                       f"{geom_col} = NULL", timeout=600)
                    await conn.execute("ANALYZE _layer_batch")
                    await conn.execute(f"""
                        CREATE TEMP TABLE _layer_hits ON COMMIT DROP AS
                        {_match_sql(radius_m)}""", timeout=1800)
                    # One row per feature, its parcels gathered into an array.
                    # A feature repeated in a later batch is the same content
                    # hash, so the conflict skips it rather than storing twice.
                    row = await conn.fetchrow(f"""
                        WITH h AS (
                          SELECT feature_key,
                                 array_agg(parcel_key ORDER BY parcel_key) AS parcels,
                                 array_agg(distance_m ORDER BY parcel_key) AS distances
                          FROM (SELECT feature_key, parcel_key, min(distance_m) AS distance_m
                                FROM _layer_hits GROUP BY feature_key, parcel_key) d
                          GROUP BY feature_key
                        ), ins AS (
                          INSERT INTO public.{_qi(FEATURES_TABLE)}
                              (dataset_id, generation, feature_key, attrs, parcels, distances, geom)
                          SELECT DISTINCT ON (b.feature_key) $1, $2, b.feature_key,
                                 b.attrs::jsonb, h.parcels,
                                 CASE WHEN $3 THEN h.distances END, b.g
                          FROM _layer_batch b JOIN h USING (feature_key)
                          ON CONFLICT DO NOTHING
                          RETURNING cardinality(parcels) AS n
                        )
                        SELECT count(*) AS features, coalesce(sum(n), 0) AS links FROM ins""",
                        dataset_id, gen, radius_m > 0)
                    linked += int(row["features"])
                    links += int(row["links"])
                await conn.execute(
                    f"UPDATE public.{_qi(STATE_TABLE)} SET features_read = $2, "
                    f"features_linked = $3, links = $4 WHERE dataset_id = $1",
                    dataset_id, read, linked, links)
                batches += 1
                if batches % 20 == 0:
                    logger.info("layer links: %s building, %d read, %d linked, %d links, %.0fs",
                                dataset_id, read, linked, links, time.monotonic() - t0)
        finally:
            await conn.execute("DROP TABLE IF EXISTS _layer_batch")

        # The flip: readers move to the new generation in one statement, and
        # only then is the old one removed.
        await conn.execute(
            f"""UPDATE public.{_qi(STATE_TABLE)}
                SET generation = $2, version_number = $3, building = NULL,
                    status = 'ok', labels = $4::jsonb, finished_at = now(),
                    with_geom = true,
                    duration_ms = $5
                WHERE dataset_id = $1""",
            dataset_id, gen, vnum, json.dumps(labels, ensure_ascii=False),
            int((time.monotonic() - t0) * 1000))
        await conn.execute(
            f"DELETE FROM public.{_qi(FEATURES_TABLE)} "
            f"WHERE dataset_id = $1 AND generation <> $2",
            dataset_id, gen, timeout=1800)
        table_bytes = await conn.fetchval(
            "SELECT pg_total_relation_size(to_regclass($1))", f"public.{FEATURES_TABLE}")
    invalidate_generations()
    summary = {"dataset_id": dataset_id, "status": "ok", "version_number": vnum,
               "generation": gen, "features_read": read, "features_linked": linked,
               "links": links, "duration_s": round(time.monotonic() - t0, 1),
               "table_bytes": table_bytes}
    logger.info("layer links: %s", summary)
    return summary


async def refresh_stale() -> list[dict]:
    """Rebuild every layer that was built once and has a newer version since.

    Only layers an admin built at least once are refreshed: a first build is a
    deliberate act (it is the heaviest thing this module does), a refresh of a
    layer already in use is upkeep."""
    from app.services import nadlan_layers
    out = []
    for st in await get_state():
        if not st.get("generation"):
            continue
        latest = await latest_version(st["dataset_id"])
        # A generation built before outlines were stored is rebuilt once too,
        # so the bbox read (features_in_bbox) has geometry to answer with.
        if latest and (latest[0] != st.get("version_number") or not st.get("with_geom")):
            out.append(await build(st["dataset_id"],
                                   radius_m=nadlan_layers.radius_for_dataset(st["dataset_id"])))
    return out


def autobuild_ids() -> list[str]:
    return [d.strip() for d in (settings.nadlan_layer_links_autobuild or "").split(",")
            if d.strip()]


async def build_pending() -> dict | None:
    """The first build of the next layer listed in
    ``settings.nadlan_layer_links_autobuild`` that has none yet — one per call.

    A layer whose build failed is left alone (its note says why; an admin
    rebuilds it with ``force``), and so is everything after it: the list is an
    order, and the next layer is the larger one. A layer with nothing to read
    (no index CSV, no GeoParquet) is passed over instead — nothing was
    attempted, so nothing says the next one is risky — and looked at again on
    the next tick, since a newer version may carry one. A layer whose
    build a restart cut short reads as ``building`` with no generation, and is
    built again."""
    from app.services import nadlan_layers
    states = {s["dataset_id"]: s for s in await get_state()}
    for ds in autobuild_ids():
        st = states.get(ds) or {}
        if st.get("generation"):
            continue
        if st.get("status") == "no_index_csv" and await latest_version(ds) is None:
            continue     # still nothing to read; a later version may bring it
        if st.get("status") == "failed":
            return None
        return await build(ds, radius_m=nadlan_layers.radius_for_dataset(ds))
    return None


# ── reading the crosswalk ──
_GEN_TTL = 60.0
_gen_cache: tuple[float, dict[str, dict]] | None = None


def invalidate_generations() -> None:
    global _gen_cache
    _gen_cache = None


async def current_generations() -> dict[str, dict]:
    """``{dataset_id: state}`` for every layer with a completed generation.

    Cached for a minute: a catalog call asks once per cube, and the answer only
    changes when a build finishes (which invalidates it in this process)."""
    global _gen_cache
    if _gen_cache and time.monotonic() - _gen_cache[0] < _GEN_TTL:
        return _gen_cache[1]
    gens = {s["dataset_id"]: s for s in await get_state() if s.get("generation")}
    _gen_cache = (time.monotonic(), gens)
    return gens


#: Most features one bbox call returns; ``offset`` pages past it.
MAX_BBOX_FEATURES = 2_000


async def features_in_bbox(dataset_id: str, box: tuple[float, float, float, float],
                           *, limit: int = 500, offset: int = 0) -> dict | None:
    """The layer's features whose outline meets ``box`` (WGS84 min_lon, min_lat,
    max_lon, max_lat), as GeoJSON features with their attributes.

    Only features that touch at least one parcel are stored (see the module
    docstring), so this is the layer as the property index sees it, not the
    whole national layer. None when the layer has no completed generation;
    ``with_geom`` false when it was built before outlines were kept."""
    st = (await current_generations()).get(dataset_id)
    if not st:
        return None
    if not st.get("with_geom"):
        return {"features": [], "with_geom": False, "state": st}
    limit = max(1, min(int(limit), MAX_BBOX_FEATURES))
    offset = max(0, int(offset))
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            f"""SELECT feature_key, attrs::text AS attrs,
                       {_X()}.ST_AsGeoJSON(geom, 7) AS g,
                       round(({_X()}.ST_Area({_X()}.ST_Transform(geom, {ITM_SRID})))::numeric, 1)
                           AS area_m2
                FROM public.{_qi(FEATURES_TABLE)}
                WHERE dataset_id = $1 AND generation = $2
                  AND geom OPERATOR({_X()}.&&) {_X()}.ST_MakeEnvelope($3, $4, $5, $6, {GEOM_SRID})
                  AND {_X()}.ST_Intersects(geom, {_X()}.ST_MakeEnvelope($3, $4, $5, $6, {GEOM_SRID}))
                ORDER BY feature_key
                LIMIT $7 OFFSET $8""",
            dataset_id, int(st["generation"]), *box, limit + 1, offset, timeout=20)
    more = len(rows) > limit
    feats = []
    for r in rows[:limit]:
        props = json.loads(r["attrs"])
        # The source's own shape_area is dropped as noise at build time, so the
        # area is measured here, on the stored outline in ITM (EPSG:2039), in m².
        # A key the layer itself publishes is never overwritten.
        if r.get("area_m2") is not None:
            props.setdefault("area_m2", float(r["area_m2"]))
        feats.append({"type": "Feature", "id": r["feature_key"],
                      "geometry": json.loads(r["g"]) if r["g"] else None,
                      "properties": props})
    return {"features": feats, "with_geom": True, "more": more, "state": st}


# ── vector tiles ────────────────────────────────────────────────────────────

#: Tiles are served from this zoom up. A z11 tile over Gush Dan holds >100,000
#: outlines; ordering them by size would read every one. Lower zooms need a
#: stored area column and a partial index first.
TILE_MIN_ZOOM = 12
#: Most outlines one tile carries; the largest are kept, and a tile that hit the
#: cap also carries the one-point layer ``_over`` with ``capped=1``.
TILE_MAX_FEATURES = 2500
TILE_PROP_CHARS = 120
#: Attribute keys a tile carries, per cube. Only layers listed here have tiles.
TILE_PROPS: dict[str, tuple[str, ...]] = {
    "taba_plots": ("kvuz_yeud", "kodyeud", "targumyeud", "kvuz_trg", "migrash",
                   "tochnit", "mig_id", "kodishuv"),
}


def tile_params(z: int) -> tuple[float, float]:
    """(min outline size in deg², simplify tolerance in deg) for zoom ``z``.

    An outline whose box is under 2 px of a 256 px tile on each side is dropped
    (at z12 that is ~75 m, at z16 ~5 m); the rest is simplified to 1 px of a
    1024 px tile. Measured on 2026-12-21: with the first values (1 px, 1/4096)
    a Tel Aviv z13 tile took 6-10 s, almost all of it in projecting and
    encoding thousands of outlines nobody could tell apart at that zoom."""
    tile_deg = 360.0 / (2 ** z)
    return (tile_deg / 128) ** 2, tile_deg / 1024


def tile_sql(props: tuple[str, ...]) -> str:
    """One tile as MVT. $1 dataset, $2 generation, $3 z, $4 x, $5 y, $6 cap,
    $7 min box area (deg²), $8 simplify tolerance (deg). The ``&&`` probe uses the
    GiST index in 4326; ST_AsMVTGeom then clips and snaps in 3857."""
    x = _X()
    cols = "".join(f", left(s.attrs->>'{p}', {TILE_PROP_CHARS}) AS {_qi(p)}" for p in props)
    return (
        f"WITH b AS (SELECT {x}.ST_TileEnvelope($3, $4, $5) AS e), "
        f"cand AS (SELECT f.geom, f.attrs, "
        f"({x}.ST_XMax(f.geom) - {x}.ST_XMin(f.geom)) * ({x}.ST_YMax(f.geom) - {x}.ST_YMin(f.geom)) AS a "
        f"FROM public.{_qi(FEATURES_TABLE)} f, b "
        f"WHERE f.dataset_id = $1 AND f.generation = $2 "
        f"AND f.geom OPERATOR({x}.&&) {x}.ST_Transform(b.e, {GEOM_SRID})), "
        f"sel AS (SELECT * FROM cand WHERE a >= $7 ORDER BY a DESC LIMIT $6), "
        f"n AS (SELECT count(*) AS c FROM sel), "
        f"q AS (SELECT {x}.ST_AsMVTGeom({x}.ST_Transform({x}.ST_Simplify(s.geom, $8, true), 3857), "
        f"b.e, 4096, 64, true) AS g{cols} FROM sel s, b), "
        f"m AS (SELECT {x}.ST_AsMVTGeom({x}.ST_Centroid(b.e), b.e) AS g, 1 AS capped "
        f"FROM b, n WHERE n.c >= $6) "
        f"SELECT (SELECT coalesce({x}.ST_AsMVT(q.*, 'f', 4096, 'g'), ''::bytea) FROM q "
        f"WHERE q.g IS NOT NULL) || "
        f"(SELECT coalesce({x}.ST_AsMVT(m.*, '_over', 4096, 'g'), ''::bytea) FROM m)"
    )


async def tile_mvt(cube_id: str, dataset_id: str, z: int, x: int, y: int,
                   *, timeout_ms: int = 8000) -> bytes | None:
    """The tile as MVT bytes (empty when nothing falls in it); None when the
    layer has no completed generation with outlines."""
    t0 = time.monotonic()
    props = TILE_PROPS[cube_id]
    st = (await current_generations()).get(dataset_id)
    if not st or not st.get("with_geom"):
        return None
    min_area, tol = tile_params(z)
    pool = await append_store.get_readonly_pool()
    async with pool.acquire() as conn:
        async with conn.transaction(readonly=True):
            await conn.execute(f"SET LOCAL statement_timeout = {int(timeout_ms)}")
            body = await conn.fetchval(tile_sql(props), dataset_id, int(st["generation"]),
                                       z, x, y, TILE_MAX_FEATURES, min_area, tol)
    ms = (time.monotonic() - t0) * 1000
    if ms > 2000:
        logger.info("nadlan tile %s z%d/%d/%d took %.0f ms", cube_id, z, x, y, ms)
    return bytes(body or b"")
