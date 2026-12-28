"""Index-CSV → NEON mirror: the memory-bounded loader primitive.

Every scraper/govmap version carries one "נתוני הסורק" CSV on R2 — the index of
that version (GovMap feature tables including ``geometry_wkt``; FOI responses
including the ``attachment_filename``/``attachment_url`` file index). This module
loads ONE such CSV into ONE queryable table in the ``idx`` schema of the append
DB, so the /data SQL console can search *inside* the collections.

Implements stages 0–1 of docs/neon-index-pilot/README.md §10: the loader, the
eligibility rule, the version-landed trigger and the sync driver. The staged
rollout itself (§10.4) is driven from the admin endpoint, not from here.

Design decisions, all settled in the pilot (§10.1):

* **Incremental append.** A sync inserts only the rows the table does not
  already hold, identified by ``_row_hash`` (md5 over the source columns, the
  same expression ``public.append_*`` uses). The first load of a table — and any
  load whose CSV column SET changed — still rebuilds it from scratch; every load
  after that writes the delta and nothing else.

  This replaced a full REPLACE-on-every-sync. The rewrite was the dominant cost
  of a refresh and it grew with the table, not with the change: הסדרים מותנים
  משטרה is a 244 MB CSV that gains ~45 rows a week, so replacing it rewrote
  ~170 MB of relation (plus its indexes, plus the WAL and the Neon history
  behind it) to record 45 rows. The CSV still has to be streamed in full — R2
  holds a whole snapshot per version, so there is nothing smaller to read — but
  it lands in a staging table that is diffed away, and only the delta is
  written durably.

  What this trades: the table now accumulates every row ever seen instead of
  mirroring the latest version. A row deleted at the source stays, with the
  ``_first_seen`` timestamp of when it arrived. For a version tracker that is
  the more useful shape — and it is what ``storage_mode='append_only'`` datasets
  have always done in ``public.append_*``. Set ``INDEX_MIRROR_INCREMENTAL=false``
  to go back to replace-on-every-sync.

  One consequence worth knowing: identical rows are identical hashes, so a row
  the source ADDS a second copy of is not recorded twice. Duplicates present in
  the same CSV are preserved (the diff is against the live table, not within the
  batch); a duplicate that arrives in a LATER version is not.
* **Every column is ``text``.** These CSVs have no reliable declared types, and
  the console lets users cast. Postgres TOAST-compresses the big geometry cells
  well enough that a table typically lands SMALLER than its source CSV (0.70x
  measured across 310 datasets).
* **Constant memory.** The object streams to a temp file, the CSV is parsed
  incrementally, and rows go out in fixed batches via ``COPY``. Nothing here ever
  holds the whole file — the largest index CSV in the corpus is 3.58 GB and the
  dyno has 512 MB.
* **Atomic swap.** Rows land in a staging table; a single transaction drops the
  old table and renames staging into place, so readers see either the previous
  version or the new one, never a partial load.
"""
from __future__ import annotations

import csv
import hashlib
import logging
import os
import re
import tempfile

from urllib.parse import urlsplit

from app.config import settings
from app.services import append_store, postgis_schema
from app.services.storage_client import is_storage_value, storage_client

logger = logging.getLogger(__name__)

SCHEMA = "idx"

# Postgres clips identifiers at this many BYTES — and Hebrew is 2 per letter.
_MAX_IDENT_BYTES = 63

# The one resource every scraper/govmap version carries: its index CSV.
CSV_RESOURCE_KEY = "נתוני הסורק"

# Source types whose versions carry an index CSV worth mirroring.
ELIGIBLE_SOURCE_TYPES = ("scraper", "govmap")

# Scraper kinds excluded because their index CSV DUPLICATES a table we already
# mirror properly elsewhere — mirroring it again would put two copies of the
# same facts in the /data console and make them disagree as one goes stale.
#
#   "knesset" = the per-committee protocol datasets (knesset-committee-single-*,
#   1,921 of them). Their index is protocol metadata, which the `knesset` schema
#   already holds in its 48 ODATA tables (KNS_CommitteeSession & friends) —
#   synced directly from the Knesset's own API, so that copy is both richer and
#   fresher. NOTE the MMM datasets (kind "knesset_mmm") are a separate source and
#   stay eligible.
EXCLUDED_SCRAPER_KINDS = frozenset({"knesset"})

STATE_TABLE = "_sync_state"

# ── the loader's own columns ─────────────────────────────────────────────────
# `_row_hash` is the row's identity (md5 over the source columns) and carries a
# plain btree index; the incremental path anti-joins against it. NOT a UNIQUE
# index on purpose: a source CSV that legitimately repeats a row would fail the
# index build, and losing the whole table to that is a far worse outcome than
# holding the duplicate.
#
# `_first_seen` is when the row first reached us — the only thing an accumulating
# table cannot reconstruct afterwards, and what lets the console ask "what is new
# since last month" without diffing R2 objects by hand.
HASH_COLUMN = "_row_hash"
FIRST_SEEN_COLUMN = "_first_seen"
# `_last_seen` is when a row stopped being in the source's snapshot: set by the
# incremental sync for every open row the new CSV does not carry, cleared again
# if the row comes back. NULL = in the latest snapshot. It is what lets the
# catalogue, the map, /features and the analysis engine read the CURRENT layer
# (current.<table>, app/services/current_views.py) while the table keeps every
# row ever seen. Without it a layer whose rows change between versions stacked
# up: GovMap renumbers objectId on every load, so the bus stops (layer 20) held
# 173,755 rows for ~35,000 stops after eight loads.
LAST_SEEN_COLUMN = "_last_seen"
#: A snapshot smaller than this share of the open rows closes nothing: far more
#: likely a truncated download or a partial scrape than half a layer removed.
MIN_SNAPSHOT_FRACTION = 0.5

# Source columns the loader drops rather than lets collide with its own. `_id`
# was already excluded (it is CKAN's, and meaningless once mirrored); the other
# two would silently shadow the columns this module writes.
SYSTEM_COLUMNS = frozenset({"_id", HASH_COLUMN, FIRST_SEEN_COLUMN, LAST_SEEN_COLUMN})

# Process-local cache of the checkpoint read — see loaded_versions(). None =
# not read yet / invalidated. Every writer of STATE_TABLE that can change what
# loaded_versions() returns clears it (_record, purge_ineligible,
# retry_deferred).
_loaded_versions_cache: dict[str, int] | None = None

# ── PostGIS geometry column ──────────────────────────────────────────────────
# Optional, behind settings.index_mirror_postgis_enabled. GovMap index CSVs carry
# the feature geometry as WKT text in `geometry_wkt`; with the extension present
# we also materialise it as a real geometry plus a GiST index, which is what lets
# /data run ST_Intersects / ST_DWithin instead of only matching the text.
#
# The extension lives in its OWN schema so its ~1,000 functions and
# spatial_ref_sys stay out of the console's autocomplete. That isolation is
# exactly why every reference below is schema-qualified: the worker's connection
# carries no search_path at all (it addresses everything as idx."table"), so a
# bare `geometry` or `ST_GeomFromText` raises 42704 — measured, not assumed.
# The schema is NOT a constant: xhostd moves PostGIS from `extensions` to
# `postgis`, so it is read from pg_extension (app/services/postgis_schema.py)
# and asked for each time a statement is built.
WKT_COLUMN = "geometry_wkt"
GEOM_COLUMN = "geom"
# Everything the scraper has written since 2026-07-08 is WGS84 lon/lat. Layers
# last scraped before that still hold ITM 6991 metres — the sniff below tells
# the two apart, and _ensure_degrees REPROJECTS the old ones so that every
# mirrored layer answers in the same frame regardless of when it was scraped.
GEOM_SRID = 4326
# The frame those pre-2026-07-08 layers are in. EPSG:6991 (IG05/12) is the
# scraper's canonical ITM — never 2039, which differs only in datum realisation
# and would put every converted layer ~0.4 mm off for no reason.
#
# ST_Transform does the datum shift properly. What must NEVER happen is the
# other thing: declaring ITM metres as 4326 and calling it converted, which
# yields geometry that is wrong but looks valid. That is why this path is a
# transform and not a relabel, and why an unparseable row is left alone rather
# than guessed at.
ITM_SRID = 6991

_WKT_FIRST_NUMBER = re.compile(r"-?\d+(?:\.\d+)?")


#: Rows read when the first sample is neither degrees nor ITM (see _wkt_crs).
WIDE_SAMPLE = 200


def classify_wkt_crs(sample: str | None) -> str:
    """Classify one WKT sample as ``"degrees"``, ``"itm"`` or ``"unknown"``.

    Reads the first coordinate — for ``POLYGON((34.78 32.08, …))`` that is the
    X, i.e. the longitude — and decides by magnitude. Israel spans roughly
    34.2–35.9°E in WGS84 and 120,000–320,000 m easting in ITM, so the two ranges
    are three orders of magnitude apart and cannot be confused.

    Deliberately conservative: anything that is neither is ``"unknown"``, and
    the caller skips the geometry column rather than guessing. A census of all
    235 mirrored geometry tables on 2026-07-23 found 232 degrees, 3 itm, 0
    unknown (docs/neon-postgis/README.md §5 stage 0).
    """
    if not sample:
        return "unknown"
    m = _WKT_FIRST_NUMBER.search(sample)
    if not m:
        return "unknown"
    try:
        x = float(m.group(0))
    except ValueError:  # pragma: no cover — the regex cannot produce this
        return "unknown"
    if 33.0 <= x <= 37.0:
        return "degrees"
    if 100_000.0 <= x <= 400_000.0:
        return "itm"
    return "unknown"

# How many times a dataset may be attempted before it is deferred instead of
# retried. The point is not transient-error tolerance — it is that an OOM kills
# the process before any error can be recorded, so without a counter claimed
# BEFORE the load the same dataset is picked again every tick, forever. That is
# precisely the crash loop of §10.9.
MAX_ATTEMPTS = 3

# A COPY batch is bounded by BOTH row count and payload bytes, whichever trips
# first. Rows alone are not a memory bound: the pilot used 20k rows/batch on an
# unconstrained machine, but the largest layer in the corpus averages ~11 KB per
# row (3.58 GB over 329,182 rows), so 20k of those rows is ~220 MB in flight —
# and the dyno has 512 MB. Wide geometry rows therefore flush on the byte limit
# and narrow rows on the row limit.
COPY_BATCH_ROWS = 20_000
# 16 MB, not 32: measured on the production dyno, a mirror tick pushed RSS to
# 427 MB against a 512 MB limit and a <400 MB acceptance target. Python str
# overhead plus asyncpg's encoding buffer make the real cost several times the
# nominal text size, so the batch budget has to be well under the headroom.
COPY_BATCH_BYTES = 16 * 1024 * 1024

# A single CSV cell can be enormous: one real dataset ("אינטרסים של מקורות") is
# 4 rows / 34 MB because each cell is a whole polygon. Python's default cap is
# 128 KB. Matches app/api/worker.py.
csv.field_size_limit(10**8)


def table_name(ds) -> str:
    """Stable, unique, ASCII table name for a dataset's index table.

    ``<sanitized ckan_name>_<id8>`` — the id suffix keeps two datasets that share
    a ckan_name apart. Clipped to Postgres' 63-byte identifier limit."""
    base = re.sub(r"[^a-z0-9_]+", "_", (ds.ckan_name or "").lower()).strip("_") or "ds"
    sid = str(ds.id).replace("-", "")[:8]
    return f"{base}"[:54].rstrip("_") + f"_{sid}"


def _qi(name: str) -> str:
    return append_store._qi(name)


def _qt(table: str, schema: str = SCHEMA) -> str:
    return f"{_qi(schema)}.{_qi(table)}"


def _try_geom() -> str:
    """``idx.try_geom`` — always, whoever is calling.

    The geometry helpers below take a ``schema`` so they can also build ``geom``
    on ``public.append_*``. This one function must NOT follow it: it is created
    once, in ``idx``, and exists nowhere else. Writing it as ``_qt('try_geom')``
    inside a schema-aware helper reads as correct and silently becomes
    ``public.try_geom`` the moment a non-idx caller arrives — every geometry
    step then fails with 42883, and since these helpers never raise, it fails
    *quietly* and the column is simply never built.
    """
    return _qt("try_geom", SCHEMA)


def _staging_name(table: str) -> str:
    """Staging table name that stays inside the 63-byte identifier budget."""
    return append_store.clip_ident_bytes(table, 63 - len("__stg")) + "__stg"


def _index_name(table: str, suffix: str) -> str:
    """Index name for ``table``, inside the 63-byte identifier budget.

    Clipping alone is not enough, and the reason is a real (soft) failure that
    was already in the geometry path before the hash index joined it: index
    names share the relation namespace with TABLES, and a 63-byte table name
    clips to exactly the same prefix as its ``__stg`` staging twin —
    ``<table[:54]>_geom_gix`` for both. So the second sync of such a layer tried
    to CREATE an index on staging under the name the LIVE table's index already
    held, and lost its geometry to "relation already exists" every time.

    An md5 of the FULL name is what keeps the two apart once clipping starts
    discarding the bytes that distinguish them. Short names — the common case —
    are untouched, so existing indexes keep their names."""
    plain = f"{table}_{suffix}"
    if len(plain.encode("utf-8")) <= _MAX_IDENT_BYTES:
        return plain
    h = hashlib.md5(table.encode("utf-8")).hexdigest()[:8]
    head = append_store.clip_ident_bytes(
        table, _MAX_IDENT_BYTES - len(suffix) - len(h) - 2)
    return f"{head}_{h}_{suffix}"


def _hash_index_name(table: str) -> str:
    """btree index name for ``_row_hash``, inside the 63-byte budget."""
    return _index_name(table, "hash_ix")


def _hash_expr(columns: list[str], alias: str = "", *, as_uuid: bool = False) -> str:
    """SQL expression for a row's identity, over ``columns`` in the given order.

    Delegates to append_store so ``idx`` and ``public.append_*`` hash a row the
    same way — one definition of "the same row", not two that drift.

    ORDER IS PART OF THE IDENTITY. Every caller must pass the LIVE table's
    column order, not the CSV's: the two can differ (a source that reorders its
    columns without changing them), and hashing in CSV order would make every
    existing row look new.

    ``as_uuid`` must match the target column (append_store.hash_column_is_uuid):
    a table built before the compact hash keeps text until it is converted."""
    return append_store._content_hash_expr(columns, alias, as_uuid=as_uuid)


async def _hash_is_uuid(conn, table: str, schema: str = SCHEMA) -> bool:
    return await append_store.hash_column_is_uuid(conn, table, HASH_COLUMN, schema)


async def _live_columns(conn, table: str, schema: str = SCHEMA) -> list[str] | None:
    """Column names of ``idx.<table>`` in ordinal order, or None if it does not
    exist yet."""
    rows = await conn.fetch(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position",
        schema, table)
    return [r["column_name"] for r in rows] or None


def _source_columns(live: list[str]) -> list[str]:
    """The source columns of a live table — everything this module did not add
    itself."""
    return [c for c in live if c not in SYSTEM_COLUMNS and c != GEOM_COLUMN]


def _can_append(live: list[str] | None, columns: list[str]) -> bool:
    """Whether this table can take an incremental append of a CSV with
    ``columns``, or has to be rebuilt.

    Three ways to end up rebuilding, all of them correct:

    * **no table yet** — nothing to append to;
    * **no ``_row_hash``** — mirrored before this mode existed, so there is no
      identity to diff against. The rebuild is free: it replaces a load that
      would have happened anyway, and every sync after it is incremental;
    * **the column SET changed** — the hash is computed over the source columns,
      so a different set is a different identity and EVERY row would read as new.
      Rebuilding is both cheaper and more honest than doubling the table.

    Column ORDER changing is fine and does not force a rebuild: the loader hashes
    in the live table's order on both sides."""
    if not settings.index_mirror_incremental or not live:
        return False
    if HASH_COLUMN not in live:
        return False
    return set(_source_columns(live)) == set(columns)


def _readonly_role() -> str | None:
    """Username of the public consoles' least-privilege role, from
    APPEND_READONLY_DATABASE_URL. The console can only read ``idx`` if that role
    is granted USAGE + SELECT on it, and the schema is created at RUNTIME (so
    scripts/create_append_readonly_role.sql can't have covered it). Returns None
    when the role isn't configured — then the consoles are on the read/write
    role anyway and no grant is needed."""
    raw = (settings.append_readonly_database_url or "").strip()
    if not raw:
        return None
    user = urlsplit(raw).username
    return user or None


async def ensure_schema(conn) -> None:
    """Create the ``idx`` schema and make it readable by the console role.

    Idempotent. The GRANTs matter as much as the CREATE: without them the /data
    console authenticates as the read-only role and would see the schema as
    non-existent. ALTER DEFAULT PRIVILEGES covers every table a later sync
    creates, so a newly mirrored dataset is queryable immediately."""
    await conn.execute(f"CREATE SCHEMA IF NOT EXISTS {_qi(SCHEMA)}")
    # Row-tolerant WKT parser. ST_GeomFromText aborts the whole statement on the
    # first unparseable value, which cost a 12,309-feature layer its entire
    # geometry because GovMap emitted a handful of degenerate rings (three
    # points, first == last — a line wearing a polygon's name). Source data
    # quality is not something we can fix, and losing a whole layer to it is the
    # wrong trade. Bad rows become NULL and are COUNTED by the caller, so the
    # gap is reported rather than silent.
    try:
        await conn.execute(f"""
            CREATE OR REPLACE FUNCTION {_try_geom()}(w text, srid int)
            RETURNS {postgis_schema.qschema()}.geometry
            LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $fn$
            BEGIN
                RETURN {postgis_schema.qschema()}.ST_GeomFromText(w, srid);
            EXCEPTION WHEN others THEN
                RETURN NULL;
            END $fn$
        """)
    except Exception:  # noqa: BLE001 — PostGIS absent ⇒ the geom step is off anyway
        logger.debug("idx: try_geom not created (PostGIS missing?)", exc_info=True)
    role = _readonly_role()
    if not role:
        return
    r = _qi(role)
    try:
        await conn.execute(f"GRANT USAGE ON SCHEMA {_qi(SCHEMA)} TO {r}")
        await conn.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {_qi(SCHEMA)} TO {r}")
        await conn.execute(
            f"ALTER DEFAULT PRIVILEGES IN SCHEMA {_qi(SCHEMA)} "
            f"GRANT SELECT ON TABLES TO {r}")
    except Exception:  # noqa: BLE001 — a missing role must not break the sync
        logger.warning("idx: could not grant read access to %r (console may not "
                       "see idx tables)", role, exc_info=True)


async def _ensure_state_table(conn) -> None:
    """Checkpoint table: which dataset is mirrored at which version.

    This is what makes the trigger cheap and the backfill resumable — the
    scheduler compares ``version_number`` here against version_index and does
    nothing at all when they match (the common case: GovMap polls every 90 days
    and only ~916 new versions have ever landed corpus-wide)."""
    await conn.execute(f"""
        CREATE TABLE IF NOT EXISTS {_qt(STATE_TABLE)} (
            dataset_id      uuid PRIMARY KEY,
            table_name      text NOT NULL,
            version_number  integer NOT NULL,
            rows            bigint,
            synced_at       timestamptz NOT NULL DEFAULT now(),
            error           text
        )
    """)
    # Added after the first deploy: `deferred` marks a dataset we deliberately
    # are NOT mirroring here (too large for this dyno, or it failed repeatedly),
    # and `attempts` is what stops a crash loop. Both are treated as "settled"
    # by loaded_versions so the driver stops re-offering them.
    for ddl in (
        f"ALTER TABLE {_qt(STATE_TABLE)} ADD COLUMN IF NOT EXISTS deferred text",
        f"ALTER TABLE {_qt(STATE_TABLE)} ADD COLUMN IF NOT EXISTS csv_bytes bigint",
        f"ALTER TABLE {_qt(STATE_TABLE)} ADD COLUMN IF NOT EXISTS attempts integer NOT NULL DEFAULT 0",
        # Geometry coverage. Without these two, a corpus where PostGIS was on
        # for some syncs and off for others looks identical to one where it is
        # on everywhere — every sync rebuilds its table, so the column comes and
        # goes silently. `postgis_rows` is how many geometries the LAST sync
        # converted (NULL = none built); `postgis_note` is why, when it did not.
        f"ALTER TABLE {_qt(STATE_TABLE)} ADD COLUMN IF NOT EXISTS postgis_rows bigint",
        f"ALTER TABLE {_qt(STATE_TABLE)} ADD COLUMN IF NOT EXISTS postgis_note text",
    ):
        await conn.execute(ddl)


def index_csv_value(mappings: dict | None) -> str | None:
    """The ``r2:``-marked index CSV of a version, or None if it has none."""
    v = (mappings or {}).get(CSV_RESOURCE_KEY)
    return v if (v and is_storage_value(v)) else None


def _is_truthy_flag(value) -> bool:
    """True for a JSONB-``astext`` boolean that reads true ('true'), and for a
    real ``bool`` — so this works whether ``archive_neon`` arrives as a labelled
    text column or off an ORM object's dict."""
    if value is True:
        return True
    return str(value).strip().lower() == "true"


def dataset_is_index_mirror_eligible(ds) -> bool:
    """Whether this dataset's index CSV should be mirrored into ``idx``.

    Scraper/govmap sources only: they are the ones whose versions carry a
    "נתוני הסורק" CSV.

    A dataset is EXCLUDED when its rows already land in a proper NEON table
    somewhere else — mirroring the same facts into ``idx`` would put two copies
    in the /data console that drift apart as one goes stale:

    * **CKAN** and any **archive_neon scraper** stream every row into the
      ``public.append_…`` table via the dual-write. The archive_neon scrapers
      (registries / munidata / servicescompass / emun) are the trap: they pass
      the scraper source-type check, so before this they were mirrored too — an
      idx copy that held only the latest version while the append table
      accumulated all of them (emun: 989 vs 1006). Keying on the flag itself,
      not a hand-maintained kind list, means a future archive_neon source is
      excluded automatically.
    * **EXCLUDED_SCRAPER_KINDS** have a richer copy in another schema (knesset →
      the ``knesset`` ODATA tables).

    Whether a given VERSION actually has the CSV is checked separately
    (index_csv_value) — a dataset can be eligible but not yet have a version to
    mirror."""
    if (getattr(ds, "status", None) or "") not in ("active", "pending"):
        return False
    if (getattr(ds, "source_type", None) or "") not in ELIGIBLE_SOURCE_TYPES:
        return False
    if (getattr(ds, "kind", None) or "") in EXCLUDED_SCRAPER_KINDS:
        return False
    if _is_truthy_flag(getattr(ds, "archive_neon", None)):
        return False
    # Rows kept only as Parquet on R2 (storage_client.is_parquet_only): no SQL
    # copy of any kind, this mirror included.
    if _is_truthy_flag(getattr(ds, "parquet_only", None)):
        return False
    return True


def _iter_batches(path: str, columns: list[str], keep: list[int]):
    """Yield lists of positional row tuples, bounded by rows AND bytes.

    Flushes at ``COPY_BATCH_ROWS`` rows or ``COPY_BATCH_BYTES`` of accumulated
    cell text, whichever comes first — so peak memory stays flat whether the
    table is 40 narrow columns or one 10 KB geometry blob per row.

    Rows are normalised to exactly ``len(columns)`` values: short rows (a ragged
    CSV) are padded with None, long ones truncated, so COPY never rejects a row
    for arity. Each batch is dropped by the caller before the next is built."""
    with open(path, "r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.reader(fh)
        next(reader, None)  # header already consumed by the caller
        batch: list[tuple] = []
        nbytes = 0
        for row in reader:
            rec = tuple(row[i] if i < len(row) else None for i in keep)
            batch.append(rec)
            # len() on str is character count, close enough as a size proxy and
            # far cheaper than encoding every cell just to measure it.
            nbytes += sum(len(v) for v in rec if v is not None)
            if len(batch) >= COPY_BATCH_ROWS or nbytes >= COPY_BATCH_BYTES:
                yield batch
                batch = []
                nbytes = 0
        if batch:
            yield batch


def _geom_index_name(table: str) -> str:
    """GiST index name for ``table``, inside the 63-byte identifier budget."""
    return _index_name(table, "geom_gix")


# Whether the append DB actually has PostGIS, and whether it knows EPSG:6991.
# Neither can change under a running process (an extension install is a deploy
# event), so both are read once and cached. None = not asked yet.
_postgis_present: bool | None = None
_srid_present: dict[int, bool] = {}


async def _postgis_available(conn) -> bool:
    """Is the PostGIS extension installed on this database?

    The SETTING says whether we want geometry; this says whether the database
    can give it. Keeping them separate is what lets the setting default to ON:
    a database without the extension degrades to exactly the old behaviour
    (content mirrored, no geom, reason recorded) instead of erroring once per
    table per tick."""
    global _postgis_present
    if _postgis_present is None:
        try:
            _postgis_present = bool(await conn.fetchval(
                "SELECT true FROM pg_extension WHERE extname = 'postgis'"))
        except Exception:  # noqa: BLE001 — treat an unreadable catalog as absent
            logger.debug("idx: could not probe for PostGIS", exc_info=True)
            return False
        if not _postgis_present:
            logger.info("idx: PostGIS is not installed on the append DB — "
                        "mirroring content only. Install it with: "
                        "CREATE SCHEMA IF NOT EXISTS %s; "
                        "CREATE EXTENSION postgis SCHEMA %s;",
                        postgis_schema.schema(), postgis_schema.schema())
    return _postgis_present


async def _srid_available(conn, srid: int) -> bool:
    """Does spatial_ref_sys carry ``srid``? EPSG:6991 was added to the EPSG
    registry late enough that an old PostGIS build can lack it, and ST_Transform
    against a missing SRID aborts the statement."""
    if srid not in _srid_present:
        try:
            _srid_present[srid] = bool(await conn.fetchval(
                f"SELECT true FROM {postgis_schema.qschema()}.spatial_ref_sys "
                f"WHERE srid = $1", srid))
        except Exception:  # noqa: BLE001
            logger.debug("idx: could not probe spatial_ref_sys", exc_info=True)
            return False
    return _srid_present[srid]


async def _geom_enabled(conn) -> bool:
    """Wanted (setting) AND possible (extension present)."""
    if not settings.index_mirror_postgis_enabled:
        return False
    return await _postgis_available(conn)


async def _wkt_crs(conn, table: str, where: str, schema: str = SCHEMA) -> str:
    """Classify ``table``'s geometry_wkt from ONE truncated sample row.

    Truncated on purpose: the full value is a TOASTed multi-megabyte polygon on
    the layers where this matters, and expanding one to read its first number
    cost 46 seconds in the pilot."""
    wkt = _qi(WKT_COLUMN)
    sample = await conn.fetchval(
        f"SELECT substring({wkt} from 1 for 120) FROM {_qt(table, schema)} "
        f"WHERE {where} LIMIT 1")
    if sample is None:
        return "empty"
    crs = classify_wkt_crs(sample)
    if crs != "unknown":
        return crs
    # A layer whose features reach beyond Israel — the GSI earthquake
    # catalogue's first row may lie off Crete or in Turkey — is still degrees.
    # Only then is a wider sample read (unknown is rare: 0 of 235 layers in the
    # census), so the large polygon layers keep their single read. Degrees if
    # some row lies in Israel's range and none in ITM's; mixed stays unknown.
    rows = await conn.fetch(
        f"SELECT substring({wkt} from 1 for 120) AS s FROM {_qt(table, schema)} "
        f"WHERE {where} LIMIT {WIDE_SAMPLE}")
    seen = {classify_wkt_crs(r["s"]) for r in rows or []}
    if "degrees" in seen and "itm" not in seen:
        return "degrees"
    return "unknown"


async def _ensure_degrees(conn, table: str, schema: str = SCHEMA) -> tuple[str, dict]:
    """Bring ``table``'s ``geometry_wkt`` to EPSG:4326, reprojecting if needed.

    This is what makes a mirrored layer behave the same whenever it was scraped.
    The scraper switched its published geometry from ITM 6991 to WGS84 on
    2026-07-08, and that switch was not retroactive: a layer last scraped before
    it still holds metres in the same column a newer layer holds degrees in. The
    console's map draws that column directly, so an ITM-era layer landed in the
    Gulf of Guinea; the geometry step used to refuse the table outright and wait
    for a re-scrape, which for GovMap means up to 90 days.

    So convert instead — properly, via ``ST_Transform`` from 6991, which applies
    the datum shift. A row whose WKT will not parse is LEFT AS IT WAS: it is the
    same row the geometry step cannot convert either, so it ends up with a NULL
    ``geom`` on both paths and nothing is silently mislabelled.

    ``_row_hash`` is recomputed when the table carries one — the hash is taken
    over the source columns, and geometry_wkt is one of them, so rewriting it
    without rehashing would make every row of the next sync read as new and
    double the table.

    Returns ``(crs, note)`` where crs is the frame the column is in AFTERWARDS:
    ``degrees`` (ready), ``itm`` (conversion unavailable), ``unknown``,
    ``empty`` (no geometry rows) or ``none`` (no geometry column)."""
    live = await _live_columns(conn, table, schema) or []
    if WKT_COLUMN not in live:
        return "none", {}

    wkt = _qi(WKT_COLUMN)
    have = f"{wkt} IS NOT NULL AND {wkt} <> ''"
    crs = await _wkt_crs(conn, table, have, schema)
    if crs != "itm":
        return crs, {}
    if not await _srid_available(conn, ITM_SRID):
        return crs, {"skipped": f"geometry is ITM but EPSG:{ITM_SRID} is not in "
                                f"spatial_ref_sys — cannot reproject"}

    ext = postgis_schema.qschema()
    parsed = f"{_try_geom()}({wkt}, {ITM_SRID})"
    try:
        # One transaction: the column and the hashes that describe it move
        # together or not at all. A half-converted table would be the one state
        # this module cannot recover from on its own.
        async with conn.transaction():
            tag = await conn.execute(
                f"UPDATE {_qt(table, schema)} SET {wkt} = "
                f"{ext}.ST_AsText({ext}.ST_Transform({parsed}, {GEOM_SRID})) "
                f"WHERE {have} AND {parsed} IS NOT NULL")
            if HASH_COLUMN in live:
                as_uuid = await _hash_is_uuid(conn, table, schema)
                await conn.execute(
                    f"UPDATE {_qt(table, schema)} SET {_qi(HASH_COLUMN)} = "
                    f"{_hash_expr(_source_columns(live), as_uuid=as_uuid)}")
    except Exception as exc:  # noqa: BLE001 — the load must survive this
        logger.warning("idx mirror: ITM→WGS84 conversion failed for %s", table,
                       exc_info=True)
        return crs, {"error": f"{type(exc).__name__}: {exc}"[:500]}

    try:
        n = int(str(tag).rsplit(" ", 1)[-1])
    except (ValueError, AttributeError):
        n = 0
    logger.info("idx mirror: %s — reprojected %d rows EPSG:%d → EPSG:%d",
                table, n, ITM_SRID, GEOM_SRID)
    return "degrees", {"converted": n}


async def _add_geometry(conn, staging: str, columns: list[str],
                        schema: str = SCHEMA) -> dict:
    """Materialise ``geom`` + a GiST index on ``staging``, before the swap.

    Building it on staging rather than on the live table is not a preference:
    every sync rebuilds the table and swaps it in, so a column added to the live
    table would be destroyed by the next sync.

    (``backfill_geometry`` passes a LIVE table on purpose — see its docstring.
    The index name is derived from whatever is passed, so the sync path gets a
    ``…__stg_geom_gix`` that the swap renames, and the backfill gets the final
    name directly. Same function, no special-casing.)

    **Never raises.** Geometry is an enhancement; a layer whose WKT we cannot
    convert must still get its content refreshed. All three statements run in one
    transaction, and DDL is transactional in Postgres, so a failure takes the
    column with it and leaves staging exactly as the COPY left it — the caller
    then swaps in a geom-less table, with the reason recorded so the admin
    coverage view shows the gap instead of the corpus silently drifting.

    Returns ``{"rows": n}`` on success, ``{"skipped": why}`` when there is
    nothing to do, or ``{"error": msg}`` when the conversion itself failed.
    """
    if not settings.index_mirror_postgis_enabled:
        return {"skipped": "postgis disabled"}
    if WKT_COLUMN not in columns:
        return {"skipped": "no geometry column"}
    if not await _postgis_available(conn):
        return {"skipped": "postgis not installed on the append DB"}

    # ITM-era layers are REPROJECTED here rather than refused, so that a layer's
    # geometry does not depend on when it happened to be scraped.
    crs, note = await _ensure_degrees(conn, staging, schema)
    if crs == "empty":
        return {"skipped": "no geometry rows"}
    if crs != "degrees":
        return {"skipped": note.get("skipped") or note.get("error")
                or f"wkt looks like {crs}, expected degrees (EPSG:{GEOM_SRID})"}

    geom, wkt = _qi(GEOM_COLUMN), _qi(WKT_COLUMN)
    try:
        async with conn.transaction():  # all-or-nothing: no half-built column
            await conn.execute(
                f"ALTER TABLE {_qt(staging, schema)} ADD COLUMN {geom} "
                f"{postgis_schema.qschema()}.geometry(Geometry, {GEOM_SRID})")
            status = await conn.execute(
                f"UPDATE {_qt(staging, schema)} SET {geom} = "
                f"{_try_geom()}({wkt}, {GEOM_SRID}) "
                f"WHERE {wkt} IS NOT NULL AND {wkt} <> ''")
            # Rows whose WKT the parser refused. Counted INSIDE the transaction,
            # while the numbers are still true, so a layer that half-converted
            # reports the gap instead of looking complete.
            bad = await conn.fetchval(
                f"SELECT count(*) FROM {_qt(staging, schema)} "
                f"WHERE {wkt} IS NOT NULL AND {wkt} <> '' AND {geom} IS NULL")
            await conn.execute(
                f"CREATE INDEX {_qi(_geom_index_name(staging))} ON {_qt(staging, schema)} "
                f"USING GIST ({geom})")
    except Exception as exc:  # noqa: BLE001 — the load must survive this
        logger.warning("idx mirror: geometry step failed for %s — loading "
                       "without it", staging, exc_info=True)
        return {"error": f"{type(exc).__name__}: {exc}"[:500]}

    # asyncpg returns the command tag, e.g. "UPDATE 5840".
    try:
        attempted = int(str(status).rsplit(" ", 1)[-1])
    except (ValueError, AttributeError):
        attempted = 0
    bad = int(bad or 0)
    out: dict = {"rows": attempted - bad}
    if note.get("converted"):
        out["reprojected"] = note["converted"]
    if bad:
        out["skipped"] = (f"{bad} of {attempted} rows had WKT PostGIS could not "
                          f"parse (kept as NULL geom)")
        logger.warning("idx mirror: %s — %d/%d rows had unparseable WKT",
                       staging, bad, attempted)
    return out


async def _fill_geometry(conn, table: str, columns: list[str],
                         schema: str = SCHEMA) -> dict:
    """Build ``geom`` for the rows an append just added, on the LIVE table.

    The incremental path never swaps a table in, so there is no staging copy to
    build the column on — and no need for one: only the new rows have a NULL
    ``geom``, so converting exactly those is both the correct set and the cheap
    one. A table that has no ``geom`` column at all (mirrored while the flag was
    off) is handed to _add_geometry, which builds the column and its index under
    the final names — the same thing backfill_geometry does.

    Never raises, for the same reason _add_geometry doesn't: geometry is an
    enhancement, and a layer whose WKT will not convert must still get its new
    rows."""
    if not settings.index_mirror_postgis_enabled:
        return {"skipped": "postgis disabled"}
    if WKT_COLUMN not in columns:
        return {"skipped": "no geometry column"}
    if not await _postgis_available(conn):
        return {"skipped": "postgis not installed on the append DB"}

    has_geom = await conn.fetchval(
        "SELECT true FROM information_schema.columns "
        "WHERE table_schema = $1 AND table_name = $2 AND column_name = $3",
        schema, table, GEOM_COLUMN)
    if not has_geom:
        return await _add_geometry(conn, table, columns, schema)

    # Whole-table, not just the new rows: the column has ONE frame, and the
    # append path can only reach an ITM table when its source is still ITM too
    # (a CRS change forces a rebuild — see _append).
    crs, note = await _ensure_degrees(conn, table, schema)
    if crs not in ("degrees", "empty"):
        return {"skipped": note.get("skipped") or note.get("error")
                or f"wkt looks like {crs}, expected degrees (EPSG:{GEOM_SRID})"}

    geom, wkt = _qi(GEOM_COLUMN), _qi(WKT_COLUMN)
    pending_wkt = (f"{geom} IS NULL AND {wkt} IS NOT NULL AND {wkt} <> ''")
    sample = await conn.fetchval(
        f"SELECT substring({wkt} from 1 for 120) FROM {_qt(table, schema)} "
        f"WHERE {pending_wkt} LIMIT 1")
    if sample is None:
        return {"skipped": "no geometry rows"}
    try:
        status = await conn.execute(
            f"UPDATE {_qt(table, schema)} SET {geom} = "
            f"{_try_geom()}({wkt}, {GEOM_SRID}) WHERE {pending_wkt}")
        # Rows the parser refused keep a NULL geom, so they are re-offered by the
        # WHERE above on every later sync. That is deliberate and bounded (they
        # are a handful): a PostGIS upgrade then fixes them without a reload.
        bad = await conn.fetchval(
            f"SELECT count(*) FROM {_qt(table, schema)} WHERE {pending_wkt}")
    except Exception as exc:  # noqa: BLE001 — the append must survive this
        logger.warning("idx mirror: geometry fill failed for %s", table,
                       exc_info=True)
        return {"error": f"{type(exc).__name__}: {exc}"[:500]}

    try:
        attempted = int(str(status).rsplit(" ", 1)[-1])
    except (ValueError, AttributeError):
        attempted = 0
    bad = int(bad or 0)
    out: dict = {"rows": attempted - bad}
    if note.get("converted"):
        out["reprojected"] = note["converted"]
    if bad:
        out["skipped"] = (f"{bad} of {attempted} rows had WKT PostGIS could not "
                          f"parse (kept as NULL geom)")
    return out


async def geometry_backfill_candidates(conn, limit: int) -> list[str]:
    """Mirrored layers that carry ``geometry_wkt`` but not yet ``geom``.

    Smallest first, so a run that is interrupted has still converted the most
    layers it could in the time it had."""
    rows = await conn.fetch(f"""
        SELECT c.relname
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = $1
        WHERE c.relkind = 'r'
          AND EXISTS (SELECT 1 FROM information_schema.columns col
                      WHERE col.table_schema = $1 AND col.table_name = c.relname
                        AND col.column_name = $2)
          AND NOT EXISTS (SELECT 1 FROM information_schema.columns col
                          WHERE col.table_schema = $1 AND col.table_name = c.relname
                            AND col.column_name = $3)
        ORDER BY pg_total_relation_size(c.oid) ASC
        LIMIT $4
    """, SCHEMA, WKT_COLUMN, GEOM_COLUMN, int(limit))
    return [r["relname"] for r in rows]


async def backfill_geometry(limit: int = 25) -> dict:
    """Add ``geom`` to already-mirrored layers IN PLACE, without reloading them.

    The obvious way to backfill would be to clear every checkpoint and let the
    sync engine rebuild each table — but that re-downloads the whole 710 MB of
    index CSVs from object storage and re-COPYs every row, hours of work to
    produce tables whose content is already correct. The only thing missing is a
    derived column, and deriving it is a second of database-side work per layer.

    So this adds the column to the live table directly. That is normally the
    wrong move here (the next sync rebuilds the table and would drop it), but it
    is exactly right for a backfill: the flag is on, so that rebuild will
    construct ``geom`` itself. Either path converges on the same table; this one
    just gets there now instead of whenever a new version happens to land.

    Chunked and idempotent — candidates are chosen by the ABSENCE of the column,
    so a re-run picks up where the last one stopped and converting twice is
    impossible. Per-layer failures are recorded, never raised, so one bad layer
    cannot stall the rest.
    """
    if not settings.index_mirror_postgis_enabled:
        return {"skipped": "postgis disabled"}
    if not append_store.is_configured():
        raise RuntimeError("append DB is not configured")

    pool = await append_store.get_pool()
    done, failed, skipped = [], [], []
    async with pool.acquire() as conn:
        if not await _postgis_available(conn):
            return {"skipped": "postgis not installed on the append DB"}
        # try_geom lives in `idx` and every conversion below goes through it —
        # this path can run before any sync has created it (flag flipped on a
        # corpus that is already mirrored). Idempotent.
        await ensure_schema(conn)
        await _ensure_state_table(conn)
        tables = await geometry_backfill_candidates(conn, limit)
        for table in tables:
            cols = [r["column_name"] for r in await conn.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = $1 AND table_name = $2", SCHEMA, table)]
            res = await _add_geometry(conn, table, cols)
            note = res.get("error") or res.get("skipped")
            await conn.execute(
                f"UPDATE {_qt(STATE_TABLE)} SET postgis_rows = $1, postgis_note = $2 "
                f"WHERE table_name = $3", res.get("rows"), note, table)
            if res.get("rows") is not None:
                done.append({"table": table, "rows": res["rows"]})
            elif res.get("error"):
                failed.append({"table": table, "error": res["error"]})
            else:
                skipped.append({"table": table, "reason": res.get("skipped")})
        remaining = len(await geometry_backfill_candidates(conn, 10_000))

    logger.info("idx backfill: converted=%d failed=%d skipped=%d remaining=%d",
                len(done), len(failed), len(skipped), remaining)
    return {"converted": len(done), "failed": len(failed),
            "skipped": len(skipped), "remaining": remaining,
            "results": done, "failures": failed, "skips": skipped}


async def _rebuild(conn, tmp: str, table: str, columns: list[str],
                   keep: list[int]) -> dict:
    """Build the table from scratch and swap it in atomically.

    The path for a first load, for a table that predates ``_row_hash``, and for
    a CSV whose column set changed. Rows land in a staging table; one transaction
    drops the old table and renames staging into place, so readers see either the
    previous version or the new one, never a partial load."""
    staging = _staging_name(table)
    defs = ", ".join(f"{_qi(c)} text" for c in columns)
    await conn.execute(f"DROP TABLE IF EXISTS {_qt(staging)}")
    await conn.execute(
        f"CREATE TABLE {_qt(staging)} ({defs}, "
        f"{_qi(HASH_COLUMN)} uuid, "
        f"{_qi(FIRST_SEEN_COLUMN)} timestamptz NOT NULL DEFAULT now(), "
        f"{_qi(LAST_SEEN_COLUMN)} timestamptz)")

    rows = 0
    try:
        for batch in _iter_batches(tmp, columns, keep):
            await conn.copy_records_to_table(
                staging, schema_name=SCHEMA, columns=columns, records=batch,
            )
            rows += len(batch)

        # One pass to stamp the identity every later sync diffs against. Paid
        # once per table, not once per version — which is the whole point.
        await conn.execute(
            f"UPDATE {_qt(staging)} SET {_qi(HASH_COLUMN)} = "
            f"{_hash_expr(columns, as_uuid=True)}")
        await conn.execute(
            f"CREATE INDEX {_qi(_hash_index_name(staging))} "
            f"ON {_qt(staging)} ({_qi(HASH_COLUMN)})")

        geom = await _add_geometry(conn, staging, columns)

        # Atomic cutover: readers see the old table or the new one.
        async with conn.transaction():
            # CASCADE: once a table carries _last_seen it has a view
            # current.<table> (current_views.py), and a plain DROP refuses with
            # "other objects depend on it", so every later force_rebuild failed.
            # The view is rebuilt right after (_refresh_current_views below).
            await conn.execute(f"DROP TABLE IF EXISTS {_qt(table)} CASCADE")
            await conn.execute(
                f"ALTER TABLE {_qt(staging)} RENAME TO {_qi(table)}")
            # Only now are the names free: an index shares the relation
            # namespace with tables, so the previous version's indexes had to
            # be dropped (with their table, a line above) before these can
            # take the final names.
            await conn.execute(
                f"ALTER INDEX {_qt(_hash_index_name(staging))} "
                f"RENAME TO {_qi(_hash_index_name(table))}")
            if geom.get("rows") is not None:
                await conn.execute(
                    f"ALTER INDEX {_qt(_geom_index_name(staging))} "
                    f"RENAME TO {_qi(_geom_index_name(table))}")
    except BaseException:
        # Never leave a half-filled staging table behind to confuse the next
        # run or the catalog.
        try:
            await conn.execute(f"DROP TABLE IF EXISTS {_qt(staging)}")
        except Exception:  # noqa: BLE001 — cleanup is best-effort
            logger.debug("idx: staging cleanup failed for %s", staging,
                         exc_info=True)
        raise

    # Planner stats for the fresh table (cheap, and the /data console's row
    # estimates read reltuples).
    await conn.execute(f"ANALYZE {_qt(table)}")
    _refresh_current_views()
    return {"rows": rows, "new_rows": rows, "mode": "rebuild", "geom": geom}


def _refresh_current_views() -> None:
    """Rebuild current.<table> now that a rebuild dropped it (CASCADE above),
    instead of leaving the map, /features and the analysis engine without the
    current layer until the next catalogue check. Best-effort and in the
    background: the rebuild itself has already succeeded."""
    try:
        import asyncio

        from app.services import current_views

        async def _run() -> None:
            try:
                # Not force=True, which drops and recreates EVERY view: lift
                # the TTL so the check runs now, and only the missing view is built.
                current_views._state["checked_at"] = 0.0
                await current_views.ensure_views()
            except Exception as e:  # noqa: BLE001
                logger.warning("current views not rebuilt after idx rebuild: %s", e)

        asyncio.get_running_loop().create_task(_run())
    except Exception:  # noqa: BLE001 — no loop (tests), nothing to schedule
        logger.debug("idx: current views refresh not scheduled", exc_info=True)


async def _append(conn, tmp: str, table: str, live_cols: list[str],
                  columns: list[str], keep: list[int]) -> dict | None:
    """Insert only the rows the table does not already hold.

    The CSV is a full snapshot, so the whole of it still has to be read — it
    lands in a staging table and is then diffed away, so only the delta reaches
    the live table. (It was UNLOGGED to skip the WAL; xhostd does not allow
    that, so the staging table is a plain one.)

    Not TEMP, which is what the first production run taught us the
    hard way: temp tables live in the session's LOCAL buffer pool, capped by
    ``temp_buffers`` (8MB by default), and a 244MB one exhausts it —
    ``no empty local buffer available`` out of Postgres' localbuf.c, with the
    whole append rolled back. An unlogged table uses shared_buffers like any
    other relation, so it has no such ceiling.

    The diff is set-based and runs entirely in the database: no hash set is ever
    built in the dyno's memory, so this costs the same whether the table holds a
    thousand rows or ten million. Hashing happens in ``live_cols`` order on both
    sides — see _hash_expr.

    Returns None when the incoming CSV's geometry is in a DIFFERENT frame than
    the live table's, which the caller answers with a rebuild. That case is not
    hypothetical: the scraper switched from ITM 6991 to WGS84 on 2026-07-08, so
    the first version to land on an ITM-era layer after that carries a different
    geometry_wkt for EVERY row — hence a different hash for every row — and
    appending it would silently DOUBLE the table, half of it in each frame. A
    rebuild is the honest answer to "the whole column changed meaning"."""
    staging = _staging_name(table)
    defs = ", ".join(f"{_qi(c)} text" for c in columns)
    rows = 0
    # Same name the rebuild path stages under, on purpose: one stray-object shape
    # to reason about, and either path's pre-emptive DROP cleans up after the
    # other. No transaction is held open across the multi-minute COPY, which
    # would only pin the target table for longer; the insert, reopen and close
    # that follow it share one, so the delta lands whole or not at all.
    await conn.execute(f"DROP TABLE IF EXISTS {_qt(staging)}")
    # A plain (logged) table: xhostd refuses UNLOGGED outright — "UNLOGGED
    # tables and sequences are not supported on xhost", since it backs up and
    # restores only logged data — and every incremental sync failed on this
    # line after the move (24 in one day, 2026-10-03). TEMP stays out for the
    # reason below. The cost is WAL for the staged snapshot.
    await conn.execute(f"CREATE TABLE {_qt(staging)} ({defs})")
    try:
        for batch in _iter_batches(tmp, columns, keep):
            await conn.copy_records_to_table(
                staging, schema_name=SCHEMA, columns=columns, records=batch,
            )
            rows += len(batch)

        # Same column, same frame? Two truncated single-row reads, and only when
        # the table actually carries geometry.
        if WKT_COLUMN in columns and WKT_COLUMN in live_cols:
            have = f"{_qi(WKT_COLUMN)} IS NOT NULL AND {_qi(WKT_COLUMN)} <> ''"
            live_crs = await _wkt_crs(conn, table, have)
            new_crs = await _wkt_crs(conn, staging, have)
            known = {"degrees", "itm"}
            if live_crs in known and new_crs in known and live_crs != new_crs:
                logger.info("idx mirror: %s — geometry frame changed %s → %s, "
                            "rebuilding instead of appending", table,
                            live_crs, new_crs)
                return None

        # The staged snapshot's hash, once, indexed: the insert, the reopen and
        # the close below all probe it. The column is prefixed because a source
        # column really can be called anything.
        as_uuid = await _hash_is_uuid(conn, table)
        await conn.execute(
            f"ALTER TABLE {_qt(staging)} ADD COLUMN _idx_h {'uuid' if as_uuid else 'text'}")
        await conn.execute(
            f"UPDATE {_qt(staging)} s SET _idx_h = "
            f"{_hash_expr(live_cols, alias='s', as_uuid=as_uuid)}")
        await conn.execute(
            f"CREATE INDEX {_qi(_index_name(staging, 'h_ix'))} ON {_qt(staging)} (_idx_h)")
        await conn.execute(f"ANALYZE {_qt(staging)}")
        # A table mirrored before the validity stamp: every row it holds
        # counts as open until this sync measures it.
        first = not await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM information_schema.columns "
            "WHERE table_schema = $1 AND table_name = $2 AND column_name = $3)",
            SCHEMA, table, LAST_SEEN_COLUMN)
        await conn.execute(
            f"ALTER TABLE {_qt(table)} ADD COLUMN IF NOT EXISTS "
            f"{_qi(LAST_SEEN_COLUMN)} timestamptz")
        open_rows = await conn.fetchval(
            f"SELECT count(*) FROM {_qt(table)} WHERE {_qi(LAST_SEEN_COLUMN)} IS NULL")
        sqls = append_sync_sql(table, staging, live_cols)
        async with conn.transaction():
            # One transaction: a reader of current.<table> sees the previous
            # snapshot or this one, never the new rows beside the old.
            tag = await conn.execute(sqls["insert"])
            reopened = _count(await conn.execute(sqls["reopen"]))
            refusal = close_refusal(open_rows=int(open_rows or 0), snapshot=rows,
                                    first=first)
            closed = 0
            if refusal is None:
                closed = _count(await conn.execute(sqls["close"]))
            else:
                logger.warning("idx mirror: %s — not closing: %s", table, refusal)
    finally:
        try:
            await conn.execute(f"DROP TABLE IF EXISTS {_qt(staging)}")
        except Exception:  # noqa: BLE001 — cleanup is best-effort
            logger.debug("idx: staging cleanup failed for %s", staging,
                         exc_info=True)
    try:
        new_rows = int(str(tag).rsplit(" ", 1)[-1])
    except (ValueError, AttributeError):
        new_rows = 0

    geom: dict = {"skipped": "no new rows"}
    if new_rows:
        geom = await _fill_geometry(conn, table, live_cols)
        await conn.execute(f"ANALYZE {_qt(table)}")
    total = await conn.fetchval(f"SELECT count(*) FROM {_qt(table)}")
    return {"rows": int(total or 0), "new_rows": new_rows, "seen_rows": rows,
            "closed_rows": closed, "reopened_rows": reopened, "close_refused": refusal,
            "mode": "append", "geom": geom}


def _count(tag) -> int:
    try:
        return int(str(tag).rsplit(" ", 1)[-1])
    except (ValueError, AttributeError):
        return 0


def close_refusal(*, open_rows: int, snapshot: int, first: bool = False) -> str | None:
    """Why this sync must not close rows, or None (pure). An empty snapshot,
    or one under MIN_SNAPSHOT_FRACTION of the open rows, is a broken load far
    more often than a layer that lost half its features: the rows stay open
    and the next version measures again.

    ``first``: the table is stamped for the first time, so its open rows are
    every state it ever appended (a GovMap layer that renumbers its features
    on every load holds several snapshots stacked) and are no measure of the
    source's size. Only an empty snapshot is refused then. Closing stamps
    rows, it never deletes them, and a row the next snapshot carries again is
    reopened."""
    if snapshot <= 0:
        return "empty snapshot"
    if not first and open_rows and snapshot < open_rows * MIN_SNAPSHOT_FRACTION:
        return (f"snapshot of {snapshot:,} rows is under {MIN_SNAPSHOT_FRACTION:.0%} "
                f"of the {open_rows:,} open rows")
    return None


def append_sync_sql(table: str, staging: str, live_cols: list[str]) -> dict[str, str]:
    """The three statements of an incremental sync (pure), against a staging
    table whose ``_idx_h`` holds each snapshot row's hash:

    * ``insert``: snapshot rows the table does not hold;
    * ``reopen``: closed rows the snapshot carries again (``_last_seen`` NULL);
    * ``close``: open rows the snapshot no longer carries (``_last_seen`` now)."""
    src = ", ".join(_qi(c) for c in live_cols)
    t, st = _qt(table), _qt(staging)
    h, ls = _qi(HASH_COLUMN), _qi(LAST_SEEN_COLUMN)
    return {
        "insert": (f"INSERT INTO {t} ({src}, {h}) "
                   f"SELECT {', '.join('s.' + _qi(c) for c in live_cols)}, s._idx_h "
                   f"FROM {st} s WHERE NOT EXISTS (SELECT 1 FROM {t} f WHERE f.{h} = s._idx_h)"),
        "reopen": (f"UPDATE {t} f SET {ls} = NULL WHERE f.{ls} IS NOT NULL "
                   f"AND EXISTS (SELECT 1 FROM {st} s WHERE s._idx_h = f.{h})"),
        "close": (f"UPDATE {t} f SET {ls} = now() WHERE f.{ls} IS NULL "
                  f"AND NOT EXISTS (SELECT 1 FROM {st} s WHERE s._idx_h = f.{h})"),
    }


async def load_index_csv(r2_value: str, table: str, *,
                         force_rebuild: bool = False) -> dict:
    """Load one index CSV from R2 into ``idx.<table>``.

    ``r2_value`` is the ``r2:``-marked value straight out of
    ``version_index.resource_mappings["נתוני הסורק"]``.

    Appends the delta when the table can take one, rebuilds it otherwise (see
    _can_append). Returns ``{"table", "rows", "new_rows", "mode", "columns"}``.
    Raises on failure — the caller owns the retry/checkpoint policy (stage 1); a
    failure leaves the PREVIOUS table untouched, because the rebuild swaps only
    once the load has finished and the append runs in one transaction.
    """
    if not append_store.is_configured():
        raise RuntimeError("append DB is not configured (APPEND_DATABASE_URL missing)")

    tmp: str | None = None
    try:
        fd, tmp = tempfile.mkstemp(suffix=".csv", prefix="idx-load-")
        os.close(fd)
        if not await storage_client.download_to_file(r2_value, tmp):
            raise RuntimeError(f"could not download {r2_value} from object storage")

        with open(tmp, "r", encoding="utf-8-sig", newline="") as fh:
            header = next(csv.reader(fh), None)
        if not header:
            raise ValueError("index CSV is empty (no header row)")

        # 63-BYTE clip + dedup. Postgres truncates identifiers by bytes, and a
        # Hebrew letter is 2 of them, so distinct long headers sharing a prefix
        # would otherwise collapse onto each other.
        safe = append_store.safe_column_names(header)
        keep = [i for i, c in enumerate(safe) if c and c not in SYSTEM_COLUMNS]
        columns = [safe[i] for i in keep]
        if not columns:
            raise ValueError("index CSV has no usable columns")

        pool = await append_store.get_pool()
        async with pool.acquire() as conn:
            await ensure_schema(conn)
            live = await _live_columns(conn, table)
            res = None
            if not force_rebuild and _can_append(live, columns):
                # None = the append path found the geometry frame had changed
                # and handed the table back for a rebuild (see _append).
                res = await _append(conn, tmp, table, _source_columns(live),
                                    columns, keep)
            if res is None:
                res = await _rebuild(conn, tmp, table, columns, keep)

        geom = res["geom"]
        logger.info("idx mirror: %s %s — %d new of %d rows, %d columns%s",
                    res["mode"], table, res["new_rows"], res["rows"],
                    len(columns),
                    f", geom {geom['rows']}" if geom.get("rows") is not None
                    else f" (geom: {geom.get('skipped') or geom.get('error')})")
        return {"table": table, "rows": res["rows"], "new_rows": res["new_rows"],
                "mode": res["mode"], "columns": len(columns),
                "geom_rows": geom.get("rows"),
                # Non-zero only on the one sync that lifts an ITM-era layer to
                # WGS84 — worth seeing in the admin result, not just the log.
                "reprojected": geom.get("reprojected"),
                "geom_error": geom.get("error"),
                "geom_skipped": geom.get("skipped")}
    finally:
        if tmp:
            try:
                os.remove(tmp)
            except OSError:
                pass


# ── sync driver ──────────────────────────────────────────────────────────────

async def loaded_versions() -> dict[str, int]:
    """{dataset_id: settled version_number} — one cheap read of the checkpoint.

    "Settled" means the driver should not offer it again: either it mirrored
    cleanly, or it is DEFERRED (too large for this environment / too many failed
    attempts). A transient error reports -1 so it gets retried — but only until
    ``MAX_ATTEMPTS``, after which it is deferred instead. That cap is what makes
    a crash loop impossible: a dataset that kills the process mid-load leaves an
    incremented attempt counter behind, so it cannot be retried forever.

    Cached in process, because "one cheap read" was neither. This is the only
    thing the 10-minute scheduler tick does when nothing has changed — the
    common case, since GovMap polls every 90 days — and each call opened a
    connection to the append DB for ~12 statements, not one: ensure_schema
    alone is CREATE SCHEMA + CREATE OR REPLACE FUNCTION + two GRANTs + ALTER
    DEFAULT PRIVILEGES, and ``GRANT SELECT ON ALL TABLES`` re-grants across all
    ~250 mirrored tables. Several of those are catalog WRITES, so an idle tick
    was generating WAL every 10 minutes forever.

    On Neon that is also the last scheduler job holding the append compute
    awake: it scales to zero after 5 idle minutes, and a 10-minute tick caps
    the achievable sleep at ~50% even after the knesset tick was gated (see
    knesset_db._next_due_at). With the cache, a tick where nothing moved costs
    ZERO append-DB statements and the compute can stay down.

    Non-durable on purpose: a restart re-reads once, which also re-runs the
    idempotent DDL/GRANTs — so the schema still converges on every deploy,
    just not 144 times a day."""
    global _loaded_versions_cache
    if not append_store.is_configured():
        return {}
    if _loaded_versions_cache is not None:
        return dict(_loaded_versions_cache)   # copy: callers must not mutate it
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        await ensure_schema(conn)
        await _ensure_state_table(conn)
        rows = await conn.fetch(
            f"SELECT dataset_id, version_number, error, deferred, attempts "
            f"FROM {_qt(STATE_TABLE)}")
    out: dict[str, int] = {}
    for r in rows:
        settled = (r["deferred"] is not None
                   or (not r["error"] and r["attempts"] is not None)
                   or (r["attempts"] or 0) >= MAX_ATTEMPTS)
        out[str(r["dataset_id"])] = int(r["version_number"]) if settled else -1
        if r["error"] and (r["attempts"] or 0) < MAX_ATTEMPTS:
            out[str(r["dataset_id"])] = -1
    _loaded_versions_cache = out
    return dict(out)


async def _record(dataset_id, table: str, version_number: int,
                  rows: int | None, error: str | None, *,
                  deferred: str | None = None, csv_bytes: int | None = None,
                  bump_attempt: bool = False,
                  postgis_rows: int | None = None,
                  postgis_note: str | None = None) -> None:
    global _loaded_versions_cache
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        await _ensure_state_table(conn)
        await conn.execute(f"""
            INSERT INTO {_qt(STATE_TABLE)}
                (dataset_id, table_name, version_number, rows, synced_at,
                 error, deferred, csv_bytes, attempts, postgis_rows, postgis_note)
            VALUES ($1, $2, $3, $4, now(), $5, $6, $7, $8, $10, $11)
            ON CONFLICT (dataset_id) DO UPDATE SET
                table_name = EXCLUDED.table_name,
                version_number = EXCLUDED.version_number,
                rows = EXCLUDED.rows,
                synced_at = now(),
                error = EXCLUDED.error,
                deferred = EXCLUDED.deferred,
                csv_bytes = COALESCE(EXCLUDED.csv_bytes, {_qt(STATE_TABLE)}.csv_bytes),
                attempts = CASE WHEN $9 THEN {_qt(STATE_TABLE)}.attempts + 1 ELSE 0 END,
                -- Overwritten unconditionally, including back to NULL: the
                -- geometry column really is gone when a sync runs with the flag
                -- off, so a stale "yes it has geom" here would be a lie.
                postgis_rows = EXCLUDED.postgis_rows,
                postgis_note = EXCLUDED.postgis_note
        """, dataset_id, table, int(version_number), rows, error, deferred,
             csv_bytes, 1 if bump_attempt else 0, bump_attempt,
             postgis_rows, postgis_note)
    # The checkpoint just moved — the next pending() must re-read it, or a
    # just-synced dataset would be offered again for the life of the process.
    _loaded_versions_cache = None


async def pending(db, *, limit: int | None = None,
                  dataset_id=None, force: bool = False) -> list[dict]:
    """Datasets whose latest version is newer than what ``idx`` holds.

    One query for the datasets, one for their latest versions, one for the
    checkpoint — then a pure in-memory diff. That is the "cheap SELECT when
    nothing changed" property the plan asks for: no object storage is touched
    and no table is written until something actually moved.

    REFRESHES COME FIRST. A dataset that already has a table in ``idx`` and
    whose version moved is offered ahead of one that was never mirrored, and
    only then by title. Without that, "a new version reaches SQL automatically"
    is true but unbounded in time: the driver takes 3 per tick, so a fresh
    version could sit behind hundreds of first-time loads purely because its
    title sorts late — over a day of staleness on a table users can already see.
    A first-time load is invisible until it lands; a stale visible table is
    actively misleading, so freshness wins.

    Size is deliberately NOT part of the order: it would cost a HEAD request per
    dataset and defeat the "cheap when nothing changed" property. It is handled
    where it actually matters instead — load_index_csv streams and batches by
    bytes, so a multi-GB layer costs the same peak memory as a small one."""
    from sqlalchemy import or_ as sa_or, select

    from app.models.tracked_dataset import TrackedDataset
    from app.models.version_index import VersionIndex

    # COLUMNS, not ORM entities. Materialising ~2,900 TrackedDataset objects
    # (each with its scraper_config JSONB) cost ~40MB per tick on a dyno that
    # only has ~200MB of headroom — for five fields we actually use.
    # `kind` is pulled as a single text field, not the whole scraper_config
    # JSONB — the filter below needs it, the memory budget does not need the rest.
    kind_col = TrackedDataset.scraper_config["kind"].astext.label("kind")
    archive_neon_col = TrackedDataset.scraper_config["archive_neon"].astext.label("archive_neon")
    parquet_only_col = TrackedDataset.scraper_config["parquet_only"].astext.label("parquet_only")
    q = select(TrackedDataset.id, TrackedDataset.title, TrackedDataset.ckan_name,
               TrackedDataset.source_type, TrackedDataset.status,
               kind_col, archive_neon_col, parquet_only_col).where(
        TrackedDataset.source_type.in_(ELIGIBLE_SOURCE_TYPES),
        TrackedDataset.status.in_(["active", "pending"]),
        sa_or(kind_col.is_(None),
              kind_col.notin_(tuple(EXCLUDED_SCRAPER_KINDS))),
        # archive_neon scrapers already have a public.append_ twin — skip them
        # SQL-side too, not only in dataset_is_index_mirror_eligible below, so
        # they never even reach the loader.
        sa_or(archive_neon_col.is_(None), archive_neon_col != "true"),
    )
    if dataset_id is not None:
        q = q.where(TrackedDataset.id == dataset_id)
    datasets = [r for r in (await db.execute(q)).all()
                if dataset_is_index_mirror_eligible(r)]
    if not datasets:
        return []

    done = await loaded_versions()
    ids = [r.id for r in datasets]

    # PASS 1 — version numbers only, for EVERY eligible dataset. No JSONB.
    #
    # This used to ask only about datasets that were NOT already settled, to
    # keep an idle tick cheap. That optimisation had a correctness cost that
    # only shows up while a backfill is running: with even one never-mirrored
    # dataset left, every already-mirrored one was excluded from the query, so
    # a new version landing on a live table was INVISIBLE to the driver until
    # the whole backlog drained. Measured 2026-07-23: 611 of 1,013 eligible
    # datasets unmirrored, i.e. ~34 hours during which no refresh could happen.
    #
    # Asking for two plain columns is cheap enough to do unconditionally
    # (~1,000 rows of uuid+int, no JSONB, released per chunk), and the JSONB is
    # still fetched only for datasets that actually moved — which in steady
    # state is none.
    CHUNK = 500
    moved: list = []              # (dataset_id, version_number)
    for i in range(0, len(ids), CHUNK):
        rows = (await db.execute(
            select(VersionIndex.tracked_dataset_id, VersionIndex.version_number)
            .where(VersionIndex.tracked_dataset_id.in_(ids[i:i + CHUNK]))
            .distinct(VersionIndex.tracked_dataset_id)
            .order_by(VersionIndex.tracked_dataset_id,
                      VersionIndex.version_number.desc())
        )).all()
        # `force` re-offers a dataset the checkpoint considers settled. It is
        # the only way to reach a table whose CSV did NOT move but whose
        # CONTENT has to be reloaded — see sync_due's force_rebuild.
        moved += [(r[0], int(r[1])) for r in rows
                  if force or done.get(str(r[0]), -1) < int(r[1])]
    if not moved:
        return []                 # the normal case: one cheap query, no JSONB

    # PASS 2 — resource_mappings for the movers only, to find the index CSV.
    latest: dict = {}
    moved_ids = [d for d, _ in moved]
    for i in range(0, len(moved_ids), CHUNK):
        rows = (await db.execute(
            select(VersionIndex.tracked_dataset_id, VersionIndex.version_number,
                   VersionIndex.resource_mappings)
            .where(VersionIndex.tracked_dataset_id.in_(moved_ids[i:i + CHUNK]))
            .distinct(VersionIndex.tracked_dataset_id)
            .order_by(VersionIndex.tracked_dataset_id,
                      VersionIndex.version_number.desc())
        )).all()
        for r in rows:
            v = index_csv_value(r[2] or {})
            if v:                          # keep only the value, drop the JSONB
                latest[r[0]] = (int(r[1]), v)

    out: list[dict] = []
    for ds in datasets:
        got = latest.get(ds.id)
        if not got:
            continue          # no version yet, or it carries no index CSV
        vnum, value = got
        # The SECOND checkpoint gate. `force` has to be honoured here as well as
        # in the PASS-1 diff above: a corrected table is settled at its current
        # version by definition, so a flag that clears only one of the two gates
        # silently does nothing — which is how the first attempt at this
        # returned "pending: 0" and looked like the dataset was ineligible.
        if not force and done.get(str(ds.id), -1) >= vnum:
            continue                      # already mirrored at this version
        out.append({
            "dataset_id": ds.id,
            "title": ds.title or ds.ckan_name,
            "table": table_name(ds),
            "version_number": vnum,
            "r2_value": value,
            # Rank 0 = this dataset has been through the driver before, so a
            # table (or a recorded deferral) already exists for it and what is
            # pending is a REFRESH. Rank 1 = never loaded. A previously deferred
            # dataset ranks 0 too and will jump the queue when its version moves
            # — that costs one HEAD request and it is deferred again without a
            # download, which is cheaper than letting a live table go stale.
            "refresh": str(ds.id) in done and done[str(ds.id)] >= 0,
        })
    out.sort(key=lambda x: (0 if x["refresh"] else 1, x["title"] or ""))
    return out[:limit] if limit else out


async def _table_is_live(table: str) -> bool:
    """Whether ``idx.<table>`` exists right now — i.e. whether the /data console
    is already serving this dataset. Never raises: an unknown answer is treated
    as 'not live', which keeps the cap in force."""
    try:
        pool = await append_store.get_pool()
        async with pool.acquire() as conn:
            return bool(await conn.fetchval(
                "SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = $1 AND c.relname = $2", SCHEMA, table))
    except Exception:  # noqa: BLE001
        logger.debug("idx: liveness check failed for %s", table, exc_info=True)
        return False


async def sync_one(item: dict, *, max_bytes: int | None = None,
                   force_rebuild: bool = False) -> dict:
    """Mirror one pending dataset. Never raises.

    Two guards stand in front of the load, both learned from OOM-killing the web
    dyno (§10.9):

    * **Size gate** — a HEAD before a single byte is downloaded. Anything over
      ``max_bytes`` is recorded as DEFERRED and skipped. Peak memory tracks CSV
      size, and size in this corpus is wildly skewed, so a modest cap keeps
      98% of the datasets while excluding every one that could threaten the dyno.
    * **Attempt counter** — bumped BEFORE the load, so a dataset that kills the
      process mid-load still leaves evidence behind. After ``MAX_ATTEMPTS`` it is
      deferred rather than retried, which is what turns a crash *loop* into a
      single crash at worst.
    """
    if max_bytes:
        try:
            size = await storage_client.object_size(item["r2_value"])
        except Exception:  # noqa: BLE001 — unknown size ⇒ treat as too big
            size = None
        # The cap gates what we START mirroring, not what we KEEP current. Once a
        # table is in the catalog people query it, cite it and build on it, and
        # letting it silently freeze at an old version is a worse failure than
        # the memory pressure the cap was written to avoid — the query still
        # answers, just not about today. So an already-served table refreshes
        # past the cap, up to a hard ceiling that still protects the dyno.
        if (size is not None and size > max_bytes
                and size <= settings.index_mirror_refresh_max_csv_mb * 2**20
                and await _table_is_live(item["table"])):
            logger.info("idx: %s is %.1f MB (> %.0f MB cap) but already mirrored "
                        "— refreshing anyway", item.get("title"), size / 2**20,
                        max_bytes / 2**20)
            max_bytes = None
    if max_bytes:
        if size is None or size > max_bytes:
            reason = (f"csv {size/2**20:.1f} MB > {max_bytes/2**20:.0f} MB cap"
                      if size else "csv size unknown")
            await _record(item["dataset_id"], item["table"],
                          item["version_number"], None, None,
                          deferred=reason, csv_bytes=size)
            logger.info("idx: deferring %s — %s", item.get("title"), reason)
            return {**item, "ok": False, "deferred": reason}

    # Claim the attempt first: if the load takes the process down with it, the
    # counter survives and the next tick will not repeat it indefinitely.
    await _record(item["dataset_id"], item["table"], item["version_number"],
                  None, "in progress", bump_attempt=True)
    try:
        res = await load_index_csv(item["r2_value"], item["table"],
                                   force_rebuild=force_rebuild)
        await _record(item["dataset_id"], item["table"], item["version_number"],
                      res["rows"], None,
                      postgis_rows=res.get("geom_rows"),
                      postgis_note=res.get("geom_error") or res.get("geom_skipped"))
        return {**item, "rows": res["rows"], "columns": res["columns"], "ok": True,
                "new_rows": res.get("new_rows"), "mode": res.get("mode"),
                "geom_rows": res.get("geom_rows"),
                "geom_note": res.get("geom_error") or res.get("geom_skipped")}
    except Exception as e:  # noqa: BLE001 — one bad dataset must not stop a run
        logger.warning("idx: sync failed for %s (%s): %s",
                       item.get("title"), item.get("table"), e)
        await _record(item["dataset_id"], item["table"], item["version_number"],
                      None, str(e)[:500], bump_attempt=True)
        return {**item, "ok": False, "error": str(e)[:300]}


async def sync_due(db, *, limit: int = 20, dataset_id=None,
                   max_csv_mb: int | None = None,
                   force_rebuild: bool = False) -> dict:
    """Mirror up to ``limit`` datasets whose index CSV moved. Sequential on
    purpose: each load already streams a whole CSV through the dyno, and running
    several at once is what would put memory back at risk.

    ``force_rebuild`` replaces the table instead of appending to it, and also
    re-offers datasets the checkpoint considers settled. It exists for the one
    case the automatic choice cannot see.

    ``_can_append`` rebuilds when the column SET changes, because a new set is a
    new identity and every row would read as new. But the hash is over VALUES,
    so back-filling a column that already existed produces exactly the same
    doubling with no schema change to detect: on 2026-08-12 repairing the
    attachment join key on jda-tenders re-inserted 159 of 198 rows beside their
    old copies, and idx went to 357 rows for a 198-row corpus. The version was
    right; the queryable mirror was not.

    There is no way to tell "these values were corrected" from "these are new
    rows" by looking at the data, so it is an operator's call, and this is the
    lever. Use it after any retroactive backfill; it costs one full reload.

    Returns a summary; the caller decides whether to keep going (the backfill
    driver just calls this repeatedly until ``pending`` is empty)."""
    if not append_store.is_configured():
        return {"skipped": "append DB not configured"}
    todo = await pending(db, limit=limit, dataset_id=dataset_id,
                        force=force_rebuild)
    if not todo:
        return {"pending": 0, "synced": 0, "failed": 0, "results": []}

    cap_mb = settings.index_mirror_max_csv_mb if max_csv_mb is None else max_csv_mb
    max_bytes = int(cap_mb) * 1024 * 1024 if cap_mb else None
    results = [await sync_one(item, max_bytes=max_bytes,
                             force_rebuild=force_rebuild) for item in todo]
    ok = [r for r in results if r.get("ok")]
    deferred = [r for r in results if r.get("deferred")]
    bad = [r for r in results if not r.get("ok") and not r.get("deferred")]
    if ok:
        # New/replaced tables ⇒ the /data catalog must not serve a stale list.
        from app.services.data_catalog import invalidate_catalog_cache
        invalidate_catalog_cache()
    logger.info("idx sync: %d ok, %d deferred, %d failed, %d rows (%d new)",
                len(ok), len(deferred), len(bad),
                sum(r.get("rows") or 0 for r in ok),
                sum(r.get("new_rows") or 0 for r in ok))
    return {
        "pending": len(todo), "synced": len(ok), "deferred": len(deferred),
        "failed": len(bad), "rows": sum(r.get("rows") or 0 for r in ok),
        # What this run actually WROTE, as opposed to what the tables now hold.
        "new_rows": sum(r.get("new_rows") or 0 for r in ok),
        "appended": sum(1 for r in ok if r.get("mode") == "append"),
        "rebuilt": sum(1 for r in ok if r.get("mode") == "rebuild"),
        "results": [{k: (str(v) if k == "dataset_id" else v)
                     for k, v in r.items() if k != "r2_value"} for r in results],
    }


async def list_tables() -> list[dict]:
    """Catalog rows for the mirrored tables: {dataset_id, table, version_number,
    rows, synced_at}. Empty (not an error) before the first sync."""
    if not append_store.is_configured():
        return []
    pool = await append_store.get_pool()
    try:
        async with pool.acquire() as conn:
            rows = await conn.fetch(f"""
                SELECT s.dataset_id, s.table_name, s.version_number, s.rows,
                       s.synced_at
                FROM {_qt(STATE_TABLE)} s
                JOIN pg_class c ON c.relname = s.table_name
                JOIN pg_namespace n ON n.oid = c.relnamespace
                                   AND n.nspname = '{SCHEMA}'
                WHERE s.error IS NULL
            """)
    except Exception:  # noqa: BLE001 — schema not created yet
        logger.debug("idx: list_tables before first sync", exc_info=True)
        return []
    return [{"dataset_id": str(r["dataset_id"]), "table": r["table_name"],
             "version_number": r["version_number"], "rows": r["rows"],
             "synced_at": r["synced_at"]} for r in rows]


async def mirrored_table(dataset_id) -> dict | None:
    """Where one dataset's rows are queryable, or None.

    ``{table, schema, rows, version_number, has_geom}`` for a dataset the mirror
    actually serves — the live table is JOINed in, so a checkpoint left behind by
    a dropped table does not claim rows nobody can read.

    This exists for the OTHER APIs to answer "not here, but there". A GovMap
    layer has no ``public.append_*`` twin, so /api/append answered every one of
    them with a bare 409 "Dataset is not an append archive" while the rows sat
    in ``idx`` behind a spatial index — a true statement that reads as "this
    dataset is download-only" and was taken that way by people building on us.
    """
    if not append_store.is_configured():
        return None
    pool = await append_store.get_pool()
    try:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(f"""
                SELECT s.table_name, s.version_number, s.rows,
                       EXISTS (SELECT 1 FROM information_schema.columns col
                               WHERE col.table_schema = $2
                                 AND col.table_name = s.table_name
                                 AND col.column_name = $3) AS has_geom
                FROM {_qt(STATE_TABLE)} s
                JOIN pg_class c ON c.relname = s.table_name
                JOIN pg_namespace n ON n.oid = c.relnamespace
                                   AND n.nspname = $2
                WHERE s.dataset_id = $1::uuid AND s.error IS NULL
            """, str(dataset_id), SCHEMA, GEOM_COLUMN)
    except Exception:  # noqa: BLE001 — schema not created yet / state table absent
        logger.debug("idx: mirrored_table lookup failed", exc_info=True)
        return None
    if row is None:
        return None
    return {"table": row["table_name"], "schema": SCHEMA,
            "rows": row["rows"], "version_number": row["version_number"],
            "has_geom": bool(row["has_geom"])}


async def geometry_coverage() -> dict:
    """How uniform the mirrored layers actually are, right now.

    "Every mapping layer behaves the same" is an invariant, and an invariant
    nobody can measure is a wish. This is the measurement: of the mirrored
    tables that carry geometry, how many have a queryable ``geom``, and how many
    are still text-only — with the reason available per table in the
    checkpoint's ``postgis_note``. A non-zero ``without_geom`` is the number of
    layers that answer a spatial question differently from their neighbours."""
    if not append_store.is_configured():
        return {"skipped": "append DB not configured"}
    pool = await append_store.get_pool()
    try:
        async with pool.acquire() as conn:
            postgis = await _postgis_available(conn)
            row = await conn.fetchrow("""
                SELECT count(*) FILTER (WHERE has_wkt)              AS with_wkt,
                       count(*) FILTER (WHERE has_wkt AND has_geom) AS with_geom
                FROM (
                    SELECT c.relname,
                           bool_or(col.column_name = $2) AS has_wkt,
                           bool_or(col.column_name = $3) AS has_geom
                    FROM pg_class c
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                                       AND n.nspname = $1
                    JOIN information_schema.columns col
                      ON col.table_schema = $1 AND col.table_name = c.relname
                    WHERE c.relkind = 'r'
                    GROUP BY c.relname
                ) t
            """, SCHEMA, WKT_COLUMN, GEOM_COLUMN)
    except Exception:  # noqa: BLE001 — schema not created yet
        logger.debug("idx: geometry_coverage before first sync", exc_info=True)
        return {"with_wkt": 0, "with_geom": 0, "without_geom": 0}
    with_wkt, with_geom = int(row["with_wkt"] or 0), int(row["with_geom"] or 0)
    return {
        "postgis_installed": postgis,
        "postgis_enabled": settings.index_mirror_postgis_enabled,
        "with_wkt": with_wkt,
        "with_geom": with_geom,
        "without_geom": with_wkt - with_geom,
    }


async def list_deferred() -> list[dict]:
    """Datasets deliberately skipped here — too large for this dyno, or failed
    repeatedly. They are not lost: a run with real memory headroom (the worker
    service or an out-of-Render backfill) picks them up via ``retry_deferred``."""
    if not append_store.is_configured():
        return []
    pool = await append_store.get_pool()
    try:
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                f"SELECT dataset_id, table_name, deferred, csv_bytes, attempts "
                f"FROM {_qt(STATE_TABLE)} WHERE deferred IS NOT NULL "
                f"ORDER BY csv_bytes DESC NULLS LAST")
    except Exception:  # noqa: BLE001
        return []
    return [{"dataset_id": str(r["dataset_id"]), "table": r["table_name"],
             "reason": r["deferred"], "csv_bytes": r["csv_bytes"],
             "attempts": r["attempts"]} for r in rows]


async def purge_ineligible(db, *, apply: bool = False) -> dict:
    """Drop ``idx`` tables belonging to datasets that are no longer eligible.

    Needed because eligibility can TIGHTEN after rows are already mirrored — the
    per-committee Knesset protocol datasets were mirrored before we recognised
    their index duplicates the `knesset` ODATA schema. Without this the stale
    copies would sit in /data forever, drifting out of date and contradicting the
    authoritative tables.

    ``apply=False`` reports what it would drop."""
    global _loaded_versions_cache
    from sqlalchemy import select

    from app.models.tracked_dataset import TrackedDataset

    if not append_store.is_configured():
        return {"error": "append DB not configured"}

    kind_col = TrackedDataset.scraper_config["kind"].astext.label("kind")
    archive_neon_col = TrackedDataset.scraper_config["archive_neon"].astext.label("archive_neon")
    parquet_only_col = TrackedDataset.scraper_config["parquet_only"].astext.label("parquet_only")
    rows = (await db.execute(
        select(TrackedDataset.id, TrackedDataset.title, TrackedDataset.source_type,
               TrackedDataset.status, kind_col, archive_neon_col, parquet_only_col)
    )).all()
    eligible = {str(r.id) for r in rows if dataset_is_index_mirror_eligible(r)}

    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        await _ensure_state_table(conn)
        state = await conn.fetch(
            f"SELECT dataset_id, table_name FROM {_qt(STATE_TABLE)}")
        victims = [(r["dataset_id"], r["table_name"]) for r in state
                   if str(r["dataset_id"]) not in eligible]
        if apply and victims:
            for dsid, table in victims:
                await conn.execute(f"DROP TABLE IF EXISTS {_qt(table)} CASCADE")
                await conn.execute(
                    f"DELETE FROM {_qt(STATE_TABLE)} WHERE dataset_id = $1", dsid)
    if apply and victims:
        _loaded_versions_cache = None      # checkpoint rows deleted
        from app.services.data_catalog import invalidate_catalog_cache
        invalidate_catalog_cache()
        logger.info("idx: purged %d ineligible mirrored tables", len(victims))
    return {"apply": apply, "purged": len(victims),
            "tables": [t for _, t in victims[:50]]}


async def retry_deferred(*, dataset_id=None, max_csv_mb: int | None = None,
                         force: bool = False) -> int:
    """Clear the deferred marks so the next run re-offers them. Use after moving
    the backfill somewhere with more memory (or raising the cap).

    Both filters exist so the 9 GB of deferred CSVs can be worked off in TIERS
    rather than all at once. Clearing everything re-queues 54 datasets whose
    largest is 3.5 GB, on a 512 MB dyno that also serves the site — the failure
    mode the size gate was introduced to stop. ``max_csv_mb`` re-queues only what
    fits under a chosen ceiling (raise it a step at a time, watching memory), and
    ``dataset_id`` re-queues exactly one.

    A row with no recorded ``csv_bytes`` is left alone by ``max_csv_mb``: unknown
    size is what the gate already treats as too big, and a tiered rollout must
    not smuggle one in.

    ``force`` also clears a CLEAN checkpoint, so a dataset is re-offered at the
    version it already holds — "mirror this one again". It REQUIRES a
    ``dataset_id``: without one it would re-offer all ~900 mirrored datasets and
    re-download the whole corpus, which is not a thing anyone means to ask for.
    On an incremental table a forced re-sync should insert nothing (the CSV
    hashes to rows that are already there), which is exactly what makes it a
    useful check."""
    global _loaded_versions_cache
    if force and dataset_id is None:
        raise ValueError("force requires a dataset_id — clearing every "
                         "checkpoint would re-download the whole corpus")
    if not append_store.is_configured():
        return 0
    where = [] if force else [f"(deferred IS NOT NULL OR attempts >= {MAX_ATTEMPTS})"]
    params: list = []
    if dataset_id is not None:
        params.append(dataset_id)
        where.append(f"dataset_id = ${len(params)}")
    if max_csv_mb:
        params.append(int(max_csv_mb) * 1024 * 1024)
        where.append(f"csv_bytes IS NOT NULL AND csv_bytes <= ${len(params)}")
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        await _ensure_state_table(conn)
        res = await conn.execute(
            f"DELETE FROM {_qt(STATE_TABLE)} WHERE {' AND '.join(where)}", *params)
    n = int(str(res).rsplit(" ", 1)[-1] or 0)
    # "Re-offer them" is read through loaded_versions — a stale cache would
    # make this admin action look like it did nothing until the next deploy.
    _loaded_versions_cache = None
    logger.info("idx: cleared %d deferred checkpoint rows", n)
    return n
