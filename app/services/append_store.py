"""Row-level APPEND archive in a dedicated Postgres (Neon) database.

Why this exists:
    data.gov.il datastore-backed datasets tracked as append_only need a place
    to accumulate rows over time — the source is a live window (flights board)
    or a huge slowly-growing registry (vehicles), and the history must be kept
    and queried by OVER. The old design wrote the accumulation into ODATA's
    CKAN datastore; ODATA's write path is down (500/502) and is being abandoned
    for R2. R2 is object storage (no upsert/queries), so it can't host a
    queryable growing table. This module is the answer: a dedicated Postgres
    (configured via APPEND_DATABASE_URL) holding one table per dataset.

What the DB gives us that the seen-set workaround didn't:
    - Dedup is the DB's job: a UNIQUE index + ``INSERT … ON CONFLICT DO NOTHING``
      replaces the ever-growing ``_appendonly_seen`` list carried in JSONB and
      re-serialized every poll (the write-amplification that forced the windowed
      seen-set for 15-min boards). No seen-set, no windowing needed.
    - ``first_seen`` is a column with ``DEFAULT now()`` — only newly-inserted
      rows get stamped; conflicting (already-seen) rows keep their original
      first_seen. Exactly the "timestamp of each addition" semantics.
    - Keyed datasets (vehicle registry) dedup on the key column (mispar_rechev);
      keyless datasets (flights) dedup on a row_hash of the whole row, so every
      distinct row STATE is captured once.

Connection: a lazily-created asyncpg pool with min_size=0 so the Neon compute
can scale to zero between polls (keeps cost down). All identifiers are quoted,
so Hebrew column names (e.g. החלטות ממשלה fields) work. Every value is stored as
text — archival robustness over typing; callers cast on query.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import socket
import ssl
import time
import uuid as _uuid
from collections import OrderedDict
from contextlib import asynccontextmanager

from app.pg_ssl import asyncpg_ssl_for
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode

import asyncpg

from app.config import settings
from app.services import postgis_schema
from app.services import sql_result_guard

logger = logging.getLogger(__name__)

_pool: asyncpg.Pool | None = None
_pool_lock = asyncio.Lock()

# Second, least-privilege pool for the public SQL consoles and for every
# internal reader that has no business writing (see get_readonly_pool). None
# until first use. There is no fallback: an unset role raises.
_ro_pool: asyncpg.Pool | None = None
_ro_pool_lock = asyncio.Lock()

# Postgres bind-parameter ceiling is 32767; stay well under it.
_MAX_PARAMS = 30000

# Postgres identifier limit: NAMEDATALEN (64) - 1, counted in BYTES.
_MAX_IDENT_BYTES = 63

# Backstop statement timeout for the PUBLIC console role, applied per
# transaction by readonly_txn (see get_readonly_pool).
_READONLY_STATEMENT_TIMEOUT = "30s"

# Every read-only transaction also ends itself if it sits idle this long: a
# client that opens a streaming export and stops reading must not keep a
# connection of the five checked out in an open transaction.
_READONLY_IDLE_TIMEOUT = "30s"

# How long a reader waits for a read-only connection before giving up with
# PublicReadBusy (503 + Retry-After). The pool is five connections shared by
# every public read (tiles, consoles, MCP, Looker, exports); a plain acquire()
# waits forever, so a handful of slow queries used to stall the whole site.
RO_ACQUIRE_S = 5.0
# Scheduled / maintenance jobs on the same pool (profiler sweep, settlement
# harvest, crime index build, health checks) are not a visitor waiting on a
# page: they keep queueing for a connection, long enough to ride out a burst,
# instead of failing after RO_ACQUIRE_S. Pass it as acquire(timeout=...).
RO_BACKGROUND_ACQUIRE_S = 120.0


def is_configured() -> bool:
    return bool(settings.append_database_url)


async def _register_geometry_codec(conn) -> None:
    """Let asyncpg decode PostGIS ``geometry`` instead of failing on it.

    asyncpg ships no codec for the type, and an unknown type is not something it
    shrugs off — a plain ``SELECT geom FROM …`` raises before the console can
    render anything. Every read path is exposed: ``run_readonly_sql`` (the /data
    grid), ``sample_rows``, and ``iter_sql_csv``, which does ``str(rec[c])``
    straight into an exported file.

    Registered per connection rather than per pool because ``geometry`` is not a
    built-in: its OID is handed out when the extension is created, so it differs
    between databases. If PostGIS is absent the type lookup finds nothing and we
    move on — this must never be a reason a connection fails to open.

    **What the user actually sees is hex EWKB, not WKT.** Postgres' text output
    function for geometry emits hex, and a codec decoder is handed bytes with no
    connection to call ST_AsText on, so it cannot do better. That is a
    presentation problem, solved where presentation belongs: ``geom`` is in
    ``_BULK_COLS`` (hidden from the preview) and the console help points at
    ``ST_AsText(geom)``, which returns real WKT. This codec's job is narrower —
    make the raw column survive a SELECT instead of raising.
    """
    # Where PostGIS lives is read here, as each connection opens, so every SQL
    # builder that asks postgis_schema.qschema() names the schema the database
    # actually has (``extensions`` before xhostd's move, ``postgis`` after).
    await postgis_schema.resolve(conn)
    try:
        await conn.set_type_codec(
            "geometry", schema=postgis_schema.schema(),
            encoder=str, decoder=str, format="text",
        )
    except Exception:  # noqa: BLE001 — PostGIS absent, or installed elsewhere
        logger.debug("append_store: no geometry codec registered", exc_info=True)


def _dsn_from(raw: str) -> str:
    """Normalize a Postgres URL into a DSN asyncpg accepts.

    Neon hands out ``postgresql://…?sslmode=require&channel_binding=require``
    (and the SQLAlchemy ``+asyncpg`` suffix may be present). asyncpg takes the
    plain ``postgresql://`` scheme and gets SSL via the ``ssl`` kwarg, not query
    params — so strip the libpq-only params and the dialect suffix."""
    u = urlsplit((raw or "").strip())
    scheme = u.scheme.split("+", 1)[0] or "postgresql"
    q = [
        (k, v) for k, v in parse_qsl(u.query)
        if k.lower() not in ("sslmode", "channel_binding", "options")
    ]
    return urlunsplit((scheme, u.netloc, u.path, urlencode(q), ""))


def _dsn() -> str:
    """DSN for the read/write append pool (the sync/poll pipeline)."""
    return _dsn_from(settings.append_database_url)


async def get_pool() -> asyncpg.Pool:
    global _pool
    if _pool is None:
        async with _pool_lock:
            if _pool is None:
                ctx = asyncpg_ssl_for(_dsn())
                _pool = await asyncpg.create_pool(
                    dsn=_dsn(),
                    ssl=ctx,
                    min_size=0,      # let Neon scale to zero between polls
                    max_size=5,
                    command_timeout=180,
                    init=_register_geometry_codec,
                )
                logger.info("append_store: connection pool created")
    return _pool


_DEFAULT_ACQUIRE = object()


class _BoundedAcquire:
    """pool.acquire() that gives up after a timeout with PublicReadBusy."""

    __slots__ = ("_ctx",)

    def __init__(self, ctx):
        self._ctx = ctx

    async def __aenter__(self):
        try:
            return await self._ctx.__aenter__()
        except asyncio.TimeoutError as e:
            raise PublicReadBusy("no read-only connection available") from e

    async def __aexit__(self, *exc):
        return await self._ctx.__aexit__(*exc)

    def __await__(self):
        return self.__aenter__().__await__()


class BoundedPool:
    """The read-only pool as every caller sees it: ``acquire()`` waits at most
    RO_ACQUIRE_S (or an explicit ``timeout``) for a connection, then raises
    PublicReadBusy instead of queueing forever. Everything else is the
    asyncpg pool's own."""

    def __init__(self, pool):
        self._pool = pool

    def acquire(self, *, timeout=_DEFAULT_ACQUIRE):
        if timeout is _DEFAULT_ACQUIRE:
            timeout = RO_ACQUIRE_S
        return _BoundedAcquire(self._pool.acquire(timeout=timeout))

    def __getattr__(self, name):
        return getattr(self._pool, name)


async def ro_txn_limits(conn) -> None:
    """``SET LOCAL idle_in_transaction_session_timeout`` for a read-only
    transaction (per transaction: a transaction-mode pooler refuses it as a
    startup parameter, see get_readonly_pool)."""
    await conn.execute(
        f"SET LOCAL idle_in_transaction_session_timeout = '{_READONLY_IDLE_TIMEOUT}'")


async def get_readonly_pool() -> "BoundedPool":
    """Pool for the PUBLIC SQL consoles ONLY (append run_readonly_sql, knesset
    run_sql / iter_sql_csv).

    Connects to the SAME append DB as get_pool() but authenticates as a dedicated
    least-privilege role (APPEND_READONLY_DATABASE_URL) that has been GRANTed
    SELECT only — so a write attempted through a console is refused by Postgres
    itself (permission denied), not merely by the app's READ ONLY transaction and
    keyword denylist. That DB-level denial is the point: it removes the single
    point of failure where the app-layer guard was the only thing between an
    arbitrary user SELECT and a full-privilege role.

    **Fails closed.** There is no fallback to the read/write pool. There used to
    be one, with a one-time warning, so an unprovisioned environment kept
    working — but that made the strongest guard the easiest one to lose: a
    missing environment variable silently handed the public console a
    full-privilege role, and the only trace was a single log line nobody reads.
    That was survivable while the secrets lived in a physically separate
    database. It is not survivable once the application's own tables share a
    database with the console, which is where the xhostd migration takes us.
    So: no role, no console.

    The app-layer guards (single statement, SELECT/WITH only, READ ONLY tx,
    statement_timeout, row caps) still apply — this is defense-in-depth, not a
    replacement for them.

    Every console path sets its own ``SET LOCAL statement_timeout`` (10s for
    run_readonly_sql, 20s for knesset run_sql, 8s for sample_rows, 60s for the
    CSV exports). Every other reader on this pool goes through readonly_txn,
    which applies a 30-second backstop (_READONLY_STATEMENT_TIMEOUT) as
    ``SET LOCAL statement_timeout`` inside a READ ONLY transaction. That
    matters because index tables hold TOASTed geometry: a query touching a
    large geometry column was measured at 46 SECONDS of compute, and an
    unbounded one pins the endpoint for as long as it runs.

    The backstop is per transaction, not per connection. On xhostd this URL
    defaults to DATABASE_URL_READONLY, which can go through a transaction-mode
    PgBouncer. PgBouncer refuses statement_timeout as a startup parameter
    ("unsupported startup parameter"), so a ``server_settings`` timeout here
    would stop the pool from connecting at all, and a session-level SET would
    not survive the pooler. ``command_timeout`` below (180s, client-side:
    asyncpg cancels the query) stays as the outer limit. None of this applies
    to get_pool(), whose COPY/backfill work legitimately runs long.

    A new reader on this pool uses readonly_txn, or opens its own READ ONLY
    transaction whose first statement is ``SET LOCAL statement_timeout``.
"""
    global _ro_pool
    raw = (settings.append_readonly_database_url or "").strip()
    if not raw:
        raise RuntimeError(
            "APPEND_READONLY_DATABASE_URL is not set. The public SQL consoles "
            "refuse to run without the least-privilege role rather than falling "
            "back to the read/write pool. Provision the role "
            "(scripts/create_append_readonly_role.sql) and set the variable."
        )
    if _ro_pool is None:
        async with _ro_pool_lock:
            if _ro_pool is None:
                ctx = asyncpg_ssl_for(_dsn_from(raw))
                _ro_pool = await asyncpg.create_pool(
                    dsn=_dsn_from(raw),
                    ssl=ctx,
                    min_size=0,      # let Neon scale to zero between queries
                    max_size=5,
                    command_timeout=180,
                    # No server_settings statement_timeout: a transaction-mode
                    # pooler refuses it at connect. readonly_txn applies it per
                    # transaction instead. See the docstring.
                    init=_register_geometry_codec,
                )
                logger.info("append_store: read-only connection pool created")
    return BoundedPool(_ro_pool)


@asynccontextmanager
async def readonly_txn(timeout: str = _READONLY_STATEMENT_TIMEOUT, *,
                       acquire_timeout: float | None = None):
    """Yield a read-only-pool connection inside a READ ONLY transaction whose
    first statement is ``SET LOCAL statement_timeout = <timeout>``.

    This is the 30-second backstop that used to sit on the pool's connections
    (see get_readonly_pool). SET LOCAL lasts until the transaction ends, so it
    holds through a transaction-mode pooler and never leaks to the next client
    of the server connection. ``timeout`` is a Postgres duration such as
    "30s" or "500ms"; it is validated because SET takes no bind parameters.
    ``acquire_timeout`` overrides RO_ACQUIRE_S (background jobs pass
    RO_BACKGROUND_ACQUIRE_S).
    """
    if not re.fullmatch(r"\d+(?:ms|s|min)?", timeout or ""):
        raise ValueError(f"invalid statement_timeout: {timeout!r}")
    pool = await get_readonly_pool()
    acq = (pool.acquire() if acquire_timeout is None
           else pool.acquire(timeout=acquire_timeout))
    async with acq as conn:
        async with conn.transaction(readonly=True):
            await conn.execute(f"SET LOCAL statement_timeout = '{timeout}'")
            await ro_txn_limits(conn)
            yield conn


class PublicReadBusy(Exception):
    """A public archive read could not get a connection in time, or ran past its
    statement_timeout. The API answers 503 with Retry-After (see app.main)."""


class ReadGate:
    """At most ``concurrency`` reads of one kind run at a time and at most
    ``queue`` wait; past that, PublicReadBusy at once (503 + Retry-After).

    The public query APIs (prices, deals, nadlan) each run app-built SQL over
    multi-million-row tables. On 2026-12-14 a barcode crawler, under the per-IP
    rate limit, kept enough price queries running to saturate the database: the
    app's own pool ran dry and the whole site answered 500 for an hour. A gate
    per API bounds what any one of them can take. Rebinds to the running loop,
    so a process that runs several loops (the test suite) never shares one."""

    def __init__(self, name: str, concurrency: int, queue: int):
        self.name, self.concurrency, self.queue = name, concurrency, queue
        self.active = 0
        self.waiting = 0
        self.busy = 0
        self._sem: asyncio.Semaphore | None = None
        self._loop = None

    @asynccontextmanager
    async def admit(self):
        loop = asyncio.get_running_loop()
        if self._loop is not loop:
            self._loop, self._sem = loop, asyncio.Semaphore(self.concurrency)
            self.active = self.waiting = 0
        if self.active >= self.concurrency and self.waiting >= self.queue:
            self.busy += 1
            raise PublicReadBusy(f"{self.name} queries are at capacity")
        self.waiting += 1
        try:
            await self._sem.acquire()
        finally:
            self.waiting -= 1
        self.active += 1
        try:
            yield
        finally:
            self.active -= 1
            self._sem.release()


async def gated_fetch(gate: ReadGate, sql: str, args, timeout_ms: int,
                      search_path: str | None = None) -> list[dict]:
    """Run one app-built public read on the read-only pool, through ``gate``.

    READ ONLY transaction, ``statement_timeout = timeout_ms``; a statement the
    timeout cancels is PublicReadBusy (503), not a 500."""
    async with gate.admit():
        pool = await get_readonly_pool()
        async with pool.acquire() as conn:
            async with conn.transaction(readonly=True):
                await conn.execute(f"SET LOCAL statement_timeout = {int(timeout_ms)}")
                await ro_txn_limits(conn)
                if search_path:
                    await conn.execute(f"SET LOCAL search_path = {search_path}")
                try:
                    rows = await conn.fetch(sql, *args)
                except asyncpg.exceptions.QueryCanceledError as e:
                    raise PublicReadBusy(f"{gate.name} query ran past its time limit") from e
    return [dict(r) for r in rows]


# Streaming CSV exports (archive download.csv, the consoles' export.csv) hold
# a read-only connection for up to PUBLIC_CSV_TIMEOUT each. At most two run at
# once, site-wide, and none wait: a third is PublicReadBusy (503) at once, so
# exports can never take the pool from the tiles and the consoles.
CSV_EXPORT_GATE = ReadGate("csv-export", concurrency=2, queue=0)


# Public archive reads (rows page, datastore_search, item history, CSV
# download) used to borrow from get_pool(): the WRITE pool, five connections,
# no statement_timeout and no acquire timeout. Five slow ILIKE searches over
# the 3.8M-row deals table were enough to stall the worker's push-version and
# every other archive read behind them. They now run on the read-only pool
# (separate connections from the writers) inside a READ ONLY transaction with a
# statement_timeout, and wait at most PUBLIC_READ_ACQUIRE_S for a connection.
PUBLIC_READ_TIMEOUT = "20s"
PUBLIC_CSV_TIMEOUT = "15min"
PUBLIC_READ_ACQUIRE_S = 10.0


@asynccontextmanager
async def public_read(timeout: str = PUBLIC_READ_TIMEOUT):
    """Yield a connection for an app-built PUBLIC read, bounded in time.

    Uses the read-only pool when it is provisioned. Without it (local dev,
    tests) it falls back to the write pool, still inside a READ ONLY
    transaction with the same statement_timeout: the SQL here is built by the
    app, not by the visitor, so the fallback is about pool isolation, not
    privilege.
    """
    if not re.fullmatch(r"\d+(?:ms|s|min)?", timeout or ""):
        raise ValueError(f"invalid statement_timeout: {timeout!r}")
    if (settings.append_readonly_database_url or "").strip():
        pool = await get_readonly_pool()
    else:
        pool = await get_pool()
    acq = pool.acquire(timeout=PUBLIC_READ_ACQUIRE_S)
    try:
        conn = await acq.__aenter__()
    except asyncio.TimeoutError as e:
        raise PublicReadBusy("no archive connection available") from e
    try:
        async with conn.transaction(readonly=True):
            await conn.execute(f"SET LOCAL statement_timeout = '{timeout}'")
            await ro_txn_limits(conn)
            try:
                yield conn
            except asyncpg.exceptions.QueryCanceledError as e:
                raise PublicReadBusy("archive query ran past its time limit") from e
    except BaseException as e:
        if not await acq.__aexit__(type(e), e, e.__traceback__):
            raise
    else:
        await acq.__aexit__(None, None, None)


def table_name(ds) -> str:
    """Stable, readable, unique table name for a tracked dataset.

    ``append_<sanitized ckan_name>_<id8>`` — the id suffix guarantees no
    collision between two datasets that share a ckan_name. Clamped to Postgres'
    63-char identifier limit."""
    base = re.sub(r"[^a-z0-9_]+", "_", (ds.ckan_name or "").lower()).strip("_") or "ds"
    sid = str(ds.id).replace("-", "")[:8]
    return f"append_{base}"[:54] + f"_{sid}"


def table_name_for_resource(ds, resource_id: str) -> str:
    """Per-RESOURCE NEON table for a multi-resource dataset archived to NEON
    (e.g. one CSV per year → one queryable table per year).

    ``append_<base>_<dsid8>_<rid8>`` — dsid8 keeps two datasets that share a
    ckan_name apart, rid8 keeps the dataset's resources apart. Clamped to the
    63-char identifier limit (reserve 18 = ``_<8>_<8>`` for the two suffixes)."""
    base = re.sub(r"[^a-z0-9_]+", "_", (ds.ckan_name or "").lower()).strip("_") or "ds"
    dsid = str(ds.id).replace("-", "")[:8]
    rid = str(resource_id).replace("-", "")[:8]
    return f"append_{base}"[:63 - 18].rstrip("_") + f"_{dsid}_{rid}"


def table_name_for_scraper_resource(ds, resource_name: str) -> str:
    """Per-RESOURCE NEON table for a SCRAPER dataset that publishes several
    tabular resources in one version (ykpubdata's building register and its
    documents corpus: different grains, different columns, one version).

    Same shape as ``table_name_for_resource``, but keyed by the resource NAME
    rather than a datastore resource id — a scraper resource has no id, and the
    r2 key it lands under is minted fresh every version. The name is hashed
    rather than sanitized: it is Hebrew, and a Postgres identifier is clipped at
    63 BYTES, so pasting it in would leave neither a legible nor a unique
    suffix. Hashing makes the table STABLE ACROSS VERSIONS, which is the whole
    point — a renamed resource starts a new table, which is the honest outcome
    (its rows genuinely stopped being published under the old name)."""
    base = re.sub(r"[^a-z0-9_]+", "_", (ds.ckan_name or "").lower()).strip("_") or "ds"
    dsid = str(ds.id).replace("-", "")[:8]
    rid = hashlib.sha1(str(resource_name).encode("utf-8")).hexdigest()[:8]
    return f"append_{base}"[:63 - 18].rstrip("_") + f"_{dsid}_{rid}"


def _qi(name: str) -> str:
    """Quote a SQL identifier (supports Hebrew/Unicode column names)."""
    return '"' + str(name).replace('"', '""') + '"'


def clip_ident_bytes(name: str, limit: int = _MAX_IDENT_BYTES) -> str:
    """Truncate an identifier to ``limit`` UTF-8 BYTES on a character boundary.

    Postgres caps identifiers at NAMEDATALEN-1 = 63 **bytes**, not characters,
    and truncates anything longer SILENTLY. A Hebrew letter is 2 bytes, so a
    55-character Hebrew header is 94 bytes and the server stores it as ~38
    characters. Callers must therefore reason about the CLIPPED name, never the
    raw one (see safe_column_names)."""
    raw = str(name).encode("utf-8")
    if len(raw) <= limit:
        return str(name)
    # errors="ignore" drops a partial trailing character rather than raising.
    return raw[:limit].decode("utf-8", "ignore")


def safe_column_names(headers: list[str]) -> list[str]:
    """CSV headers → column names that are unique, non-empty and ≤63 bytes.

    Returned in the SAME order as ``headers`` so callers can zip them back to
    the CSV's positional values.

    Why this is not just ``name[:63]``: the 63-byte clip is what Postgres itself
    applies, so two *distinct* long Hebrew headers sharing a prefix collapse to
    the SAME identifier — e.g. "…שעבדו בשנת 2008 בעלי השכלה על תיכונית" and
    "…שעבדו בשנת 2008 בעלי תואר אקדמי" both clip to "…בעלי", and the CREATE TABLE
    fails with DuplicateColumnError. Dedup therefore has to run on the clipped
    names, and the "_2"/"_3" disambiguating suffix has to fit INSIDE the same
    63-byte budget (mirrors the reasoning in _index_name)."""
    out: list[str] = []
    seen: dict[str, int] = {}
    for i, raw in enumerate(headers):
        name = clip_ident_bytes((str(raw) if raw is not None else "").strip()
                                .replace("\x00", "")) or f"col_{i + 1}"
        key = name.lower()
        if key in seen:
            seen[key] += 1
            suffix = f"_{seen[key]}"
            name = clip_ident_bytes(
                name, _MAX_IDENT_BYTES - len(suffix.encode("utf-8"))) + suffix
        else:
            seen[key] = 0
        out.append(name)
    return out


def csv_stream_layout(header: list[str]) -> tuple[list[str], list[int], list[str]]:
    """``(safe, keep, cols)`` for a streamed CSV's header row.

    ``safe`` is every header made a legal column (safe_column_names), ``keep``
    the positions loaded (blank-headed columns and ``_id`` are dropped), and
    ``cols`` the loaded columns in order. Shared by the SQL stream loader
    (api/worker._neon_stream_load_file) and the cold-tier ingest
    (cold_ingest): the row identity is a hash of exactly these values, so the
    two must read a file the same way or an unchanged row looks new."""
    safe = safe_column_names(header)
    keep = [i for i, raw in enumerate(header)
            if (raw or "").strip() and safe[i] != "_id"]
    return safe, keep, [safe[i] for i in keep]


def csv_stream_row(row: list[str], safe: list[str], keep: list[int]) -> dict:
    """One streamed CSV row as the loader stores it: text, a missing or empty
    cell is ``""``."""
    return {safe[i]: (row[i] if i < len(row) else "") or "" for i in keep}


def _index_name(table: str, suffix: str) -> str:
    """Collision-safe index name ≤63 chars (Postgres identifier limit).

    Naively ``f"{table}_{suffix}"[:63]`` BREAKS when ``table`` is already ~63
    chars: the truncation drops the suffix and the index name ends up EQUAL to
    the table name, so ``CREATE UNIQUE INDEX IF NOT EXISTS`` sees the name as
    already taken (by the table) and silently creates nothing — leaving the
    table with no unique index, which then makes every ``ON CONFLICT`` insert
    fail. When the plain name fits and differs from the table, use it; otherwise
    fall back to a hashed name that's guaranteed distinct and within the limit."""
    name = f"{table}_{suffix}"
    if len(name) <= 63 and name != table:
        return name
    h = hashlib.md5(table.encode("utf-8")).hexdigest()[:8]
    return f"{table[:48]}_{suffix}_{h}"[:63]


async def drop_table(table: str) -> None:
    """Drop a dataset's append table (used to reset a mis-created table before a
    clean re-seed). Idempotent.

    CASCADE: a view laid over dataset tables (prices_unified's uniform views)
    must never block a reset. The view's owner rebuilds it on its next check."""
    pool = await get_pool()
    async with pool.acquire() as conn:
        await conn.execute(f'DROP TABLE IF EXISTS {_qi(table)} CASCADE')


def tables_from_mappings(ds, mappings: dict | None) -> list[dict]:
    """The physical NEON table(s) behind one dataset version, in a STABLE order.

    Returns ``[{"table", "resource_id", "resource_name"}]`` — one entry for a
    single-table dataset, one per datastore resource for a multi-resource NEON
    dataset (``append_db_multi``), falling back to the deterministic
    ``table_name(ds)`` when the version carries no mapping at all.

    THE SINGLE SOURCE OF TRUTH for that resolution. It used to live only in
    data_catalog, while app/api/append.py looked for ``append_table`` and nothing
    else — so every one of the seven public append endpoints served a
    multi-resource dataset from a single-table name that does not exist. All 7
    such datasets reported 0 rows, an empty CSV and a 404 schema while their rows
    sat in NEON, and /api/append/datastore_search answered MCP's
    query_dataset_rows with ``total: 0``: a consumer, human or model, concludes
    "empty dataset" rather than "failed read". Two readers of one JSONB shape is
    what made that possible, so there is now one.

    Order comes from ``_resource_ids``, NOT from iterating ``_append_tables``.
    That mapping arrives out of JSONB, and Postgres does not preserve object key
    order in jsonb (keys are stored sorted by length, then bytewise) — so
    iterating it would make "the dataset's first table" depend on how the
    resource UUIDs happen to sort. Callers default to the first entry, so that
    order is user-visible and has to be the order the resources were registered
    in.

    TWO SHAPES of ``_append_tables`` are accepted:

      * ``{resource_id: table}`` — CKAN multi-resource datasets
        (``append_db_multi``, written by delta_archiver), ordered by the
        ``_resource_ids`` list beside it and named by ``_names``;
      * ``[{"resource": name, "table": table}, …]`` — SCRAPER datasets, which
        have no resource ids to order by. A jsonb ARRAY keeps its order, so the
        shape carries its own answer instead of depending on a second key."""
    m = mappings or {}
    multi = m.get("_append_tables")
    if isinstance(multi, list) and multi:
        out: list[dict] = []
        for entry in multi:
            if not isinstance(entry, dict) or not entry.get("table"):
                continue
            name = entry.get("resource") or entry.get("resource_name")
            out.append({
                "table": entry["table"],
                # A scraper resource has no id; its NAME is how a caller selects
                # it (``?table=נתוני הסורק``) — see app/api/append.py::_pick.
                "resource_id": None,
                "resource_name": name,
            })
        if out:
            return out
    if isinstance(multi, dict) and multi:
        names = m.get("_names") or {}
        order = [str(r) for r in (m.get("_resource_ids") or []) if str(r) in multi]
        order += [r for r in multi if r not in order]
        return [
            {"table": multi[r], "resource_id": r, "resource_name": names.get(r)}
            for r in order if multi.get(r)
        ]
    single = m.get("append_table")
    rid = getattr(ds, "resource_id", None)
    if isinstance(single, str) and single:
        return [{"table": single, "resource_id": rid, "resource_name": None}]
    return [{"table": table_name(ds), "resource_id": rid, "resource_name": None}]


# ── The dedup hash's column type ─────────────────────────────────────────────
#
# The hash used to be stored as 64-char hex TEXT with a UNIQUE index on it: 65
# bytes a row plus an index entry of about the same, ~23 GB of a ~60 GB database
# (2026-09-25) — wider than the data itself in narrow tables. It is now a
# ``uuid`` holding the FIRST 128 BITS of the same digest (16 bytes), for new
# tables at creation and for old ones through app/services/hash_compaction.py.
#
# Old and new tables coexist, so every writer asks the TABLE which type it has
# and writes that shape. Never the other way round: a short hash written into a
# column still holding long ones gives every existing row a new identity, and
# the next load silently doubles the table (text accepts either, nothing
# errors). 128 bits of SHA-256/md5 keep the collision odds at nil for any table
# this archive will ever hold.

_UUID_HASH_COLS: set[tuple[str, str, str]] = set()


async def hash_column_is_uuid(conn, table: str, column: str = "row_hash",
                              schema: str = "public") -> bool:
    """Whether ``schema.table.column`` is already the compact uuid hash.

    Only a uuid answer is cached: a column never goes back to text, while a text
    one may be converted at any moment by the compaction job."""
    key = (schema, table, column)
    if key in _UUID_HASH_COLS:
        return True
    t = await conn.fetchval(
        "SELECT data_type FROM information_schema.columns "
        "WHERE table_schema=$1 AND table_name=$2 AND column_name=$3",
        schema, table, column)
    if t == "uuid":
        _UUID_HASH_COLS.add(key)
        return True
    return False


def mark_hash_uuid(table: str, column: str = "row_hash", schema: str = "public") -> None:
    """Record that a column was just converted (the compaction job calls this)."""
    _UUID_HASH_COLS.add((schema, table, column))


def compact_hash(hex_digest: str) -> _uuid.UUID:
    """The uuid form of a hex digest: its first 128 bits."""
    return _uuid.UUID(hex_digest[:32])


# ── Row validity: last_seen and the partial dedup index ──────────────────────
#
# ``last_seen`` is NULL while a row is in force and set to the poll's start
# time when a FULL pass of the source no longer returned it (see PassTracker).
# The dedup index then covers only the open rows:
#
#     UNIQUE (row_hash) WHERE last_seen IS NULL
#
# so a closed state that comes back opens a NEW interval instead of being
# swallowed by the old one. New tables get that index at creation; existing
# ones are converted by app/services/index_migration.py. As with the hash type,
# the two coexist, so every writer asks the TABLE which index it has
# (open_index_ready) and builds the matching ON CONFLICT clause: the partial
# clause against a full-only index is an error ("no unique or exclusion
# constraint matching"), and nothing may close rows on a table that still
# dedups closed content against open content.

OPEN_PREDICATE = '"last_seen" IS NULL'
_OPEN_INDEX_TABLES: set[tuple[str, str]] = set()
_INDEXDEF_RE = re.compile(r"\bUSING\s+\w+\s+\((.*)\)\s*$", re.IGNORECASE | re.DOTALL)
_PARTIAL_SUFFIX_RE = re.compile(r"\s+WHERE\s+\(\s*last_seen\s+IS\s+NULL\s*\)\s*$",
                                re.IGNORECASE)


def _unquote_ident(s: str) -> str:
    s = s.strip()
    if len(s) >= 2 and s[0] == '"' and s[-1] == '"':
        return s[1:-1].replace('""', '"')
    return s


def classify_unique_indexes(rows: list[dict]) -> list[dict]:
    """``[{name, column, partial}]`` for the UNIQUE indexes among pg_indexes rows.

    Read from ``indexdef`` (the predicate), not from the index name: a long
    table gets a hashed name (see _index_name), so "ends in open_uq" proves
    nothing. ``column`` is None for a multi-column or expression index, which
    no dedup clause here targets. Pure."""
    out: list[dict] = []
    for r in rows:
        d = (r.get("indexdef") or "").strip()
        if not d.upper().startswith("CREATE UNIQUE INDEX"):
            continue
        partial = bool(_PARTIAL_SUFFIX_RE.search(d))
        body = _PARTIAL_SUFFIX_RE.sub("", d)
        if not partial and re.search(r"\)\s+WHERE\s+", body, re.IGNORECASE):
            continue  # some other predicate: not a dedup index of ours
        m = _INDEXDEF_RE.search(body)
        cols = m.group(1) if m else ""
        column = None
        if cols and "," not in cols and "(" not in cols:
            column = _unquote_ident(cols)
        out.append({"name": _unquote_ident(r.get("indexname") or ""),
                    "column": column, "partial": partial})
    return out


async def open_index_ready(conn, table: str, column: str = "row_hash") -> bool:
    """Whether ``table`` dedups ``column`` with the partial (open rows) index.

    Only a yes is cached: a table never goes back, while a no may turn into a
    yes at any moment (the migration job, or ensure_table on a new table)."""
    if (table, column) in _OPEN_INDEX_TABLES:
        return True
    rows = await conn.fetch(
        "SELECT indexname, indexdef FROM pg_indexes "
        "WHERE schemaname='public' AND tablename=$1", table)
    ready = any(u["partial"] and u["column"] == column
                for u in classify_unique_indexes([dict(r) for r in rows]))
    if ready:
        _OPEN_INDEX_TABLES.add((table, column))
    return ready


def mark_open_index(table: str, column: str = "row_hash") -> None:
    """Record that a table was just converted (the migration job calls this)."""
    _OPEN_INDEX_TABLES.add((table, column))


def row_hash(row: dict, cols: list[str], *, exclude: tuple[str, ...] = ()) -> str:
    """SHA-256 over the row's column values (str-coerced, None→''), used as the
    dedup identity for keyless datasets. Matches version_detector._row_identity
    semantics so behavior is consistent.

    ``exclude`` drops columns from the identity WITHOUT dropping them from the
    row. It exists for one specific shape: a sampled source stamps each row with
    the moment it was read, and that stamp is a source column like any other. Hash
    it and the identity changes on every single pass, so the dedup can never fire
    and an unchanged item is filed again in full — the plan register reached
    178,241 rows for 38,111 plans (4.68 copies each) that way, and three identical
    scrapes on one day added exactly 3 × 36,784. What the archive is supposed to
    record is a row per CHANGE, not a row per LOOK.

    Excluding is only half of it; see build_insert, which then refreshes the stamp
    on the surviving row so "when did we last confirm this" is not lost with the
    duplicate."""
    hashed = [c for c in cols if c not in exclude] if exclude else cols
    canonical = json.dumps(
        {c: ("" if row.get(c) is None else str(row.get(c))) for c in hashed},
        sort_keys=True,
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def build_insert(
    table: str,
    cols: list[str],
    chunk: list[dict],
    *,
    key_col: str | None,
    keyless: bool,
    first_seen=None,  # datetime | None — explicit backfill timestamp, else now()
    stamp_col: str | None = None,
    hash_uuid: bool = False,
    partial_open: bool = False,
    idents_out: list | None = None,
) -> tuple[str, list]:
    """Build one multi-row ``INSERT … ON CONFLICT`` for a chunk.

    Pure (no DB) so it's unit-testable. Dedups within the chunk by the conflict
    identity (so a single statement can't carry the same key twice). ``first_seen``
    defaults to ``now()`` inline ("first seen this poll"); pass an explicit
    timestamp (ISO string) to backfill historical dates (e.g. a retroactive seed
    from per-version snapshots — each row stamped with the version's date, oldest
    first, so ON CONFLICT keeps the earliest). Keyless rows also carry the
    computed ``row_hash``. Returns (sql, params); sql is "" when the chunk has
    nothing to insert.

    ``stamp_col`` names the source's own "when was this sampled" column, and
    turns the conflict clause from DO NOTHING into DO UPDATE of that one column.
    Without it, excluding the stamp from the identity (see row_hash) would fix
    the duplication by throwing the freshness away: the row would keep the stamp
    of the FIRST pass that saw it and there would be no way to tell a fact
    re-confirmed this morning from one last seen in June. With it the two dates
    say different things and both are true — ``first_seen`` is when OVER first
    stored the row, the stamp is when the source last showed it unchanged.

    Only the stamp is updated, never a content column: a row that differs in any
    hashed field is a different identity and inserts on its own, so an UPDATE
    reaching content would be rewriting history rather than dating it.

    ``hash_uuid`` binds the compact form (see hash_column_is_uuid) — pass what
    the TABLE's column is, never a guess.

    ``partial_open`` targets the partial dedup index (``WHERE last_seen IS
    NULL``, see open_index_ready): only OPEN rows conflict, so content that was
    closed by a full pass and comes back opens a new validity interval. Same
    rule as hash_uuid: pass what the table has. Off, the statement is exactly
    what it was before validity existed.

    ``idents_out`` receives the identity of every row the statement carries
    (the bound hash, or the key text), so a PassTracker records exactly what
    was written and never a re-derivation of it. A NULL key is left out: it is
    stored as NULL, matches nothing, and no pass can vouch for it."""
    insert_cols = list(cols) + ["first_seen"] + (["row_hash"] if keyless else [])
    conflict_target = "row_hash" if keyless else key_col
    # A stamp that isn't in this table's columns is a manifest declaring a column
    # the CSV didn't carry; ignore it rather than build SQL naming nothing.
    stamp = stamp_col if (stamp_col and stamp_col in cols) else None
    hash_exclude = (stamp,) if stamp else ()
    values_sql: list[str] = []
    params: list = []
    seen_local: set[str] = set()
    p = 1
    for r in chunk:
        if keyless:
            ident = row_hash(r, cols, exclude=hash_exclude)
        else:
            kv = r.get(key_col)
            ident = "" if kv is None else str(kv)
        if ident in seen_local:
            continue
        seen_local.add(ident)
        placeholders: list[str] = []
        for c in cols:
            v = r.get(c)
            params.append(None if v is None else str(v))
            placeholders.append(f"${p}")
            p += 1
        if first_seen is not None:
            # asyncpg binds this against the timestamptz column, so it must be a
            # datetime instance (a str raises DataError). Callers pass a
            # tz-aware datetime for retroactive backfill.
            params.append(first_seen)
            placeholders.append(f"${p}")
            p += 1
        else:
            placeholders.append("now()")
        if keyless:
            bound = compact_hash(ident) if hash_uuid else ident
            params.append(bound)
            placeholders.append(f"${p}")
            p += 1
            if idents_out is not None:
                idents_out.append(bound)
        elif idents_out is not None and r.get(key_col) is not None:
            idents_out.append(ident)
        values_sql.append("(" + ",".join(placeholders) + ")")
    if not values_sql:
        return "", []
    cols_sql = ",".join(_qi(c) for c in insert_cols)
    # DO UPDATE cannot touch the same row twice in one statement — Postgres
    # raises rather than picking a winner. The seen_local dedup above already
    # guarantees it can't: it collapses the chunk by this same identity, and the
    # identity now ignores the stamp, so two readings of one unchanged item
    # inside a chunk become one VALUES row before the SQL is built.
    on_conflict = (
        f"DO UPDATE SET {_qi(stamp)} = EXCLUDED.{_qi(stamp)}" if stamp
        else "DO NOTHING"
    )
    where_open = f" WHERE {OPEN_PREDICATE}" if partial_open else ""
    sql = (
        f"INSERT INTO {_qi(table)} ({cols_sql}) VALUES {','.join(values_sql)} "
        f"ON CONFLICT ({_qi(conflict_target)}){where_open} {on_conflict}"
    )
    return sql, params


def chunk_size_for(num_cols: int, keyless: bool) -> int:
    """Rows per INSERT so total bind params stay under the Postgres ceiling."""
    per_row = num_cols + (1 if keyless else 0)  # first_seen uses now(), no param
    return max(1, _MAX_PARAMS // max(1, per_row))


async def ensure_table(table: str, source_cols: list[str], *, key_col: str | None, keyless: bool) -> None:
    """Create the dataset's table if absent; otherwise add any newly-appeared
    source columns (schema drift). Then ensure the dedup UNIQUE index exists.

    Validity: every table gets ``last_seen`` (a catalog-only ADD COLUMN on an
    existing one). A table with NO dedup index yet gets the partial one
    (``WHERE last_seen IS NULL``); one that already has the full index keeps it
    until app/services/index_migration.py converts it CONCURRENTLY. Building it
    here instead would rebuild the largest tables' indexes inside a poll, under
    a write lock. A source that itself publishes a column called ``last_seen``
    keeps the old full index: its column is data, not a validity stamp."""
    validity = "last_seen" not in source_cols
    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema='public' AND table_name=$1",
            table,
        )
        existing = {r["column_name"] for r in rows}
        if not existing:
            cols_sql = ", ".join(f"{_qi(c)} text" for c in source_cols)
            hashcol = ', "row_hash" uuid' if keyless else ""
            seencol = ', "last_seen" timestamptz' if validity else ""
            try:
                await conn.execute(
                    f'CREATE TABLE IF NOT EXISTS {_qi(table)} '
                    f'({cols_sql}, "first_seen" timestamptz NOT NULL DEFAULT now()'
                    f'{seencol}{hashcol})'
                )
            except (asyncpg.DuplicateTableError, asyncpg.UniqueViolationError):
                # CREATE TABLE IF NOT EXISTS isn't atomic against the pg_type
                # catalog: two concurrent polls of the same dataset can race and
                # one loses with a pg_type_typname duplicate. Benign — the table
                # now exists; fall through to the column/index reconciliation.
                pass
            _catalog_changed()  # a new dataset's first import: list it now
            existing = source_cols  # treat as present for the drift pass below
        else:
            for c in source_cols:
                if c not in existing:
                    await conn.execute(
                        f'ALTER TABLE {_qi(table)} ADD COLUMN IF NOT EXISTS {_qi(c)} text'
                    )
            if keyless and "row_hash" not in existing:
                # A new, empty column: nothing to stay compatible with.
                await conn.execute(
                    f'ALTER TABLE {_qi(table)} ADD COLUMN IF NOT EXISTS "row_hash" uuid'
                )
            if validity and "last_seen" not in existing:
                # Nullable, no default: Postgres records it in the catalog and
                # rewrites nothing, and every existing row reads as open.
                await conn.execute(
                    f'ALTER TABLE {_qi(table)} ADD COLUMN IF NOT EXISTS "last_seen" timestamptz'
                )
        target = "row_hash" if keyless else key_col
        if not validity:
            idx = _index_name(table, "uq")
            await conn.execute(
                f'CREATE UNIQUE INDEX IF NOT EXISTS {_qi(idx)} ON {_qi(table)} ({_qi(target)})'
            )
            return
        ix_rows = await conn.fetch(
            "SELECT indexname, indexdef FROM pg_indexes "
            "WHERE schemaname='public' AND tablename=$1", table)
        uniq = [u for u in classify_unique_indexes([dict(r) for r in ix_rows])
                if u["column"] == target]
        if any(u["partial"] for u in uniq):
            mark_open_index(table, target)
            return
        if uniq:
            return  # a full index: index_migration converts it, never a poll
        try:
            await conn.execute(
                f'CREATE UNIQUE INDEX IF NOT EXISTS {_qi(_index_name(table, "open_uq"))} '
                f'ON {_qi(table)} ({_qi(target)}) WHERE {OPEN_PREDICATE}'
            )
        except asyncpg.UniqueViolationError:
            pass  # a concurrent poll created it first (same race as the table)
        mark_open_index(table, target)


async def append_rows(
    table: str,
    source_cols: list[str],
    rows: list[dict],
    *,
    key_col: str | None,
    keyless: bool,
    first_seen: str | None = None,
    stamp_col: str | None = None,
    tracker: "PassTracker | None" = None,
) -> int:
    """Insert ``rows`` into ``table``, skipping ones already present (by key or
    row_hash). Returns the number actually inserted (parsed from the INSERT
    command tags). Assumes ensure_table has run for this (table, cols, mode).
    ``first_seen`` (ISO timestamp) backfills historical dates; default ``now()``.
    ``stamp_col`` is the source's sampling-time column — see build_insert.

    NOTE the return value's meaning shifts with ``stamp_col``: the command tag
    counts rows AFFECTED, and a DO UPDATE affects the row it refreshed. So this
    returns inserts+refreshes, not inserts. Callers that report "new rows" to a
    user should read the table, not this number — which is what the short-load
    check already does.

    ``tracker`` (a full pass in progress, see begin_pass) is fed the identity
    of every row this call wrote or matched, once its INSERT has succeeded."""
    if not rows:
        return 0
    pool = await get_pool()
    size = chunk_size_for(len(source_cols), keyless)
    inserted = 0
    target = "row_hash" if keyless else key_col
    async with pool.acquire() as conn:
        for i in range(0, len(rows), size):
            # Asked per chunk, not once: the compaction job may convert this
            # table between two chunks of one long load (and so may the
            # index migration).
            hash_uuid = keyless and await hash_column_is_uuid(conn, table)
            partial = await open_index_ready(conn, table, target)
            idents: list | None = [] if tracker is not None else None
            sql, params = build_insert(
                table, source_cols, rows[i:i + size], key_col=key_col, keyless=keyless,
                first_seen=first_seen, stamp_col=stamp_col, hash_uuid=hash_uuid,
                partial_open=partial, idents_out=idents,
            )
            if not sql:
                continue
            status = await conn.execute(sql, *params)  # e.g. "INSERT 0 42"
            try:
                inserted += int(status.split()[-1])
            except (ValueError, IndexError):
                pass
            if tracker is not None and idents:
                await tracker.add(idents, conn=conn)
    return inserted


def _catalog_changed() -> None:
    """Tell the /api/tables catalog (and the map-layer list built from it) that
    a table appeared or changed shape. Imported here, not at the top: the
    catalog imports this module."""
    from app.services.data_catalog import invalidate_catalog_cache
    invalidate_catalog_cache()


async def _has_geom(conn, table: str) -> bool:
    return bool(await conn.fetchval(
        "SELECT true FROM information_schema.columns "
        "WHERE table_schema = 'public' AND table_name = $1 AND column_name = 'geom'",
        table))


async def fill_geometry(table: str, source_cols: list[str]) -> dict:
    """Give a table's rows a PostGIS `geom`, once a load has FINISHED.

    Deliberately not inside ``append_rows``. The big corpora arrive through
    streaming loaders that call append_rows once per 5,000-row batch — נחלים is
    1,549,676 rows, so ~310 calls — and the geometry step ends with a
    `count(*) WHERE geom IS NULL` to report how many rows it could not place.
    Hanging that off each batch means ~310 full scans of a table that is growing
    under them: quadratic work on precisely the dataset the feature exists for.
    Once, at the end, is both cheaper and the same answer.

    Swallows everything. Geometry is an enhancement and the archive's real job —
    getting the rows down — is already done by the time this runs; an import
    must never fail because a point could not be built. Off by default; see
    settings.append_postgis_enabled.
    """
    try:
        from app.services import append_geometry
        pool = await get_pool()
        async with pool.acquire() as conn:
            had_geom = await _has_geom(conn, table)
            result = await append_geometry.fill(conn, table, source_cols)
            if not had_geom and await _has_geom(conn, table):
                # The table just became a map layer (/api/tables/geo/layers).
                _catalog_changed()
    except Exception as exc:  # noqa: BLE001 — never let this reach the caller
        logger.warning("append geometry: unexpected failure on %s", table,
                       exc_info=True)
        return {"error": f"{type(exc).__name__}: {exc}"[:500]}
    if result.get("rows") or result.get("error"):
        logger.info("append geometry: %s → %s", table, result)
    return result


# ── Content-diff mode (capture new AND changed rows, efficiently) ────────────
#
# For heavy registries (vehicles) where we want to record CHANGES to existing
# rows — not just new keys — the dedup identity is a hash of the WHOLE row, and
# inserts go through a COPY-staged set-based diff instead of millions of
# per-row ON CONFLICT probes. The hash is computed in SQL (md5 over the source
# columns) so the one-time backfill of existing rows and every ongoing poll use
# the exact same value — an unchanged row hashes identically and is skipped.

_HASH_SEP = "chr(31)"  # unit separator — won't appear in the text values


def _content_hash_expr(cols: list[str], alias: str = "", *, as_uuid: bool = False) -> str:
    """SQL expression hashing the row's source columns (NULL→'') in a fixed
    order. Identical for the backfill (no alias) and the staging diff (alias).
    ``as_uuid`` for a compact hash column: md5 is 128 bits, exactly a uuid."""
    pfx = (alias + ".") if alias else ""
    parts = ",".join(f"coalesce({pfx}{_qi(c)}::text,'')" for c in cols)
    return f"md5(concat_ws({_HASH_SEP},{parts}))" + ("::uuid" if as_uuid else "")


async def ensure_content_diff(table: str, source_cols: list[str], key_col: str | None) -> None:
    """One-time, idempotent, resumable migration of a keyed append table to
    content-diff mode: add a ``row_hash`` column, backfill it in committed
    batches (so a kill resumes), drop the old single-key unique index (which
    would block a changed row that reuses the same key), and add a UNIQUE index
    on ``row_hash``. After the migration every call is a few cheap no-ops.

    Validity, as in ensure_table: ``last_seen`` is added, a table getting its
    hash index for the first time gets the partial one, and an existing full
    ``hash_uq`` is left for app/services/index_migration.py."""
    validity = "last_seen" not in source_cols
    pool = await get_pool()
    async with pool.acquire() as conn:
        # New column → compact; one that exists keeps its type (IF NOT EXISTS).
        await conn.execute(f'ALTER TABLE {_qi(table)} ADD COLUMN IF NOT EXISTS "row_hash" uuid')
        if validity:
            await conn.execute(
                f'ALTER TABLE {_qi(table)} ADD COLUMN IF NOT EXISTS "last_seen" timestamptz')
        expr = _content_hash_expr(source_cols, as_uuid=await hash_column_is_uuid(conn, table))
    # Batched backfill — each batch is its own committed statement so an
    # interrupted migration resumes from WHERE row_hash IS NULL.
    while True:
        async with pool.acquire() as conn:
            tag = await conn.execute(
                f'UPDATE {_qi(table)} SET "row_hash" = {expr} '
                f'WHERE ctid IN (SELECT ctid FROM {_qi(table)} '
                f'WHERE "row_hash" IS NULL LIMIT 50000)'
            )
        try:
            done = int(tag.split()[-1])
        except (ValueError, IndexError):
            done = 0
        if done == 0:
            break
    async with pool.acquire() as conn:
        await conn.execute(f'DROP INDEX IF EXISTS {_qi(_index_name(table, "uq"))}')
        if not validity:
            await conn.execute(
                f'CREATE UNIQUE INDEX IF NOT EXISTS {_qi(_index_name(table, "hash_uq"))} '
                f'ON {_qi(table)} ("row_hash")'
            )
            return
        uniq = classify_unique_indexes([dict(r) for r in await conn.fetch(
            "SELECT indexname, indexdef FROM pg_indexes "
            "WHERE schemaname='public' AND tablename=$1", table)])
        # A partial key index (a keyed table created after validity existed)
        # would block a changed row that reuses its key, exactly like the full
        # one dropped above.
        for u in uniq:
            if u["column"] != "row_hash" and u["name"] == _index_name(table, "open_uq"):
                await conn.execute(f'DROP INDEX IF EXISTS {_qi(u["name"])}')
        on_hash = [u for u in uniq if u["column"] == "row_hash"]
        if any(u["partial"] for u in on_hash):
            mark_open_index(table)
        elif not on_hash:
            await conn.execute(
                f'CREATE UNIQUE INDEX IF NOT EXISTS {_qi(_index_name(table, "open_uq"))} '
                f'ON {_qi(table)} ("row_hash") WHERE {OPEN_PREDICATE}'
            )
            mark_open_index(table)


async def append_diff(table: str, source_cols: list[str], rows: list[dict],
                      *, tracker: "PassTracker | None" = None) -> int:
    """Insert only NEW or CHANGED rows (by full-row hash) via a COPY-staged,
    set-based diff — one COPY + one INSERT…SELECT…ON CONFLICT per batch instead
    of thousands of per-row probes. Returns the number inserted. Requires
    ensure_content_diff to have run for this table.

    ``tracker`` takes this batch's hashes straight from the staging table, in
    the same transaction: the hash is computed in SQL here, so that is the one
    place it exists."""
    if not rows:
        return 0
    pool = await get_pool()
    cols_q = ",".join(_qi(c) for c in source_cols)
    sel_q = ",".join("s." + _qi(c) for c in source_cols)
    records = [
        tuple(None if r.get(c) is None else str(r.get(c)) for c in source_cols)
        for r in rows
    ]
    stg_def = ", ".join(f"{_qi(c)} text" for c in source_cols)
    async with pool.acquire() as conn:
        expr_s = _content_hash_expr(
            source_cols, alias="s", as_uuid=await hash_column_is_uuid(conn, table))
        where_open = f" WHERE {OPEN_PREDICATE}" if await open_index_ready(conn, table) else ""
        async with conn.transaction():
            # Staging holds ONLY the source columns (all text). Using LIKE the
            # target would inherit first_seen's NOT NULL without its DEFAULT, and
            # COPY (source cols only) would leave it NULL → violation.
            await conn.execute(f"CREATE TEMP TABLE _stg ({stg_def}) ON COMMIT DROP")
            await conn.copy_records_to_table("_stg", records=records, columns=source_cols)
            tag = await conn.execute(
                f'INSERT INTO {_qi(table)} ({cols_q}, "first_seen", "row_hash") '
                f'SELECT {sel_q}, now(), {expr_s} FROM _stg s '
                f'ON CONFLICT ("row_hash"){where_open} DO NOTHING'
            )
            if tracker is not None:
                await tracker.add_from_staging(conn, expr_s, "_stg")
    try:
        return int(tag.split()[-1])
    except (ValueError, IndexError):
        return 0


# ── Closing rows: a full pass records what it saw, then closes the rest ──────
#
# Only a FULL pass of the source may close anything: a resumed scan, a sampled
# subset, a batch of a multi-batch run or an incremental archive's delta did not
# look at the rows it did not return (see should_close). During a full pass the
# loader writes the identity of every row it carried to a pass table, and at
# the end
#
#     UPDATE t SET last_seen = <the poll's start> WHERE last_seen IS NULL
#       AND NOT EXISTS (SELECT 1 FROM <pass> p WHERE p.ident = t.<identity>)
#
# in batches. The pass table is a real table, not a TEMP one: every flush of a
# streaming load takes whichever pool connection is free, and a TEMP table
# lives on one. Not UNLOGGED either: xhostd's Postgres refuses them ("UNLOGGED
# tables and sequences are not supported on xhost", seen on the first prod
# pass), and the WAL cost of one narrow column per row is negligible. A pass
# that dies with its process is swept later (sweep_abandoned_passes; see "Who
# owns a pass table" below). Closing is one timestamp for the whole pass, so
# "valid at X" means the same thing for every row of a version.

_PASS_SCHEMA = "_loader"
_PASS_PREFIX = "pass_"
CLOSE_BATCH = 50_000
_CLOSE_TIMEOUT_S = 3600
_PASS_TOKEN_RE = re.compile(r"^[a-z0-9_]{1,40}$")

# ── Who owns a pass table ─────────────────────────────────────────────────────
#
# The sweep used to drop EVERY pass table at boot, on the assumption that
# nothing is mid-load when a process starts. xhostd broke that: a deploy starts
# the new container ~10-15 s before it stops the old one, and on 2026-10-31 the
# new container's boot sweep (11:10:03.114) dropped the table of a load the old
# one was still streaming (ica-changes died at 11:10:03.817, offset 170000:
# relation "_loader.pass_…" does not exist).
#
# So a pass table now has a registered owner that proves it is alive: a row in
# ``_loader.live_passes`` (name, owner, heartbeat), written in the SAME
# transaction that creates the table, so no snapshot ever sees the table without
# its row. While a process holds passes, one task refreshes ``heartbeat`` every
# PASS_HEARTBEAT_S; the sweep drops only a pass whose heartbeat is older than
# PASS_STALE_S. Every timestamp is the database's ``now()``, never a container
# clock, so two hosts with skewed clocks cannot misjudge each other.
#
# Why a heartbeat and not a session advisory lock held per pass (the other way
# to prove a live owner): a lock needs one server connection held for the whole
# load, outside the pool. A load lasts hours, several can run at once, and
# xhostd's write role has 15 server connections in all (app/database.py);
# through a transaction-mode PgBouncer (a pooled APPEND_DATABASE_URL) a session
# lock does not even stay on one server connection. And a held connection that
# drops (an idle cut, a network blip) releases the lock silently while the load
# carries on through the pool: exactly the false "owner died" that started
# this. A heartbeat needs no session at all; its one failure mode is a live
# process that cannot reach the database for PASS_STALE_S, and then its load is
# failing anyway.
#
# The heartbeat opens its own short connection rather than taking one from the
# pool: close_missing holds pool connections for up to _CLOSE_TIMEOUT_S, and a
# beat queued behind five of them would let a live pass go stale.
#
# A pass table with no registry row was made by code from before this change
# (the old container during the first rollout of it). Its owner cannot be
# judged, so the sweep ADOPTS it (inserts an "unclaimed" row with a fresh
# heartbeat) instead of dropping it, and a sweep PASS_STALE_S later drops it as
# stale. By then the old container has long exited, and its load with it.
#
# The drop itself re-checks staleness under the row lock, in one transaction
# with a short lock_timeout: a heartbeat landing meanwhile wins, and a table a
# loader is writing to right now (it holds a lock on it) is skipped.

_LIVE_TABLE = "live_passes"  # must NOT match _PASS_PREFIX ("pass_")
PASS_HEARTBEAT_S = 60
PASS_STALE_S = 15 * 60
PASS_SWEEP_INTERVAL_S = 30 * 60
_UNCLAIMED_OWNER = "unclaimed"
# Who this process is, for the registry and the logs (never used for decisions).
_OWNER = f"{socket.gethostname()}:{os.getpid()}:{_uuid.uuid4().hex[:8]}"
# pass_names this process created and has not dropped yet.
_live_passes: set[str] = set()
_heartbeat_task: asyncio.Task | None = None
_registry_ready = False


def _live_table() -> str:
    return f"{_qi(_PASS_SCHEMA)}.{_qi(_LIVE_TABLE)}"


def registry_sql() -> list[str]:
    return [
        f"CREATE SCHEMA IF NOT EXISTS {_qi(_PASS_SCHEMA)}",
        f"CREATE TABLE IF NOT EXISTS {_live_table()} ("
        '"name" text PRIMARY KEY, "owner" text NOT NULL, '
        '"started" timestamptz NOT NULL DEFAULT now(), '
        '"heartbeat" timestamptz NOT NULL DEFAULT now())',
    ]


async def _ensure_registry(conn) -> None:
    """Create ``_loader.live_passes`` once per process. Two processes racing on
    CREATE … IF NOT EXISTS can still collide on the catalog (a unique violation
    on pg_type); the loser just finds the table there."""
    global _registry_ready
    if _registry_ready:
        return
    for stmt in registry_sql():
        try:
            await conn.execute(stmt)
        except (asyncpg.exceptions.UniqueViolationError,
                asyncpg.exceptions.DuplicateTableError,
                asyncpg.exceptions.DuplicateSchemaError):
            pass
    _registry_ready = True


def sweep_decision(*, registered: bool, stale: bool, own: bool) -> str:
    """What the sweep does with one pass table. Pure.

    ``keep``: its owner is alive (this process, or a heartbeat within
    PASS_STALE_S). ``adopt``: no registry row, so made by older code whose owner
    cannot be judged; register it now and let a later sweep judge it.
    ``drop``: registered, and its owner has not beaten for PASS_STALE_S."""
    if own:
        return "keep"
    if not registered:
        return "adopt"
    return "drop" if stale else "keep"


def _ensure_heartbeat() -> None:
    global _heartbeat_task
    if _heartbeat_task is None or _heartbeat_task.done():
        _heartbeat_task = asyncio.create_task(_heartbeat_loop())


async def _beat(names: list[str]) -> set[str]:
    """Refresh the heartbeat of ``names``; return those still registered."""
    dsn = _dsn()
    conn = await asyncpg.connect(dsn=dsn, ssl=asyncpg_ssl_for(dsn), timeout=30)
    try:
        rows = await conn.fetch(
            f'UPDATE {_live_table()} SET "heartbeat" = now(), "owner" = $2 '
            'WHERE "name" = ANY($1::text[]) RETURNING "name"',
            names, _OWNER, timeout=30)
    finally:
        await conn.close()
    return {r["name"] for r in rows}


async def _heartbeat_loop() -> None:
    """Beat for this process's passes until it has none. Never raises."""
    while True:
        await asyncio.sleep(PASS_HEARTBEAT_S)
        names = sorted(_live_passes)
        if not names:
            return
        try:
            alive = await _beat(names)
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 — the next beat tries again
            logger.warning("append close: pass heartbeat failed for %d passes",
                           len(names), exc_info=True)
            continue
        lost = (set(names) - alive) & _live_passes
        if lost:
            # Swept as stale while we still held it: this process could not
            # beat for PASS_STALE_S. Its load fails on the missing table; say why.
            logger.error("append close: pass tables swept while still in use "
                         "(no heartbeat for > %ds): %s", PASS_STALE_S, sorted(lost))


def should_close(ds, *, start_offset: int = 0, partial_run: bool = False,
                 completed: bool = True) -> bool:
    """Whether a load of ``ds`` may close the rows it did not see. Pure.

    Every condition has to hold, because a wrong "yes" stamps rows that are
    still in force as gone: closing is switched on (APPEND_CLOSE_ROWS_ENABLED),
    the dataset has not opted out (``append_closes_rows: false``, for a source
    that publishes only changes, like the price-transparency feeds), it is not
    an incremental archive (each run sends only what is NEW), the pass ran to
    the end, from the beginning, and was not a deliberate sample."""
    if not settings.append_close_rows_enabled:
        return False
    cfg = getattr(ds, "scraper_config", None) or {}
    if closes_rows_setting(ds) is False:
        return False
    if cfg.get("archive"):
        return False
    if not completed or partial_run:
        return False
    if int(start_offset or 0) > 0:
        return False
    return True


def closes_rows_setting(ds) -> bool | None:
    """``append_closes_rows`` as it applies to ``ds``: the dataset's own value
    when its scraper_config has the key, else the value its source manifest
    declares in ``default_config``, else None (nothing said: close by default).

    The manifest is consulted because ``default_config`` reaches a dataset's
    scraper_config only when the dataset is CREATED (source_registry.
    match_manifests). The prices opt-out (GOVSCRAPER b334fed) was added after
    its 33 datasets existed, so it never reached them, and from 2026-10-15 their
    every push closed nearly every row (docs/history-phase4-plan.md section 0).
    Same precedence idea as sampling_runs.sampling_spec, with one difference:
    here a value the dataset itself holds wins, because an admin may set it on
    purpose. Pure lookup on the warmed registry cache, never raises."""
    cfg = getattr(ds, "scraper_config", None) or {}
    if "append_closes_rows" in cfg:
        return cfg["append_closes_rows"] is not False
    url = getattr(ds, "source_url", None)
    if not url or getattr(ds, "source_type", None) != "scraper":
        return None
    try:
        from app.services import source_registry

        match = source_registry.match_manifests(url, source_registry.cached_manifests())
    except Exception as e:  # noqa: BLE001 — a lookup must never break a load
        logger.debug("append close: manifest lookup failed for %s: %s", url, e)
        return None
    if match is None:
        return None
    value = (match.scraper_config or {}).get("append_closes_rows")
    return None if value is None else value is not False


# scraper_config key, set by an admin on one dataset and dropped by the push that
# uses it: the next full pass may close however many rows it did not carry.
#
# For a table whose open rows are mostly left over from an earlier shape of the
# source. The authorities table of a Power BI report was once read with its
# localities: 2,432 rows of the old shape stayed open under every 254-row pass,
# each refused by the minimum-pass guard, so the table never healed by itself.
# ``allow_shrink`` with ``append_closes_rows`` would do it too, but they stay on
# and take the push shrink guard down with them; this leaves that guard alone,
# so a broken read is still refused before it can close anything.
CLOSE_STALE_ONCE = "close_stale_once"


def close_overrides(ds) -> dict:
    """``{allow_shrink, declared}`` for close_missing, as they apply to ``ds``."""
    cfg = getattr(ds, "scraper_config", None) or {}
    once = cfg.get(CLOSE_STALE_ONCE) is True
    return {"allow_shrink": once or bool(cfg.get("allow_shrink")),
            "declared": once or closes_rows_setting(ds) is True}


def close_guard(*, open_rows: int, closing: int, max_fraction: float,
                allow_shrink: bool = False, min_pass_fraction: float | None = None,
                declared: bool = False) -> str | None:
    """Why a close must NOT run, or None. Pure.

    A pass that would close more than ``max_fraction`` of the open rows is far
    more likely a broken source (a page gov.il did not return) than a purge, the
    same reasoning as the push shrink guard; ``allow_shrink`` is the same
    override. Refusing costs nothing: the rows stay open and the next full pass
    measures again.

    ``min_pass_fraction`` is the third guard (docs/history-phase4-plan.md 0.3):
    a pass that carried fewer than that share of the open rows is refused EVEN
    with ``allow_shrink``, because a "full" pass of a fifth of a table is almost
    always a source that publishes only changes (the prices feeds closed 4.4M
    of 4.46M rows this way). Only a source that DECLARES it closes
    (``append_closes_rows: true`` in its config or manifest, as the flight board
    does, whose live board is 0.7% of its archive) is exempt."""
    if open_rows > 0 and closing > 0 and min_pass_fraction is not None and not declared:
        kept = open_rows - closing
        if kept / open_rows < min_pass_fraction:
            return (f"the pass carried {kept:,} of {open_rows:,} open rows "
                    f"(< {min_pass_fraction:.0%}): a source that publishes only changes, "
                    "not a purge; refused even with allow_shrink, declare "
                    "append_closes_rows: true to override")
    if allow_shrink or open_rows <= 0 or closing <= 0:
        return None
    if closing / open_rows > max_fraction:
        return (f"would close {closing:,} of {open_rows:,} open rows "
                f"(> {max_fraction:.0%}); refused, set allow_shrink to override")
    return None


class PassTracker:
    """The identities one full pass of a source carried into one table."""

    def __init__(self, table: str, *, ident_col: str, ident_type: str = "text",
                 token: str | None = None):
        token = token or _uuid.uuid4().hex
        if not _PASS_TOKEN_RE.match(token):
            raise ValueError(f"bad pass token {token!r}")
        if ident_type not in ("text", "uuid"):
            raise ValueError(f"bad identity type {ident_type!r}")
        self.table = table
        self.ident_col = ident_col
        self.ident_type = ident_type
        self.token = token
        self.added = 0

    @property
    def pass_name(self) -> str:
        return f"{_PASS_PREFIX}{self.token}"

    @property
    def pass_table(self) -> str:
        return f"{_qi(_PASS_SCHEMA)}.{_qi(self.pass_name)}"

    def create_sql(self) -> list[str]:
        return [
            f"CREATE SCHEMA IF NOT EXISTS {_qi(_PASS_SCHEMA)}",
            f'CREATE TABLE {self.pass_table} ("ident" {self.ident_type})',
        ]

    def _missing(self) -> str:
        # NOT EXISTS, not NOT IN: NOT IN over a subquery bigger than work_mem
        # falls back to rescanning it per row, and a single NULL in it makes the
        # whole predicate NULL, so it would close nothing at all.
        return (f"FROM {_qi(self.table)} o WHERE o.{OPEN_PREDICATE} "
                f"AND NOT EXISTS (SELECT 1 FROM {self.pass_table} p "
                f'WHERE p."ident" = o.{_qi(self.ident_col)})')

    def count_sql(self) -> str:
        return (f"SELECT (SELECT count(*) FROM {_qi(self.table)} o "
                f"WHERE o.{OPEN_PREDICATE}) AS open_rows, "
                f"(SELECT count(*) {self._missing()}) AS closing")

    def close_sql(self, batch: int = CLOSE_BATCH) -> str:
        return (f'UPDATE {_qi(self.table)} SET "last_seen" = $1 WHERE ctid IN '
                f"(SELECT o.ctid {self._missing()} LIMIT {int(batch)})")

    def drop_sql(self) -> str:
        return f"DROP TABLE IF EXISTS {self.pass_table}"

    async def start(self, conn=None) -> "PassTracker":
        async def _go(c):
            await _ensure_registry(c)
            # One transaction: the sweep must never see the table without the
            # row that says who owns it (see "Who owns a pass table").
            async with c.transaction():
                for stmt in self.create_sql():
                    await c.execute(stmt)
                await c.execute(
                    f'INSERT INTO {_live_table()} ("name", "owner") VALUES ($1, $2)',
                    self.pass_name, _OWNER)
        if conn is not None:
            await _go(conn)
        else:
            pool = await get_pool()
            async with pool.acquire() as c:
                await _go(c)
        _live_passes.add(self.pass_name)
        _ensure_heartbeat()
        return self

    def _records(self, idents: list) -> list[tuple]:
        if self.ident_type == "uuid":
            return [(v if isinstance(v, _uuid.UUID) else compact_hash(str(v)),)
                    for v in idents]
        return [(str(v),) for v in idents]

    async def add(self, idents: list, *, conn=None) -> None:
        """COPY one batch of identities in (after its INSERT succeeded)."""
        if not idents:
            return
        records = self._records(idents)
        if conn is not None:
            await conn.copy_records_to_table(
                self.pass_name, records=records, columns=["ident"], schema_name=_PASS_SCHEMA)
        else:
            pool = await get_pool()
            async with pool.acquire() as c:
                await c.copy_records_to_table(
                    self.pass_name, records=records, columns=["ident"],
                    schema_name=_PASS_SCHEMA)
        self.added += len(records)

    async def add_from_staging(self, conn, expr: str, staging: str) -> None:
        """Identities computed in SQL (content-diff tables): copy them across."""
        tag = await conn.execute(
            f'INSERT INTO {self.pass_table} ("ident") SELECT {expr} FROM {staging} s')
        try:
            self.added += int(tag.split()[-1])
        except (ValueError, IndexError):
            pass

    async def abandon(self) -> None:
        """Drop the pass without closing anything. Never raises."""
        try:
            pool = await get_pool()
            async with pool.acquire() as c:
                async with c.transaction():
                    await c.execute(self.drop_sql())
                    await c.execute(f'DELETE FROM {_live_table()} WHERE "name" = $1',
                                    self.pass_name)
        except Exception:  # noqa: BLE001 — the sweep is the backstop
            logger.warning("append close: could not drop %s", self.pass_table, exc_info=True)
        finally:
            # No longer ours either way: without beats, a table that could not
            # be dropped goes stale and a later sweep takes it.
            _live_passes.discard(self.pass_name)

    async def close_missing(self, run_ts, *, max_fraction: float | None = None,
                            allow_shrink: bool = False, declared: bool = False) -> dict:
        """Close every open row this pass did not carry; drop the pass table.

        ``declared``: the source says explicitly that it closes rows
        (``closes_rows_setting(ds) is True``), which exempts it from the
        minimum-pass-fraction guard (see close_guard).

        Returns ``{closed, open_rows, seconds}`` or ``{skipped: reason, …}``.
        The pass table is dropped either way."""
        import time as _time

        t0 = _time.monotonic()
        frac = settings.append_close_max_fraction if max_fraction is None else max_fraction
        pool = await get_pool()
        try:
            async with pool.acquire() as conn:
                if self.ident_col == "row_hash":
                    # The compaction job may have converted the column mid-pass;
                    # a text pass against a uuid column compares nothing sane.
                    now_uuid = await hash_column_is_uuid(conn, self.table)
                    if now_uuid != (self.ident_type == "uuid"):
                        return {"skipped": "row_hash type changed during the pass"}
                if self.added == 0:
                    # An empty pass means the load wrote nothing: never "the
                    # source is empty now" on its own say-so.
                    return {"skipped": "empty pass"}
                await conn.execute(f'CREATE INDEX ON {self.pass_table} ("ident")',
                                   timeout=_CLOSE_TIMEOUT_S)
                await conn.execute(f"ANALYZE {self.pass_table}", timeout=_CLOSE_TIMEOUT_S)
                counts = await conn.fetchrow(self.count_sql(), timeout=_CLOSE_TIMEOUT_S)
                open_rows, closing = int(counts["open_rows"]), int(counts["closing"])
                reason = close_guard(open_rows=open_rows, closing=closing,
                                     max_fraction=frac, allow_shrink=allow_shrink,
                                     min_pass_fraction=settings.history_close_min_pass_fraction,
                                     declared=declared)
                if reason:
                    logger.warning("append close: %s: %s", self.table, reason)
                    return {"skipped": reason, "open_rows": open_rows, "closing": closing}
                closed = 0
                sql = self.close_sql()
                while closing:
                    tag = await conn.execute(sql, run_ts, timeout=_CLOSE_TIMEOUT_S)
                    try:
                        n = int(tag.split()[-1])
                    except (ValueError, IndexError):
                        n = 0
                    if n == 0:
                        break
                    closed += n
            secs = round(_time.monotonic() - t0, 1)
            logger.info("append close: %s closed %d of %d open rows in %.1fs (pass of %d)",
                        self.table, closed, open_rows, secs, self.added)
            return {"closed": closed, "open_rows": open_rows, "seconds": secs}
        finally:
            await self.abandon()


async def begin_pass(table: str, *, ident_col: str = "row_hash") -> PassTracker | None:
    """Open a pass for a FULL load of ``table``, or None when it cannot close.

    None until the table dedups on the partial index (see open_index_ready):
    closing a row that the full index still holds would make its content
    unable to come back (the next identical row conflicts with the closed one
    and is dropped), and the archive would say it is gone while it is not."""
    pool = await get_pool()
    async with pool.acquire() as conn:
        if not await open_index_ready(conn, table, ident_col):
            logger.info("append close: %s has no partial index yet, not closing", table)
            return None
        ident_type = "text"
        if ident_col == "row_hash" and await hash_column_is_uuid(conn, table):
            ident_type = "uuid"
        return await PassTracker(table, ident_col=ident_col, ident_type=ident_type).start(conn)


def sweep_candidates_sql() -> str:
    """Every pass table, whether it is registered and whether it is stale.
    $1 schema, $2 LIKE pattern, $3 stale seconds. One statement, one snapshot:
    a pass created meanwhile shows with its row or not at all."""
    return (
        'SELECT t.tablename, r."name" IS NOT NULL AS registered, '
        'COALESCE(r."heartbeat" < now() - make_interval(secs => $3), false) AS stale '
        f'FROM pg_tables t LEFT JOIN {_live_table()} r ON r."name" = t.tablename '
        "WHERE t.schemaname = $1 AND t.tablename LIKE $2"
    )


async def sweep_abandoned_passes(*, stale_s: int = PASS_STALE_S) -> int:
    """Drop the pass tables whose owner stopped beating; adopt unregistered ones
    (see "Who owns a pass table"). Returns how many were dropped. Never raises.

    Safe while other processes are mid-load: unlike the boot sweep it replaces,
    it does not assume that nothing is."""
    try:
        pool = await get_pool()
        dropped = adopted = kept = 0
        async with pool.acquire() as conn:
            await _ensure_registry(conn)
            rows = await conn.fetch(
                sweep_candidates_sql(), _PASS_SCHEMA,
                _PASS_PREFIX.replace("_", "\\_") + "%", float(stale_s))
            for r in rows:
                name = r["tablename"]
                action = sweep_decision(registered=r["registered"], stale=r["stale"],
                                        own=name in _live_passes)
                if action == "adopt":
                    await conn.execute(
                        f'INSERT INTO {_live_table()} ("name", "owner") VALUES ($1, $2) '
                        'ON CONFLICT ("name") DO NOTHING', name, _UNCLAIMED_OWNER)
                    adopted += 1
                elif action == "drop" and await _drop_if_still_stale(conn, name, stale_s):
                    dropped += 1
                else:
                    kept += 1
            # Registry rows whose table is gone (a drop made by hand, say).
            await conn.execute(
                f'DELETE FROM {_live_table()} r WHERE r."heartbeat" < now() - '
                "make_interval(secs => $2) AND NOT EXISTS (SELECT 1 FROM pg_tables t "
                'WHERE t.schemaname = $1 AND t.tablename = r."name")',
                _PASS_SCHEMA, float(stale_s))
        if dropped or adopted:
            logger.info("append close: swept %d abandoned pass tables "
                        "(%d unregistered adopted for a later sweep, %d live kept)",
                        dropped, adopted, kept)
        return dropped
    except Exception:  # noqa: BLE001 — housekeeping must never stop a boot
        logger.warning("append close: pass sweep failed", exc_info=True)
        return 0


async def _drop_if_still_stale(conn, name: str, stale_s: int) -> bool:
    """Drop one stale pass, re-checked under its registry row lock. False when a
    heartbeat landed meanwhile, or a loader holds a lock on the table (it is
    writing to it right now, so it is not abandoned whatever the registry says)."""
    try:
        async with conn.transaction():
            await conn.execute("SET LOCAL lock_timeout = '5s'")
            gone = await conn.fetchval(
                f'DELETE FROM {_live_table()} WHERE "name" = $1 AND "heartbeat" < '
                'now() - make_interval(secs => $2) RETURNING "name"', name, float(stale_s))
            if gone is None:
                return False
            await conn.execute(f"DROP TABLE IF EXISTS {_qi(_PASS_SCHEMA)}.{_qi(name)}")
        return True
    except asyncpg.exceptions.LockNotAvailableError:
        logger.warning("append close: %s is stale but locked by a loader; kept", name)
        return False


async def sweep_loop(interval_s: int = PASS_SWEEP_INTERVAL_S) -> None:
    """Sweep now and every ``interval_s``. Periodic, not boot-only: an adopted
    table is dropped on a later round, and a pass whose process died while this
    one lives is found without waiting for the next deploy. Runs on the
    scheduler leader only (app/main.py), so one process sweeps at a time."""
    while True:
        await sweep_abandoned_passes()
        await asyncio.sleep(interval_s)


# ── Reopening wrong closures (docs/history-phase4-plan.md section 0) ─────────
#
# A source whose effective append_closes_rows is False must have no closed rows
# at all. The prices feeds got them anyway (their opt-out never reached the
# datasets), and the next push of the same state then opened a NEW row beside
# the closed one, since the partial index only guards open rows. The repair:
#
# 1. per identity that has a closed row, keep the row with the EARLIEST
#    first_seen (the original opening) and delete the later copies, carrying
#    the newest non-empty stamp (prices' last_seen_date) onto the kept row;
# 2. NULL ``last_seen`` in ctid batches, never for an identity that is open
#    already (a poll that landed meanwhile would collide on the partial index;
#    the next round removes that copy first);
# 3. VACUUM (ANALYZE).
#
# Nothing else is lost: a deleted copy carries the same content hash as the row
# kept. Every step is idempotent, so a crash is resumed by running it again.

_REOPEN_ROUNDS = 3


def _has_closed(table: str, ident_col: str) -> str:
    i = _qi(ident_col)
    return f'{i} IN (SELECT {i} FROM {_qi(table)} WHERE "last_seen" IS NOT NULL)'


def _ranked(table: str, ident_col: str, stamp_col: str | None = None) -> str:
    i = _qi(ident_col)
    cols = f"ctid AS rid, {i} AS ident, "
    if stamp_col:
        s = _qi(stamp_col)
        cols += (f"{s} AS stamp, row_number() OVER (PARTITION BY {i} ORDER BY "
                 f"(coalesce({s}, '') <> '') DESC, \"first_seen\" DESC, ctid DESC) AS sn, ")
    cols += f'row_number() OVER (PARTITION BY {i} ORDER BY "first_seen", ctid) AS rn'
    return f"(SELECT {cols} FROM {_qi(table)} WHERE {_has_closed(table, ident_col)})"


def reopen_counts_sql(table: str, ident_col: str = "row_hash") -> str:
    """``closed`` rows, and ``duplicates``: rows that are a later copy of an
    identity that has a closed row (what step 1 deletes)."""
    i = _qi(ident_col)
    return (f'SELECT count(*) FILTER (WHERE "last_seen" IS NOT NULL) AS closed, '
            f"(SELECT count(*) - count(DISTINCT {i}) FROM {_qi(table)} "
            f"WHERE {_has_closed(table, ident_col)}) AS duplicates "
            f"FROM {_qi(table)}")


def reopen_stamp_sql(table: str, ident_col: str, stamp_col: str) -> str:
    """Give each kept row the newest non-empty stamp of its group."""
    t = _qi(table)
    return (f"UPDATE {t} SET {_qi(stamp_col)} = x.stamp FROM ("
            f"SELECT k.rid, s.stamp FROM {_ranked(table, ident_col, stamp_col)} k "
            f"JOIN {_ranked(table, ident_col, stamp_col)} s ON s.ident = k.ident "
            f"WHERE k.rn = 1 AND s.sn = 1 AND s.rid <> k.rid AND coalesce(s.stamp, '') <> '' "
            f"AND coalesce(k.stamp, '') <> s.stamp) x WHERE {t}.ctid = x.rid")


def reopen_dedup_sql(table: str, ident_col: str = "row_hash", *, batch: int = CLOSE_BATCH) -> str:
    """Delete, per identity with a closed row, every row but the earliest."""
    return (f"DELETE FROM {_qi(table)} WHERE ctid IN (SELECT rid FROM "
            f"{_ranked(table, ident_col)} d WHERE rn > 1 LIMIT {int(batch)})")


def reopen_open_sql(table: str, ident_col: str = "row_hash", *, batch: int = CLOSE_BATCH) -> str:
    """One batch of closed rows back to open, skipping an identity open already."""
    t, i = _qi(table), _qi(ident_col)
    return (f'UPDATE {t} SET "last_seen" = NULL WHERE ctid IN (SELECT c.ctid FROM {t} c '
            f'WHERE c."last_seen" IS NOT NULL AND NOT EXISTS (SELECT 1 FROM {t} o '
            f'WHERE o."last_seen" IS NULL AND o.{i} = c.{i}) LIMIT {int(batch)})')


def reopen_refusal(ds) -> str | None:
    """Why ``ds`` must not be reopened, or None: only a source that does NOT
    close by its effective setting can have closures that are wrong. A state
    source with a window is closed by its own stamp (history_export.
    close_stamped_states): those closures are by design too."""
    from app.services import history_export

    if history_export.closes_by_stamp(ds):
        return ("this dataset is closed by its own end-date stamp and a history "
                "window: its closures are by design")
    if closes_rows_setting(ds) is False:
        return None
    return ("append_closes_rows is in force for this dataset (its config or its "
            "manifest does not say false): its closures are by design")


def _count_of(tag) -> int:
    try:
        return int(str(tag).split()[-1])
    except (ValueError, IndexError):
        return 0


async def reopen_closures(table: str, *, dry_run: bool, ident_col: str = "row_hash",
                          stamp_col: str | None = None, batch: int = CLOSE_BATCH) -> dict:
    """Undo wrong closures on one table (see above). ``dry_run`` only counts."""
    pool = await get_pool()
    async with pool.acquire() as conn:
        counts = await conn.fetchrow(reopen_counts_sql(table, ident_col),
                                     timeout=_CLOSE_TIMEOUT_S)
        out = {"table": table, "closed": int(counts["closed"] or 0),
               "duplicates": int(counts["duplicates"] or 0), "dry_run": bool(dry_run),
               "deleted": 0, "reopened": 0, "remaining": None}
        if dry_run or not (out["closed"] or out["duplicates"]):
            return out
        remaining = out["closed"]
        for _round in range(_REOPEN_ROUNDS):
            if stamp_col:
                await conn.execute(reopen_stamp_sql(table, ident_col, stamp_col),
                                   timeout=_CLOSE_TIMEOUT_S)
            while True:
                n = _count_of(await conn.execute(reopen_dedup_sql(table, ident_col, batch=batch),
                                                 timeout=_CLOSE_TIMEOUT_S))
                out["deleted"] += n
                if n == 0:
                    break
            while True:
                n = _count_of(await conn.execute(reopen_open_sql(table, ident_col, batch=batch),
                                                 timeout=_CLOSE_TIMEOUT_S))
                out["reopened"] += n
                if n == 0:
                    break
            remaining = int(await conn.fetchval(
                f'SELECT count(*) FROM {_qi(table)} WHERE "last_seen" IS NOT NULL',
                timeout=_CLOSE_TIMEOUT_S) or 0)
            if not remaining:
                break
        out["remaining"] = remaining
        await conn.execute(f'VACUUM (ANALYZE) "public".{_qi(table)}', timeout=_CLOSE_TIMEOUT_S)
    logger.info("append reopen: %s deleted %d copies, reopened %d rows, %s still closed",
                table, out["deleted"], out["reopened"], out["remaining"])
    return out


# ── Fill twins: one row stored twice because a column was filled in later ─────
#
# A keyless table dedups on a hash of the WHOLE row. When a later version of
# the same data fills in a column the earlier one left empty, every row of it
# hashes differently and lands beside its older copy instead of on it. The
# deals register (עסקאות נדל"ן) got 626,608 such pairs on 2026-09-19: the reseed
# replayed two versions of the same scrape, one with settlement_code empty and
# one with it filled. Each pair is identical in every other column, the
# scrape's own stamp included.
#
# The repair deletes the EMPTY copy of each pair and keeps the filled one,
# after giving it the earlier first_seen (the date the row really entered the
# archive). Columns are compared with plain '=', so a NULL in any compared
# column never matches: a row this cannot prove is a twin is kept, never
# deleted. An empty row with no filled twin (a settlement that never has a
# code) is untouched.

_TWIN_SKIP_COLS = frozenset({"first_seen", "last_seen", "row_hash"})


def _empty(alias: str, col: str) -> str:
    return f"coalesce({alias}.{_qi(col)}::text, '') = ''"


def _same(a: str, b: str, cols: list[str]) -> str:
    if not cols:
        raise ValueError("fill twins need at least one column to compare")
    return " AND ".join(f"{a}.{_qi(c)} = {b}.{_qi(c)}" for c in cols)


def fill_twin_where(table: str, column: str, content_cols: list[str]) -> str:
    """WHERE clause over alias ``e``: ``e`` has ``column`` empty and another row
    has it filled and is equal on every one of ``content_cols``."""
    eq = _same("f", "e", content_cols)
    return (f"{_empty('e', column)} AND EXISTS (SELECT 1 FROM {_qi(table)} f "
            f"WHERE NOT {_empty('f', column)} AND {eq})")


def fill_twin_count_sql(table: str, column: str, content_cols: list[str]) -> str:
    return f"SELECT count(*) FROM {_qi(table)} e WHERE {fill_twin_where(table, column, content_cols)}"


def fill_twin_first_seen_sql(table: str, column: str, content_cols: list[str]) -> str:
    """Give each filled row the earlier first_seen of its empty twin."""
    t = _qi(table)
    return (f'UPDATE {t} f SET "first_seen" = x.fs FROM ('
            f'SELECT f2.ctid AS rid, min(e."first_seen") AS fs FROM {t} f2 '
            f"JOIN {t} e ON {_same('f2', 'e', content_cols)} "
            f"WHERE NOT {_empty('f2', column)} AND {_empty('e', column)} "
            f'GROUP BY f2.ctid) x WHERE f.ctid = x.rid AND x.fs < f."first_seen"')


def fill_twin_delete_sql(table: str, column: str, content_cols: list[str], *,
                         batch: int = CLOSE_BATCH) -> str:
    """One batch of empty copies deleted."""
    return (f"DELETE FROM {_qi(table)} WHERE ctid IN (SELECT e.ctid FROM {_qi(table)} e "
            f"WHERE {fill_twin_where(table, column, content_cols)} LIMIT {int(batch)})")


def fill_twin_content_cols(cols: list[str], column: str) -> list[str]:
    return [c for c in cols if c != column and c not in _TWIN_SKIP_COLS]


async def collapse_fill_twins(table: str, column: str, *, dry_run: bool,
                              batch: int = CLOSE_BATCH) -> dict:
    """Delete the copy with ``column`` empty wherever a twin has it filled (see
    above). ``dry_run`` only counts. Idempotent: a second run finds nothing."""
    cols = await _all_columns(table)
    if column not in cols:
        raise ValueError(f"{table} has no column {column!r}")
    content = fill_twin_content_cols(cols, column)
    out = {"table": table, "column": column, "compared": content,
           "dry_run": bool(dry_run), "twins": 0, "deleted": 0}
    pool = await get_pool()
    async with pool.acquire() as conn:
        out["twins"] = int(await conn.fetchval(
            fill_twin_count_sql(table, column, content), timeout=_CLOSE_TIMEOUT_S) or 0)
        if dry_run or not out["twins"]:
            return out
        if "first_seen" in cols:
            await conn.execute(fill_twin_first_seen_sql(table, column, content),
                               timeout=_CLOSE_TIMEOUT_S)
        while True:
            n = _count_of(await conn.execute(
                fill_twin_delete_sql(table, column, content, batch=batch),
                timeout=_CLOSE_TIMEOUT_S))
            out["deleted"] += n
            if n == 0:
                break
        await conn.execute(f'VACUUM (ANALYZE) "public".{_qi(table)}', timeout=_CLOSE_TIMEOUT_S)
    logger.info("append fill twins: %s deleted %d copies with %s empty",
                table, out["deleted"], column)
    return out


import difflib as _difflib
import re as _re

# Only single SELECT/WITH queries reach the DB; the READ ONLY transaction is the
# real guard (Postgres rejects any write), this denylist just fails obvious
# write/DDL attempts early with a clear message.
_SQL_STARTS_OK = _re.compile(r"^\s*(with|select)\b", _re.IGNORECASE)
_SQL_DENY = _re.compile(
    r"\b(insert|update|delete|drop|alter|truncate|create|grant|revoke|copy|merge|call|do|vacuum|reindex"
    # Read-only, but they reach outside the visitor's own query. Advisory locks
    # are shared with the app and the workers' job queue on the same database
    # (a console query holding one stalls it); set_config changes settings of
    # a pooled server connection; the rest signal or reach other sessions.
    r"|pg_advisory\w*|pg_try_advisory\w*|set_config|pg_notify|dblink\w*"
    r"|pg_cancel_backend|pg_terminate_backend"
    # Every visitor shares one console role, and Postgres shows a role the
    # query text of its own other sessions: other visitors' SQL.
    r"|pg_stat_activity|pg_stat_get_activity|pg_stat_get_backend\w*|pg_stat_statements\w*"
    # Functions that run SQL handed to them as a string. The guard reads a
    # skeleton with literals blanked, and a string can be assembled at run time
    # ('pg_' || 'terminate_backend(…)'), so whatever such a function runs is
    # never seen here: every name above would be one string away. The *_to_xml
    # family also serialises whole tables or the whole database in one call.
    r"|query_to_xml\w*|query_to_xmlschema|cursor_to_xml\w*|table_to_xml\w*"
    r"|schema_to_xml\w*|database_to_xml\w*|ts_stat"
    # Server files and large objects: refused by the role's privileges today;
    # named here so a later grant does not quietly open them.
    r"|pg_read_file|pg_read_binary_file|pg_ls_\w+|pg_stat_file"
    r"|lo_import|lo_export|lo_get|lo_put|lo_open|lo_creat|lo_create|lo_from_bytea|lo_unlink|loread|lowrite)\b"
    # A Unicode-escaped identifier spells any name without its letters
    # (U&"\0073et_config" is set_config), past every word above.
    r"""|(?<![\w$])u&\"""",
    _re.IGNORECASE,
)
def _strip_sql_comments(s: str, *, blank_literals: bool = False) -> str:
    """Return the statement with its comments blanked out.

    Every guard below runs against this, not the raw text: comments never
    execute, so a ';' or the word "update" inside one must not fail the query.
    The consoles lead with explanatory "-- ..." lines (the dropdown examples,
    the page placeholder), and those sentences legitimately contain both.

    Comment starts are recognized only outside single-quoted strings, so a
    literal like 'a--b' keeps its content. Block comments nest, as in Postgres.

    With ``blank_literals`` the contents of single-quoted strings are dropped
    too (the quotes stay, so `= 'a;b'` becomes `= ''`). That "skeleton" is code
    with the data removed — what the guards want to inspect, since a semicolon
    or the word "update" inside a value is data and must not be read as either
    a second statement or a write. See validate_readonly_sql.
    """
    out, i, n = [], 0, len(s)
    in_string = False
    depth = 0  # open /* … */ nesting level
    while i < n:
        c, nxt = s[i], s[i + 1: i + 2]
        if depth:
            if c == "/" and nxt == "*":
                depth += 1; i += 2; continue
            if c == "*" and nxt == "/":
                depth -= 1; i += 2; continue
            i += 1; continue
        if in_string:
            # '' inside a string is an escaped quote, not the end of it.
            if c == "'" and nxt == "'":
                if not blank_literals:
                    out.append(c); out.append(nxt)
                i += 2; continue
            if c == "'":                      # the closing quote is kept either way
                out.append(c); in_string = False; i += 1; continue
            if not blank_literals:
                out.append(c)
            i += 1; continue
        if c == "'":
            in_string = True; out.append(c); i += 1; continue
        if c == "-" and nxt == "-":
            while i < n and s[i] != "\n":
                i += 1
            continue
        if c == "/" and nxt == "*":
            depth = 1; i += 2; continue
        out.append(c); i += 1
    return "".join(out)


# Literal syntaxes whose quoting rules the scanner above does NOT model: the
# escape strings E'…' / U&'…' (where a backslash escapes the next character, so
# E'a\'b' is one literal and not two) and dollar quoting ($tag$…$tag$). Where
# one appears the scanner can lose track of where a literal ends, so blanking
# literal contents there could hide real code. The guards then fall back to
# their older, stricter reading — literals are checked as if they were code —
# which over-rejects but never under-rejects. The `(?<![\w$])` lookbehind keeps
# ordinary text out: `date'2026-01-01'` and the `$` inside an identifier are not
# escape strings.
_LITERAL_SYNTAX_UNMODELLED = _re.compile(r"(?<![\w$])(?:[eu]&?'|\$[a-z0-9_]*\$)", _re.IGNORECASE)


# ── Case-insensitive identifier help (shared by every Neon-backed SQL console) ─
# A frequent complaint on all the SQL consoles is casing: a DOUBLE-QUOTED
# identifier is case-sensitive in Postgres, so `"Desc"` / `"DecisionNum"` fail
# even when the real column exists under a different case. (Unquoted names are
# folded to lowercase by Postgres, so they only work when the real column IS
# lowercase.) These helpers rewrite a quoted identifier to the schema's actual
# casing and turn a raw "does not exist" error into an actionable hint. Callers
# pass a `canonical` map: lower(real_name) -> real_name (see _canonical_idents).


def normalize_quoted_case(sql: str, canonical: dict[str, str]) -> str:
    """Rewrite each double-quoted identifier to the real stored casing when it
    (case-insensitively) names a table/column but was written in the wrong case.
    Single-quoted string literals, ``--`` / ``/* */`` comments and unknown quoted
    names (genuine aliases) are copied verbatim. Best-effort: any surprise means
    the input is returned unchanged — normalization must never break a valid
    query. `canonical` maps lower(name) -> actual name."""
    if not canonical:
        return sql
    out: list[str] = []
    i, n = 0, len(sql)
    while i < n:
        ch = sql[i]
        if ch == "'":                                   # string literal
            j = i + 1
            while j < n:
                if sql[j] == "'":
                    if j + 1 < n and sql[j + 1] == "'":
                        j += 2
                        continue
                    j += 1
                    break
                j += 1
            out.append(sql[i:j])
            i = j
        elif ch == '"':                                 # quoted identifier
            j, buf, closed = i + 1, [], False
            while j < n:
                if sql[j] == '"':
                    if j + 1 < n and sql[j + 1] == '"':
                        buf.append('"')
                        j += 2
                        continue
                    j += 1
                    closed = True
                    break
                buf.append(sql[j])
                j += 1
            inner = "".join(buf)
            real = canonical.get(inner.lower())
            if closed and real is not None and real != inner:
                out.append(_qi(real))
            else:
                out.append(sql[i:j])
            i = j
        elif ch == "-" and i + 1 < n and sql[i + 1] == "-":   # line comment
            j = sql.find("\n", i)
            j = n if j == -1 else j
            out.append(sql[i:j])
            i = j
        elif ch == "/" and i + 1 < n and sql[i + 1] == "*":   # block comment
            j = sql.find("*/", i + 2)
            j = n if j == -1 else j + 2
            out.append(sql[i:j])
            i = j
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def sql_error_hint(exc: Exception, canonical: dict[str, str]) -> str:
    """Append a Hebrew nudge to a Postgres 'does not exist' error — the common
    cause is a wrong-case or reserved-word column name."""
    msg = (getattr(exc, "message", None) or str(exc)).strip()
    m = _re.search(r'(column|relation)\s+"([^"]+)"\s+does not exist', msg)
    if not m:
        return msg
    raw = m.group(2).split(".")[-1]
    names = list(dict.fromkeys(canonical.values()))
    parts = ["שמות עמודות/טבלאות רגישים לאותיות גדולות/קטנות בתוך מרכאות כפולות."]
    sugg = _difflib.get_close_matches(raw.lower(), [c.lower() for c in names], n=3, cutoff=0.5)
    if sugg:
        low = {c.lower(): c for c in names}
        parts.append("האם התכוונת ל־" + ", ".join(low[s] for s in sugg) + "?")
    parts.append('מילה שמורה או שם עם אות גדולה/עברית כשם עמודה דורשת מרכאות כפולות, למשל "desc".')
    return msg + "\n" + "  ".join(parts)


async def _canonical_idents(table: str) -> dict[str, str]:
    """lower(name) -> actual name for a public-schema table and its columns.
    Used to normalize wrong-case identifiers in that dataset's SQL console."""
    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'public' AND table_name = $1", table)
    canon = {r["column_name"].lower(): r["column_name"] for r in rows}
    canon[table.lower()] = table
    return canon


# ── Schema-as-text (for feeding an LLM / copy-to-AI button) ──────────────────
# A DESCRIBE-style dump — CREATE TABLE DDL, the form LLMs are most fluent in —
# so a model can generate correct SQL (right names, right case, right quoting)
# instead of guessing. Generated live from the real schema, never hand-kept.

_PG_RESERVED = {
    "select", "from", "where", "group", "order", "by", "having", "limit",
    "offset", "join", "on", "as", "and", "or", "not", "null", "is", "in",
    "like", "asc", "desc", "distinct", "union", "all", "case", "when", "then",
    "else", "end", "date", "time", "timestamp", "user", "table", "column",
    "with", "values", "default", "primary", "key", "using", "into", "over",
    "window", "returning", "and", "any", "check", "unique",
}


def _ident_ref(name: str) -> str:
    """How a column/table must be written in SQL: bare if a plain lowercase
    identifier, otherwise double-quoted (mixed-case, Hebrew, reserved word)."""
    if _re.fullmatch(r"[a-z_][a-z0-9_]*", name or "") and name.lower() not in _PG_RESERVED:
        return name
    return _qi(name)


def format_schema_ddl(tables: list[dict], notes: str = "") -> str:
    """Render tables as CREATE TABLE DDL text. Each table dict:
    ``{"table": str, "description": str|None, "columns": [{"name","type"}]}``.
    Column names are shown in the exact form SQL requires (quoted when needed).
    A column's optional ``alias`` — the Hebrew caption of a machine-named field
    (see column_aliases) — is rendered as a trailing comment, so a reader can
    match a question asked in Hebrew to the name SQL actually answers to."""
    out: list[str] = []
    if notes:
        out.append(notes.rstrip() + "\n")
    for t in tables:
        desc = (t.get("description") or "").strip()
        head = f"CREATE TABLE {_ident_ref(t['table'])} ("
        out.append(f"{head}  -- {desc}" if desc else head)
        cols = t.get("columns") or []
        for i, c in enumerate(cols):
            tail = "," if i < len(cols) - 1 else ""
            alias = (c.get("alias") or "").strip()
            note = f"  -- {alias}" if alias else ""
            out.append(f"  {_ident_ref(c['name'])} {c.get('type') or 'text'}{tail}{note}")
        out.append(");")
        out.append("")
    return "\n".join(out).rstrip() + "\n"


# Guidance that belongs with the SCHEMA rather than with any one console, so
# every surface that hands a schema to a model — the copy-to-AI button, the MCP's
# describe_schema — carries it. Two casts and one join are where hand-written SQL
# over this corpus actually breaks:
#
#   * every dataset column is text, and a missing value is the EMPTY STRING, not
#     NULL, so a bare ::numeric raises on the first blank cell;
#   * dates are strings in the publisher's own format, and to_date raises on the
#     first malformed row — in a 700k-row register, sixteen bad rows kill the
#     whole query;
#   * two sources naming the same locality do not agree on the spelling, so a
#     name-to-name join silently drops whatever is written differently.
CAST_NOTES = (
    "-- ערך חסר הוא מחרוזת ריקה ולא NULL: NULLIF(col,'')::numeric,\n"
    "--   ולמכנה NULLIF(NULLIF(col,'')::numeric, 0).\n"
    "-- תאריכים הם טקסט בפורמט של המפרסם (DD/MM/YYYY, DD.MM.YYYY, YYYY-MM-DD).\n"
    "--   to_date נכשל על השורה הראשונה שלא בפורמט — סננו קודם את הצורה,\n"
    "--   למשל WHERE col ~ '^[0-9]{2}/[0-9]{2}/[0-9]{4}'."
)

GEOM_NOTES = (
    "-- geometry_wkt היא טקסט. עמודת geom היא PostGIS (EPSG:4326):\n"
    "--   בחירת geom מחזירה WKT (המרה אוטומטית; ST_AsText(geom) עובד באותה מידה).\n"
    "--   ST_DWithin(geom::geography, ST_SetSRID(ST_MakePoint(lon,lat),4326)::geography, 500)\n"
    "--   למרחק במטרים; בלי ::geography המרחק יוצא במעלות וחסר משמעות.\n"
    "--   הוסיפו לפניו geom && ST_Expand(ST_SetSRID(ST_MakePoint(lon,lat),4326), 500/90000.0)\n"
    "--   כדי שהאינדקס המרחבי יעבוד; בלעדיו נסרקת כל הטבלה.\n"
    "-- שכבות ממ\"ג מפרסמות שמות שדה של המקור (shem_yishuv, pop_total) ולא את\n"
    "--   הכיתוב בעברית — הכיתוב מופיע כהערה ליד כל עמודה כאן."
)


async def sql_helper_functions() -> list[str]:
    """The site's own SQL functions, as signature lines for a schema dump.

    A table catalog cannot advertise functions, so a model handed only the DDL
    has no way to discover that over_settlement_code() exists — and then writes
    the name-to-name join that quietly drops every locality spelled differently.
    Read live from pg_proc so this list cannot drift from what the database
    actually offers."""
    try:
        pool = await get_pool()
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT p.proname AS name,
                       pg_get_function_identity_arguments(p.oid) AS args,
                       pg_get_function_result(p.oid) AS returns
                FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
                WHERE n.nspname = 'public' AND p.proname LIKE 'over\\_%'
                ORDER BY p.proname
                """)
    except Exception:  # noqa: BLE001 — a schema dump must not fail over this
        logger.debug("sql_helper_functions failed", exc_info=True)
        return []
    return [f"{r['name']}({r['args']}) -> {r['returns']}" for r in rows]


async def helper_functions_note() -> str:
    """The helper-function block for a schema dump, or '' when there are none."""
    sigs = await sql_helper_functions()
    if not sigs:
        return ""
    lines = [
        "-- ── פונקציות עזר של האתר (לשימוש ישירות בשאילתה) ──",
        "-- כשמצליבים שני מאגרים לפי יישוב או רשות: פותרים את שני הצדדים לקוד",
        "-- ומחברים עליו. חיבור לפי שם חופשי מפיל בשקט כל כתיב שאינו זהה",
        "-- (תל אביב - יפו / תל אביב -יפו, נצרת עילית שהוחלף לנוף הגליל).",
    ]
    lines += [f"--   {s}" for s in sigs]
    if any(s.startswith("over_stat_area_code(") for s in sigs):
        lines += [
            "-- אזור סטטיסטי (א\"ס): הסמל הוא סמל_יישוב*10000 + מספר האזור (50000721).",
            "--   over_stat_area_code(col) מנרמל אותו; לחלוקת 2011 מחברים ל-",
            "--   append_cbs_pub_file_afb48290_5fa5cab4 ON btrim(\"YISHUV_STAT11\") = over_stat_area_code(col)::text.",
            "--   אזור סטטיסטי אינו יישוב: לא מעבירים אותו ב-over_settlement_code().",
        ]
    return "\n".join(lines)


async def schema_text(table: str, *, title: str | None = None,
                      schema: str = "public") -> str:
    """DESCRIBE-style DDL text for one table (for the copy-to-AI button and the
    MCP). Hidden bookkeeping columns (row_hash) are omitted.

    ``schema`` exists because this is also what /data's per-table copy button
    calls, and that browser lists ``idx`` and ``odata`` tables too — hardcoding
    'public' returned a table with NO columns for every GovMap layer."""
    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = $2 AND table_name = $1 "
            "ORDER BY ordinal_position", table, schema)
    cols = [{"name": r["column_name"], "type": r["data_type"]}
            for r in rows if r["column_name"] not in _HIDDEN_COLS]
    if cols:
        from app.services import column_aliases
        aliases = (await column_aliases.load_map()).get((schema, table))
        cols = column_aliases.apply(cols, aliases)
    parts = [
        "-- ארכיון מצטבר ב-OVER (over.org.il) — סכימה לכתיבת SQL",
        "-- קריאה בלבד: SELECT / WITH יחיד. שמות עמודות נשמרים כפי שהם במקור;",
        "-- עמודה עם אות גדולה / עברית / מילה שמורה חייבת מרכאות כפולות (כפי שמופיע למטה).",
        "-- first_seen = הזמן שבו השורה נוספה לארכיון.",
        CAST_NOTES,
    ]
    # The spatial block only where it applies — a note about ST_DWithin on a
    # table with no geometry is noise that costs the reader attention.
    if any(c["name"] in ("geom", "geometry_wkt") for c in cols):
        parts.append(GEOM_NOTES)
    fn = await helper_functions_note()
    if fn:
        parts.append(fn)
    return format_schema_ddl([{"table": table, "description": title, "columns": cols}],
                             "\n".join(parts))


def validate_readonly_sql(sql: str) -> str:
    """Normalize + validate a user SQL string for the read-only consoles.

    Returns the cleaned single statement, or raises ValueError with a Hebrew
    message. Shared by run_readonly_sql and iter_sql_csv so both apply the exact
    same guards (single statement, SELECT/WITH only, no write/DDL keywords).

    The guards inspect a SKELETON of the statement: comments removed, and the
    contents of single-quoted literals blanked out. Neither is code — prose in a
    comment never executes, and a value is data — so `WHERE "סטטוס" = 'update'`
    and `WHERE "שם" = 'a;b'` are ordinary queries, not a write and not two
    statements. What is RETURNED (and run) is the original text, comments and
    values included.

    A real ';' or write keyword still fails, because outside a literal it stays
    in the skeleton. And the skeleton is not the security boundary: the READ
    ONLY transaction and the SELECT-only DB role are — this only turns obvious
    mistakes into a clear message early."""
    s = (sql or "").strip().rstrip(";").strip()
    if not s:
        raise ValueError("השאילתה ריקה")
    code = _strip_sql_comments(s).strip().rstrip(";").strip()
    if not code:
        raise ValueError("השאילתה ריקה")
    # Values drop out of the skeleton only when their quoting is one this
    # scanner understands; otherwise keep the stricter, literal-blind reading.
    code = code if _LITERAL_SYNTAX_UNMODELLED.search(code) else (
        _strip_sql_comments(s, blank_literals=True).strip().rstrip(";").strip())
    if ";" in code:
        raise ValueError("רק משפט יחיד מותר (ללא ';')")
    if not _SQL_STARTS_OK.match(code):
        raise ValueError("רק שאילתות SELECT / WITH מותרות")
    if _SQL_DENY.search(code):
        raise ValueError("רק קריאה (SELECT) מותרת — אסורות פעולות כתיבה/שינוי")
    return s


# PostGIS lives in its own schema (see app/services/postgis_schema.py); qualify
# the call so the rewrite works even for a caller that did not put it on the path.
_GEOMETRY_TYPES = ("geometry", "geography")


def wkt_projection(attrs: list[tuple[str, str | None]]) -> str | None:
    """A SELECT list that renders geometry columns as WKT, or None to leave the
    query alone.

    asyncpg has no codec for PostGIS types, so a selected ``geom`` arrives as
    the hex EWKB Postgres prints for an unknown type — ``0106000020E6100000…``.
    That is unreadable to a person, unusable to the /data map (which decides
    mappability by the SHAPE of the value) and unparseable by every client that
    is not itself PostGIS. Telling users to remember ST_AsText did not hold:
    three separate assistants wrote three correct queries that could not be
    drawn, because nothing between the SQL and the screen said anything was
    wrong.

    So the geometry is rendered where it is read, and only there — the stored
    column is untouched, and a query that selects no geometry is not rewritten
    at all.

    Returns None when there is nothing to do, or when the result has duplicate
    column names: projecting those by name would silently reorder or drop one,
    and a wrong result is worse than a hex blob.
    """
    names = [n for n, _ in attrs]
    if len(set(names)) != len(names):
        return None
    if not any((t or "") in _GEOMETRY_TYPES for _, t in attrs):
        return None
    return ", ".join(
        f'{postgis_schema.qschema()}.ST_AsText({_qi(n)}) AS {_qi(n)}'
        if (t or "") in _GEOMETRY_TYPES else _qi(n)
        for n, t in attrs
    )


def _select_list(cols: list[str], geo: set[str]) -> str:
    """A SELECT list naming ``cols``, with every geometry column as WKT under
    its own name — the table readers' counterpart of wkt_projection.

    Without it a ``geom`` reaches the rows API and the CSV downloads as hex
    EWKB (``0103000020E6100000…``), a binary encoding no client outside PostGIS
    reads. WKT is the standard text form, and it is what the console returns."""
    return ", ".join(
        f"{postgis_schema.qschema()}.ST_AsText({_qi(c)}) AS {_qi(c)}" if c in geo else _qi(c)
        for c in cols
    )


async def run_readonly_sql(sql: str, *, table: str | None = None,
                           search_path: str | None = None,
                           max_rows: int = 1000, timeout_ms: int = 10000) -> dict:
    """Run a user-supplied read-only SELECT against the append DB and return
    {columns, rows, truncated}. Defense in depth: single statement, must start
    with SELECT/WITH, write/DDL keywords rejected, executed inside a Postgres
    READ ONLY transaction with a statement_timeout, result hard-capped at
    max_rows. The append DB holds only public data and no app secrets. When
    ``table`` is given, wrong-case quoted identifiers are corrected to that
    table's real column casing and errors get a helpful hint. ``search_path``
    (e.g. "public, knesset") makes tables of extra schemas resolvable unqualified
    — used by the central /data console that spans both schemas."""
    s = validate_readonly_sql(sql)
    canonical: dict[str, str] = {}
    if table:
        try:
            canonical = await _canonical_idents(table)
            s = normalize_quoted_case(s, canonical)
        except Exception:  # noqa: BLE001 — normalization is best-effort
            logger.debug("append_store: identifier normalization skipped", exc_info=True)
    # Every row is size-checked in Postgres, and the whole result in Python:
    # rows and time alone let one query buffer gigabytes (sql_result_guard).
    wrapped = sql_result_guard.guard_rows(
        f"SELECT * FROM (\n{s}\n) _q LIMIT {int(max_rows) + 1}")
    pool = await get_readonly_pool()  # least-privilege role: writes denied by the DB
    try:
        async with pool.acquire() as conn:
            async with conn.transaction(readonly=True):
                await conn.execute(f"SET LOCAL statement_timeout = {int(timeout_ms)}")
                await ro_txn_limits(conn)
                if search_path:
                    await conn.execute(f"SET LOCAL search_path = {_safe_search_path(search_path)}")
                stmt = await conn.prepare(wrapped)
                attrs = stmt.get_attributes()
                # Geometry out as WKT — see wkt_projection. Best-effort: if the
                # rewritten statement will not prepare (an exotic result shape),
                # keep the one that already did rather than fail the query.
                proj = wkt_projection(
                    [(a.name, getattr(a.type, "name", None)) for a in attrs])
                if proj:
                    try:
                        stmt = await conn.prepare(sql_result_guard.guard_rows(
                            f"SELECT {proj} FROM (\n{s}\n) _q LIMIT {int(max_rows) + 1}"))
                        attrs = stmt.get_attributes()
                    except asyncpg.PostgresError:
                        logger.debug("append_store: WKT projection skipped",
                                     exc_info=True)
                cols = [a.name for a in attrs]
                fields = [{"id": a.name, "type": _ckan_type(getattr(a.type, "name", None))} for a in attrs]
                recs, cut_by_size = await sql_result_guard.fetch_capped(
                    stmt, int(max_rows) + 1)
    except asyncpg.PostgresError as e:
        raise ValueError(sql_result_guard.row_too_large(e)
                         or sql_error_hint(e, canonical)) from e
    truncated = cut_by_size or len(recs) > max_rows
    rows = [
        {k: (v if (v is None or isinstance(v, (str, int, float, bool))) else str(v))
         for k, v in dict(r).items()}
        for r in recs[:max_rows]
    ]
    out = {"columns": cols, "fields": fields, "rows": rows,
           "truncated": truncated, "row_count": len(rows)}
    if cut_by_size:
        out["truncated_by_size"] = True
    return out


async def table_count(table: str, *, schema: str = "public") -> int:
    """Total rows currently in the table (0 if absent). ``schema`` is a plain
    identifier chosen by our code (public|knesset|idx), never user input."""
    if not re.fullmatch(r"[a-z_][a-z0-9_]*", schema or ""):
        raise ValueError(f"invalid schema: {schema!r}")
    ref = f"{_qi(schema)}.{_qi(table)}"
    pool = await get_pool()
    async with pool.acquire() as conn:
        try:
            return int(await conn.fetchval(f"SELECT count(*) FROM {ref}"))
        except asyncpg.UndefinedTableError:
            return 0


async def table_count_estimate(table: str, *, schema: str = "public") -> int:
    """Planner's row estimate for the table — a catalog lookup, not a scan.

    ``table_count`` is ``count(*)``, which on the million-row tables (the
    national parcel layer, the plan entities) is seconds to minutes and cannot
    be run anywhere a request is waiting. This is the version for those places:
    it costs one index probe and is accurate to a few percent after any ANALYZE,
    which is far more resolution than "did a third of the rows fail to arrive"
    needs.

    Returns -1 when the planner has no estimate yet (a table created this
    transaction and never analysed), so callers can tell "no answer" apart from
    "no rows" — reading -1 as 0 would report every fresh table as empty.
    """
    if not re.fullmatch(r"[a-z_][a-z0-9_]*", schema or ""):
        raise ValueError(f"invalid schema: {schema!r}")
    pool = await get_pool()
    async with pool.acquire() as conn:
        val = await conn.fetchval(
            "SELECT c.reltuples::bigint FROM pg_class c "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = $1 AND c.relname = $2", schema, table)
    if val is None or val < 0:
        return -1
    return int(val)


async def schema_table_columns(schema: str) -> dict[str, list[dict]]:
    """{table: [{name,type}, …]} for every table in ``schema``, in one query.

    The generic sibling of public_table_columns (which filters to ``append_*``
    in public). Used for the ``idx`` mirror schema, where every table belongs to
    the catalog and there is no name prefix to filter on."""
    if not re.fullmatch(r"[a-z_][a-z0-9_]*", schema or ""):
        raise ValueError(f"invalid schema: {schema!r}")
    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT table_name, column_name, data_type, udt_name "
            "FROM information_schema.columns WHERE table_schema = $1 "
            "ORDER BY table_name, ordinal_position", schema)
    out: dict[str, list[dict]] = {}
    for r in rows:
        if r["column_name"] in _HIDDEN_COLS:
            continue
        out.setdefault(r["table_name"], []).append(
            {"name": r["column_name"], "type": _ckan_type(r["data_type"], r["udt_name"])})
    return out


def _safe_search_path(search_path: str) -> str:
    """Whitelist a comma-separated schema list before interpolating it into
    ``SET LOCAL search_path``. The value is always a server-side constant (never
    user input), but validate anyway so a future caller can't smuggle SQL in.
    Each name must be a plain identifier; the list is re-emitted quoted."""
    parts = [p.strip() for p in str(search_path or "").split(",") if p.strip()]
    for p in parts:
        if not re.fullmatch(r"[a-z_][a-z0-9_]*", p):
            raise ValueError(f"invalid schema name in search_path: {p!r}")
    if not parts:
        raise ValueError("empty search_path")
    return ", ".join(_qi(p) for p in parts)


# ── Central /data catalog helpers (the whole-site SQL console) ────────────────
# These enumerate every queryable NEON dataset table (public schema, ``append_*``)
# cheaply — one round-trip each, estimates over exact COUNTs — so the /data page
# can list ~hundreds of tables without scanning the giant ones (e.g. the 4.1M-row
# vehicle registry). Public data only; served through the read/write pool because
# they read information_schema/pg_catalog, which the least-privilege console role
# is intentionally not granted broad access to.

_APPEND_TABLE_LIKE = "append\\_%"  # ESCAPE '\' — literal underscore, not wildcard


async def list_public_tables() -> dict[str, int]:
    """{table: estimated_row_count} for every ``append_*`` table in ``public``.

    Uses ``pg_class.reltuples`` (planner estimate, refreshed by ANALYZE/autovacuum)
    so listing the whole catalog is one cheap query rather than N ``COUNT(*)``
    scans. A freshly-created table reports -1/0 until first analyzed; clamp to 0."""
    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT c.relname AS table, c.reltuples::bigint AS est "
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = 'public' AND c.relkind = 'r' "
            "AND c.relname LIKE $1 ESCAPE '\\'",
            _APPEND_TABLE_LIKE,
        )
    return {r["table"]: max(0, int(r["est"] or 0)) for r in rows}


async def public_table_columns() -> dict[str, list[dict]]:
    """{table: [{name,type}, …]} for every ``append_*`` table in ``public``, in
    one information_schema query. Bookkeeping columns (row_hash) are hidden.
    Powers the /data console autocomplete + schema reference."""
    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT table_name, column_name, data_type, udt_name "
            "FROM information_schema.columns "
            "WHERE table_schema = 'public' AND table_name LIKE $1 ESCAPE '\\' "
            "ORDER BY table_name, ordinal_position",
            _APPEND_TABLE_LIKE,
        )
    out: dict[str, list[dict]] = {}
    for r in rows:
        if r["column_name"] in _HIDDEN_COLS:
            continue
        out.setdefault(r["table_name"], []).append(
            {"name": r["column_name"], "type": _ckan_type(r["data_type"], r["udt_name"])}
        )
    return out


async def schema_row_estimates(schemas: list[str]) -> dict[tuple[str, str], int]:
    """``{(schema, table): estimated_row_count}`` for every table (and matview)
    in ``schemas``, in ONE pg_class query.

    The cross-schema sibling of list_public_tables: the same ``reltuples``
    planner estimate, but for the whole console catalog at once (public, knesset,
    idx, odata, ocal) so a site-wide row total costs one round-trip instead of
    N ``COUNT(*)`` scans over tables that reach into the millions. Never-analyzed
    tables report -1; clamp to 0."""
    for s in schemas:
        if not re.fullmatch(r"[a-z_][a-z0-9_]*", s or ""):
            raise ValueError(f"invalid schema: {s!r}")
    if not schemas:
        return {}
    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT n.nspname AS schema, c.relname AS table, c.reltuples::bigint AS est "
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE c.relkind IN ('r', 'm') AND n.nspname = ANY($1)",
            list(schemas),
        )
    return {(r["schema"], r["table"]): max(0, int(r["est"] or 0)) for r in rows}


async def sample_rows(table: str, *, schema: str = "public", limit: int = 20) -> dict:
    """{columns, rows} — the first ``limit`` rows of a table, for the /data detail
    cube. Read through the least-privilege console role (SELECT-only). ``schema``
    is a plain identifier chosen by our code (public|knesset|idx), never user input.

    Bulk geometry columns are NOT fetched (see _BULK_COLS): on a large mirrored
    layer the WKT lives in TOAST, and pulling it was measured at 46 SECONDS for a
    query that is otherwise sub-second.

    They are reported separately in ``omitted_columns`` — NOT in ``columns``,
    which lists only what was actually selected, so a caller can render the rows
    without special-casing. Callers MUST surface ``omitted_columns``: skipping it
    makes a layer's geometry look like it does not exist, which is exactly what
    the /data cube did until 2026-07-23. A user who wants the geometry selects it
    explicitly in the console (``ST_AsText(geom)``), where the statement_timeout
    protects the endpoint."""
    if not re.fullmatch(r"[a-z_][a-z0-9_]*", schema or ""):
        raise ValueError(f"invalid schema: {schema!r}")
    pool = await get_readonly_pool()
    ref = f"{_qi(schema)}.{_qi(table)}"
    async with pool.acquire() as conn:
        async with conn.transaction(readonly=True):
            await conn.execute("SET LOCAL statement_timeout = 8000")
            try:
                probe = await conn.prepare(f"SELECT * FROM {ref} LIMIT 0")
            except asyncpg.UndefinedTableError:
                return {"columns": [], "rows": []}
            all_cols = [a.name for a in probe.get_attributes()
                        if a.name not in _HIDDEN_COLS]
            heavy = [c for c in all_cols if c.lower() in _BULK_COLS]
            light = [c for c in all_cols if c.lower() not in _BULK_COLS]
            if not light:
                return {"columns": all_cols, "rows": [], "omitted_columns": heavy}
            sel = ", ".join(_qi(c) for c in light)
            recs = await conn.fetch(f"SELECT {sel} FROM {ref} LIMIT {int(limit)}")
    rows = [
        {k: (v if (v is None or isinstance(v, (str, int, float, bool))) else str(v))
         for k, v in dict(r).items()}
        for r in recs
    ]
    out = {"columns": light, "rows": rows}
    if heavy:
        out["omitted_columns"] = heavy
    return out


# The frame every mirrored geometry is stored in (index_mirror.GEOM_SRID) —
# WGS84 lon/lat degrees, so a caller works in the coordinates a web map already
# speaks and never has to know that the SOURCE published ITM metres.
GEOM_SRID = 4326

# Hard ceiling on one /features page. A GeoJSON feature carries its whole
# polygon, and the national layers hold million-vertex geometries: 5,000 parcels
# is already tens of MB on the wire, which is the point past which a caller
# should be paging or filtering, not downloading.
MAX_FEATURES = 5000


async def geo_features(
    table: str,
    *,
    schema: str = "public",
    columns: list[str],
    bbox: tuple[float, float, float, float] | None = None,
    limit: int = 500,
    offset: int = 0,
    precision: int = 7,
    timeout_ms: int = 15000,
) -> dict:
    """GeoJSON features from a table's PostGIS ``geom`` column.

    ``{features, number_returned, exceeded_transfer_limit}`` — the caller wraps
    them in a FeatureCollection. ``bbox`` is (min_lon, min_lat, max_lon, max_lat)
    in WGS84 and filters with ``&&``, which is the GiST index's operator, so the
    filter is an index probe rather than a scan.

    ``table``/``schema``/``columns`` are NOT user input in the trusted sense —
    every one is validated against the live catalog by the caller before it gets
    here — but they are quoted anyway, and the bbox numbers are bound as
    parameters. Runs through the least-privilege read-only role inside a READ
    ONLY transaction with a statement_timeout, like every other public path.

    Geometry goes out via ST_AsGeoJSON at reduced ``precision``: 7 decimal places
    is ~1 cm, well past what the sources actually survey, and the default 15
    roughly doubles the payload to encode float noise.
    """
    if not re.fullmatch(r"[a-z_][a-z0-9_]*", schema or ""):
        raise ValueError(f"invalid schema: {schema!r}")
    limit = max(1, min(int(limit or 500), MAX_FEATURES))
    offset = max(0, int(offset or 0))
    ref = f"{_qi(schema)}.{_qi(table)}"
    ext = postgis_schema.qschema()
    props = ", ".join(f"{_qi(c)}::text AS {_qi(c)}" for c in columns)
    select_props = f"{props}, " if props else ""

    where, params = "", []
    if bbox is not None:
        # && on the GiST index. Deliberately NOT ST_Intersects: a bbox filter is
        # what a map viewport asks for, and the exact-geometry test costs a
        # recheck per candidate for an answer no one can see at viewport scale.
        where = (f" WHERE {_qi('geom')} OPERATOR({ext}.&&) "
                 f"{ext}.ST_MakeEnvelope($1, $2, $3, $4, {GEOM_SRID})")
        params = [float(v) for v in bbox]

    sql = (f"SELECT {select_props}"
           f"{ext}.ST_AsGeoJSON({_qi('geom')}, {int(precision)}) AS _geojson "
           f"FROM {ref}{where} "
           f"LIMIT ${len(params)+1} OFFSET ${len(params)+2}")

    pool = await get_readonly_pool()
    async with pool.acquire() as conn:
        async with conn.transaction(readonly=True):
            await conn.execute(f"SET LOCAL statement_timeout = {int(timeout_ms)}")
            try:
                recs = await conn.fetch(sql, *params, limit + 1, offset)
            except asyncpg.UndefinedTableError:
                return {"features": [], "number_returned": 0,
                        "exceeded_transfer_limit": False}

    exceeded = len(recs) > limit
    features = []
    for r in recs[:limit]:
        d = dict(r)
        gj = d.pop("_geojson", None)
        features.append({
            "type": "Feature",
            # PostGIS serialises the geometry; this only re-parses it so the
            # response carries a real JSON object rather than a quoted string.
            "geometry": json.loads(gj) if gj else None,
            "properties": d,
        })
    return {"features": features, "number_returned": len(features),
            "exceeded_transfer_limit": exceeded}


async def iter_sql_csv(sql: str, *, search_path: str | None = None,
                       max_rows: int = 200_000, timeout_ms: int = 60_000):
    """Async generator streaming a user SELECT's full result as CSV (utf-8-sig)
    over the least-privilege read-only role, server-side cursor so large exports
    stay memory-bounded. Same validation guards as run_readonly_sql; row-capped at
    ``max_rows``. ``search_path`` spans extra schemas for the /data console."""
    import csv as _csv
    import io as _io

    s = validate_readonly_sql(sql)
    # Rows are size-checked in Postgres and fetched in small batches, so an
    # export holds at most one batch of bounded rows (sql_result_guard).
    wrapped = sql_result_guard.guard_rows(
        f"SELECT * FROM (\n{s}\n) _q LIMIT {int(max_rows)}")
    pool = await get_readonly_pool()
    async with CSV_EXPORT_GATE.admit(), pool.acquire() as conn:
        async with conn.transaction(readonly=True):
            await conn.execute(f"SET LOCAL statement_timeout = {int(timeout_ms)}")
            await ro_txn_limits(conn)
            if search_path:
                await conn.execute(f"SET LOCAL search_path = {_safe_search_path(search_path)}")
            stmt = await conn.prepare(wrapped)
            # Geometry out as WKT, exactly as run_readonly_sql returns it.
            proj = wkt_projection(
                [(a.name, getattr(a.type, "name", None)) for a in stmt.get_attributes()])
            if proj:
                try:
                    stmt = await conn.prepare(sql_result_guard.guard_rows(
                        f"SELECT {proj} FROM (\n{s}\n) _q LIMIT {int(max_rows)}"))
                except asyncpg.PostgresError:
                    logger.debug("append_store: WKT projection skipped", exc_info=True)
            cur = await stmt.cursor()
            first = await cur.fetch(1)
            if not first:
                yield "﻿".encode("utf-8")
                return
            cols = list(first[0].keys())

            def _row_to_csv(rec) -> bytes:
                buf = _io.StringIO()
                _csv.writer(buf).writerow(
                    ["" if rec[c] is None else str(rec[c]) for c in cols]
                )
                return buf.getvalue().encode("utf-8")

            head = _io.StringIO()
            _csv.writer(head).writerow(cols)
            yield ("﻿" + head.getvalue()).encode("utf-8")
            yield _row_to_csv(first[0])
            while True:
                batch = await cur.fetch(sql_result_guard.EXPORT_FETCH_BATCH)
                if not batch:
                    break
                for rec in batch:
                    yield _row_to_csv(rec)


# ── Read side: powering the OVER "view & pull the archive" UI ────────────────
#
# All of the below validate every column name against the table's REAL columns
# (so a caller can't inject an identifier), parameterize every value, and quote
# identifiers — the table/column names are operator-controlled but the filter
# VALUES come from the public UI.

# Internal columns hidden from the UI (dedup bookkeeping, not data).
_HIDDEN_COLS = {"row_hash"}

# Bookkeeping that the default views leave out, so an endpoint answers exactly
# as it did before validity existed unless a caller asks for it (as_of /
# current). It matters most in iter_csv_open: a worker rebuilds its cache of
# what it published from those columns and hashes them, and one extra column
# would give every row a new identity. The /data console sees it like any
# other column.
VALIDITY_COL = "last_seen"

# Columns whose values are bulk payloads, not something a 20-row preview should
# ever pull. They are TOASTed, so touching them turns a sub-second scan into a
# 46-second one on a large mirrored GovMap layer. Listed in the schema, skipped
# in the sample (see sample_rows).
_BULK_COLS = {"geometry_wkt", "geometry", "geom", "wkt"}

# Hard ceiling on a single rows page, regardless of what the client asks.
MAX_PAGE = 500


async def _column_rows(table: str) -> list[tuple[str, str | None]]:
    """``(name, udt_name)`` of the table's columns, bookkeeping hidden — one
    catalog read that also says which columns are PostGIS (see _select_list)."""
    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT column_name, udt_name FROM information_schema.columns "
            "WHERE table_schema='public' AND table_name=$1 ORDER BY ordinal_position",
            table,
        )
    return [(r["column_name"], r.get("udt_name")) for r in rows
            if r["column_name"] not in _HIDDEN_COLS]


async def _all_columns(table: str) -> list[str]:
    return [n for n, _ in await _column_rows(table)]


async def user_columns(table: str) -> list[str]:
    """Ordered list of the table's user-facing columns (source columns +
    first_seen, with internal bookkeeping hidden). Empty if the table is gone."""
    return [c for c in await _all_columns(table) if c != VALIDITY_COL]


async def _read_columns(table: str, validity: bool) -> tuple[list[str], bool, set[str]]:
    """``(columns, has_last_seen, geometry_columns)`` in one catalog read: the
    default view, plus ``last_seen`` when the caller asked a validity question,
    plus which of them are PostGIS and so are read as WKT (_select_list)."""
    rows = await _column_rows(table)
    cols = [n for n, _ in rows]
    geo = {n for n, t in rows if (t or "") in _GEOMETRY_TYPES}
    has = VALIDITY_COL in cols
    if not validity:
        cols = [c for c in cols if c != VALIDITY_COL]
    return cols, has, geo


async def _columns_for(table: str, validity: bool) -> tuple[list[str], bool]:
    """``(columns, has_last_seen)`` — _read_columns without the geometry."""
    cols, has, _ = await _read_columns(table, validity)
    return cols, has


def parse_as_of(value: str):
    """``as_of`` as an aware UTC datetime, or ValueError.

    A bare date means the END of that day (23:59:59.999 UTC): "the dataset on
    1 October" includes what was seen during 1 October. A timestamp without a
    zone is UTC; one with a zone is converted."""
    from datetime import date as _date, datetime as _dt, time as _tm, timezone as _tz

    s = (value or "").strip()
    if not s:
        raise ValueError("as_of is empty")
    if len(s) == 10:
        d = _date.fromisoformat(s)
        return _dt.combine(d, _tm(23, 59, 59, 999000), tzinfo=_tz.utc)
    if s.endswith(("Z", "z")):
        s = s[:-1] + "+00:00"
    ts = _dt.fromisoformat(s)
    if ts.tzinfo is None:
        return ts.replace(tzinfo=_tz.utc)
    return ts.astimezone(_tz.utc)


def validity_where(*, as_of=None, current: bool = False, start_param: int = 1,
                   has_last_seen: bool = True) -> tuple[str, list]:
    """The SQL condition for "rows in force at ``as_of``" / "rows in force now".

    Returns ``(condition, params)``, ``("", [])`` when neither is asked. One
    parameter for as_of, referenced twice. A table without ``last_seen`` (not
    touched since this shipped) has only open rows, so as_of reduces to
    first_seen and current to nothing. Both at once is a contradiction the
    caller has to resolve: ValueError. Pure."""
    if as_of is not None and current:
        raise ValueError("as_of and current are mutually exclusive")
    if current:
        return (OPEN_PREDICATE if has_last_seen else ""), []
    if as_of is None:
        return "", []
    ph = f"${start_param}"
    if not has_last_seen:
        return f'"first_seen" <= {ph}', [as_of]
    return (f'"first_seen" <= {ph} AND ("last_seen" IS NULL OR "last_seen" > {ph})',
            [as_of])


def _validity_source(table: str, cond: str) -> str:
    """The table narrowed to its valid rows, aliased back to the table name so
    every caller's WHERE / ORDER BY / latest_source keeps working."""
    if not cond:
        return _qi(table)
    return f"(SELECT * FROM {_qi(table)} WHERE {cond}) AS {_qi(table)}"


def latest_source(
    table: str, cols: list[str], *, key_col: str | None, order_col: str | None,
    where: str = "",
) -> str:
    """The FROM target for a query — the table itself, or one row per ITEM.

    An archive that appends a row per sampling holds the whole history of every
    item: N rows for one building file, one per time it was looked at. That is
    the point of it, and it is also the wrong answer to "what does the register
    look like now" — which needs the newest row per item and nothing else.

    ``DISTINCT ON (key) … ORDER BY key, sampled DESC`` is that answer, wrapped
    as a subquery ALIASED BACK TO THE TABLE NAME so every caller's WHERE, ORDER
    BY and column list keep working untouched. Filters therefore apply to the
    latest sample of each item, not to "any sample that ever matched" — asking
    for status X returns the files that are at X *now*, which is what the
    question means.

    Falls back to the plain table when the dataset declares no item key or the
    column isn't there (a renamed resource, an older table): serving the full
    history is a visible, honest answer, while erroring is not.
    """
    # ``where`` (a validity_where condition) narrows the table BEFORE the
    # collapse: the newest sample of each item among the rows in force at X,
    # not the newest sample if it happens to have been in force. Empty, the
    # statement is exactly what it was.
    if not key_col or key_col not in cols:
        return _validity_source(table, where)
    order = order_col if (order_col and order_col in cols) else (
        "first_seen" if "first_seen" in cols else key_col)
    return (
        f'(SELECT DISTINCT ON ({_qi(key_col)}) * FROM {_validity_source(table, where)} '
        f'ORDER BY {_qi(key_col)}, {_qi(order)} DESC NULLS LAST) AS {_qi(table)}'
    )


_SEARCH_TOKEN_RE = re.compile(r'"[^"]*"|\S+')

# Each term costs one ILIKE per column, and a wide table times a long query is
# how a search box walks into the statement timeout. Six is far past any real
# search and keeps the worst case bounded; beyond it the tail is dropped, which
# widens the result rather than emptying it.
_MAX_SEARCH_TERMS = 6


def search_terms(q: str | None) -> list[str]:
    """A free-text box entry, split into the things that must ALL appear.

    A quoted run stays whole; everything else is one term per word. Without the
    split a two-word entry is a single contiguous-substring test, so
    `בנימין נתניהו` matched only rows carrying those words adjacent and in that
    order — and the חיפוש רוחבי gateway, which has no operator to send here,
    had to fall back to one word and let the other go, filling its column with
    every מטה בנימין in the corpus.

    A one-token entry is the old behaviour exactly, so nothing that worked
    before now returns less.
    """
    raw = (q or "").strip()
    if not raw:
        return []
    out: list[str] = []
    for tok in _SEARCH_TOKEN_RE.findall(raw):
        if len(tok) >= 2 and tok.startswith('"') and tok.endswith('"'):
            tok = tok[1:-1]
        tok = tok.strip()
        if tok:
            out.append(tok)
    # An entry that is nothing but punctuation still meant something to whoever
    # typed it; search for it literally rather than silently matching everything.
    return out[:_MAX_SEARCH_TERMS] or [raw]


# The text columns of a table that lead a btree index, e.g. ``gush`` of the
# deals register's (gush, chelka). A filter on one of them with a plain number
# is answered by equality (see _build_where), which the index serves; the
# substring ILIKE it replaces reads the whole table, twice per page (the count
# and the page). Measured 2026-12-21: /api/append/<deals>/rows?gush=…&chelka=…
# was a full read of the 3.2 M-row register per filtered page view.
_KEY_COLS_TTL_S = 600.0
_key_cols_cache: dict[str, tuple[float, frozenset[str]]] = {}


async def _key_columns(table: str) -> frozenset[str]:
    import time as _time
    hit = _key_cols_cache.get(table)
    if hit and _time.monotonic() - hit[0] < _KEY_COLS_TTL_S:
        return hit[1]
    try:
        pool = await get_pool()
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                """SELECT DISTINCT a.attname
                     FROM pg_index i
                     JOIN pg_class c ON c.oid = i.indrelid
                     JOIN pg_namespace n ON n.oid = c.relnamespace
                     JOIN pg_class ic ON ic.oid = i.indexrelid
                     JOIN pg_am am ON am.oid = ic.relam
                     JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = i.indkey[0]
                    WHERE n.nspname = 'public' AND c.relname = $1
                      AND am.amname = 'btree' AND i.indpred IS NULL
                      AND a.atttypid IN ('text'::regtype, 'varchar'::regtype)""",
                table)
        found = frozenset(r["attname"] for r in rows)
    except Exception:  # noqa: BLE001 — no index knowledge just means ILIKE as before
        found = frozenset()
    _key_cols_cache[table] = (_time.monotonic(), found)
    return found


_DIGITS = re.compile(r"\d+")

# A text filter on an index-leading column (the deals register's settlement) is
# answered through the column's own values: the few names that contain the
# typed text are found by hopping along the index, and the rows by equality.
# Same rows as the ILIKE, without reading the 3.2 M of them (seconds, against
# 0.6 s at most for the biggest settlement, measured 2026-12-28). A column with
# more distinct values than this is not a list of names and keeps the ILIKE.
_MAX_DISTINCT = 3000
_many_values: dict[tuple[str, str], float] = {}


async def _matching_values(table: str, col: str, val: str) -> list[str] | None:
    """The values of ``col`` that contain ``val``, or None for "use ILIKE"."""
    hit = _many_values.get((table, col))
    if hit is not None and time.monotonic() - hit < _KEY_COLS_TTL_S:
        return None
    c, t = _qi(col), _qi(table)
    try:
        async with public_read() as conn:
            row = await conn.fetchrow(
                f"""WITH RECURSIVE d AS (
                      (SELECT {c}::text AS v, 1 AS n FROM {t}
                        WHERE {c} IS NOT NULL ORDER BY {c} LIMIT 1)
                      UNION ALL
                      SELECT (SELECT x.{c}::text FROM {t} x
                               WHERE x.{c} > d.v ORDER BY x.{c} LIMIT 1), d.n + 1
                        FROM d WHERE d.v IS NOT NULL AND d.n <= {_MAX_DISTINCT})
                    SELECT count(v) AS seen,
                           array_agg(v) FILTER (WHERE v ILIKE $1) AS found FROM d""",
                f"%{val}%")
    except PublicReadBusy:
        raise
    except Exception:  # noqa: BLE001 — the ILIKE gives the same rows, slower
        logger.info("append: values of %s.%s unreadable", table, col, exc_info=True)
        return None
    if row["seen"] > _MAX_DISTINCT:
        _many_values[(table, col)] = time.monotonic()
        return None
    return list(row["found"] or [])


async def _exact_filters(table: str, filters: dict[str, str]) -> dict[str, list[str]]:
    """The text filters that can be an equality, with the values to look for."""
    if not filters:
        return {}
    keys = await _key_columns(table)
    out: dict[str, list[str]] = {}
    for col, val in filters.items():
        if col not in keys or val is None or val == "" or _DIGITS.fullmatch(str(val).strip()):
            continue
        found = await _matching_values(table, col, str(val))
        if found is not None:
            out[col] = found
    return out


def _number_variants(val: str) -> list[str]:
    """The spellings a register uses for one number: as typed, without leading
    zeros, and zero-padded to three (תת-חלקה is published as '007')."""
    bare = val.lstrip("0") or "0"
    return list(dict.fromkeys([val, bare, bare.zfill(3)]))


def _build_where(
    cols: list[str], q: str | None, filters: dict[str, str], start_param: int,
    key_cols: frozenset[str] | set[str] = frozenset(),
    exact: dict[str, list[str]] | None = None,
) -> tuple[str, list]:
    """Build a WHERE clause: optional free-text ``q`` (every term ILIKE'd across
    every column, terms ANDed) AND per-column ILIKE ``filters``. Only known
    columns are honored. Returns (clause_without_WHERE_or_empty, params).

    A filter that is a plain number on a column in ``key_cols`` (see
    _key_columns) is an equality instead: גוש 6186 means that block, not every
    block whose number contains 6186, and only the equality can use the index.
    ``exact`` holds text filters already resolved to values (_exact_filters)."""
    conds: list[str] = []
    params: list = []
    p = start_param
    colset = set(cols)
    for term in search_terms(q):
        ph = f"${p}"  # one param, referenced by every column's ILIKE
        clause = " OR ".join(f"{_qi(c)}::text ILIKE {ph}" for c in cols)
        conds.append("(" + clause + ")")
        params.append(f"%{term}%")
        p += 1
    for col, val in filters.items():
        if col not in colset or val is None or val == "":
            continue
        v = str(val).strip()
        if col in key_cols and _DIGITS.fullmatch(v):
            conds.append(f"{_qi(col)} = ANY(${p}::text[])")
            params.append(_number_variants(v))
        elif exact and col in exact:
            conds.append(f"{_qi(col)} = ANY(${p}::text[])")
            params.append(exact[col])
        else:
            conds.append(f"{_qi(col)}::text ILIKE ${p}")
            params.append(f"%{val}%")
        p += 1
    return (" WHERE " + " AND ".join(conds)) if conds else "", params


# ── the "total" beside a page of rows ────────────────────────────────────────
# Every page of /rows and datastore_search carries how many rows match. With a
# substring filter that count(*) reads the whole table (seconds on the 3.2 M-row
# deals register), again for every page and for each of the dataset page's
# repeated requests. The number only moves when the table does, so it is kept
# until the table's own change counters move.
_COUNT_TTL_S = 6 * 3600.0
_COUNT_MAX = 2000
_count_cache: "OrderedDict[tuple, tuple[float, tuple, int]]" = OrderedDict()
_count_running: dict[tuple, asyncio.Future] = {}


async def _change_mark(table: str) -> tuple | None:
    """What the table's contents are, as cheaply as Postgres can say it: its
    write counters, plus the file it lives in (TRUNCATE moves no counter but
    does replace the file). The counters may trail a commit by some seconds.
    None when unreadable, which means "count as before"."""
    try:
        async with public_read() as conn:
            r = await conn.fetchrow(
                """SELECT c.oid::bigint AS oid, c.relfilenode::bigint AS file,
                          s.n_tup_ins, s.n_tup_upd, s.n_tup_del
                     FROM pg_class c
                     JOIN pg_namespace n ON n.oid = c.relnamespace
                     JOIN pg_stat_user_tables s ON s.relid = c.oid
                    WHERE n.nspname = 'public' AND c.relname = $1""", table)
        return tuple(int(v or 0) for v in r.values()) if r else None
    except PublicReadBusy:
        raise
    except Exception:  # noqa: BLE001
        logger.info("append: change counters of %s unreadable", table, exc_info=True)
        return None


async def _count_rows(sql: str, params: list) -> int:
    async with public_read() as conn:
        return int(await conn.fetchval(sql, *params))


async def cached_count(table: str, sql: str, params: list) -> int:
    """``sql`` (a count over ``table`` alone), run once per state of the table.

    Requests for a count already running wait for it, without holding a
    connection, and share its outcome, a time-out included."""
    # Read BEFORE counting: rows landing in between then change the mark, and
    # the next request counts again.
    mark = await _change_mark(table)
    if mark is None:
        return await _count_rows(sql, params)
    key = (table, sql, repr(params))
    hit = _count_cache.get(key)
    if hit and hit[1] == mark and time.monotonic() - hit[0] < _COUNT_TTL_S:
        _count_cache.move_to_end(key)
        return hit[2]
    run_key = (key, mark)
    running = _count_running.get(run_key)
    if running is None:
        running = asyncio.ensure_future(_count_rows(sql, params))
        _count_running[run_key] = running

        def _done(f: asyncio.Future) -> None:
            _count_running.pop(run_key, None)
            if f.cancelled() or f.exception() is not None:
                return
            _count_cache[key] = (time.monotonic(), mark, f.result())
            _count_cache.move_to_end(key)
            while len(_count_cache) > _COUNT_MAX:
                _count_cache.popitem(last=False)

        running.add_done_callback(_done)
    # Shielded: one visitor leaving must not cancel the count for the others.
    return await asyncio.shield(running)


async def query(
    table: str,
    *,
    limit: int = 50,
    offset: int = 0,
    sort: str | None = None,
    order: str = "desc",
    q: str | None = None,
    filters: dict[str, str] | None = None,
    latest_key: str | None = None,
    latest_order: str | None = None,
    as_of=None,
    current: bool = False,
) -> dict:
    """Paginated, filtered read for the UI. Returns
    {columns, rows, total, limit, offset}. Validates sort/filter columns
    against the live schema; caps the page at MAX_PAGE.

    ``latest_key`` collapses the archive to the newest sample per item — see
    latest_source. ``as_of`` (an aware datetime) / ``current`` keep only the
    rows in force then / now (see validity_where); either adds ``last_seen``
    to the columns returned."""
    validity = as_of is not None or bool(current)
    cols, has_seen, geo = await _read_columns(table, validity)
    if not cols:
        return {"columns": [], "rows": [], "total": 0, "limit": limit, "offset": offset}
    filters = {k: v for k, v in (filters or {}).items() if k in cols}
    limit = max(1, min(int(limit or 50), MAX_PAGE))
    offset = max(0, int(offset or 0))
    sort_col = sort if (sort in cols) else ("first_seen" if "first_seen" in cols else cols[0])
    direction = "ASC" if str(order).lower() == "asc" else "DESC"

    vcond, params = validity_where(as_of=as_of, current=current, has_last_seen=has_seen)
    where, wparams = _build_where(cols, q, filters, start_param=len(params) + 1,
                                  key_cols=await _key_columns(table) if filters else frozenset(),
                                  exact=await _exact_filters(table, filters))
    params = params + wparams
    select_cols = _select_list(cols, geo)
    source = latest_source(table, cols, key_col=latest_key, order_col=latest_order,
                           where=vcond)
    # first_seen is NOT NULL in every append table, so NULLS LAST changes nothing
    # there except to rule out its index (DESC reads it backwards, nulls first):
    # the default page sorted all 3.2 M deals, every column, for 50 rows (7 s;
    # 1 ms off the index, measured 2026-12-28).
    # Only without a filter: with one, Postgres walked that index through the
    # whole register looking for matches (one gush: 13 s) instead of fetching
    # the few matching rows by their own index and sorting them.
    nulls = "" if sort_col == "first_seen" and not where else " NULLS LAST"
    total = await cached_count(table, f'SELECT count(*) FROM {source}{where}', params)
    async with public_read() as conn:
        rows = await conn.fetch(
            f'SELECT {select_cols} FROM {source}{where} '
            f'ORDER BY {_qi(sort_col)} {direction}{nulls} '
            f'LIMIT ${len(params)+1} OFFSET ${len(params)+2}',
            *params, limit, offset,
        )
    return {
        "columns": cols,
        "rows": [dict(r) for r in rows],
        "total": total,
        "limit": limit,
        "offset": offset,
        "sort": sort_col,
        "order": direction.lower(),
    }


def _ckan_type(pg_type: str | None, udt_name: str | None = None) -> str:
    """Map a Postgres type (information_schema data_type OR asyncpg type name)
    to a CKAN-datastore-ish field type name.

    ``udt_name`` disambiguates information_schema's ``USER-DEFINED``, which is
    what it reports for EVERY custom type — enums and composites as much as
    PostGIS geometry. Judging by data_type alone would label an enum spatial, and
    the /data list would then put a map marker on a table holding no geometry at
    all. Absent a udt_name, an unrecognised type falls through to "text" rather
    than claiming to be something it may not be."""
    t = (pg_type or "").lower()
    u = (udt_name or "").lower()
    if u in ("geometry", "geography") or t in ("geometry", "geography"):
        return "geometry"
    if "timestamp" in t or t == "date":
        return "timestamp"
    if t in ("integer", "bigint", "smallint", "int2", "int4", "int8"):
        return "int"
    if t in ("numeric", "real", "double precision", "decimal", "float4", "float8"):
        return "numeric"
    if t in ("boolean", "bool"):
        return "bool"
    return "text"


async def column_meta(table: str) -> list[dict]:
    """[{id, type}, …] for the table's user columns — CKAN ``fields`` shape."""
    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT column_name, data_type, udt_name FROM information_schema.columns "
            "WHERE table_schema='public' AND table_name=$1 ORDER BY ordinal_position",
            table,
        )
    return [
        {"id": r["column_name"], "type": _ckan_type(r["data_type"], r["udt_name"])}
        for r in rows if r["column_name"] not in _HIDDEN_COLS
    ]


def _parse_sort(sort: str | None, cols: set[str]) -> str:
    """CKAN-style ``sort`` ("col, col2 desc") → ORDER BY clause over known
    columns only. Empty when nothing valid is given (caller may default).

    The direction is stripped from the END, not taken as the second whitespace
    token: these tables are full of Hebrew column names that contain spaces
    ("תאריך דגימה", "מספר תיק", "שם מסמך"), and splitting on whitespace made the
    first token a word rather than a column, so the sort silently did not
    participate and the caller got the default order while believing otherwise.
    Silently, because an unknown column is skipped by design — which is right
    for a wrong name and wrong for a name that was never parsed."""
    out: list[str] = []
    for seg in str(sort or "").split(","):
        seg = seg.strip()
        if not seg:
            continue
        col, direction = seg, "ASC"
        lowered = seg.lower()
        for suffix in (" desc", " asc"):
            if lowered.endswith(suffix):
                col, direction = seg[: -len(suffix)].strip(), suffix.strip().upper()
                break
        if col not in cols:
            continue
        out.append(f"{_qi(col)} {direction}")
    return " ORDER BY " + ", ".join(out) if out else ""


async def datastore_search(
    table: str,
    *,
    fields: list[str] | None = None,
    filters: dict | None = None,
    q: str | None = None,
    sort: str | None = None,
    limit: int = 100,
    offset: int = 0,
    distinct: bool = False,
    include_total: bool = True,
    latest_key: str | None = None,
    latest_order: str | None = None,
    as_of=None,
    current: bool = False,
) -> dict | None:
    """CKAN ``datastore_search``-style query over an append table. ``filters``
    are exact-match per column (scalar or list → IN); ``q`` is a substring match
    across all columns, one term at a time and ANDed (see search_terms);
    ``fields`` projects the output columns. Returns
    {fields:[{id,type}], records, total, limit, offset} or None if the table is
    gone. All column names are validated against the live schema; values are
    parameterized. ``as_of`` / ``current``: see query."""
    validity = as_of is not None or bool(current)
    all_cols, has_seen, geo = await _read_columns(table, validity)
    if not all_cols:
        return None
    colset = set(all_cols)
    sel = [c for c in (fields or all_cols) if c in colset] or all_cols
    limit = max(0, min(int(limit if limit is not None else 100), MAX_PAGE))
    offset = max(0, int(offset or 0))

    vcond, params = validity_where(as_of=as_of, current=current, has_last_seen=has_seen)
    conds: list[str] = []
    p = 1 + len(params)
    # Same term split as _build_where, deliberately: CKAN's own ``q`` is a
    # full-text AND of words, so treating two words as one contiguous run was
    # both the less useful reading and the less compatible one.
    for term in search_terms(q):
        ph = f"${p}"
        conds.append("(" + " OR ".join(f"{_qi(c)}::text ILIKE {ph}" for c in all_cols) + ")")
        params.append(f"%{term}%")
        p += 1
    for col, val in (filters or {}).items():
        if col not in colset:
            continue
        if isinstance(val, list):
            phs = []
            for v in val:
                params.append(None if v is None else str(v))
                phs.append(f"${p}")
                p += 1
            conds.append(f"{_qi(col)}::text = ANY(ARRAY[{','.join(phs)}]::text[])")
        else:
            params.append(None if val is None else str(val))
            conds.append(f"{_qi(col)}::text = ${p}")
            p += 1
    where = " WHERE " + " AND ".join(conds) if conds else ""
    if distinct:
        # Postgres refuses SELECT DISTINCT ordered by a column outside the
        # select list (the default first_seen order made every distinct=true
        # with ``fields`` a 500), so a distinct query sorts only by its own
        # columns, falling back to the first one for stable paging.
        order = _parse_sort(sort, set(sel)) or " ORDER BY 1"
    else:
        order = _parse_sort(sort, colset) or (
            ' ORDER BY "first_seen" DESC' if "first_seen" in colset else ""
        )
    select = (("SELECT DISTINCT " if distinct else "SELECT ")
              + _select_list(sel, geo))
    source = latest_source(table, all_cols, key_col=latest_key, order_col=latest_order,
                           where=vcond)

    total = None
    if include_total:
        count_sql = (f"SELECT count(*) FROM ({select} FROM {source}{where}) d"
                     if distinct else f"SELECT count(*) FROM {source}{where}")
        total = await cached_count(table, count_sql, params)
    async with public_read() as conn:
        recs = await conn.fetch(
            f"{select} FROM {source}{where}{order} "
            f"LIMIT ${len(params)+1} OFFSET ${len(params)+2}",
            *params, limit, offset,
        )
    meta = [f for f in await column_meta(table) if f["id"] in sel]
    return {
        "fields": meta,
        "records": [dict(r) for r in recs],
        "total": total,
        "limit": limit,
        "offset": offset,
    }


async def iter_csv(
    table: str,
    *,
    sort: str | None = None,
    order: str = "desc",
    q: str | None = None,
    filters: dict[str, str] | None = None,
    latest_key: str | None = None,
    latest_order: str | None = None,
    as_of=None,
    current: bool = False,
):
    """Async generator yielding the filtered table as CSV (utf-8-sig) chunks,
    server-side cursor so even multi-million-row exports stay memory-bounded.

    ``latest_key`` exports the newest sample per item instead of the whole
    sampling history — see latest_source. ``as_of`` / ``current``: see query."""
    import csv as _csv
    import io as _io

    validity = as_of is not None or bool(current)
    cols, has_seen, geo = await _read_columns(table, validity)
    if not cols:
        yield "﻿".encode("utf-8")
        return
    filters = {k: v for k, v in (filters or {}).items() if k in cols}
    sort_col = sort if (sort in cols) else ("first_seen" if "first_seen" in cols else cols[0])
    direction = "ASC" if str(order).lower() == "asc" else "DESC"
    vcond, params = validity_where(as_of=as_of, current=current, has_last_seen=has_seen)
    where, wparams = _build_where(cols, q, filters, start_param=len(params) + 1,
                                  key_cols=await _key_columns(table) if filters else frozenset(),
                                  exact=await _exact_filters(table, filters))
    params = params + wparams
    select_cols = _select_list(cols, geo)
    source = latest_source(table, cols, key_col=latest_key, order_col=latest_order,
                           where=vcond)
    sql = (
        f'SELECT {select_cols} FROM {source}{where} '
        f'ORDER BY {_qi(sort_col)} {direction} NULLS LAST'
    )

    def _row_to_csv(values) -> bytes:
        buf = _io.StringIO()
        _csv.writer(buf).writerow(["" if v is None else str(v) for v in values])
        return buf.getvalue().encode("utf-8")

    # Header with BOM so Excel reads Hebrew correctly. Yielded only once the
    # export holds its gate slot and its connection, so a busy site answers
    # 503 before the download starts (the route pulls this chunk eagerly).
    head = _io.StringIO()
    _csv.writer(head).writerow(cols)
    async with CSV_EXPORT_GATE.admit(), public_read(PUBLIC_CSV_TIMEOUT) as conn:
        yield ("﻿" + head.getvalue()).encode("utf-8")
        async for rec in conn.cursor(sql, *params):
            yield _row_to_csv([rec[c] for c in cols])


async def iter_csv_open(table: str, *, open_column: str | None = None):
    """The whole table as CSV, optionally only rows whose ``open_column`` is
    empty — a state source's still-in-force rows (see sampling_runs.stamp_column).

    For a worker rebuilding its cache of what it published, so: every source
    column, no ordering (order costs a sort over millions of rows and the
    consumer keys by content), server-side cursor. A table that does not exist
    yields a bare BOM — the caller decides whether empty is plausible."""
    import csv as _csv
    import io as _io

    cols = await user_columns(table)
    if not cols:
        yield "﻿".encode("utf-8")
        return
    where = ""
    if open_column and open_column in cols:
        where = f" WHERE COALESCE({_qi(open_column)}::text, '') = ''"
    sql = f"SELECT {', '.join(_qi(c) for c in cols)} FROM {_qi(table)}{where}"
    head = _io.StringIO()
    _csv.writer(head).writerow(cols)
    yield ("﻿" + head.getvalue()).encode("utf-8")
    pool = await get_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            buf = _io.StringIO()
            writer = _csv.writer(buf)
            n = 0
            async for rec in conn.cursor(sql, prefetch=2000):
                writer.writerow(["" if rec[c] is None else str(rec[c]) for c in cols])
                n += 1
                if n % 2000 == 0:
                    yield buf.getvalue().encode("utf-8")
                    buf.seek(0)
                    buf.truncate()
            if buf.tell():
                yield buf.getvalue().encode("utf-8")


# ── Reading the archive as a set of ITEMS (see app/services/sampling_runs.py) ──
# Three reads that answer "what does OVER already know", which is what decides
# what a targeted re-sample should go and fetch. All three collapse the archive
# to the latest sample per item first: an item's status is the status of its
# most recent sample, never one it passed through two years ago.

async def latest_value_counts(
    table: str, *, key_col: str, value_col: str, order_col: str | None = None,
    limit: int = 200,
) -> list[dict]:
    """``[{value, items}]`` — how many ITEMS currently sit at each value of
    ``value_col`` (typically a status), most common first. Empty if either
    column is missing."""
    cols = await user_columns(table)
    if key_col not in cols or value_col not in cols:
        return []
    source = latest_source(table, cols, key_col=key_col, order_col=order_col)
    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            f'SELECT {_qi(value_col)} AS value, count(*) AS items FROM {source} '
            f'GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT $1',
            max(1, min(int(limit or 200), 1000)),
        )
    return [{"value": r["value"] or "", "items": int(r["items"])} for r in rows]


async def latest_item_keys(
    table: str, *, key_col: str, order_col: str | None = None,
    value_col: str | None = None, value: str | None = None,
    include_values: list | None = None, exclude_values: list | None = None,
    activity_col: str | None = None, activity_since: str | None = None,
    limit: int = 1000, offset: int = 0,
) -> tuple[list[str], int]:
    """``(keys, total)`` — the item keys, narrowed by the latest sample of each.

    Four ways to narrow, combined with AND, all evaluated against an item's most
    recent sample (that is what ``latest_source`` is for — a file that passed
    through a status two years ago is not at it now):

    ``value``            one exact status — "the items at ועדת המשנה"
    ``include_values``   any of a set — a named group of statuses
    ``exclude_values``   none of a set — "everything except the terminal ones"
    ``activity_since``   ``activity_col >= activity_since`` — WHEN it last moved

    The last one is the one that changes what a targeted run can express, and it
    exists because of a measurement. On the Jerusalem register 79,943 items are
    at a non-terminal status, but 61,334 of them last moved over a decade ago:
    re-reading 200 of those found zero changes in five days, while 200 recently
    moved ones yielded twelve. Selecting on status alone cannot tell those two
    populations apart, so it buys a 33-hour weekly run to find what a 2-hour one
    already finds. Selecting on recency can.

    Compared as TEXT, deliberately. These columns hold whatever the source
    published — ISO-ish stamps, empty strings, the occasional oddity — and a
    ``::date`` cast turns one bad row into a failed run for the whole register.
    Zero-padded ISO sorts correctly as text, which is the only property needed.

    Status comparisons are TRIMMED on both sides, and that is not tidiness. The
    Jerusalem register publishes some statuses with a leading space
    (``" תחילת הודעות לפני תקנה 36"``) and the source stopped doing so partway
    through: the first weekly re-read of 4,690 files rewrote 115 of them without
    it. Matching exactly, a group defined on the spaced spelling silently lost
    123 of its 571 files overnight — and would have lost more every week, since
    each run trims whatever it touches. The group would have decayed to matching
    only the files nobody had re-read, while continuing to look like it worked.
    """
    cols = await user_columns(table)
    if key_col not in cols:
        return [], 0
    source = latest_source(table, cols, key_col=key_col, order_col=order_col)
    clauses, params = [], []

    def _ph() -> str:
        return f"${len(params) + 1}"

    if value_col and value_col in cols and value is not None:
        clauses.append(f'btrim({_qi(value_col)}::text) = btrim({_ph()})')
        params.append(str(value))
    if value_col and value_col in cols and include_values:
        clauses.append(
            f'btrim({_qi(value_col)}::text) = ANY(SELECT btrim(v) FROM unnest({_ph()}::text[]) v)')
        params.append([str(v) for v in include_values])
    if value_col and value_col in cols and exclude_values:
        # COALESCE so an item with a NULL status is KEPT by an exclusion: "not
        # one of the finished ones" has to include the item whose status the
        # source never set, or 24 files fall out of every run silently.
        clauses.append(
            f'NOT (btrim(COALESCE({_qi(value_col)}::text, \'\')) = '
            f'ANY(SELECT btrim(v) FROM unnest({_ph()}::text[]) v))')
        params.append([str(v) for v in exclude_values])
    if activity_col and activity_col in cols and activity_since:
        clauses.append(f'{_qi(activity_col)}::text >= {_ph()}')
        params.append(str(activity_since))

    where = f' WHERE {" AND ".join(clauses)}' if clauses else ""
    limit = max(1, min(int(limit or 1000), 20000))
    offset = max(0, int(offset or 0))
    pool = await get_pool()
    async with pool.acquire() as conn:
        total = int(await conn.fetchval(
            f'SELECT count(*) FROM {source}{where}', *params))
        rows = await conn.fetch(
            f'SELECT {_qi(key_col)} AS k FROM {source}{where} ORDER BY 1 '
            f'LIMIT ${len(params)+1} OFFSET ${len(params)+2}',
            *params, limit, offset,
        )
    return [str(r["k"]) for r in rows if r["k"] is not None], total


async def key_frontier(table: str, *, key_col: str, separator: str = "/") -> dict:
    """``{prefix: highest key seen}`` — the far end of each key series.

    For a key that is issued in order within a period (``2026/0180.00``,
    ``2026/0181.00``, …) the highest one OVER holds is where "what is new"
    starts: the worker walks forward from it instead of re-sweeping the whole
    city to discover the handful of files opened since the last run. Purely
    lexicographic and therefore only meaningful for zero-padded keys — which is
    exactly the shape this is declared for, and why it is opt-in per dataset
    (``sampling.key_separator``) rather than assumed."""
    cols = await user_columns(table)
    if key_col not in cols:
        return {}
    sep = (separator or "/")[:1] or "/"
    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            f'SELECT split_part({_qi(key_col)}::text, $1, 1) AS prefix, '
            f'max({_qi(key_col)}::text) AS top FROM {_qi(table)} '
            f'WHERE {_qi(key_col)} IS NOT NULL AND {_qi(key_col)}::text <> \'\' '
            f'GROUP BY 1 ORDER BY 1',
            sep,
        )
    return {str(r["prefix"]): str(r["top"]) for r in rows if r["prefix"]}
