import asyncio
import contextvars
from contextlib import asynccontextmanager
from urllib.parse import urlsplit

from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase

from app.config import parse_pg_target, settings
from app.pg_ssl import asyncpg_ssl_for

# The application's own tables live in schema `app`; credentials in `auth`.
# `public` is for published data only, because on xhostd the platform's read-only
# role (the public SQL console) can read everything in it. See alembic 066.
APP_SCHEMA = "app"
APP_SEARCH_PATH = "app, public"
APP_TABLES = frozenset({
    "activity_log",
    "api_access_log",
    "building_files",
    "building_model_jobs",
    "building_model_parcels",
    "building_model_plans",
    "building_model_spend",
    "building_models",
    "building_plans",
    "cbs_featured",
    "cbs_feedback",
    "cbs_gazetteer",
    "cbs_index",
    "crime_sources",
    "dataset_tags",
    "datastore_push_jobs",
    "db_io_snapshots",
    "dataset_checkpoints",
    "decision_analysis",
    "drive_export_jobs",
    "govmap_coverage",
    "health_runs",
    "history_parts",
    "llm_daily_usage",
    "llm_client_daily_usage",
    "nl_query_cache",
    "nl_query_config",
    "nl_query_log",
    "nl_suggest_log",
    "nl_synonyms",
    "organizations",
    "page_content",
    "scrape_tasks",
    "source_limits",
    "source_registry",
    "sql_shares",
    "stored_aggregates",
    "tags",
    "tracked_datasets",
    "user_feedback",
    "version_index",
    "worker_engine_gaps",
    "workers",
})


def _is_pgbouncer(url: str) -> bool:
    # Neon's pooler endpoints carry "-pooler" in the host. On xhostd, DATABASE_URL
    # goes through a transaction-mode PgBouncer when it differs from
    # DATABASE_URL_DIRECT. In transaction mode PgBouncer hands a server connection
    # to whichever client comes next, so a session SET would leak to others and be
    # missing for us.
    if "-pooler" in (urlsplit(url).hostname or ""):
        return True
    direct = settings.database_url_direct
    return bool(direct) and parse_pg_target(url) != parse_pg_target(direct)


def app_db_connect_args(url: str) -> dict:
    """connect_args for the APP database engine (and alembic).

    Not for the archive pools: they must keep the default search_path so that
    append tables are created in `public`, where the console can read them.
    """
    # The same rule as every asyncpg pool (see pg_ssl): no TLS for the
    # platform's private network, a VERIFYING context for any public host. The
    # old Neon branch here disabled certificate verification, which would have
    # let anyone on the path impersonate the database; Neon is retired and
    # _refuse_neon() in app/main.py keeps it that way.
    ssl_context = asyncpg_ssl_for(url)
    return {"ssl": ssl_context} if ssl_context else {}


def app_search_path_applies(url: str) -> bool:
    """Whether the app engine pins its search_path on each new connection."""
    return url.startswith("postgresql") and not _is_pgbouncer(url)


def install_app_search_path(sync_engine, url: str) -> None:
    """Pin `search_path = app, public` for the APP engine.

    On a direct connection, a SET inside the session on every new connection, not
    a startup parameter. Measured on a Neon branch: asyncpg's server_settings
    search_path did not take effect through Neon's endpoint, while SET SESSION
    did. Autocommit around it, because a SET issued inside a transaction that is
    later rolled back is rolled back with it.

    Behind a transaction-mode pooler (xhostd's DATABASE_URL), a SET LOCAL at the
    start of every transaction instead. It ends with the transaction, so it never
    reaches the next client of that server connection, and every transaction of
    ours sets it again. xhostd's pooler also refuses search_path as a startup
    parameter.
    """
    if app_search_path_applies(url):
        @event.listens_for(sync_engine, "connect")
        def _pin_app_search_path(dbapi_connection, _connection_record):
            previous = dbapi_connection.autocommit
            dbapi_connection.autocommit = True
            cursor = dbapi_connection.cursor()
            cursor.execute(f"SET SESSION search_path TO {APP_SEARCH_PATH}")
            cursor.close()
            dbapi_connection.autocommit = previous
    elif url.startswith("postgresql"):
        @event.listens_for(sync_engine, "begin")
        def _pin_app_search_path_per_transaction(conn):
            conn.exec_driver_sql(f"SET LOCAL search_path TO {APP_SEARCH_PATH}")


def install_app_timeouts(sync_engine, url: str) -> None:
    """Server-side ceilings for the APP engine's queries and open transactions.

    Without them one slow query, or a request that read a row and then waited on
    something else inside its transaction, held one of this engine's ten
    connections for as long as it liked, and ten of those took every route down.
    ``statement_timeout`` ends a runaway query; ``idle_in_transaction_session_
    timeout`` ends a transaction left open while the request waits elsewhere.

    Same delivery as install_app_search_path: a session SET on a direct
    connection, SET LOCAL per transaction behind a transaction-mode pooler. A
    path that legitimately needs longer sets its own ``SET LOCAL
    statement_timeout``, which wins. Not installed on the alembic engine:
    migrations may run long on purpose (they get lock_timeout instead).
    """
    st = int(settings.app_statement_timeout_ms)
    idle = int(settings.app_idle_in_transaction_timeout_ms)
    if not url.startswith("postgresql") or (st <= 0 and idle <= 0):
        return
    stmts = []
    if st > 0:
        stmts.append(f"statement_timeout = {st}")
    if idle > 0:
        stmts.append(f"idle_in_transaction_session_timeout = {idle}")
    if app_search_path_applies(url):
        @event.listens_for(sync_engine, "connect")
        def _pin_app_timeouts(dbapi_connection, _connection_record):
            previous = dbapi_connection.autocommit
            dbapi_connection.autocommit = True
            cursor = dbapi_connection.cursor()
            for s_ in stmts:
                cursor.execute(f"SET SESSION {s_}")
            cursor.close()
            dbapi_connection.autocommit = previous
    else:
        @event.listens_for(sync_engine, "begin")
        def _pin_app_timeouts_per_transaction(conn):
            for s_ in stmts:
                conn.exec_driver_sql(f"SET LOCAL {s_}")


def _prepare_db_url_and_args() -> tuple[str, dict]:
    """Strip sslmode from URL (asyncpg doesn't support it) and build connect_args."""
    url = settings.database_url

    # asyncpg doesn't accept sslmode as a query param — remove it
    if "sslmode=" in url:
        # Remove sslmode param from URL
        from urllib.parse import urlparse, parse_qs, urlencode, urlunparse
        parsed = urlparse(url)
        params = parse_qs(parsed.query)
        params.pop("sslmode", None)
        new_query = urlencode(params, doseq=True)
        url = urlunparse(parsed._replace(query=new_query))

    return url, app_db_connect_args(url)


db_url, connect_args = _prepare_db_url_and_args()
engine = create_async_engine(
    db_url,
    echo=False,
    # Errors must not carry bound values into the logs: they include visitor
    # IPs and emails (api_access_log) and tokens (auth).
    hide_parameters=True,
    connect_args=connect_args,
    pool_recycle=300,        # Recycle connections after 5 min (Neon idle timeout)
    pool_pre_ping=True,      # Test connections before use (detects closed connections)
    # xhostd's write role allows 15 server connections, direct and pooled
    # together, and this engine now connects direct (xhostd-env.sh). 5 + 5 here
    # leaves room for the archive pool (5), ocal (2) and ocoi (2) at their peaks.
    pool_size=int(settings.app_db_pool_size),
    max_overflow=int(settings.app_db_max_overflow),
    # A full pool is answered 503 + Retry-After (app/main.py), not after
    # SQLAlchemy's default 30 s wait and a 500.
    pool_timeout=float(settings.app_db_pool_timeout_s),
)
install_app_search_path(engine.sync_engine, db_url)
install_app_timeouts(engine.sync_engine, db_url)
async_session = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


# ── background work's share of the pool ─────────────────────────────────────
# Boot warm-ups and scheduler jobs used the same ten connections as requests,
# all at once right after a deploy, and some held theirs across slow work on
# other pools. background_session() is async_session() behind a cap: at most
# settings.app_db_background_slots of them at a time, so the rest of the pool
# is always there for requests. It waits for a slot rather than failing.
#
# Re-entrant within a task: code already holding a slot (a job calling a
# service that also opens a background session) does not wait on a second
# one, which with every slot held that way would never come.
_holding_background_slot: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "holding_background_slot", default=False)
_background_slots: tuple[object, asyncio.Semaphore] | None = None


def _background_semaphore() -> asyncio.Semaphore:
    # One per event loop: a Semaphore binds to the loop it first waits on,
    # and tests run many loops.
    global _background_slots
    loop = asyncio.get_running_loop()
    if _background_slots is None or _background_slots[0] is not loop:
        _background_slots = (loop, asyncio.Semaphore(max(1, int(settings.app_db_background_slots))))
    return _background_slots[1]


@asynccontextmanager
async def background_session():
    """A session for background work (not a request): see above."""
    if _holding_background_slot.get():
        async with async_session() as session:
            yield session
        return
    async with _background_semaphore():
        token = _holding_background_slot.set(True)
        try:
            async with async_session() as session:
                yield session
        finally:
            _holding_background_slot.reset(token)


class Base(DeclarativeBase):
    pass


async def get_db():
    async with async_session() as session:
        yield session


async def release_connection(db: AsyncSession) -> None:
    """Give the request's pooled connection back before slow work that isn't ours.

    A session checks a connection out on its first query and keeps it — idle in
    transaction — until it closes, and get_db closes it only when the request
    ends. A route that reads a row and then waits on something else (the append
    archive's own asyncpg pool, a 45-second ILIKE over 3.8M rows, a ZIP streamed
    from R2) held one of the pool's 15 connections for that whole wait. Fifteen
    such requests and every other route in the app timed out on
    "QueuePool limit of size 5 overflow 10 reached" (2026-09-27: ~12,000 of them).

    Ending the read transaction returns the connection. expire_on_commit=False
    keeps the loaded objects readable, and the session opens a fresh transaction
    if it is used again. Read paths only: pending writes would be committed, so
    they are refused rather than published by accident.
    """
    if db.new or db.dirty or db.deleted:
        raise RuntimeError("release_connection() on a session with pending writes")
    if db.in_transaction():
        await db.commit()
