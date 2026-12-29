import asyncio
import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.exceptions import HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import (
    FileResponse,
    HTMLResponse,
    JSONResponse,
    RedirectResponse,
    Response,
)
from fastapi.staticfiles import StaticFiles
from slowapi.errors import RateLimitExceeded
from starlette.exceptions import HTTPException as StarletteHTTPException
from urllib.parse import quote

from app.api.auth import router as auth_router
from app.api.oauth import router as oauth_router
from app.api.proxy import router as proxy_router
from app.api.datasets import router as datasets_router
from app.api.versions import router as versions_router
from app.api.drive import router as drive_router
from app.api.append import router as append_router
from app.api.admin import router as admin_router
from app.api.worker import router as worker_router
from app.api.govil import router as govil_router
from app.api.govmap import router as govmap_router
from app.api.idf import router as idf_router
from app.api.health import router as health_router
from app.api.registries import router as registries_router
from app.api.avodata import router as avodata_router
from app.api.munidata import router as munidata_router
from app.api.emun import router as emun_router
from app.api.servicescompass import router as servicescompass_router
from app.api.mevaker import router as mevaker_router
from app.api.hatzav import router as hatzav_router
from app.api.mankal import router as mankal_router
from app.api.jda import router as jda_router
from app.api.sources import router as sources_router
from app.api.resolve import router as resolve_router
from app.api.resolve import direct_router
from app.api.eden import router as eden_router
from app.api.knesset import router as knesset_router
from app.api.knesset_protocols import router as knesset_protocols_router
from app.api.knesset_db import router as knesset_db_router
from app.api.admin_nl_query import router as admin_nl_query_router
from app.api.nl_query import router as nl_query_router
from app.api.tables import router as tables_router
from app.api.geo_layers import router as geo_layers_router
from app.api.analysis import router as analysis_router
from app.api.settlements import router as settlements_router
from app.api.seo import router as seo_router
from app.services import seo
from app.api.site_stats import router as site_stats_router
from app.api.home import router as home_router
from app.api.connector import router as connector_router
from app.api.cbs import router as cbs_router
from app.api.cbs_ask import router as cbs_ask_router
from app.api.ocal import router as ocal_router
from app.api.ocoi import router as ocoi_router
from app.api.ocoi_admin import router as ocoi_admin_router
from app.api.ocal_admin import router as ocal_admin_router
from app.api.deals import router as deals_router
from app.api.price_map import router as price_map_router
from app.api.building_floors import router as building_floors_router
from app.api.govmap_abroad import router as govmap_abroad_router
from app.api.deals_govmap import router as deals_govmap_router
from app.api.michrazim import router as michrazim_router
from app.api.engagements import router as engagements_router
from app.api.prices import router as prices_router
from app.api.aviation import router as aviation_router
from app.api.crime import router as crime_router
from app.api.nadlan import router as nadlan_router
from app.api.parcel_card import router as parcel_card_router
from app.api.organizations import router as organizations_router
from app.api.organizations import admin_router as admin_organizations_router
from app.api.tags import router as tags_router
from app.api.tags import admin_router as admin_tags_router
from app.api.admin_mcp_users import router as admin_mcp_users_router
from app.api.admin_api_access import router as admin_api_access_router
from app.api.admin_api_keys import router as admin_api_keys_router
from app.api.page_content import router as page_content_router
from app.api.page_content import admin_router as admin_page_content_router
from app.api.building_models import router as building_models_router
from app.api import building_jobs
from app.api.user_feedback import router as user_feedback_router
from app.api.user_feedback import admin_router as admin_user_feedback_router
from app.api.decision_analysis import router as decision_analysis_router
from app.api.decision_analysis import admin_router as admin_decision_analysis_router
from app.api.deep_search import router as deep_search_router
from app.api.admin_storage import router as admin_storage_router
from app.api.admin_health import router as admin_health_router
from app.api.v1 import router as v1_router
from app.config import settings
from app.rate_limit import limiter, rate_limit_exceeded_handler
from app.worker.scheduler import init_scheduler, shutdown_scheduler

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

# OAuth codes/state and URL-borne keys out of the uvicorn access log.
from app import access_log_redact as _access_log_redact
_access_log_redact.install()


def _guard_db_separation() -> bool:
    """Report whether the public SQL consoles share a database with the secrets.

    The consoles (/api/append/{id}/sql, /api/tables/sql, /api/knesset-db/sql and
    their CSV exports) execute arbitrary read-only SELECTs over APPEND_DATABASE_URL.
    The credential tables live in DATABASE_URL.

    This used to abort startup whenever the two addresses matched, because the
    only thing then keeping a console away from the credentials was the address.
    That stopped being true with migration 065 and the fail-closed read-only pool:
    every free-SQL path now runs as APPEND_READONLY_DATABASE_URL's role, the
    credentials sit in the `auth` schema that role is never granted, and
    ``_prove_console_role_cannot_read_secrets`` asks Postgres directly what that
    role can read. On xhostd there is one database per app by design, so an
    address match is the normal topology there, not a mistake.

    A match therefore no longer aborts here. It is logged, and it makes the
    capability proof mandatory: see ``lifespan``. Returns True on a match.
    """
    collides, details = settings.append_db_shares_main_db()
    if collides:
        logger.warning(
            "APPEND_DATABASE_URL and DATABASE_URL address the same database (%s). "
            "The schema boundary is the guard: the console capability proof must "
            "pass before startup continues.",
            details["append"],
        )
    return collides


def _refuse_neon() -> None:
    """Neon is not used any more; refuse to boot against it.

    All data moved to the xhostd channel's own database on 2026-09-11. A Neon
    address reaching one of the DB settings (a stale secret, a copied env) would
    silently split reads and writes across two databases, so it stops startup
    instead. "neon" in dataset config and log lines is only a legacy NAME for the
    SQL archive, which is the local database."""
    bad = settings.neon_database_urls()
    if bad:
        raise RuntimeError(
            "Neon is no longer used, but these settings point at a Neon host: "
            + ", ".join(n.upper() for n in bad)
            + ". Remove them so the app uses the local database."
        )


SENSITIVE_SCHEMA = "auth"

# Names that must never be readable by the console role, in ANY schema. The
# schema check below is the real boundary; this list is the tripwire for the way
# that boundary actually gets lost — a future migration that creates a table
# without naming a schema, so it lands in `public`, which the platform's
# read-only role can read automatically and forever.
SENSITIVE_TABLES = frozenset({
    "users",
    "auth_codes",
    "api_users",
    "mcp_oauth_clients",
    "mcp_oauth_codes",
    "mcp_usage_events",
    "mcp_refresh_tokens",
    "api_keys",
})

# Built-in roles the console role must not hold: each reaches past table grants
# (server files, server programs, every table, role management).
_CONSOLE_FORBIDDEN_ROLES = frozenset({
    "pg_read_server_files", "pg_write_server_files", "pg_execute_server_program",
    "pg_read_all_data", "pg_write_all_data", "pg_signal_backend", "pg_create_subscription",
})
# Ones it should not hold: other sessions' query text, every setting.
_CONSOLE_DISCOURAGED_ROLES = frozenset({
    "pg_read_all_stats", "pg_read_all_settings", "pg_monitor", "pg_stat_scan_tables",
})

# Schemas the console role must hold nothing in: `auth` has the credentials,
# `app` has everything else the application owns (alembic 066).
PRIVATE_SCHEMAS = frozenset({"auth", "app"})


async def _prove_console_role_cannot_read_secrets(*, shared_db: bool = False) -> None:
    """Ask Postgres what the public console's role can actually read.

    ``_guard_db_separation`` compares two connection strings. That is a proxy:
    it infers the property from an address. This asks the database the question
    directly — connect as the role the public consoles use, and enumerate the
    tables it holds SELECT on.

    Why it matters now: on Neon the two databases are physically separate and a
    cross-database read is impossible, so the address comparison is sufficient.
    On xhostd there is one database per app and the platform injects a read-only
    role that automatically holds SELECT on everything in ``public`` — including
    tables created after the grant. There, the boundary is which schema a table
    sits in, and an address tells you nothing about it.

    Fails closed: anything readable that should not be aborts startup.

    ``shared_db`` is True when the consoles and the credentials are in one
    database. It does not change what is checked, only what is logged when no
    read-only role is configured: the consoles are then disabled either way,
    because get_readonly_pool refuses to hand out the read/write pool.
    """
    from app.database import APP_TABLES
    from app.services import append_store

    try:
        await append_store.get_readonly_pool()
    except RuntimeError:
        # No console role configured. get_readonly_pool already refuses to hand
        # out the read/write pool, so no console can run — nothing to prove.
        logger.warning(
            "console capability proof skipped: no read-only role is configured, "
            "so the public SQL consoles are disabled%s.",
            " (and must stay so: they share a database with the credentials)"
            if shared_db else "",
        )
        return

    async with append_store.readonly_txn() as conn:
        rows = await conn.fetch(
            """
            SELECT n.nspname AS schema, c.relname AS name
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S')
              AND n.nspname NOT IN ('pg_catalog', 'information_schema')
              -- A sequence's last value leaks a count; a column-level grant reads
              -- data without a table-level one.
              AND CASE WHEN c.relkind = 'S' THEN has_sequence_privilege(c.oid, 'SELECT')
                       ELSE has_any_column_privilege(c.oid, 'SELECT') END
            """
        )
        # Table grants are not the only way to read things. A role that is
        # superuser, or a member of one of these built-in roles, reaches files
        # on the server, programs, or other sessions' SQL and the server's
        # settings, none of which a table enumeration shows.
        powers = await conn.fetchrow(
            """
            SELECT r.rolsuper AS superuser, r.rolbypassrls AS bypassrls,
                   r.rolcreaterole AS createrole,
                   ARRAY(SELECT b.rolname::text FROM pg_roles b
                         WHERE b.rolname = ANY($1::text[])
                           AND pg_has_role(r.oid, b.oid, 'MEMBER')
                         ORDER BY 1) AS members_of
            FROM pg_roles r WHERE r.rolname = current_user
            """,
            sorted(_CONSOLE_FORBIDDEN_ROLES | _CONSOLE_DISCOURAGED_ROLES),
        )
    if powers is not None:
        members_of = set(powers["members_of"] or [])
        fatal = sorted(members_of & _CONSOLE_FORBIDDEN_ROLES)
        fatal += [a for a in ("superuser", "bypassrls", "createrole") if powers[a]]
        if fatal:
            logger.critical(
                "SECURITY: the public SQL console's role has %s. Refusing to start.",
                ", ".join(fatal))
            raise RuntimeError("public SQL console role is too powerful: " + ", ".join(fatal))
        soft = sorted(members_of & _CONSOLE_DISCOURAGED_ROLES)
        if soft:
            # Not fatal: a platform-provided role may come with these, and
            # refusing to boot would take the site down over it. But they let a
            # console query read other sessions' SQL text and server settings.
            logger.error(
                "SECURITY: the public SQL console's role is a member of %s; revoke "
                "it (REVOKE %s FROM <console role>).", ", ".join(soft), ", ".join(soft))

    exposed = [
        f"{r['schema']}.{r['name']}"
        for r in rows
        if r["schema"] in PRIVATE_SCHEMAS
        or r["name"] in SENSITIVE_TABLES
        # An application table that a migration put in `public` by mistake. Only
        # `public`: data schemas legitimately reuse names (ocal.organizations).
        or (r["schema"] == "public" and r["name"] in APP_TABLES)
    ]
    if exposed:
        logger.critical(
            "SECURITY: the public SQL console's role can read %d table(s) it must "
            "not: %s. Revoke them, or move them into the %r schema and never grant "
            "on it. Refusing to start.",
            len(exposed), ", ".join(sorted(exposed)[:10]), SENSITIVE_SCHEMA,
        )
        raise RuntimeError(
            "public SQL console role can read credential tables: "
            + ", ".join(sorted(exposed))
        )

    logger.info(
        "console capability proof: role may read %d tables, none sensitive.",
        len(rows),
    )


async def _prove_app_tables_are_private(*, shared_db: bool = False) -> None:
    """Check the other half: that the application keeps its own tables out of `public`.

    ``_prove_console_role_cannot_read_secrets`` asks what the console role can
    read. This asks whether the application's connection really resolves names
    to `app`. If the engine's search_path were not applied, a future migration that
    creates a table without naming a schema would put it in `public`, which the
    xhostd read-only role reads automatically and forever.

    With one shared database that is an exposure, so startup stops. With separate
    databases (Neon today) nothing is reachable either way, so it is logged loudly
    and startup continues.
    """
    from sqlalchemy import text

    from app.database import APP_SCHEMA, APP_TABLES, engine

    if engine.dialect.name != "postgresql":
        return
    async with engine.connect() as conn:
        current = (await conn.execute(text("SELECT current_schema()"))).scalar()
        in_public = (await conn.execute(
            text(
                "SELECT coalesce(array_agg(c.relname::text ORDER BY c.relname), '{}') "
                "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') "
                "AND c.relname = ANY(:names)"
            ),
            {"names": sorted(APP_TABLES)},
        )).scalar()

    problems = []
    if current != APP_SCHEMA:
        problems.append(f"the app engine resolves names to {current!r}, not {APP_SCHEMA!r}")
    if in_public:
        problems.append("application tables still in public: " + ", ".join(in_public))
    if not problems:
        logger.info("app tables are private: current schema %r, none in public.", current)
        return

    detail = "; ".join(problems)
    if shared_db and settings.maintenance_mode:
        # The app database is being rebuilt underneath us (the resync drops and
        # recreates `app` and `auth` in the background) while writes are
        # refused. Refusing to start here restarted the container, which killed
        # the resync, which dropped the schemas again: a loop. The console proof
        # above still ran and passed; the next boot, with maintenance off, runs
        # this check in full.
        logger.critical(
            "app schema check deferred during MAINTENANCE_MODE (resync in progress?): %s", detail)
        return
    if shared_db:
        logger.critical(
            "SECURITY: %s. The public console shares this database. Refusing to start.",
            detail,
        )
        raise RuntimeError(detail)
    logger.critical("app schema check failed (separate databases, nothing exposed): %s", detail)


# NOTE: an earlier guard forbade OCAL_DATABASE_URL from sharing the append DB.
# That is now the DESIRED topology: the ocal DATA tables are co-located in the
# append DB under schema `ocal` so the public /data console can live-query and
# JOIN them (search_path includes `ocal`). Safety is preserved by EXCLUSION, not
# separation — only the data tables are migrated into `ocal`; ocal's auth tables
# (api_users/admin_users/mcp_oauth_*) are NOT copied into the append DB and the
# console's read-only role (over_readonly) is granted SELECT on schema `ocal`
# only. The console capability proof above still stands. See app/services/ocal_db.py.


def _refuse_platform_bucket_as_archive() -> None:
    """On xhostd, refuse to start if file archiving would land in the platform's bucket.

    xhostd injects its own object store into S3_ENDPOINT, S3_BUCKET and S3_REGION,
    the names OVER has always read for R2. Without R2_* set, uploads would go to
    the platform bucket with no error, and every download link (served from
    S3_PUBLIC_BASE_URL, files.over.org.il) would point at files that are not
    there. Not booting is the better failure.
    """
    if settings.on_xhostd and not settings.r2_endpoint:
        raise RuntimeError(
            "Running on xhostd without R2_ENDPOINT: S3_* here are the platform's "
            "bucket, not R2. Set R2_ENDPOINT, R2_BUCKET, R2_ACCESS_KEY, "
            "R2_SECRET_KEY, R2_REGION and R2_PUBLIC_BASE_URL."
        )


# Long-lived tasks the writers start (the pass sweep loop), held so they are not
# garbage-collected mid-run and can be cancelled at shutdown.
_writer_tasks: set = set()
# Fire-and-forget boot tasks. The event loop keeps only a weak reference to a
# task, so one nobody holds can be garbage-collected mid-run; and at shutdown
# they are cancelled rather than left running against closed pools.
_boot_tasks: set = set()


def _spawn(coro):
    t = asyncio.create_task(coro)
    _boot_tasks.add(t)
    t.add_done_callback(_boot_tasks.discard)
    return t


async def _start_writers() -> None:
    """The scheduler and the one-time boot writers. Called once, by the
    scheduler leader (app/worker/leader.py), or directly where there is no
    election."""
    import asyncio
    await init_scheduler()
    # One-time seed of the CBS content index into the NEON append archive
    # (no-op once populated). Non-blocking so it never delays boot. See
    # app/services/cbs_neon.py.
    from app.services import cbs_neon
    _spawn(cbs_neon.backfill_if_empty())
    # One-time auto-activation of the MMM dataset's daily incremental archive
    # mode (guarded + idempotent — no-op once active or if the catalog isn't
    # synced yet). Non-blocking so it never delays boot. See mmm_activate.py.
    from app.services import mmm_activate
    _spawn(mmm_activate.activate_mmm_archive_if_needed())
    # The engagements search's trigram index: missing in production until
    # 2026-12-10 (its in-line build named an opclass off the search_path),
    # so every שאלות לעם / engagements search was a 4M-row scan. CONCURRENTLY,
    # in the background, one catalog read once it exists.
    from app.services import engagements
    _spawn(engagements.ensure_search_index())
    # Row validity: pass tables left by a process that died mid-load
    # (append_store.PassTracker). NOT "everything, since nothing is mid-load at
    # boot": during a deploy the old container still is (2026-10-31), so the
    # sweep drops only passes whose owner stopped its heartbeat, and repeats.
    # On the leader only, so one process sweeps at a time.
    from app.services import append_store
    if append_store.is_configured():
        t = asyncio.create_task(append_store.sweep_loop())
        _writer_tasks.add(t)
        t.add_done_callback(_writer_tasks.discard)


def _pause_scheduler() -> None:
    """The leader lock was lost: another instance may lead now. Stop firing
    jobs (running ones finish) until the lock is held again."""
    from app.worker.scheduler import scheduler
    if scheduler.running:
        scheduler.pause()


def _resume_scheduler() -> None:
    from app.worker.scheduler import scheduler
    if scheduler.running:
        scheduler.resume()


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting גרסאות לעם")
    _refuse_platform_bucket_as_archive()
    _refuse_neon()
    shared_db = _guard_db_separation()
    # Before the scheduler and before any request: prove, from the database's own
    # answer, that the public console's role cannot read a credential table. This
    # is the guard on every topology; with one database it is the only one.
    await _prove_console_role_cannot_read_secrets(shared_db=shared_db)
    await _prove_app_tables_are_private(shared_db=shared_db)
    # Load Google's IP ranges in the background now, so the first Looker
    # connector call is not refused while they are still loading (the check
    # fails closed and never fetches on the request path).
    if (settings.connector_api_key or "").strip():
        from app.services import google_ips
        google_ips.ensure_fresh()
    # Read where PostGIS lives (`extensions` before xhostd's move, `postgis`
    # after) before the scheduler builds any spatial SQL. Never raises.
    from app.services import postgis_schema
    await postgis_schema.ensure_resolved()
    # Stored SQL functions (over_parcel_at, idx.try_geom, ...) keep the schema
    # they were created with in their body text; recreate any that name another.
    from app.services import postgis_functions
    if settings.writers_enabled:
        _spawn(postgis_functions.refresh_if_stale())
    import asyncio
    # The scheduler and the one-time boot writers below only run on an instance
    # allowed to write. A second instance (SCHEDULER_ENABLED=false) and a
    # database move (MAINTENANCE_MODE=true) serve without them.
    #
    # And only on ONE such instance at a time: an xhostd deploy runs the new
    # container beside the old one for ~15 s, and both used to start a
    # scheduler. The new one now waits, in the background so HTTP is served
    # meanwhile, for the old one to release the leader lock (app/worker/
    # leader.py). Without Postgres to elect on (tests), it starts at once as
    # before, awaited, so a failing init_scheduler still fails the boot there.
    from app.worker import leader
    if settings.writers_enabled:
        if leader.lock_dsn() is None:
            await leader.run(_start_writers)  # no election: WARNING, then at once
        else:
            leader.start(_start_writers, on_lost=_pause_scheduler,
                         on_regained=_resume_scheduler)
    else:
        logger.warning(
            "scheduler and boot writers NOT started "
            "(SCHEDULER_ENABLED=%s, MAINTENANCE_MODE=%s, VERSION_FREEZE=%s)",
            settings.scheduler_enabled, settings.maintenance_mode, settings.version_freeze,
        )
    # Warm the declarative source-registry cache so the first pasted URL and
    # the first neon-eligibility check don't race an empty cache. Manifests
    # are pushed by the worker; see app/services/source_registry.py.
    from app.database import background_session
    from app.services import source_registry
    _spawn(source_registry.warm_cache(background_session))
    # Grants and revokes: quick, on the archive / ocoi pools, and about who can
    # read what, so they run now.
    # The read-only role's SELECT on the search name index, which something
    # outside the app takes away (app/services/geo_names.grant_readonly_at_boot).
    from app.services import geo_names as _geo_names
    _spawn(_geo_names.grant_readonly_at_boot())
    from app.services import ocoi_db as _ocoi_db
    _spawn(_ocoi_db.revoke_private_from_console())
    # The police figures behind /projects/crime answer 503 until they are in
    # memory. Loading the stored build is one small query and a 40 MB download,
    # so it does not wait in the queue below; building one does.
    from app.services.crime import police_refresh as _police_refresh
    _spawn(_police_refresh.boot_stored())
    # The heavy warm-ups: later, and one at a time (app/services/boot_warmup.py).
    # All at once at boot they took the archive pool while the old container,
    # the reconnecting workers and the first visitors arrived, and what waited
    # on it held APP pool connections until requests got 500s.
    from app.api import analysis as _analysis
    from app.api import geo_layers as _geo_layers
    from app.services import boot_warmup
    from app.services import crime_index as _crime_index
    from app.services import current_views
    from app.services import deals_query as _deals_query
    from app.services import history_query as _hq_cold
    from app.services import nadlan_registers as _nr
    from app.services import union_views
    warmups = [
        # Tables moved to the cold tier (docs/history-phase4-plan.md), held in
        # memory for the /data console's note. One catalog query.
        ("cold tables", _hq_cold.refresh_cold_tables),
        # The map-layer list and every layer's geo-info, so a map's request
        # does not wait seconds for them (app/api/geo_layers.py).
        ("geo layers", _geo_layers.prime),
        # /registers' list of linked tables (nadlan_registers._cache).
        ("registers", _nr.warm),
        ("union views", union_views.ensure_views_safely),
        # current.<table>: every append table's rows in force now.
        ("current views", current_views.ensure_views_safely),
        # The deals register's counters and deal types. Reads the register only
        # when it changed since the stored result (deals_query.warm_aggregates).
        ("deals aggregates", _deals_query.warm_aggregates),
        # The crime index behind the parcel card's area section, so the first
        # /api/nadlan/card does not build it (~20-40 s).
        ("crime index", _crime_index.warm),
        # Subdivided copies of the area layers join_within reads at national
        # scale (app/services/geo_subdivide.py), once per layer version. Last:
        # the longest.
        ("subdivided layers", _analysis.warm_subdivided),
    ]
    # History query engine (docs/history-phase3-plan.md): install DuckDB's httpfs
    # and postgres extensions and probe the hot side once, on a thread. Off by
    # default; the engine reports "disabled" then.
    if settings.history_query_enabled:
        from app.services import history_query
        warmups.append(("history engine",
                        lambda: asyncio.to_thread(history_query.ensure_extensions)))
    _spawn(boot_warmup.run_staggered(warmups, delay_s=float(settings.boot_warmup_delay_s)))
    yield
    shutdown_scheduler()
    for t in list(_writer_tasks) + list(_boot_tasks):
        t.cancel()
    # After the scheduler stops, so the next instance never overlaps it; and
    # before anything slow (the log flush, closing pools), since the next
    # instance is waiting on it to start.
    await leader.release()
    from app.services import api_access_log
    await api_access_log.flush(final=True)
    await _close_pools()
    logger.info("Shutting down גרסאות לעם")


async def _close_pools() -> None:
    """Close every connection pool so the server sees clean disconnects.

    Each step is bounded and independent: a pool that hangs on close must not
    keep the others open or hold up the exit past uvicorn's graceful window.
    """
    from app.database import engine
    from app.services import append_store, ocal_db, ocoi_db

    async def _pool_close(pool):
        if pool is not None:
            await pool.close()

    steps = [
        ("ocoi", ocoi_db.close_pool()),
        ("ocal", ocal_db.close_pool()),
        ("append", _pool_close(getattr(append_store, "_pool", None))),
        ("append-ro", _pool_close(getattr(append_store, "_ro_pool", None))),
        ("app", engine.dispose()),
    ]
    for name, coro in steps:
        try:
            await asyncio.wait_for(coro, timeout=5)
        except Exception:  # noqa: BLE001 — shutting down; log and go on
            logger.warning("shutdown: closing the %s pool failed", name, exc_info=True)


app = FastAPI(
    title="גרסאות לעם",
    description=(
        "גרסאות לעם — מעקב גרסאות אחרי מאגרי מידע ממשלתיים | over.org.il\n\n"
        "**Need a whole dataset? Download the file, do not page the API.** Every "
        "version is a complete file in the object store: "
        "`GET /api/v1/datasets/{id}/versions/latest` → `resources[].download_url`, "
        "or the current rows as one CSV at `/api/append/{id}/download.csv?current=true`. "
        "Every row answer carries the same links as `bulk_download`. The row "
        "endpoints are for lookups: a few rows, a filter, a search. See /llms.txt."
    ),
    version="1.0.0",
    lifespan=lifespan,
)

app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, rate_limit_exceeded_handler)


async def _public_read_busy(request: Request, exc: Exception):
    # A public archive read that could not get a connection, or ran past its
    # statement_timeout (append_store.public_read). Busy, not broken: 503 and
    # a short Retry-After instead of a 500 or a request hanging on the pool.
    return JSONResponse(
        {"detail": "The archive is busy or the query took too long. "
                   "Narrow the search or try again shortly."},
        status_code=503, headers={"Retry-After": "30"})


from app.services.append_store import PublicReadBusy as _PublicReadBusy
app.add_exception_handler(_PublicReadBusy, _public_read_busy)


async def _db_pool_busy(request: Request, exc: Exception):
    # The APP pool had no connection free within app_db_pool_timeout_s
    # ("QueuePool limit of size 5 overflow 5 reached"): busy for a moment, not
    # broken, so 503 and a short Retry-After rather than a 500. After a deploy
    # this is what the first visitors used to get as 500s.
    logger.warning("app DB pool exhausted on %s %s: %s",
                   request.method, request.url.path, exc)
    return JSONResponse(
        {"detail": "The server is busy. Try again in a few seconds."},
        status_code=503, headers={"Retry-After": "5"})


from sqlalchemy.exc import TimeoutError as _PoolTimeout
app.add_exception_handler(_PoolTimeout, _db_pool_busy)


def _is_internal_route(route) -> bool:
    """An admin or worker-fleet route: kept out of the published API schema.

    /docs and /redoc are the public API's documentation (linked from /api), so
    they stay. What they should not be is a map of the ~200 admin routes and
    the worker protocol for anyone sizing the site up. Those routes refuse
    every unauthorised call either way; this only stops advertising them.
    """
    from app.auth.dependencies import get_admin_user

    path = getattr(route, "path", "") or ""
    if path.startswith(("/api/admin", "/api/worker")):
        return True
    stack = [getattr(route, "dependant", None)]
    while stack:
        dep = stack.pop()
        if dep is None:
            continue
        if getattr(dep, "call", None) is get_admin_user:
            return True
        stack.extend(getattr(dep, "dependencies", []) or [])
    endpoint = getattr(route, "endpoint", None)
    if endpoint is not None:
        import inspect
        try:
            # Worker-key routes outside /api/worker check the key in the body.
            return "_verify_worker_key(" in inspect.getsource(endpoint)
        except (OSError, TypeError):
            return False
    return False


def _public_openapi():
    if app.openapi_schema is None:
        from fastapi.openapi.utils import get_openapi
        app.openapi_schema = get_openapi(
            title=app.title, version=app.version, description=app.description,
            routes=[r for r in app.routes if not _is_internal_route(r)],
        )
    return app.openapi_schema


app.openapi = _public_openapi

# Per-IP data budget for the bulk public API (/api/v1, /api/append): blocks a
# single client from siphoning an unreasonable VOLUME of data (cost guard) on
# top of the per-minute request limiter. See app/api_budget_middleware.py.
# Personal API keys (X-API-Key / Bearer over_…) on the scoped REST families:
# refuses a bad or out-of-scope key, and hands a good one to the rate limiter.
# Innermost of these, so CORS and the access log wrap its 401/403.
# One request budget per caller across the whole /api surface (callers without
# a personal API key). Added before ApiKeyMiddleware so it runs INSIDE it and
# sees the key that middleware put on request.state. See app/api_request_budget.py.
from app.api_request_budget import ApiRequestBudgetMiddleware
app.add_middleware(ApiRequestBudgetMiddleware)

# The data budget runs INSIDE ApiKeyMiddleware too, so a keyed request is
# metered in the key's own bucket (app/api_budget_middleware._budget_bucket).
from app.api_budget_middleware import ApiBudgetMiddleware
app.add_middleware(ApiBudgetMiddleware)

from app.api_key_middleware import ApiKeyMiddleware
app.add_middleware(ApiKeyMiddleware)

# Bot guard: blocked networks, scripted page loads, an hourly budget per network.
# Outside the key and budget middlewares (a refusal costs nothing further in),
# inside CORS and the access log (a map can read the 429; API refusals are
# logged). See app/bot_guard.py.
from app.bot_guard import BotGuardMiddleware
app.add_middleware(BotGuardMiddleware)

# CORS — restrict to configured origins, fall back to permissive only in dev
cors_origins = settings.get_cors_origins()
app.add_middleware(
    CORSMiddleware,
    allow_origins=cors_origins if cors_origins else ["*"],
    allow_credentials=bool(cors_origins),
    allow_methods=["*"],
    allow_headers=["*"],
    # A browser app can read only the response headers listed here; a 429's
    # Retry-After tells a map when to try again (app/rate_limit.py,
    # app/api_request_budget.py). CORS wraps every rate-limit middleware, so
    # their 429s carry these headers too.
    expose_headers=["Retry-After", "X-Min-Zoom"],
)

# Per-user running-request slots on the MCP servers (app/mcp/auth.py): taken
# by authenticate(), released here when the request ends.
from app.mcp.auth import McpUserSlotMiddleware
app.add_middleware(McpUserSlotMiddleware)

# MCP needs permissive cross-origin access (claude.ai etc.). Added AFTER the
# global CORS so it's the OUTERMOST layer — it answers /mcp preflight before the
# restrictive global policy can reject it, and no-ops on every other path.
from app.mcp.routes import MCPCorsMiddleware
app.add_middleware(MCPCorsMiddleware)

# API access log: one row per /api/* and MCP request (who, how, what, when),
# written in batches off the request path. Outermost, so it also records the
# budget middleware's 429s. See app/api_access_log_middleware.py.
from app.api_access_log_middleware import ApiAccessLogMiddleware
app.add_middleware(ApiAccessLogMiddleware)

# Compression. Nothing in front of uvicorn compresses (no CDN does it for us), so
# the JS bundle went out at 1.5MB instead of ~0.4MB and JSON lists at ~9x their
# gzipped size. Outermost, so the access log and the per-IP data budget keep
# counting the uncompressed bytes the app produced. Starlette skips SSE, zip and
# images on its own and flushes every chunk of a streamed response, so CSV
# downloads still stream. Level 6: almost all of level 9's ratio at a fraction
# of the CPU, which matters on the per-request JS bundle.
from starlette.middleware.gzip import GZipMiddleware
app.add_middleware(GZipMiddleware, minimum_size=1024, compresslevel=6)


# Referrer policy. The /data console keeps the current query in the page URL so
# it can be shared and reloaded — which means the browser's default policy
# (strict-origin-when-cross-origin sends the FULL url on same-origin requests)
# puts raw SQL into the Referer header of every subsequent API call. Cloudflare's
# managed SQL-injection rules inspect that header, see SELECT/FROM/UNION in
# cleartext, and answer 403 — so opening a shared query link left the console
# unable to run ANYTHING in that tab until the URL changed, and no amount of
# waiting helped because the block is deterministic, not rate-based. Verified
# against production: same request, plain Referer 200, Referer carrying the
# query 403.
#
# `strict-origin` sends only "https://www.over.org.il/" — enough for any
# same-origin check, nothing for a WAF to match on, and it repairs every link
# already shared, since the policy applies when the browser SENDS.
#
# Two more headers ride along. `X-Content-Type-Options: nosniff` stops a browser
# from running a CSV or a user-uploaded file as a script because it guessed the
# type. `X-Frame-Options: SAMEORIGIN` keeps the site out of other sites' frames
# (clickjacking) while leaving our own embeds working: /about frames the story
# decks and the OCOI pages frame /api/ocoi/documents/{id}/file, both same-origin.
# setdefault, so a route that needs something else can say so itself.
# Request bodies on public routes are small (a SQL query, a search, a form). A
# multi-megabyte body is either a mistake or an attempt to make the single
# process hold it, so it is refused before it is read. The worker fleet and the
# admin panel upload real files and are authenticated; they are exempt.
_MAX_PUBLIC_BODY = 2 * 1024 * 1024
_BODY_EXEMPT = ("/api/worker/", "/api/admin/", "/api/admin")


@app.middleware("http")
async def _body_size_cap(request, call_next):
    declared = request.headers.get("content-length")
    if (declared and declared.isdigit() and int(declared) > _MAX_PUBLIC_BODY
            and not request.url.path.startswith(_BODY_EXEMPT)):
        return JSONResponse({"detail": "Request body too large"}, status_code=413)
    return await call_next(request)


# Responses that depend on who is asking must not be kept by a browser cache
# or a shared cache in between. Sign-in, the admin API and the OAuth endpoints
# are always private (RFC 6749 §5.1 requires no-store on token responses), so
# there it is forced. Anything else asked with an Authorization header gets it
# unless the route chose its own Cache-Control: tiles and other public bytes
# set "public, …" themselves and stay cacheable.
_ALWAYS_PRIVATE_PREFIXES = ("/api/auth/", "/api/admin/", "/mcp/oauth/", "/admin/login")
_ALWAYS_PRIVATE_PATHS = ("/api/auth", "/api/admin")


def _apply_private_cache_control(request, response) -> None:
    path = request.url.path
    if path.startswith(_ALWAYS_PRIVATE_PREFIXES) or path in _ALWAYS_PRIVATE_PATHS:
        response.headers["Cache-Control"] = "no-store"
    elif request.headers.get("authorization"):
        response.headers.setdefault("Cache-Control", "no-store")


@app.middleware("http")
async def _security_headers(request, call_next):
    response = await call_next(request)
    _apply_private_cache_control(request, response)
    response.headers.setdefault("Referrer-Policy", "strict-origin")
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("X-Frame-Options", "SAMEORIGIN")
    # A CSP that cannot break the page: no <base> hijack, no plugins, no
    # framing by other sites. script-src is reported, not yet enforced, on the
    # SPA shell (Content-Security-Policy-Report-Only, see app/csp.py).
    response.headers.setdefault(
        "Content-Security-Policy", "base-uri 'self'; object-src 'none'; frame-ancestors 'self'")
    # HSTS only where the request really arrived over HTTPS (uvicorn runs with
    # --proxy-headers, so the scheme reflects X-Forwarded-Proto). No
    # includeSubDomains/preload: other services under the domain are not ours
    # to commit.
    if request.url.scheme == "https":
        response.headers.setdefault("Strict-Transport-Security", "max-age=31536000")
    # robots.txt lets crawlers fetch /api/ (the SPA's content comes from there,
    # and Google's renderer needs it); this keeps the JSON itself out of search
    # results. See robots() in app/api/seo.py.
    if request.url.path.startswith("/api/"):
        response.headers.setdefault("X-Robots-Tag", "noindex")
    return response

# Maintenance mode (MAINTENANCE_MODE), for the minutes a database is being copied.
# Whatever would write is refused with 503 and Retry-After, so the copy stays the
# truth: every /api/worker call (the fleet stops claiming tasks too) and every
# other write under /api/. Reads keep working, and so do the POSTs that only read,
# which is why they are named here.
import re as _re

_MAINTENANCE_READ_ONLY_POSTS = tuple(_re.compile(p) for p in (
    r"^/api/tables/sql$",
    r"^/api/knesset-db/sql$",
    r"^/api/append/[^/]+/sql$",
    r"^/api/connector/sql$",
    r"^/api/auth/refresh$",
))


def _refused_in_maintenance(method: str, path: str) -> bool:
    if path.startswith("/api/worker/"):
        return True
    if not path.startswith("/api/") or method in ("GET", "HEAD", "OPTIONS"):
        return False
    return not any(p.match(path) for p in _MAINTENANCE_READ_ONLY_POSTS)


@app.middleware("http")
async def _maintenance_mode(request, call_next):
    if settings.maintenance_mode and _refused_in_maintenance(request.method, request.url.path):
        return JSONResponse(
            {"detail": "maintenance: writes are paused while the database moves; retry later"},
            status_code=503,
            # X-Over-Mode tells a worker which pause this is without parsing
            # the text: a maintenance window lasts minutes to hours, so a held
            # result is worth keeping; a freeze (below) can last days.
            headers={"Retry-After": "300", "X-Over-Mode": "maintenance"},
        )
    return await call_next(request)



# Version freeze (VERSION_FREEZE), for the days the archive is copied to xhostd.
# Refused with 503: every /api/worker call, creating, editing, deleting or polling
# a dataset, and every admin action that writes. The admin set is read from the
# routes themselves (any non-GET route whose dependencies include
# get_admin_user), so an admin action added later is frozen without anyone
# remembering to list it. Sign-in, the consoles and every read keep working.
_FREEZE_DATASET_WRITES = _re.compile(r"^/api/datasets(/[^/]+(/poll)?)?/?$")
_FREEZE_DETAIL = "עדכוני גרסאות מוקפאים בזמן העברת המאגר ל-xhostd. אפשר לנסות שוב אחרי השלמת המעבר."
_admin_write_routes: list | None = None


def _admin_write_patterns() -> list:
    global _admin_write_routes
    if _admin_write_routes is None:
        from fastapi.routing import APIRoute

        from app.auth.dependencies import get_admin_user

        def needs_admin(dependant) -> bool:
            return any(d.call is get_admin_user or needs_admin(d) for d in dependant.dependencies)

        found = []
        for route in app.routes:
            if not isinstance(route, APIRoute):
                continue
            writes = set(route.methods) - {"GET", "HEAD", "OPTIONS"}
            if writes and needs_admin(route.dependant):
                found.append((route.path_regex, writes))
        _admin_write_routes = found
    return _admin_write_routes


def _refused_in_version_freeze(method: str, path: str) -> bool:
    if path.startswith("/api/worker/"):
        return True
    if method in ("GET", "HEAD", "OPTIONS"):
        return False
    if _FREEZE_DATASET_WRITES.match(path):
        return True
    return any(method in methods and rx.match(path) for rx, methods in _admin_write_patterns())


@app.middleware("http")
async def _version_freeze(request, call_next):
    if settings.version_freeze and _refused_in_version_freeze(request.method, request.url.path):
        return JSONResponse({"detail": _FREEZE_DETAIL}, status_code=503,
                            headers={"Retry-After": "3600", "X-Over-Mode": "freeze"})
    return await call_next(request)


@app.get("/readyz")
async def readyz():
    """Readiness: can this instance serve a request that needs the database?

    /healthz answers "the process is up" even with the database gone; this
    asks the database, briefly, and says 503 when it cannot answer.
    """
    from sqlalchemy import text as _text

    from app.database import engine

    async def _ping():
        async with engine.connect() as conn:
            await conn.execute(_text("SELECT 1"))

    try:
        await asyncio.wait_for(_ping(), timeout=3)
    except Exception as e:  # noqa: BLE001
        return JSONResponse({"ready": False, "db": type(e).__name__}, status_code=503)
    return {"ready": True}


@app.get("/healthz")
async def healthz():
    from apscheduler.schedulers.base import STATE_RUNNING
    from app.worker import leader
    from app.worker.scheduler import scheduler
    from app.services import health_checks
    return {
        "ok": True,
        # When the daily / weekly system checks last finished, and their verdict
        # (docs/health-checks.md). Read by .github/workflows/external-monitor.yml.
        "health_checks": await health_checks.public_summary(),
        "host": "xhostd" if settings.on_xhostd else "other",
        "scheduler_enabled": settings.scheduler_enabled,
        # Firing jobs right now: started, and not paused after losing the
        # leader lock. A follower waiting on the lock reports False.
        "scheduler_running": bool(scheduler.running) and scheduler.state == STATE_RUNNING,
        # off / waiting / leader / lost / fallback (app/worker/leader.py).
        "scheduler_leader": leader.state.status,
        "maintenance_mode": settings.maintenance_mode,
        "version_freeze": settings.version_freeze,
    }


# API routes
app.include_router(auth_router)
app.include_router(oauth_router)
app.include_router(proxy_router)
app.include_router(datasets_router)
app.include_router(versions_router)
app.include_router(drive_router)
app.include_router(append_router)
app.include_router(admin_router)
app.include_router(worker_router)
app.include_router(govil_router)
app.include_router(govmap_router)
app.include_router(idf_router)
app.include_router(health_router)
app.include_router(registries_router)
app.include_router(avodata_router)
app.include_router(munidata_router)
app.include_router(emun_router)
app.include_router(servicescompass_router)
app.include_router(mevaker_router)
app.include_router(hatzav_router)
app.include_router(mankal_router)
app.include_router(jda_router)
app.include_router(eden_router)
app.include_router(knesset_router)
app.include_router(knesset_protocols_router)
app.include_router(knesset_db_router)
# Generic validate/registry endpoints for worker-declared sources — the one
# router that never needs another entry here when a source is added.
app.include_router(sources_router)
app.include_router(resolve_router)
app.include_router(direct_router)
app.include_router(geo_layers_router)  # before tables_router: /api/tables/geo/layers
app.include_router(analysis_router)
app.include_router(tables_router)
app.include_router(nl_query_router)
app.include_router(admin_nl_query_router)
app.include_router(settlements_router)
app.include_router(seo_router)
app.include_router(site_stats_router)
app.include_router(home_router)
app.include_router(connector_router)
app.include_router(cbs_router)
app.include_router(cbs_ask_router)
app.include_router(ocal_router)
app.include_router(ocoi_router)
app.include_router(ocoi_admin_router)
app.include_router(ocal_admin_router)
app.include_router(nadlan_router)
app.include_router(parcel_card_router)  # /api/nadlan/card
app.include_router(price_map_router)  # before deals_router: /api/deals/price-map/...
app.include_router(building_floors_router)
app.include_router(deals_router)
app.include_router(govmap_abroad_router)
app.include_router(deals_govmap_router)
app.include_router(michrazim_router)
app.include_router(engagements_router)
app.include_router(prices_router)
app.include_router(crime_router)
app.include_router(aviation_router)
app.include_router(organizations_router)
app.include_router(admin_organizations_router)
app.include_router(tags_router)
app.include_router(admin_tags_router)
app.include_router(v1_router)
app.include_router(admin_mcp_users_router)
app.include_router(admin_api_access_router)
app.include_router(admin_api_keys_router)
app.include_router(page_content_router)
app.include_router(admin_page_content_router)
app.include_router(building_models_router)
app.include_router(building_jobs.site)
app.include_router(building_jobs.worker)
app.include_router(user_feedback_router)
app.include_router(admin_user_feedback_router)
app.include_router(decision_analysis_router)
app.include_router(admin_decision_analysis_router)
app.include_router(deep_search_router)
app.include_router(admin_storage_router)
app.include_router(admin_health_router)

# MCP server + its OAuth (registered before the SPA fallback so /mcp and the
# root-path /.well-known/*/mcp metadata return real responses, not index.html).
from app.mcp.routes import mcp_router, mcp_wellknown_router
app.include_router(mcp_wellknown_router)
app.include_router(mcp_router)

# Dedicated CBS index MCP at /cbs/mcp (same OAuth server + api_users gate; its
# own tools + resource metadata). Registered before the SPA fallback so
# /cbs/mcp and /.well-known/oauth-protected-resource/cbs/mcp aren't swallowed by
# the React /cbs route.
from app.mcp.cbs_routes import cbs_mcp_router, cbs_mcp_wellknown_router
app.include_router(cbs_mcp_wellknown_router)
app.include_router(cbs_mcp_router)

# Dedicated Knesset committee-protocols MCP at /knesset/mcp (same OAuth server +
# api_users gate + service token; SQL-mirror tools only — no document content).
# Registered before the SPA fallback so /knesset/mcp isn't swallowed by the
# React /knesset route.
from app.mcp.knesset_routes import knesset_mcp_router, knesset_mcp_wellknown_router
app.include_router(knesset_mcp_wellknown_router)
app.include_router(knesset_mcp_router)

# Dedicated יומן לעם (Ocal) MCP at /ocal/mcp (same OAuth server + api_users gate;
# calendar-events tools over the migrated Ocal Neon DB). Registered before the
# SPA fallback so /ocal/mcp isn't swallowed by the React /projects/ocal route.
from app.mcp.ocal_routes import ocal_mcp_router, ocal_mcp_wellknown_router
app.include_router(ocal_mcp_wellknown_router)
app.include_router(ocal_mcp_router)
from app.mcp.ocoi_routes import ocoi_mcp_router, ocoi_mcp_wellknown_router
app.include_router(ocoi_mcp_wellknown_router)
app.include_router(ocoi_mcp_router)

# Dedicated מידע לעם MCP at /odata/mcp (same OAuth server + api_users gate; a
# pass-through to odata.org.il's public CKAN — OVER stores nothing for it).
# Registered before the SPA fallback so /odata/mcp isn't swallowed by the React
# /projects/odata route.
from app.mcp.odata_routes import odata_mcp_router, odata_mcp_wellknown_router
app.include_router(odata_mcp_wellknown_router)
app.include_router(odata_mcp_router)

# Dedicated whole-site SQL MCP at /data/mcp (same OAuth server + api_users gate;
# the MCP twin of the public /data console — table catalog, DDL and free
# read-only SELECT across every schema). Registered before the SPA fallback so
# /data/mcp isn't swallowed by the React /data route.
# Dedicated election-finance MCP at /elections/mcp (same OAuth server + api_users
# gate). The State Comptroller's register of who funded Israeli campaigns, asked
# by PERSON — a question that spans six tables with different recipient columns,
# so it gets a resource rather than living in the generic SQL console.
# Registered before the SPA fallback so /elections/mcp isn't swallowed by it.
from app.mcp.elections_routes import (
    elections_mcp_router, elections_mcp_wellknown_router,
)
app.include_router(elections_mcp_wellknown_router)
app.include_router(elections_mcp_router)

# Dedicated retail-prices MCP at /prices/mcp (same OAuth server + api_users gate).
# Every food retailer's published prices, one dataset per chain, queried as one
# market — the cross-chain union is the product, so it gets its own resource.
from app.mcp.prices_routes import prices_mcp_router, prices_mcp_wellknown_router
app.include_router(prices_mcp_wellknown_router)
app.include_router(prices_mcp_router)

from app.mcp.sql_routes import sql_mcp_router, sql_mcp_wellknown_router
app.include_router(sql_mcp_wellknown_router)
app.include_router(sql_mcp_router)

# Dedicated property MCP at /nadlan/mcp and deal-register MCP at /deals/mcp
# (same OAuth server + api_users gate). Two resources rather than one because
# they answer different shapes of question: "what is at this address" is a
# lookup that has to state its own confidence, while "where did prices move" is
# an aggregate that is only honest as a median over a stated deal type.
# Registered before the SPA fallback so neither is swallowed by React.
from app.mcp.nadlan_routes import nadlan_mcp_router, nadlan_mcp_wellknown_router
app.include_router(nadlan_mcp_wellknown_router)
app.include_router(nadlan_mcp_router)

from app.mcp.deals_routes import deals_mcp_router, deals_mcp_wellknown_router
app.include_router(deals_mcp_wellknown_router)
app.include_router(deals_mcp_router)

# Dedicated שאלות לעם MCP at /questions/mcp (same OAuth server + api_users gate):
# the cross-source deep search of /projects/questions as tools, over the same
# catalog()/run_search() core as /api/deep-search. Registered before the SPA
# fallback so /questions/mcp isn't swallowed by React.
from app.mcp.questions_routes import (
    questions_mcp_router, questions_mcp_wellknown_router,
)
app.include_router(questions_mcp_wellknown_router)
app.include_router(questions_mcp_router)

# Short links for shared /data console views: /s/<slug>. Registered before the
# SPA fallback so the path resolves here rather than being swallowed as a React
# route. This handler stays deliberately dumb — it does not touch the DB, it
# just hands the slug to the console, which resolves it through
# /api/tables/share/<slug>. Keeping the query OUT of this URL is the whole
# point: the link's length no longer tracks the query's, so a 40 KB query
# shares as cleanly as a one-liner. An unknown slug is reported by the console
# itself, which can say so in Hebrew in the page rather than as a bare 404.
@app.get("/s/{slug}")
async def short_share_link(slug: str):
    return RedirectResponse(url=f"/data?share={quote(slug, safe='')}", status_code=302)


# ── legacy ocoi.org.il paths ────────────────────────────────────────────────
# ניגוד עניינים לעם moved here. OCOI's credibility model was "every claim links
# back to its source document" — its MCP server instructs models to cite
# https://www.ocoi.org.il/document?id=… and /entity?type=&id= — so those URLs
# are in the wild in text we cannot edit, and they have to keep resolving after
# the old service is shut down.
#
# ocoi.org.il is NOT being pointed at over.org.il: the domain keeps its own
# static site (Ocoi/static-site), and THAT is what actually carries those links
# across. These routes are the backstop for the same paths typed or rewritten
# against over.org.il directly, and the landing they redirect to — including
# ?doc= on the documents tab — is the contract the static site targets.
#
# 301, not 302: the destination is permanent and search engines should move the
# authority across. Registered before the SPA fallback so React never sees them.

@app.get("/entity")
async def legacy_ocoi_entity(type: str = "", id: str = ""):
    if not type or not id:
        return RedirectResponse(url="/projects/ocoi", status_code=301)
    return RedirectResponse(
        url=f"/projects/ocoi?tab=graph&type={quote(type, safe='')}&id={quote(id, safe='')}",
        status_code=301)


@app.get("/document")
async def legacy_ocoi_document(id: str = ""):
    if not id:
        return RedirectResponse(url="/projects/ocoi?tab=documents", status_code=301)
    return RedirectResponse(
        url=f"/projects/ocoi?tab=documents&doc={quote(id, safe='')}", status_code=301)


# /search is gated on the legacy host, unlike the two above: "entity" and
# "document" are names nothing else here wants, but /search is one OVER may
# well want for itself one day, and claiming it site-wide to serve a redirect
# would be borrowing against that.
_LEGACY_OCOI_HOSTS = {"ocoi.org.il", "www.ocoi.org.il"}


@app.get("/search")
async def legacy_ocoi_search(request: Request, q: str = ""):
    # An exact set, not endswith(): "ocoi.org.il" is a suffix of
    # "myocoi.org.il", so a suffix test hands the redirect to any lookalike
    # domain that points itself at us.
    host = (request.headers.get("host") or "").split(":")[0].lower()
    if host not in _LEGACY_OCOI_HOSTS:
        raise HTTPException(status_code=404, detail="Not Found")
    suffix = f"?q={quote(q, safe='')}" if q else ""
    return RedirectResponse(url=f"/projects/ocoi{suffix}", status_code=301)


# ── the project's own story: the timeline and the features deck ─────────────
#
# Both are single self-contained HTML documents (no network, no build step)
# that live in the repo root, because each has an update skill that treats the
# root file as the source of truth. They are served FROM THERE rather than
# copied into frontend/public, so that updating the canonical file is the whole
# job: a copy is a second source of truth, and the one thing we know about this
# pair is that they go stale — they sat 371 commits behind before anyone
# noticed. The About page embeds and links to these two routes.
_REPO_ROOT = Path(__file__).parent.parent
_HTML = "text/html; charset=utf-8"
_PPTX = ("application/vnd.openxmlformats-officedocument"
         ".presentationml.presentation")

_STORY_PAGES = {
    # name: (file, media type, download filename or None to render in place)
    "timeline": ("over-timeline.html", _HTML, None),
    "deck": ("over-features-deck.html", _HTML, None),
    # Both .pptx decks are generated by scripts/build_*_deck.py from a content
    # module, so a figure in them can be corrected and the file rebuilt rather
    # than hand-edited in PowerPoint. The timeline deck presents the same story
    # as over-timeline.html, which stays the source of truth for it.
    "spatial-deck.pptx": ("over-spatial-deck.pptx", _PPTX,
                          "over-spatial-deck.pptx"),
    "timeline-deck.pptx": ("over-timeline-deck.pptx", _PPTX,
                           "over-timeline-deck.pptx"),
}


# RFC 9116: where to report a security problem, in the place scanners and
# researchers look first. The human-readable version is /security (SPA) and
# SECURITY.md in the repository; all three name the same address.
_SECURITY_TXT = (
    # Email only: GitHub's private reporting is disabled on the repository
    # because its notifications never reach the maintainer (see /security).
    "Contact: mailto:guy@z-g.co.il\n"
    "Policy: https://over.org.il/security\n"
    "Preferred-Languages: he, en\n"
    "Canonical: https://over.org.il/.well-known/security.txt\n"
    # The RFC requires an expiry under a year away; a stale file reads as an
    # abandoned contact. Revisit together with the log on /security.
    "Expires: 2027-10-01T00:00:00.000Z\n"
)


@app.get("/.well-known/security.txt", include_in_schema=False)
async def security_txt():
    return Response(
        _SECURITY_TXT, media_type="text/plain; charset=utf-8",
        headers={"Cache-Control": "public, max-age=86400"},
    )


@app.get("/story/{name}", include_in_schema=False)
async def serve_story_page(name: str):
    entry = _STORY_PAGES.get(name)
    if entry is None:
        raise HTTPException(status_code=404, detail="Not Found")
    filename, media_type, download_as = entry
    page = _REPO_ROOT / filename
    if not page.is_file():
        raise HTTPException(status_code=404, detail="Not Found")
    headers = {
        # Revalidated hourly: these change when someone runs the update skill or
        # rebuilds the deck, which is rare but should not need a cache bust to
        # become visible.
        "Cache-Control": "public, max-age=3600, stale-while-revalidate=86400",
    }
    if download_as:
        headers["Content-Disposition"] = 'attachment; filename="%s"' % download_as
    return FileResponse(page, media_type=media_type, headers=headers)


# One host for the pages. over.org.il and www.over.org.il both answered 200 with
# the same content, so every page existed twice; the canonical tag points at
# www, and a 301 makes that unambiguous. Pages only — HTML served by the SPA
# fallback — so /api/, /mcp, OAuth and the worker keep working on either host
# (a 301 on a POST would break them).
_CANONICAL_HOST = "www.over.org.il"
_APEX_HOST = "over.org.il"


def _apex_redirect(request: Request) -> Response | None:
    host = (request.headers.get("host") or "").split(":")[0].lower()
    if host != _APEX_HOST or request.method not in ("GET", "HEAD"):
        return None
    target = f"https://{_CANONICAL_HOST}{request.url.path}"
    if request.url.query:
        target += f"?{request.url.query}"
    return RedirectResponse(target, status_code=301)


# Serve frontend SPA (built by Vite)
frontend_dist = Path(__file__).parent.parent / "frontend" / "dist"
index_html = frontend_dist / "index.html"


def _dist_file(url_path: str, root: Path = frontend_dist) -> Path | None:
    """The file under ``root`` that ``url_path`` names, or None.

    The path is resolved before the containment check. Comparing the
    unresolved strings let ``/..%2f..%2f.env`` through: uvicorn decodes %2f
    into the path, ``dist/../../.env`` still *starts with* ``dist``, and the
    404 fallback served any file the process could read.
    """
    rel = url_path.lstrip("/")
    if not rel or "\x00" in rel:
        return None
    try:
        base = root.resolve()
        candidate = (base / rel).resolve()
    except (OSError, ValueError, RuntimeError):
        return None
    if not candidate.is_relative_to(base) or not candidate.is_file():
        return None
    return candidate


def _dist_file_headers(path: Path) -> dict:
    """FileResponse overrides for the two PWA files at the root of dist.

    The manifest's type is pinned: .webmanifest is missing from older
    mime.types tables, and served as text/plain it is ignored by some
    browsers. The service worker is revalidated on every fetch: a CDN copy of
    an old sw.js would keep its caching rules alive after a deploy changed
    them, and the browser only learns of a new worker by re-fetching this file.
    """
    if path.name == "manifest.webmanifest":
        return {"media_type": "application/manifest+json"}
    if path.name == "sw.js":
        return {"headers": {"Cache-Control": "no-cache"}}
    return {}


if frontend_dist.exists() and index_html.exists():
    logger.info("Frontend dist found at %s", frontend_dist)

    # Mount Vite's hashed static assets.
    #
    # Vite puts a content hash in every filename here, so a given URL's bytes
    # can never change — a new build produces a new name. That makes these the
    # one thing on the site safe to cache forever, and they were being served
    # with no Cache-Control at all: Cloudflare reported cf-cache-status DYNAMIC
    # and every repeat visitor re-fetched ~334 KB of JavaScript from the origin.
    class _ImmutableAssets(StaticFiles):
        def file_response(self, *args, **kwargs):
            resp = super().file_response(*args, **kwargs)
            resp.headers["Cache-Control"] = "public, max-age=31536000, immutable"
            return resp

    assets_dir = frontend_dist / "assets"
    if assets_dir.exists():
        app.mount("/assets", _ImmutableAssets(directory=str(assets_dir)), name="assets")

    # The SPA shell, read once. Every route serves the same bytes apart from the
    # <head> block composed per request, so re-reading the file per view would
    # buy nothing but disk I/O.
    _shell = index_html.read_text(encoding="utf-8")
    # script-src for the shell, from the build's own inline scripts (app/csp.py).
    # Computed from the file, not from each rendered page, so anything injected
    # into a page later is NOT covered by the hashes.
    from app.csp import spa_script_policy
    _shell_script_policy = spa_script_policy(_shell)

    async def _spa_response(path: str) -> Response:
        """index.html with a real <head> for this route.

        The body is still client-rendered; what changes is that a crawler — and
        anything unfurling a pasted link — now gets a title, a description, a
        canonical URL and, on a dataset page, schema.org/Dataset markup instead
        of one sitewide title and an empty <div id="root">.

        Wrapped end to end: if anything in the SEO path misbehaves the shell
        goes out untouched, exactly as it did before.
        """
        status = 200
        try:
            meta = await seo.meta_for(path)
            body = seo.render(_shell, meta)
            status = meta.status
        except Exception:  # noqa: BLE001
            logger.warning("SEO head injection failed for %s", path, exc_info=True)
            body = _shell
        return HTMLResponse(
            content=body,
            status_code=status,
            headers={
                # Short, revalidated: the HTML names hashed assets, so a stale
                # copy would pin an old bundle. Long enough to absorb a burst.
                "Cache-Control": "public, max-age=60, stale-while-revalidate=600",
                "Content-Security-Policy-Report-Only": _shell_script_policy,
            },
        )

    # SPA fallback: intercept 404s on non-API routes and serve index.html
    @app.exception_handler(StarletteHTTPException)
    async def spa_fallback(request: Request, exc: StarletteHTTPException):
        # Only intercept 404s; let other HTTP errors pass through
        if exc.status_code != 404:
            return JSONResponse({"detail": exc.detail}, status_code=exc.status_code)
        # Don't intercept API 404s — return JSON
        if request.url.path.startswith("/api/"):
            return JSONResponse({"detail": exc.detail}, status_code=404)
        # Check if it's an actual static file in dist/ (e.g. favicon.svg)
        static_path = _dist_file(request.url.path)
        if static_path is not None:
            return FileResponse(static_path, **_dist_file_headers(static_path))
        # For all other 404s, serve the SPA
        return _apex_redirect(request) or await _spa_response(request.url.path)

    # Explicit root route (some load balancers hit / for health checks)
    @app.get("/")
    async def serve_root(request: Request):
        return _apex_redirect(request) or await _spa_response("/")
else:
    logger.warning("Frontend dist not found at %s — SPA disabled", frontend_dist)
