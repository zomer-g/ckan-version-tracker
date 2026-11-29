import asyncio
from logging.config import fileConfig
from urllib.parse import urlparse, parse_qs, urlencode, urlunparse

from alembic import context
from sqlalchemy import pool
from sqlalchemy.ext.asyncio import async_engine_from_config

from app.config import settings
from app.database import Base, app_db_connect_args, install_app_search_path
from app.models import User, TrackedDataset, VersionIndex  # noqa: F401

config = context.config

# Migrations run on the direct address, never through the transaction-mode
# pooler: the search_path below is a session SET, and an autocommit_block runs
# outside the migration's transaction.
# Strip sslmode from URL — asyncpg doesn't support it as a query param
raw_url = settings.database_url_direct or settings.database_url
if "sslmode=" in raw_url:
    parsed = urlparse(raw_url)
    params = parse_qs(parsed.query)
    params.pop("sslmode", None)
    new_query = urlencode(params, doseq=True)
    raw_url = urlunparse(parsed._replace(query=new_query))

config.set_main_option("sqlalchemy.url", raw_url)

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata

# Same connection setup as the app engine: TLS decided by the host here, and below the same
# search_path = app, public, so a table a migration creates without naming a
# schema lands in `app`.
connect_args: dict = app_db_connect_args(raw_url)


def run_migrations_offline() -> None:
    url = config.get_main_option("sqlalchemy.url")
    context.configure(url=url, target_metadata=target_metadata, literal_binds=True)
    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection):
    # alembic_version stays in public wherever search_path points. It is harmless
    # there, and moving it would strand every existing deployment.
    context.configure(connection=connection, target_metadata=target_metadata,
                      version_table_schema="public")
    with context.begin_transaction():
        context.run_migrations()


def _install_lock_timeout(sync_engine, url: str) -> None:
    """Give up on a lock instead of queueing for it.

    Migrations run at boot while the previous container is still serving. An
    ALTER that waits for a lock also blocks every later query on that table
    behind it, so the old container froze and the new one missed the 120-second
    boot window. With a lock_timeout the migration fails fast, the deploy fails,
    and the old container keeps serving; retry the deploy, or run the migration
    by hand in a quiet moment. SET LOCAL, so it holds behind a transaction-mode
    pooler too. MIGRATION_LOCK_TIMEOUT_MS=0 turns it off.
    """
    from sqlalchemy import event

    from app.config import settings

    ms = int(settings.migration_lock_timeout_ms)
    if ms <= 0 or not url.startswith("postgresql"):
        return

    @event.listens_for(sync_engine, "begin")
    def _lock_timeout(conn):
        conn.exec_driver_sql(f"SET LOCAL lock_timeout = {ms}")


async def run_async_migrations() -> None:
    connectable = async_engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
        connect_args=connect_args,
    )
    install_app_search_path(connectable.sync_engine, raw_url)
    _install_lock_timeout(connectable.sync_engine, raw_url)
    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)
    await connectable.dispose()


def run_migrations_online() -> None:
    asyncio.run(run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
