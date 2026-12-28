"""The application's own tables stay out of `public`.

On xhostd the public SQL console's role reads everything in `public`, including
tables created later. Alembic 066 moved every table the application owns into
`app`, and the app engine resolves names there through search_path. These tests
pin the three places that can drift apart (the migration's list, the runtime
list, the models) and the two boot checks that stop a shared database from
starting when they have.
"""
import asyncio
import importlib.util
import os
import pathlib

os.environ.setdefault("JWT_SECRET_KEY", "test")

import pytest

import app.database as D
import app.main as M
from app.services import append_store

ROOT = pathlib.Path(__file__).resolve().parents[1]


def _migration_066():
    spec = importlib.util.spec_from_file_location(
        "migration_066", ROOT / "alembic" / "versions" / "066_app_schema.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# ── the lists agree ──────────────────────────────────────────────────────────

# App tables born after 066, created in `app` by name by their own migration.
CREATED_IN_APP_LATER = {"api_access_log", "history_parts", "health_runs",  # 068, 072, 074
                        "llm_client_daily_usage",  # 078
                        "worker_engine_gaps",  # 082
                        "db_io_snapshots",  # 085
                        "dataset_checkpoints",  # 086
                        "user_feedback",  # 087
                        "building_plans", "building_models", "building_model_plans",  # 088
                        "building_model_jobs", "building_model_parcels", "building_model_spend",  # 089, 090
                        "building_files",  # 091
                        "crime_sources",  # 095
                        "stored_aggregates"}  # 096


def test_migration_moves_exactly_the_runtime_app_tables():
    assert set(_migration_066().TABLES) | CREATED_IN_APP_LATER == set(D.APP_TABLES)


def test_every_model_without_a_schema_is_a_known_app_table():
    """A new model is invisible to the boot check until it is in APP_TABLES."""
    missing = sorted(t.name for t in D.Base.metadata.tables.values()
                     if t.schema is None and t.name not in D.APP_TABLES)
    assert not missing, f"add to app/database.py:APP_TABLES: {missing}"


def test_no_model_names_a_schema_other_than_auth():
    odd = sorted(f"{t.schema}.{t.name}" for t in D.Base.metadata.tables.values()
                 if t.schema not in (None, "auth"))
    assert not odd


# ── only the app engine gets the search_path ────────────────────────────────

_XHOSTD_DIRECT = "postgresql+asyncpg://u:p@10.200.2.2:5432/over"


@pytest.mark.parametrize("url,direct,pinned,per_transaction,ssl", [
    ("postgresql+asyncpg://u:p@ep-x-123.eu-central-1.aws.neon.tech/neondb", "", True, False, True),
    # PgBouncer transaction mode would hand a session SET to other clients, so
    # behind a pooler the pin is SET LOCAL in every transaction instead.
    ("postgresql+asyncpg://u:p@ep-x-123-pooler.eu-central-1.aws.neon.tech/neondb", "", False, True, True),
    ("postgresql+asyncpg://u:p@10.200.2.2:5432/over", "", True, False, False),
    # xhostd: DATABASE_URL equals DATABASE_URL_DIRECT where there is no pooler.
    ("postgresql+asyncpg://u:p@10.200.2.2:5432/over", _XHOSTD_DIRECT, True, False, False),
    # xhostd's pooler: DATABASE_URL on 6432, DATABASE_URL_DIRECT on 5432.
    ("postgresql+asyncpg://u:p@10.200.2.2:6432/over", _XHOSTD_DIRECT, False, True, False),
    ("sqlite+aiosqlite:///:memory:", "", False, False, False),
])
def test_app_search_path_is_pinned_only_on_direct_postgres(
        monkeypatch, url, direct, pinned, per_transaction, ssl):
    from sqlalchemy import create_engine

    monkeypatch.setattr(D.settings, "database_url_direct", direct)
    assert D.app_search_path_applies(url) is pinned
    args = D.app_db_connect_args(url)
    assert "server_settings" not in args  # a startup parameter did not survive Neon's endpoint
    assert ("ssl" in args) is ssl

    # The URL decides which listener goes in; any engine serves as the target.
    target = create_engine("sqlite://")
    connect_before = len(target.pool.dispatch.connect)
    D.install_app_search_path(target, url)
    assert (len(target.pool.dispatch.connect) > connect_before) is pinned
    assert bool(target.dispatch.begin) is per_transaction


# ── the console role cannot read an app table ───────────────────────────────

class _FakeConn:
    """The proof runs through append_store.readonly_txn: acquire, a READ ONLY
    transaction, SET LOCAL statement_timeout, then the query."""

    def __init__(self, rows):
        self._rows = rows

    def transaction(self, **_kw):
        class _Tx:
            async def __aenter__(_self):
                return _self

            async def __aexit__(_self, *a):
                return False

        return _Tx()

    async def execute(self, _sql):
        return None

    async def fetch(self, _sql):
        return self._rows

    async def fetchrow(self, _sql, *_args):
        return None  # role powers: not under test here


class _FakePool:
    def __init__(self, rows):
        self._rows = rows

    def acquire(self):
        rows = self._rows

        class _Acq:
            async def __aenter__(_self):
                return _FakeConn(rows)

            async def __aexit__(_self, *a):
                return False

        return _Acq()


def _console_can_read(monkeypatch, rows):
    async def fake_pool():
        return _FakePool(rows)
    monkeypatch.setattr(append_store, "get_readonly_pool", fake_pool)


def test_console_proof_refuses_anything_in_app(monkeypatch):
    _console_can_read(monkeypatch, [{"schema": "app", "name": "nl_query_log"}])
    with pytest.raises(RuntimeError, match="app.nl_query_log"):
        asyncio.run(M._prove_console_role_cannot_read_secrets(shared_db=True))


def test_console_proof_refuses_an_app_table_left_in_public(monkeypatch):
    _console_can_read(monkeypatch, [{"schema": "public", "name": "decision_analysis"}])
    with pytest.raises(RuntimeError, match="public.decision_analysis"):
        asyncio.run(M._prove_console_role_cannot_read_secrets(shared_db=True))


def test_console_proof_allows_a_data_schema_that_reuses_a_name(monkeypatch):
    """ocal.organizations is published data; it only shares a name."""
    _console_can_read(monkeypatch, [
        {"schema": "ocal", "name": "organizations"},
        {"schema": "public", "name": "append_shape_ff3176b1"},
    ])
    asyncio.run(M._prove_console_role_cannot_read_secrets(shared_db=True))


# ── the app engine really resolves to `app` ─────────────────────────────────

class _Result:
    def __init__(self, value):
        self._value = value

    def scalar(self):
        return self._value


class _Conn:
    def __init__(self, values):
        self._values = list(values)

    async def execute(self, *_args, **_kwargs):
        return _Result(self._values.pop(0))


class _Connect:
    def __init__(self, conn):
        self._conn = conn

    async def __aenter__(self):
        return self._conn

    async def __aexit__(self, *_exc):
        return False


class _Engine:
    def __init__(self, dialect, values):
        self.dialect = type("Dialect", (), {"name": dialect})()
        self._values = values
        self.connected = False

    def connect(self):
        self.connected = True
        return _Connect(_Conn(self._values))


def _engine(monkeypatch, dialect, values):
    fake = _Engine(dialect, values)
    monkeypatch.setattr(D, "engine", fake)
    return fake


def test_private_check_passes_when_names_resolve_to_app(monkeypatch):
    _engine(monkeypatch, "postgresql", ["app", []])
    asyncio.run(M._prove_app_tables_are_private(shared_db=True))


def test_private_check_stops_a_shared_db_whose_search_path_was_not_applied(monkeypatch):
    _engine(monkeypatch, "postgresql", ["public", []])
    with pytest.raises(RuntimeError, match="not 'app'"):
        asyncio.run(M._prove_app_tables_are_private(shared_db=True))


def test_private_check_stops_a_shared_db_with_app_tables_in_public(monkeypatch):
    _engine(monkeypatch, "postgresql", ["app", ["nl_query_log", "workers"]])
    with pytest.raises(RuntimeError, match="nl_query_log, workers"):
        asyncio.run(M._prove_app_tables_are_private(shared_db=True))


def test_private_check_only_logs_when_databases_are_separate(monkeypatch):
    _engine(monkeypatch, "postgresql", ["public", ["workers"]])
    asyncio.run(M._prove_app_tables_are_private(shared_db=False))


def test_private_check_skips_sqlite(monkeypatch):
    fake = _engine(monkeypatch, "sqlite", [])
    asyncio.run(M._prove_app_tables_are_private(shared_db=True))
    assert fake.connected is False


def test_private_check_does_not_block_boot_during_maintenance(monkeypatch):
    """A resync drops and rebuilds `app` while MAINTENANCE_MODE refuses writes;
    blocking boot then restarted the container and killed the resync."""
    monkeypatch.setattr(M.settings, "maintenance_mode", True)
    _engine(monkeypatch, "postgresql", ["public", []])
    asyncio.run(M._prove_app_tables_are_private(shared_db=True))


def test_private_check_still_blocks_a_shared_db_outside_maintenance(monkeypatch):
    monkeypatch.setattr(M.settings, "maintenance_mode", False)
    _engine(monkeypatch, "postgresql", ["public", []])
    with pytest.raises(RuntimeError):
        asyncio.run(M._prove_app_tables_are_private(shared_db=True))
