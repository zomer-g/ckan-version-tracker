"""After a deploy, boot work must not leave requests without an APP connection.

Right after each deploy the site answered 500 for a while: the APP pool (5 + 5)
ran out ("QueuePool limit of size 5 overflow 5 reached"). At boot a dozen
warm-ups started at once with the scheduler's jobs, beside the old container,
the reconnecting workers and the first visitors; they took the archive pool,
and what waited on it (the catalog build among them) held APP connections.

Pinned here:
- a pool that is full is a 503 with Retry-After, not a 500;
- background_session() takes at most app_db_background_slots connections at
  once, and does not deadlock when nested;
- the scheduler's jobs and the boot warm-ups go through it;
- the warm-ups run late and one at a time, and one failure does not stop them;
- a cold catalog build gives its connection back before the archive reads.
"""
import asyncio
import contextlib
import os
import uuid

os.environ.setdefault("JWT_SECRET_KEY", "test")

import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from sqlalchemy import select  # noqa: E402
from sqlalchemy.exc import TimeoutError as PoolTimeout  # noqa: E402
from sqlalchemy.ext.asyncio import (  # noqa: E402
    AsyncSession, async_sessionmaker, create_async_engine,
)
from sqlalchemy.pool import AsyncAdaptedQueuePool  # noqa: E402

from app import database  # noqa: E402
from app.database import Base  # noqa: E402
from app.models.organization import Organization  # noqa: E402
from app.models.tag import Tag, dataset_tags  # noqa: E402
from app.models.tracked_dataset import TrackedDataset  # noqa: E402
from app.models.version_index import VersionIndex  # noqa: E402
from app.services import boot_warmup  # noqa: E402

# ── a full pool is a 503 ─────────────────────────────────────────────────────


def test_a_full_app_pool_is_a_503_with_retry_after():
    from app.main import app

    path = f"/__test_pool_busy_{uuid.uuid4().hex[:8]}"

    @app.get(path)
    async def _busy():
        raise PoolTimeout("QueuePool limit of size 5 overflow 5 reached, "
                          "connection timed out, timeout 10.00")

    try:
        r = TestClient(app, raise_server_exceptions=False).get(path)
    finally:
        app.router.routes[:] = [rt for rt in app.router.routes
                                if getattr(rt, "path", None) != path]
    assert r.status_code == 503
    assert r.headers.get("retry-after") == "5"
    assert "QueuePool" not in r.text


def test_the_pool_waits_less_than_sqlalchemys_30_seconds():
    assert database.engine.pool.timeout() < 30


# ── background work's share of the pool ──────────────────────────────────────


class _FakeSession:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


def _counting_factory(state):
    @contextlib.asynccontextmanager
    async def factory():
        state["open"] += 1
        state["peak"] = max(state["peak"], state["open"])
        try:
            yield _FakeSession()
        finally:
            state["open"] -= 1
    return factory


def test_background_sessions_never_take_more_than_their_slots(monkeypatch):
    state = {"open": 0, "peak": 0}
    monkeypatch.setattr(database, "async_session", _counting_factory(state))
    monkeypatch.setattr(database.settings, "app_db_background_slots", 2)
    monkeypatch.setattr(database, "_background_slots", None)

    async def job():
        async with database.background_session():
            await asyncio.sleep(0.01)

    async def run():
        await asyncio.gather(*(job() for _ in range(10)))

    asyncio.run(run())
    assert state["peak"] == 2
    assert state["open"] == 0


def test_a_nested_background_session_does_not_wait_for_a_second_slot(monkeypatch):
    """A job holding the only slot calls a service that opens its own: with a
    plain semaphore that would wait forever."""
    state = {"open": 0, "peak": 0}
    monkeypatch.setattr(database, "async_session", _counting_factory(state))
    monkeypatch.setattr(database.settings, "app_db_background_slots", 1)
    monkeypatch.setattr(database, "_background_slots", None)

    async def run():
        async with database.background_session():
            async with database.background_session():
                return "done"

    assert asyncio.run(asyncio.wait_for(run(), timeout=2)) == "done"
    assert state["open"] == 0


def test_the_scheduler_and_the_warmups_use_background_sessions():
    import inspect

    from app.api import analysis, geo_layers
    from app.services import cbs_neon, history_query, mmm_activate
    from app.worker import scheduler

    sched = inspect.getsource(scheduler)
    assert "async_session()" not in sched and "background_session()" in sched
    for fn in (geo_layers._refresh_in_background, analysis.warm_subdivided,
               history_query.refresh_cold_tables, mmm_activate.activate_mmm_archive_if_needed,
               cbs_neon.backfill_if_empty):
        src = inspect.getsource(fn)
        assert "background_session()" in src and "async_session()" not in src, fn.__name__


# ── the boot warm-ups ────────────────────────────────────────────────────────


def test_warmups_wait_then_run_one_at_a_time_and_survive_a_failure(monkeypatch):
    log = []
    slept = []
    real_sleep = asyncio.sleep

    async def fake_sleep(s):
        slept.append(s)
        await real_sleep(0)

    monkeypatch.setattr(boot_warmup.asyncio, "sleep", fake_sleep)
    running = {"n": 0, "peak": 0}

    def step(name, fail=False):
        async def go():
            running["n"] += 1
            running["peak"] = max(running["peak"], running["n"])
            log.append(name)
            await real_sleep(0.005)
            running["n"] -= 1
            if fail:
                raise RuntimeError("boom")
        return name, go

    done = asyncio.run(boot_warmup.run_staggered(
        [step("a"), step("b", fail=True), step("c")], delay_s=20))
    assert slept == [20]
    assert log == ["a", "b", "c"]
    assert done == ["a", "c"]
    assert running["peak"] == 1


def test_no_warmup_coroutine_exists_before_its_turn():
    """Cancelled at shutdown during the delay: nothing was created, so nothing
    is left 'never awaited'."""
    made = []

    def step(name):
        def make():
            made.append(name)
            return asyncio.sleep(0)
        return name, make

    async def run():
        t = asyncio.ensure_future(boot_warmup.run_staggered([step("a")], delay_s=10))
        await asyncio.sleep(0.01)
        t.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t

    asyncio.run(run())
    assert made == []


def test_lifespan_hands_the_heavy_warmups_to_run_staggered():
    import inspect

    from app import main

    src = inspect.getsource(main.lifespan)
    assert "boot_warmup.run_staggered" in src
    for name in ("_geo_layers.prime()", "_crime_index.warm()", "_analysis.warm_subdivided()",
                 "_nr.warm()", "union_views.ensure_views_safely()",
                 "current_views.ensure_views_safely()"):
        assert f"_spawn({name})" not in src, name
    # The stored police figures are the exception: /api/crime is 503 without them.
    assert "_spawn(_police_refresh.boot_stored())" in src


# ── the catalog build gives its connection back ──────────────────────────────

_TABLES = [Organization.__table__, TrackedDataset.__table__, Tag.__table__,
           dataset_tags, VersionIndex.__table__]


def test_a_cold_catalog_build_does_not_hold_a_connection_over_the_archive(tmp_path, monkeypatch):
    from app.services import data_catalog

    async def run():
        engine = create_async_engine(
            f"sqlite+aiosqlite:///{tmp_path / 'cat.db'}",
            poolclass=AsyncAdaptedQueuePool, pool_size=1, max_overflow=0, pool_timeout=1)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all, tables=_TABLES)
            Session = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
            async with Session() as db:
                db.add(TrackedDataset(
                    id=uuid.uuid4(), ckan_id="x", ckan_name="x", title="x",
                    poll_interval=3600, is_active=True, status="active"))
                await db.commit()

            seen = {}

            async def slow_archive_read():
                # Another request, while the catalog waits on the archive.
                seen["checked_out"] = engine.pool.checkedout()
                async with Session() as other:
                    seen["other"] = (await other.execute(select(TrackedDataset.id))).first()
                return {}

            async def empty(*_a, **_k):
                return []

            async def empty_map(*_a, **_k):
                return {}

            monkeypatch.setattr(data_catalog.append_store, "list_public_tables", slow_archive_read)
            monkeypatch.setattr(data_catalog.append_store, "public_table_columns", empty_map)
            monkeypatch.setattr(data_catalog.column_aliases, "load_map", empty_map)
            monkeypatch.setattr(data_catalog.current_views, "ensure_views_safely", empty)
            for fn in ("_index_records", "_odata_records", "_ocal_records",
                       "_over_index_records", "_osm_records", "_knesset_records"):
                monkeypatch.setattr(data_catalog, fn, empty)

            async with Session() as db:
                await data_catalog.build_catalog(db, use_cache=False)
            assert seen["checked_out"] == 0
            assert seen["other"] is not None
        finally:
            await engine.dispose()

    asyncio.run(run())


def test_a_catalog_build_inside_the_callers_transaction_leaves_it_alone(monkeypatch):
    """A caller that had its own transaction open (maybe with flushed writes)
    is not committed by the catalog."""
    from app.services import data_catalog

    class _Db(AsyncSession):
        def __init__(self):  # noqa: D401 — no engine needed
            pass

        def in_transaction(self):
            return True

        async def execute(self, *_a, **_k):
            class _R:
                def scalars(self):
                    return self

                def all(self):
                    return []
            return _R()

        async def commit(self):
            raise AssertionError("committed the caller's transaction")

    async def empty(*_a, **_k):
        return []

    async def empty_map(*_a, **_k):
        return {}

    monkeypatch.setattr(data_catalog.append_store, "list_public_tables", empty_map)
    monkeypatch.setattr(data_catalog.append_store, "public_table_columns", empty_map)
    monkeypatch.setattr(data_catalog.column_aliases, "load_map", empty_map)
    monkeypatch.setattr(data_catalog.current_views, "ensure_views_safely", empty)
    for fn in ("_index_records", "_odata_records", "_ocal_records",
               "_over_index_records", "_osm_records", "_knesset_records"):
        monkeypatch.setattr(data_catalog, fn, empty)
    assert asyncio.run(data_catalog.build_catalog(_Db(), use_cache=False)) == []
