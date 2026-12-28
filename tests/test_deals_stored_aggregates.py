"""A restart must not take the deals page's counters down.

After every deploy the first /api/deals/stats ran a whole-table read beside the
boot warm-ups, passed its 25s, and the back-off answered 503 for the next ten
minutes (2026-12-28). The last result is now kept in the app database."""
import asyncio

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from app.config import settings
from app.services import append_store, deals_query, stored_aggregates
from app.services.append_store import PublicReadBusy

STATS_ROW = {"deals": 3_216_847, "first_deal": "19980101", "last_deal": "20261220",
             "settlements": 1300, "parcels": 700_000, "natures": 50, "scraped_at": "2026-12-26"}


@pytest.fixture
def world(monkeypatch):
    """The register (its write counter, and whether a full read finishes) and
    a real app database that outlives a "restart"."""
    import app.database as D
    from app.models.stored_aggregate import StoredAggregate

    state = {"ins": 100, "slow": False, "reads": [], "deals": STATS_ROW["deals"]}
    engine = create_async_engine("sqlite+aiosqlite://", poolclass=StaticPool)

    async def create():
        async with engine.begin() as conn:
            await conn.run_sync(StoredAggregate.__table__.create)

    async def src():
        return ("public", "append_taxes_nadlan_full_x_fd06f5ae")

    async def fetch(sql, *args, timeout_ms=0):
        if "pg_stat_user_tables" in sql:
            return [{"n_tup_ins": state["ins"], "n_tup_upd": 0, "n_tup_del": 0}]
        state["reads"].append(timeout_ms)
        if state["slow"]:
            raise PublicReadBusy("deals query ran past its time limit")
        if "AS parcels" in sql:
            return [STATS_ROW | {"deals": state["deals"]}]
        return [{"nature": "דירה בבית קומות", "deals": 5, "median_amount": 1_000_000,
                 "pct_no_area": 1, "pct_no_rooms": 2}]

    monkeypatch.setattr(D, "async_session", async_sessionmaker(engine, expire_on_commit=False))
    monkeypatch.setattr(append_store, "is_configured", lambda: True)
    monkeypatch.setattr(type(settings), "writers_enabled", property(lambda self: True))
    monkeypatch.setattr(deals_query, "_src", src)
    monkeypatch.setattr(deals_query, "_fetch", fetch)
    monkeypatch.setattr(deals_query, "_locks", {})
    deals_query.invalidate_cache()
    state["create"] = create
    yield state
    deals_query.invalidate_cache()


def _restart(world, **changes):
    """A new process: every module cache empty, the databases as they were."""
    deals_query.invalidate_cache()
    world["reads"].clear()
    world.update(changes)


def test_after_a_restart_the_counters_come_from_the_stored_result(world):
    async def go():
        await world["create"]()
        before = await deals_query.stats()
        natures = await deals_query.natures()
        _restart(world, slow=True)     # the database is busy with the boot
        assert await deals_query.stats() == before
        assert await deals_query.natures() == natures
        await deals_query.warm_aggregates()
        assert world["reads"] == []    # an unchanged register is not read at all
    asyncio.run(go())


def test_a_register_that_changed_is_served_stale_then_refreshed(world):
    async def go():
        await world["create"]()
        await deals_query.stats()
        _restart(world, ins=105, deals=9_999_999)
        assert (await deals_query.stats())["deals"] == STATS_ROW["deals"]
        assert world["reads"] == []    # no visitor waited on the read
        await deals_query.warm_aggregates()
        assert (await deals_query.stats())["deals"] == 9_999_999
        _restart(world, slow=True)
        assert (await deals_query.stats())["deals"] == 9_999_999
    asyncio.run(go())


def test_the_warm_up_ends_a_back_off_and_runs_past_the_request_limit(world):
    """The very first start with this table: nothing stored yet."""
    async def go():
        await world["create"]()
        world["slow"] = True
        with pytest.raises(PublicReadBusy):
            await deals_query.stats()
        world["slow"] = False
        with pytest.raises(deals_query.AggregateUnavailable):
            await deals_query.stats()
        world["reads"].clear()
        await deals_query.warm_aggregates()
        assert (await deals_query.stats())["deals"] == STATS_ROW["deals"]
        assert world["reads"] == [deals_query._BACKGROUND_TIMEOUT_MS] * 2
    asyncio.run(go())


def test_a_failed_warm_up_keeps_serving_the_stored_value(world):
    async def go():
        await world["create"]()
        before = await deals_query.stats()
        _restart(world, ins=105, slow=True)
        await deals_query.warm_aggregates()      # does not raise
        assert await deals_query.stats() == before
    asyncio.run(go())


def test_a_value_of_an_older_shape_is_ignored(world, monkeypatch):
    async def go():
        await world["create"]()
        await deals_query.stats()
        _restart(world, deals=7)
        monkeypatch.setattr(deals_query, "_STORED_SHAPE", deals_query._STORED_SHAPE + 1)
        assert (await deals_query.stats())["deals"] == 7
    asyncio.run(go())


def test_without_the_table_the_aggregate_is_computed_as_before(world):
    async def go():                              # create() never ran
        assert (await deals_query.stats())["deals"] == STATS_ROW["deals"]
    asyncio.run(go())


def test_an_instance_that_may_not_write_does_not_save(world, monkeypatch):
    async def go():
        await world["create"]()
        monkeypatch.setattr(type(settings), "writers_enabled", property(lambda self: False))
        await deals_query.stats()
        assert await stored_aggregates.load(deals_query._stored_key("stats")) is None
    asyncio.run(go())


def test_the_warm_up_is_one_of_the_staggered_boot_steps():
    import inspect

    import app.main as M
    src = inspect.getsource(M.lifespan)
    # Before the crime index: a new police edition can take many minutes.
    assert src.index("_deals_query.warm_aggregates") < src.index("_crime_index.warm")
