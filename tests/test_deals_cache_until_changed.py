"""The register's whole-table aggregates are recomputed only when it changed.

They used to be recomputed every hour whether or not a row had arrived, and
the register was the database's biggest disk reader for it (2026-12-21)."""
import asyncio

import pytest

from app.services import deals_query


@pytest.fixture(autouse=True)
def _clean():
    deals_query.invalidate_cache()
    yield
    deals_query.invalidate_cache()


@pytest.fixture
def counters(monkeypatch):
    """The register's insert counter, as pg_stat_user_tables would report it."""
    state = {"ins": 100, "reads": 0}

    async def src():
        return ("public", "append_taxes_nadlan_full_x")

    async def fetch(sql, *args, timeout_ms=0):
        assert "pg_stat_user_tables" in sql
        state["reads"] += 1
        return [{"n_tup_ins": state["ins"], "n_tup_upd": 0, "n_tup_del": 0}]

    monkeypatch.setattr(deals_query, "_src", src)
    monkeypatch.setattr(deals_query, "_fetch", fetch)
    return state


def _producer():
    calls = []

    async def produce():
        calls.append(1)
        return [len(calls)]
    return produce, calls


def _expire(key):
    t, v = deals_query._cache[key]
    deals_query._cache[key] = (t - deals_query._TTL_SECONDS - 1, v)
    deals_query._mark[0] -= deals_query._MARK_TTL_S + 1


def test_an_unchanged_register_renews_the_value_instead_of_recomputing(counters):
    produce, calls = _producer()
    run = lambda: asyncio.run(deals_query._cached("stats", produce, until_changed=True))  # noqa: E731
    assert run() == [1]
    for _ in range(3):
        _expire("stats")
        assert run() == [1]
    assert len(calls) == 1


def test_new_rows_recompute_at_the_next_expiry(counters):
    produce, calls = _producer()
    run = lambda: asyncio.run(deals_query._cached("stats", produce, until_changed=True))  # noqa: E731
    assert run() == [1]
    counters["ins"] += 5
    assert run() == [1]          # still fresh: nothing is checked before the hour
    _expire("stats")
    assert run() == [2]
    assert len(calls) == 2


def test_unreadable_counters_fall_back_to_the_hourly_recompute(monkeypatch):
    async def broken():
        raise RuntimeError("no connection")

    monkeypatch.setattr(deals_query, "_src", broken)
    produce, calls = _producer()
    run = lambda: asyncio.run(deals_query._cached("natures", produce, until_changed=True))  # noqa: E731
    assert run() == [1]
    _expire("natures")
    assert run() == [2]


def test_keys_without_the_flag_keep_the_hourly_recompute(counters):
    produce, calls = _producer()
    run = lambda: asyncio.run(deals_query._cached("areas:x", produce))  # noqa: E731
    assert run() == [1]
    _expire("areas:x")
    assert run() == [2]
    assert counters["reads"] == 0   # and they never read the counters


def test_the_counters_are_read_at_most_once_a_minute(counters):
    for key in ("stats", "settlements", "natures"):
        produce, _ = _producer()
        asyncio.run(deals_query._cached(key, produce, until_changed=True))
    assert counters["reads"] == 1


def test_the_register_aggregates_are_cached_until_changed():
    import inspect
    src = inspect.getsource(deals_query)
    assert '_cached("settlements", produce, back_off=True, until_changed=True)' in src
    for key in ("stats", "natures"):
        assert f'_cached("{key}", _{key}, back_off=True, until_changed=True,' in src
