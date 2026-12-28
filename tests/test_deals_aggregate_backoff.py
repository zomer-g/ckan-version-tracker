"""The whole-table aggregates of the deals register back off after a failure.

A settlements() that ran past its timeout used to cache nothing, so every next
search with a settlement ran the full read again (2026-12-20)."""
import asyncio

import pytest

from app.services import deals_query


@pytest.fixture(autouse=True)
def _clean():
    deals_query.invalidate_cache()
    yield
    deals_query.invalidate_cache()


def _producer(results):
    calls = []

    async def produce():
        calls.append(1)
        r = results[min(len(calls), len(results)) - 1]
        if isinstance(r, Exception):
            raise r
        return r
    return produce, calls


def test_a_failure_is_not_retried_inside_the_window():
    produce, calls = _producer([TimeoutError("statement timeout")])
    with pytest.raises(TimeoutError):
        asyncio.run(deals_query._cached("settlements", produce, back_off=True))
    for _ in range(3):
        with pytest.raises(deals_query.AggregateUnavailable):
            asyncio.run(deals_query._cached("settlements", produce, back_off=True))
    assert len(calls) == 1


def test_it_is_retried_once_the_window_passes(monkeypatch):
    produce, calls = _producer([TimeoutError("statement timeout"), ["ok"]])
    with pytest.raises(TimeoutError):
        asyncio.run(deals_query._cached("natures", produce, back_off=True))
    key_failed = deals_query._failed_at["natures"]
    monkeypatch.setitem(deals_query._failed_at, "natures",
                        key_failed - deals_query._RETRY_AFTER_S - 1)
    assert asyncio.run(deals_query._cached("natures", produce, back_off=True)) == ["ok"]
    assert len(calls) == 2
    assert "natures" not in deals_query._failed_at


def test_a_failed_refresh_serves_the_previous_value():
    produce, calls = _producer([["old"], TimeoutError("statement timeout")])
    assert asyncio.run(deals_query._cached("stats", produce, back_off=True)) == ["old"]
    t, v = deals_query._cache["stats"]
    deals_query._cache["stats"] = (t - deals_query._TTL_SECONDS - 1, v)  # expired
    assert asyncio.run(deals_query._cached("stats", produce, back_off=True)) == ["old"]
    assert asyncio.run(deals_query._cached("stats", produce, back_off=True)) == ["old"]
    assert len(calls) == 2  # the refresh was tried once, not on every call


def test_without_back_off_a_failure_is_retried_as_before():
    produce, calls = _producer([TimeoutError("x"), ["ok"]])
    with pytest.raises(TimeoutError):
        asyncio.run(deals_query._cached("area:x", produce))
    assert asyncio.run(deals_query._cached("area:x", produce)) == ["ok"]
    assert len(calls) == 2


def test_the_pick_lists_and_stats_back_off():
    import inspect
    src = inspect.getsource(deals_query)
    assert '_cached("settlements", produce, back_off=True, until_changed=True)' in src
    for key in ("stats", "natures"):
        assert f'_cached("{key}", _{key}, back_off=True, until_changed=True,' in src


def test_notes_stay_quiet_while_backing_off(monkeypatch, caplog):
    from app.services import deals_notes

    async def unavailable():
        raise deals_query.AggregateUnavailable("settlements")

    monkeypatch.setattr(deals_query, "settlements", unavailable)
    with caplog.at_level("WARNING"):
        assert asyncio.run(deals_notes.for_filters({"settlement": "חיפה"})) == []
    assert not caplog.records
