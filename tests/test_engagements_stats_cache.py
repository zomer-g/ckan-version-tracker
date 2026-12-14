"""The engagements stats box: exact counts over millions of rows, cached.

On 2026-12-14 the uncached counts ran past their limit on every page view and
the page opened on an error."""
import asyncio
import os

os.environ.setdefault("JWT_SECRET_KEY", "test")

import pytest  # noqa: E402

from app.services import append_store, engagements  # noqa: E402


def _reset():
    engagements._stats.update(at=0.0, value=None, lock=None, loop=None)


def test_stats_are_computed_once_and_then_served_from_memory(monkeypatch):
    calls = {"n": 0}

    async def now():
        calls["n"] += 1
        return {"rows": 10}

    monkeypatch.setattr(engagements, "_stats_now", now)
    _reset()

    async def run():
        results = await asyncio.gather(*(engagements.stats() for _ in range(5)))
        assert all(r == {"rows": 10} for r in results)
        assert await engagements.stats() == {"rows": 10}

    asyncio.run(run())
    assert calls["n"] == 1


def test_a_busy_refresh_keeps_the_last_good_copy(monkeypatch):
    state = {"busy": False}

    async def now():
        if state["busy"]:
            raise append_store.PublicReadBusy("slow")
        return {"rows": 10}

    monkeypatch.setattr(engagements, "_stats_now", now)
    _reset()
    assert asyncio.run(engagements.stats()) == {"rows": 10}
    engagements.invalidate_cache()           # a load ran, or the TTL passed
    state["busy"] = True
    assert asyncio.run(engagements.stats()) == {"rows": 10}


def test_a_busy_first_computation_is_still_busy(monkeypatch):
    async def now():
        raise append_store.PublicReadBusy("slow")

    monkeypatch.setattr(engagements, "_stats_now", now)
    _reset()
    with pytest.raises(append_store.PublicReadBusy):
        asyncio.run(engagements.stats())
