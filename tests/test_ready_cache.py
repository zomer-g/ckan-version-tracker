"""is_ready() keeps a True for a minute and never keeps a False
(deals_query / nadlan_query: the readiness probe ran on every request)."""
import pytest

from app.services import deals_query, nadlan_query


@pytest.mark.asyncio
@pytest.mark.parametrize("mod", [deals_query, nadlan_query])
async def test_true_is_kept_false_is_not(monkeypatch, mod):
    calls = []
    answers = iter([[], [{"x": 1}], [{"x": 1}]])

    async def fake_fetch(sql, *a, **k):
        calls.append(sql)
        return next(answers)

    async def fake_src():
        return ("public", "t")

    monkeypatch.setattr(mod, "_fetch", fake_fetch)
    if mod is deals_query:
        monkeypatch.setattr(mod, "_src", fake_src)
    mod._ready_at[0] = 0.0
    assert await mod.is_ready() is False      # empty: not kept
    assert await mod.is_ready() is True       # asked again at once
    assert await mod.is_ready() is True       # from the cache
    assert len(calls) == 2
    mod._ready_at[0] = 0.0
