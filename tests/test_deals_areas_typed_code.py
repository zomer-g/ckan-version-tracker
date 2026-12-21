"""The settlement code reaches the neighbourhood/stat-area queries as an int.

Bare, asyncpg typed $1 as numeric (from the stat-area comparison), and
``settlement_id = $1`` on govmap_deals became integer = numeric: no index, a
read of the whole table per /api/deals/areas call (2026-12-21)."""
import asyncio
import re

import pytest

from app.services import deals_query


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    deals_query.invalidate_cache()
    sqls = []

    async def fetch(sql, *args, **kw):
        sqls.append(sql)
        return []

    async def code(_):
        return 1083

    async def has_govmap():
        return True

    monkeypatch.setattr(deals_query, "_fetch", fetch)
    monkeypatch.setattr(deals_query, "_settlement_code", code)
    monkeypatch.setattr(deals_query, "_has_govmap_deals", has_govmap)
    yield sqls
    deals_query.invalidate_cache()


def _bare_code_uses(sql):
    # every $1 that is not cast to int right away
    return re.findall(r"\$1(?!::int)(?![0-9])", sql)


def test_areas_types_the_code_everywhere(_clean):
    asyncio.run(deals_query.areas("תפרח"))
    assert len(_clean) == 2
    for sql in _clean:
        assert "$1" in sql
        assert _bare_code_uses(sql) == []
    assert any("settlement_id = $1::int" in s for s in _clean)


def test_resolve_area_types_the_code_with_both_filters(_clean):
    asyncio.run(deals_query.resolve_area("חיפה", "הדר", 113))
    (sql,) = _clean
    assert _bare_code_uses(sql) == []
    assert "settlement_id = $1::int" in sql
    assert '::numeric = $1::int' in sql


def test_areas_backs_off_after_a_failure(monkeypatch):
    calls = []

    async def fetch(sql, *args, **kw):
        calls.append(sql)
        raise deals_query.append_store.PublicReadBusy("ran past its time limit")

    monkeypatch.setattr(deals_query, "_fetch", fetch)
    with pytest.raises(deals_query.append_store.PublicReadBusy):
        asyncio.run(deals_query.areas("תפרח"))
    n = len(calls)
    with pytest.raises(deals_query.AggregateUnavailable):
        asyncio.run(deals_query.areas("תפרח"))
    assert len(calls) == n


def test_backing_off_answers_503_like_a_timeout():
    assert issubclass(deals_query.AggregateUnavailable, deals_query.append_store.PublicReadBusy)
