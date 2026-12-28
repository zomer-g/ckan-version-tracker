"""The "total" beside a page of rows is counted once per state of the table."""
import asyncio
import re
from contextlib import asynccontextmanager

import pytest

from app.services import append_store


class _Db:
    """Counts the count(*)s, and how many connections are out at once."""

    def __init__(self):
        self.mark = {"oid": 1, "file": 1, "n_tup_ins": 10, "n_tup_upd": 0, "n_tup_del": 0}
        self.total, self.counts, self.out = 10, 0, 0
        self.gate: asyncio.Event | None = None
        self.fail: Exception | None = None

    @asynccontextmanager
    async def read(self, *_a):
        self.out += 1
        try:
            yield self
        finally:
            self.out -= 1

    async def fetchrow(self, sql, *a):
        return self.mark

    async def fetchval(self, sql, *a):
        assert re.match(r"SELECT count\(\*\)", sql)
        self.counts += 1
        if self.gate:
            await self.gate.wait()
        if self.fail:
            raise self.fail
        return self.total

    async def fetch(self, sql, *a):
        self.page_sql = sql
        return []


@pytest.fixture
def db(monkeypatch):
    d = _Db()

    async def columns(table, validity):
        return ["settlement", "first_seen"], True, set()

    async def none(*a, **k):
        return frozenset()

    async def meta(table):
        return []

    append_store._count_cache.clear()
    append_store._count_running.clear()
    monkeypatch.setattr(append_store, "public_read", d.read)
    monkeypatch.setattr(append_store, "_read_columns", columns)
    monkeypatch.setattr(append_store, "_key_columns", none)
    monkeypatch.setattr(append_store, "column_meta", meta)
    yield d
    append_store._count_cache.clear()


def test_pages_of_one_table_count_once(db):
    async def go():
        a = await append_store.query("append_x", limit=50)
        b = await append_store.query("append_x", limit=50, offset=50)
        return a["total"], b["total"]
    assert asyncio.run(go()) == (10, 10)
    assert db.counts == 1


@pytest.mark.parametrize("field", ["n_tup_ins", "n_tup_upd", "n_tup_del", "file", "oid"])
def test_any_change_to_the_table_counts_again(db, field):
    async def go():
        await append_store.query("append_x")
        db.mark = db.mark | {field: 99}
        db.total = 11
        return (await append_store.query("append_x"))["total"]
    assert asyncio.run(go()) == 11
    assert db.counts == 2


def test_each_filter_has_its_own_count(db):
    async def go():
        for f in ({}, {"settlement": "חדרה"}, {"settlement": "חיפה"}, {"settlement": "חדרה"}):
            await append_store.query("append_x", filters=f)
        await append_store.query("append_x", current=True)
        await append_store.query("append_y")
    asyncio.run(go())
    assert db.counts == 5


def test_datastore_search_shares_the_rule(db):
    async def go():
        for _ in range(2):
            r = await append_store.datastore_search("append_x", limit=5)
        assert r["total"] == 10
        assert (await append_store.datastore_search(
            "append_x", limit=5, include_total=False))["total"] is None
    asyncio.run(go())
    assert db.counts == 1


def test_simultaneous_requests_share_one_count_and_hold_one_connection(db):
    async def go():
        db.gate = asyncio.Event()
        ts = [asyncio.create_task(append_store.query("append_x")) for _ in range(5)]
        await asyncio.sleep(0.02)
        assert (db.counts, db.out) == (1, 1)
        ts[0].cancel()  # the visitor who started it leaves
        await asyncio.sleep(0)
        db.gate.set()
        return [(await t)["total"] for t in ts[1:]]
    assert asyncio.run(go()) == [10] * 4
    assert db.counts == 1


def test_a_failed_count_is_not_kept(db):
    async def go():
        db.fail = append_store.PublicReadBusy("slow")
        with pytest.raises(append_store.PublicReadBusy):
            await append_store.query("append_x")
        db.fail = None
        return (await append_store.query("append_x"))["total"]
    assert asyncio.run(go()) == 10
    assert not append_store._count_running


def test_unreadable_counters_mean_counting_as_before(db):
    db.mark = None

    async def go():
        for _ in range(2):
            await append_store.query("append_x")
    asyncio.run(go())
    assert db.counts == 2 and not append_store._count_cache


def test_the_cache_is_bounded(db, monkeypatch):
    monkeypatch.setattr(append_store, "_COUNT_MAX", 3)

    async def go():
        for i in range(6):
            await append_store.query(f"append_{i}")
    asyncio.run(go())
    assert len(append_store._count_cache) == 3


@pytest.mark.parametrize("sort,order,expected", [
    (None, "desc", 'ORDER BY "first_seen" DESC LIMIT'),
    (None, "asc", 'ORDER BY "first_seen" ASC LIMIT'),
    ("settlement", "desc", 'ORDER BY "settlement" DESC NULLS LAST LIMIT'),
])
def test_the_default_order_can_use_the_first_seen_index(db, sort, order, expected):
    """NULLS LAST on a NOT NULL column only rules its index out."""
    asyncio.run(append_store.query("append_x", sort=sort, order=order))
    assert expected in db.page_sql


@pytest.mark.parametrize("kw", [{"filters": {"settlement": "חדרה"}}, {"q": "חדרה"}])
def test_a_filtered_page_does_not_walk_the_first_seen_index(db, kw):
    """It read the whole register in first_seen order to find one gush."""
    asyncio.run(append_store.query("append_x", **kw))
    assert " WHERE " in db.page_sql
    assert 'ORDER BY "first_seen" DESC NULLS LAST LIMIT' in db.page_sql
