"""prices_query.chains() must not hold an APP-pool connection past its one read.

2026-12-19, production: 157 "app DB pool exhausted" warnings and 437 503s in
one hour, in bursts after each boot. A cold chains cache made every concurrent
prices request read tracked_datasets through the request's session. The session
then sat idle in transaction through the archive reads and the route's own
30-second price-history query. These tests pin the two fixes: the transaction
ends before the archive is read, and one caller rebuilds while the rest wait.
"""
import asyncio
import contextlib
import os

os.environ.setdefault("JWT_SECRET_KEY", "test")

from app.services import prices_query as pq  # noqa: E402


class _Result:
    def scalars(self):
        return self

    def all(self):
        return []


class _Session:
    """Just enough of an AsyncSession: counts reads and records the order of
    commit vs. archive access."""

    def __init__(self, events: list[str], *, dirty: bool = False):
        self.events = events
        self.new, self.dirty, self.deleted = (), ({object()} if dirty else ()), ()
        self._txn = False
        self.reads = 0

    async def execute(self, _stmt):
        self.reads += 1
        self._txn = True
        self.events.append("read")
        await asyncio.sleep(0.01)
        return _Result()

    def in_transaction(self):
        return self._txn

    async def commit(self):
        self._txn = False
        self.events.append("commit")


def _patch(monkeypatch, events):
    pq._cache.update(at=0.0, chains=None)

    @contextlib.asynccontextmanager
    async def txn():
        events.append("archive")
        yield None

    monkeypatch.setattr(pq.append_store, "readonly_txn", txn)
    monkeypatch.setattr(pq, "_schedule_indexes", lambda e: None)
    monkeypatch.setattr(pq, "_schedule_views", lambda e: None)


def test_chains_ends_the_read_transaction(monkeypatch):
    events: list[str] = []
    _patch(monkeypatch, events)
    db = _Session(events)
    asyncio.run(pq.chains(db))
    assert events[:2] == ["read", "commit"]
    assert not db.in_transaction()


def test_chains_leaves_pending_writes_alone(monkeypatch):
    events: list[str] = []
    _patch(monkeypatch, events)
    db = _Session(events, dirty=True)
    asyncio.run(pq.chains(db))
    assert "commit" not in events


def test_a_cold_cache_is_rebuilt_once(monkeypatch):
    events: list[str] = []
    _patch(monkeypatch, events)

    async def run():
        sessions = [_Session(events) for _ in range(8)]
        await asyncio.gather(*(pq.chains(s) for s in sessions))
        return sum(s.reads for s in sessions)

    assert asyncio.run(run()) == 1


def test_refresh_still_rebuilds(monkeypatch):
    events: list[str] = []
    _patch(monkeypatch, events)
    db = _Session(events)

    async def run():
        await pq.chains(db)
        await pq.chains(db)
        await pq.chains(db, refresh=True)

    asyncio.run(run())
    assert db.reads == 2
