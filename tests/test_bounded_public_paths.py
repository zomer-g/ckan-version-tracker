"""Public request paths that wait on something slow are bounded in time.

The stability audit (2026-11-29) found two ways a handful of visitors could take
the whole site down:

* the public LLM calls ran on the SDK defaults (600s timeout, 2 retries) while
  the request held a pooled DB connection, so ten slow answers exhausted the pool;
* archive reads (rows page, datastore_search, CSV) borrowed from the 5-connection
  WRITE pool with no statement_timeout and no acquire timeout, so five heavy
  searches stalled the worker's pushes.
"""
import asyncio
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
os.environ.setdefault("JWT_SECRET_KEY", "test")

import asyncpg  # noqa: E402
import pytest  # noqa: E402

from app.config import settings  # noqa: E402
from app.services import append_store, llm_clients  # noqa: E402


# ── LLM clients ──────────────────────────────────────────────────────────────
def test_llm_clients_do_not_use_sdk_defaults(monkeypatch):
    monkeypatch.setattr(settings, "anthropic_api_key", "k")
    monkeypatch.setattr(settings, "deepseek_api_key", "k")
    a = llm_clients.anthropic_client()
    d = llm_clients.deepseek_client()
    for c in (a, d):
        assert c.max_retries == settings.llm_max_retries <= 1
        t = c.timeout
        seconds = getattr(t, "read", t)
        assert seconds is not None and float(seconds) <= settings.llm_request_timeout_s


def test_deadline_cuts_a_hung_call(monkeypatch):
    monkeypatch.setattr(settings, "llm_call_deadline_s", 0.05)

    async def hang():
        await asyncio.sleep(10)

    with pytest.raises(asyncio.TimeoutError):
        asyncio.run(llm_clients.deadline(hang()))


# ── public archive reads ─────────────────────────────────────────────────────
class _Txn:
    def __init__(self, log):
        self.log = log

    async def __aenter__(self):
        self.log.append("begin")

    async def __aexit__(self, *exc):
        self.log.append("end")
        return False


class _Conn:
    def __init__(self, log, fail=None):
        self.log, self.fail = log, fail
        self.readonly = None

    def transaction(self, readonly=False):
        self.readonly = readonly
        return _Txn(self.log)

    async def execute(self, sql):
        self.log.append(sql)

    async def fetchval(self, sql, *a):
        if self.fail:
            raise self.fail
        return 1


class _Pool:
    def __init__(self, conn=None, acquire_error=None):
        self.conn, self.acquire_error = conn, acquire_error
        self.acquire_timeout = "unset"
        self.released = False

    def acquire(self, timeout=None):
        self.acquire_timeout = timeout
        pool = self

        class _Ctx:
            async def __aenter__(self):
                if pool.acquire_error:
                    raise pool.acquire_error
                return pool.conn

            async def __aexit__(self, *exc):
                pool.released = True
                return False
        return _Ctx()


def _use(monkeypatch, pool, *, readonly_url=""):
    monkeypatch.setattr(settings, "append_readonly_database_url", readonly_url)
    picked = {}

    async def rw():
        picked["pool"] = "write"
        return pool

    async def ro():
        picked["pool"] = "readonly"
        return pool

    monkeypatch.setattr(append_store, "get_pool", rw)
    monkeypatch.setattr(append_store, "get_readonly_pool", ro)
    return picked


def test_public_read_uses_the_readonly_pool_with_a_timeout(monkeypatch):
    log = []
    conn = _Conn(log)
    pool = _Pool(conn)
    picked = _use(monkeypatch, pool, readonly_url="postgresql://ro@h/db")

    async def go():
        async with append_store.public_read() as c:
            return await c.fetchval("SELECT 1")

    assert asyncio.run(go()) == 1
    assert picked["pool"] == "readonly"
    assert pool.acquire_timeout == append_store.PUBLIC_READ_ACQUIRE_S
    assert conn.readonly is True
    assert f"SET LOCAL statement_timeout = '{append_store.PUBLIC_READ_TIMEOUT}'" in log
    assert pool.released


def test_public_read_without_readonly_role_stays_read_only(monkeypatch):
    log = []
    conn = _Conn(log)
    pool = _Pool(conn)
    picked = _use(monkeypatch, pool)

    async def go():
        async with append_store.public_read():
            pass

    asyncio.run(go())
    assert picked["pool"] == "write"
    assert conn.readonly is True
    assert any("statement_timeout" in x for x in log)


def test_a_full_pool_is_busy_not_a_hang(monkeypatch):
    pool = _Pool(acquire_error=asyncio.TimeoutError())
    _use(monkeypatch, pool)

    async def go():
        async with append_store.public_read():
            pass

    with pytest.raises(append_store.PublicReadBusy):
        asyncio.run(go())


def test_a_query_past_its_timeout_is_busy_and_releases(monkeypatch):
    conn = _Conn([], fail=asyncpg.exceptions.QueryCanceledError("canceling statement"))
    pool = _Pool(conn)
    _use(monkeypatch, pool)

    async def go():
        async with append_store.public_read() as c:
            await c.fetchval("SELECT count(*) FROM big")

    with pytest.raises(append_store.PublicReadBusy):
        asyncio.run(go())
    assert pool.released


def test_busy_answers_503_with_retry_after():
    from app.main import _public_read_busy

    resp = asyncio.run(_public_read_busy(None, append_store.PublicReadBusy("x")))
    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "30"
