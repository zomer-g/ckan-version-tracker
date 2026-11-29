"""High findings of the 2026-11-29 stability audit: caps and ceilings.

* a version ZIP member is fetched with a per-file byte cap, so one huge file
  cannot load into the single process's memory;
* the app engine carries server-side statement / idle-in-transaction timeouts,
  delivered the same way as its search_path (session SET or per-transaction
  SET LOCAL behind a pooler).
"""
import asyncio
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
os.environ.setdefault("JWT_SECRET_KEY", "test")

import httpx  # noqa: E402
import pytest  # noqa: E402

from app import database  # noqa: E402
from app.api import versions  # noqa: E402
from app.config import settings  # noqa: E402


def _client(body: bytes, *, declare: bool = True):
    def handler(request):
        headers = {"content-length": str(len(body))} if declare else {}
        return httpx.Response(200, content=body, headers=headers)
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def test_capped_get_returns_a_small_body():
    async def go():
        async with _client(b"x" * 10) as c:
            return await versions._get_capped(c, "http://h/f", 100)
    assert asyncio.run(go()) == b"x" * 10


def test_capped_get_refuses_a_declared_large_body():
    async def go():
        async with _client(b"x" * 200) as c:
            await versions._get_capped(c, "http://h/f", 100)
    with pytest.raises(versions._TooBig):
        asyncio.run(go())


def test_capped_get_refuses_an_undeclared_large_body():
    async def go():
        async with _client(b"x" * 200, declare=False) as c:
            await versions._get_capped(c, "http://h/f", 100)
    with pytest.raises(versions._TooBig):
        asyncio.run(go())


class _Engine:
    """Records which SQLAlchemy events the installer hooks."""


def _hooks(monkeypatch, url):
    seen = []

    def listens_for(target, name):
        def deco(fn):
            seen.append((name, fn))
            return fn
        return deco

    monkeypatch.setattr(database.event, "listens_for", listens_for)
    database.install_app_timeouts(_Engine(), url)
    return seen


def test_timeouts_are_per_transaction_behind_a_pooler(monkeypatch):
    monkeypatch.setattr(settings, "app_statement_timeout_ms", 120_000)
    monkeypatch.setattr(settings, "app_idle_in_transaction_timeout_ms", 600_000)
    monkeypatch.setattr(database, "app_search_path_applies", lambda url: False)
    seen = _hooks(monkeypatch, "postgresql+asyncpg://u@pooler:6432/db")
    assert [n for n, _ in seen] == ["begin"]

    sql = []

    class _Conn:
        def exec_driver_sql(self, s):
            sql.append(s)

    seen[0][1](_Conn())
    assert sql == ["SET LOCAL statement_timeout = 120000",
                   "SET LOCAL idle_in_transaction_session_timeout = 600000"]


def test_timeouts_are_session_settings_on_a_direct_connection(monkeypatch):
    monkeypatch.setattr(settings, "app_statement_timeout_ms", 5000)
    monkeypatch.setattr(settings, "app_idle_in_transaction_timeout_ms", 0)
    monkeypatch.setattr(database, "app_search_path_applies", lambda url: True)
    seen = _hooks(monkeypatch, "postgresql+asyncpg://u@db:5432/db")
    assert [n for n, _ in seen] == ["connect"]

    sql = []

    class _Cur:
        def execute(self, s):
            sql.append(s)

        def close(self):
            pass

    class _Dbapi:
        autocommit = False

        def cursor(self):
            return _Cur()

    seen[0][1](_Dbapi(), None)
    assert sql == ["SET SESSION statement_timeout = 5000"]


def test_no_timeouts_for_sqlite(monkeypatch):
    assert _hooks(monkeypatch, "sqlite+aiosqlite://") == []
