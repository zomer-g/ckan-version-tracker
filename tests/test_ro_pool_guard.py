"""The five-connection read-only pool cannot be taken by one caller.

Every public read shares it (tiles, consoles, MCP run_sql, the Looker
connector, the registers, the CSV exports). Before this guard one Google
account sending a few parallel MCP ``SELECT pg_sleep(19)`` calls, or one
address opening five slow CSV downloads, stalled every public read on the
site: MCP JWT users had no limit at all, acquire() waited forever, and the
exports and the connector had no cap of their own.
"""
import asyncio
import json
import os
import sys
import uuid
from types import SimpleNamespace

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
os.environ.setdefault("JWT_SECRET_KEY", "test")

import pytest  # noqa: E402
from starlette.requests import Request  # noqa: E402

from app.mcp import auth as mcp_auth  # noqa: E402
from app.services import append_store  # noqa: E402


# ── MCP: per-user rate limit and running cap for Google (JWT) users ─────────

class _Db:
    def __init__(self, user):
        self.user = user

    async def execute(self, _stmt):
        return SimpleNamespace(scalar_one_or_none=lambda: self.user)


def _request(body, *, slots=True, path="/data/mcp"):
    raw = json.dumps(body).encode()
    scope = {"type": "http", "method": "POST", "path": path, "query_string": b"",
             "headers": [(b"authorization", b"Bearer t"), (b"host", b"over.org.il"),
                         (b"content-type", b"application/json")],
             "scheme": "https", "server": ("over.org.il", 443)}
    if slots:
        scope["state"] = {mcp_auth._SLOTS_KEY: []}

    async def receive():
        return {"type": "http.request", "body": raw, "more_body": False}
    return Request(scope, receive)


@pytest.fixture()
def jwt_user(monkeypatch):
    uid = uuid.uuid4()
    user = SimpleNamespace(id=uid, email="someone@gmail.com", tier="free")
    monkeypatch.setattr(mcp_auth, "mcp_service_token", lambda: "")
    monkeypatch.setattr(mcp_auth, "mcp_jwt_secret", lambda: "s" * 40)
    monkeypatch.setattr(mcp_auth.jwt, "decode",
                        lambda *a, **k: {"sub": str(uid), "cid": "c"})

    async def _release(db):
        return None
    import app.database
    monkeypatch.setattr(app.database, "release_connection", _release)
    monkeypatch.setattr(mcp_auth, "_running", {})
    return _Db(user)


def _call(db, req):
    return asyncio.run(mcp_auth.authenticate(req, db))


def _msg(i=1):
    return {"jsonrpc": "2.0", "id": i, "method": "tools/call",
            "params": {"name": "run_sql", "arguments": {"sql": "SELECT pg_sleep(19)"}}}


def test_jwt_user_over_the_rate_limit_is_a_429_with_retry_after(jwt_user, monkeypatch):
    monkeypatch.setattr(mcp_auth, "MCP_USER_RATE", "3/minute")
    first = _request([_msg(1), _msg(2)])                     # a batch costs 2
    assert isinstance(_call(jwt_user, first), mcp_auth.McpUser)
    mcp_auth._release_slots(first.scope["state"][mcp_auth._SLOTS_KEY])
    over = _call(jwt_user, _request([_msg(3), _msg(4)]))    # 4 > 3
    assert over.status_code == 429
    assert int(over.headers["Retry-After"]) >= 1


def test_jwt_user_running_cap_is_a_429_and_frees_on_release(jwt_user):
    # claude.ai sends parallel tool calls: 4 running is ordinary use.
    assert mcp_auth.MCP_USER_RUNNING == 4
    held = []
    for _ in range(mcp_auth.MCP_USER_RUNNING):
        req = _request(_msg())
        assert isinstance(_call(jwt_user, req), mcp_auth.McpUser)
        held.append(req.scope["state"][mcp_auth._SLOTS_KEY])
    refused = _call(jwt_user, _request(_msg()))
    assert refused.status_code == 429
    assert refused.headers["Retry-After"] == str(mcp_auth.MCP_BUSY_RETRY_AFTER)
    mcp_auth._release_slots(held[0])
    assert isinstance(_call(jwt_user, _request(_msg())), mcp_auth.McpUser)


def test_the_middleware_releases_the_slot_when_the_request_ends(jwt_user):
    seen = {}

    async def inner(scope, receive, send):
        req = Request(scope, receive)
        seen["user"] = await mcp_auth.authenticate(req, jwt_user)
        seen["running"] = dict(mcp_auth._running)
        raise RuntimeError("handler failed")

    mw = mcp_auth.McpUserSlotMiddleware(inner)
    req = _request(_msg(), slots=False)
    with pytest.raises(RuntimeError):
        asyncio.run(mw(req.scope, req.receive, None))
    assert isinstance(seen["user"], mcp_auth.McpUser)
    assert list(seen["running"].values()) == [1]
    assert mcp_auth._running == {}


def test_the_app_installs_the_slot_middleware():
    from app.main import app
    assert mcp_auth.McpUserSlotMiddleware in [m.cls for m in app.user_middleware]


# ── a read-only connection is never waited for forever ──────────────────────

class _RawPool:
    def __init__(self, error=None):
        self.error = error
        self.timeouts = []

    def acquire(self, timeout=None):
        self.timeouts.append(timeout)
        pool = self

        class _Ctx:
            async def __aenter__(self):
                if pool.error:
                    raise pool.error
                return "conn"

            async def __aexit__(self, *exc):
                return False
        return _Ctx()


def test_get_readonly_pool_bounds_acquire(monkeypatch):
    raw = _RawPool()

    async def fake_create_pool(**kw):
        return raw
    monkeypatch.setattr(append_store.settings, "append_readonly_database_url",
                        "postgresql://ro:pw@ep-x.aws.neon.tech/neondb")
    monkeypatch.setattr(append_store.asyncpg, "create_pool", fake_create_pool)
    monkeypatch.setattr(append_store, "_ro_pool", None)
    try:
        pool = asyncio.run(append_store.get_readonly_pool())

        async def go():
            async with pool.acquire() as c:
                return c
        assert asyncio.run(go()) == "conn"
        assert raw.timeouts == [append_store.RO_ACQUIRE_S]
        assert 0 < append_store.RO_ACQUIRE_S <= 10
    finally:
        monkeypatch.setattr(append_store, "_ro_pool", None)


def _bg_pool(monkeypatch, conn):
    raw = _RawPool()

    class _P(_RawPool):
        def acquire(self, timeout=None):
            raw.timeouts.append(timeout)

            class _C:
                async def __aenter__(self):
                    return conn

                async def __aexit__(self, *e):
                    return False
            return _C()

    async def ro():
        return append_store.BoundedPool(_P())
    monkeypatch.setattr(append_store, "get_readonly_pool", ro)
    return raw


def test_background_callers_wait_long_for_a_connection(monkeypatch):
    """Scheduled jobs keep waiting (RO_BACKGROUND_ACQUIRE_S) instead of failing
    after the request-path RO_ACQUIRE_S."""
    from app.services import crime_index, settlement_harvest

    class _Conn:
        def transaction(self, readonly=False):
            class _T:
                async def __aenter__(self):
                    return None

                async def __aexit__(self, *e):
                    return False
            return _T()

        async def execute(self, sql):
            return None

        async def fetch(self, sql, *a):
            return []

        async def fetchrow(self, sql, *a):
            return None

    raw = _bg_pool(monkeypatch, _Conn())
    asyncio.run(crime_index._fetch("SELECT 1"))
    asyncio.run(settlement_harvest._resolve_authority("עיריית חיפה"))
    assert raw.timeouts == [append_store.RO_BACKGROUND_ACQUIRE_S] * 2
    assert append_store.RO_BACKGROUND_ACQUIRE_S >= 60 > append_store.RO_ACQUIRE_S


def test_request_paths_keep_the_short_acquire(monkeypatch):
    from app.services import settlement_index

    class _Conn:
        def transaction(self, readonly=False):
            class _T:
                async def __aenter__(self):
                    return None

                async def __aexit__(self, *e):
                    return False
            return _T()

        async def execute(self, sql):
            return None

        async def fetch(self, sql, *a):
            return []

    raw = _bg_pool(monkeypatch, _Conn())
    asyncio.run(settlement_index.search("תל"))
    assert raw.timeouts and set(raw.timeouts) == {append_store.RO_ACQUIRE_S}


def test_acquire_timeout_is_public_read_busy():
    pool = append_store.BoundedPool(_RawPool(error=asyncio.TimeoutError()))

    async def go():
        async with pool.acquire():
            pass
    with pytest.raises(append_store.PublicReadBusy):
        asyncio.run(go())


def test_acquire_timeout_on_a_plain_route_is_a_503(monkeypatch):
    """building_floors' plain _fetch: no connection in time is PublicReadBusy,
    which app.main and public_error both answer 503 + Retry-After."""
    from app.api import building_floors
    from app.api.utils import public_error
    from app.main import app

    async def ro():
        return append_store.BoundedPool(_RawPool(error=asyncio.TimeoutError()))
    monkeypatch.setattr(append_store, "get_readonly_pool", ro)
    with pytest.raises(append_store.PublicReadBusy):
        asyncio.run(building_floors._fetch("SELECT 1"))
    assert append_store.PublicReadBusy in app.exception_handlers
    e = public_error(append_store.PublicReadBusy())
    assert e.status_code == 503 and e.headers["Retry-After"]


# ── idle_in_transaction_session_timeout on every read-only transaction ──────

class _LogConn:
    def __init__(self, log):
        self.log = log

    def transaction(self, readonly=False):
        log = self.log

        class _T:
            async def __aenter__(self):
                log.append("begin")

            async def __aexit__(self, *e):
                log.append("end")
                return False
        return _T()

    async def execute(self, sql):
        self.log.append(sql)


def test_readonly_txn_sets_idle_in_transaction_timeout(monkeypatch):
    log = []

    class _P(_RawPool):
        def acquire(self, timeout=None):
            ctx = super().acquire(timeout)
            conn = _LogConn(log)

            class _C:
                async def __aenter__(self):
                    await ctx.__aenter__()
                    return conn

                async def __aexit__(self, *e):
                    return False
            return _C()

    async def ro():
        return append_store.BoundedPool(_P())
    monkeypatch.setattr(append_store, "get_readonly_pool", ro)

    async def go():
        async with append_store.readonly_txn():
            pass
    asyncio.run(go())
    assert (f"SET LOCAL idle_in_transaction_session_timeout = "
            f"'{append_store._READONLY_IDLE_TIMEOUT}'") in log


# ── CSV exports have a small global gate ────────────────────────────────────

def test_export_gate_refuses_a_third_export_at_once(monkeypatch):
    gate = append_store.CSV_EXPORT_GATE
    assert gate.concurrency == 2 and gate.queue == 0
    raw = _RawPool()

    async def ro():
        return append_store.BoundedPool(raw)
    monkeypatch.setattr(append_store, "get_readonly_pool", ro)

    async def go():
        async with gate.admit(), gate.admit():
            await anext(append_store.iter_sql_csv("SELECT 1"))
    with pytest.raises(append_store.PublicReadBusy):
        asyncio.run(go())
    assert raw.timeouts == []  # refused before it took a connection


def test_archive_csv_takes_the_gate_before_its_header(monkeypatch):
    gate = append_store.CSV_EXPORT_GATE

    async def cols(table, validity):
        return ["a"], False, set()
    monkeypatch.setattr(append_store, "_read_columns", cols)

    async def go():
        async with gate.admit(), gate.admit():
            await anext(append_store.iter_csv("t"))
    with pytest.raises(append_store.PublicReadBusy):
        asyncio.run(go())


def test_export_csv_routes_hold_a_sql_slot():
    from app.api import knesset_db as kapi, tables
    from app.sql_concurrency import sql_slot
    import inspect
    for fn in (tables.export_csv, kapi.export_csv):
        deps = [p.default.dependency for p in inspect.signature(fn).parameters.values()
                if hasattr(p.default, "dependency")]
        assert sql_slot in deps, fn


# ── the Looker connector ────────────────────────────────────────────────────

def test_connector_statement_timeout_and_cap(monkeypatch):
    from app.api import connector
    assert connector.TIMEOUT_MS == 10_000
    assert connector._GATE.concurrency == connector.CONCURRENCY <= 2

    seen = {}

    async def run(sql, **kw):
        seen.update(kw)
        seen["active"] = connector._GATE.active
        return {"rows": []}
    monkeypatch.setattr(connector.append_store, "run_readonly_sql", run)
    monkeypatch.setattr(connector, "_require_key", lambda r: None)
    monkeypatch.setattr(connector, "_require_enabled", lambda: None)
    body = connector.ConnectorSqlBody(sql="SELECT 1")
    req = _request({}, path="/api/connector/sql")
    out = asyncio.run(connector.run_sql.__wrapped__(req, body)
                      if hasattr(connector.run_sql, "__wrapped__")
                      else connector.run_sql(req, body))
    assert out == {"rows": []}
    assert seen["timeout_ms"] == 10_000 and seen["active"] == 1
