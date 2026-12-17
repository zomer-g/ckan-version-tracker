"""Personal API keys (app/services/api_keys.py) on REST and MCP.

Pins:
  * a key is random, hashed with SHA-256, shown once, never stored or logged;
  * a revoked, expired, unknown or malformed key is refused — on REST (401,
    never served as anonymous) and on MCP (401 challenge);
  * a key opens only its scopes: another family's REST routes are 403, another
    MCP server is 403 insufficient_scope, and the SQL console is in no scope;
  * REST limits count per key at the key's tier, apart from the address;
  * MCP calls through a key have their own per-key limit, charged per message;
  * usage is attributed to the key (access log actor, mcp_usage_events.api_key_id);
  * the admin API mints, lists, edits and revokes, and returns the key once.
"""
import asyncio
import json
import os
import uuid
from datetime import datetime, timedelta, timezone

os.environ.setdefault("JWT_SECRET_KEY", "test")

import pytest  # noqa: E402
from fastapi import APIRouter, FastAPI, Request  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from slowapi.errors import RateLimitExceeded  # noqa: E402
from starlette.requests import Request as StarletteRequest  # noqa: E402

from app.api_key_middleware import ApiKeyMiddleware  # noqa: E402
from app.mcp import auth as mcp_auth  # noqa: E402
from app.mcp import usage as mcp_usage  # noqa: E402
from app.mcp.auth import API_KEY_USER_ID, McpUser, authenticate  # noqa: E402
from app.rate_limit import limiter, rate_limit_exceeded_handler  # noqa: E402
from app.services import api_access_log as access_log  # noqa: E402
from app.services import api_keys as K  # noqa: E402


# ── a tiny key store standing in for auth.api_keys ───────────────────────────

class _Store:
    def __init__(self):
        self.rows: dict[str, K.ApiKeyPrincipal] = {}
        self.loads = 0

    def add(self, scopes=("nadlan",), tier="basic", expires_at=None, revoked=False,
            label="test key"):
        key = K.generate_key()
        p = K.ApiKeyPrincipal(id=uuid.uuid4(), label=label, prefix=K.display_prefix(key),
                              scopes=frozenset(scopes), tier=tier,
                              expires_at=expires_at, revoked=revoked)
        self.rows[K.hash_key(key)] = p
        return key, p

    async def load(self, key_hash):
        self.loads += 1
        return self.rows.get(key_hash)


@pytest.fixture
def store(monkeypatch):
    s = _Store()
    monkeypatch.setattr(K, "_load", s.load)
    monkeypatch.setattr(K, "_maybe_touch", lambda _id: None)
    K.clear_cache()
    limiter.reset()
    yield s
    K.clear_cache()


# ── generation and hashing ───────────────────────────────────────────────────

def test_a_key_is_random_prefixed_and_long():
    a, b = K.generate_key(), K.generate_key()
    assert a != b
    assert a.startswith("over_") and len(a) == len("over_") + 43
    assert K.looks_like_key(a)


def test_only_a_hash_of_the_key_is_kept():
    key = K.generate_key()
    h = K.hash_key(key)
    assert h == K.hash_key(key)                     # deterministic
    assert len(h) == 64 and int(h, 16) >= 0         # sha256 hex
    assert key not in h and h != key
    assert K.hash_key(key + "x") != h
    # The display prefix identifies a key but is far too short to use.
    assert K.display_prefix(key) == key[:13] and len(K.display_prefix(key)) < len(key) // 3


def test_how_a_key_is_presented():
    key = K.generate_key()
    jwt_like = "eyJhbGciOiJIUzI1NiJ9.e30.x"
    assert K.extract_key({"x-api-key": key}) == key
    assert K.extract_key({"authorization": f"Bearer {key}"}) == key
    # A site login JWT on the same header is not a key and is left alone.
    assert K.extract_key({"authorization": f"Bearer {jwt_like}"}) is None
    assert K.extract_key({}) is None
    # X-API-Key wins, and a malformed one is still returned (to be refused).
    assert K.extract_key({"x-api-key": "nope", "authorization": f"Bearer {key}"}) == "nope"


# ── verification ─────────────────────────────────────────────────────────────

def _verify(key):
    return asyncio.run(K.verify(key))


def test_a_valid_key_verifies(store):
    key, p = store.add()
    assert _verify(key) == p


@pytest.mark.parametrize("make,reason", [
    (lambda s: (K.generate_key(), None), "unknown"),
    (lambda s: ("not-a-key", None), "malformed"),
    (lambda s: s.add(revoked=True), "revoked"),
    (lambda s: s.add(expires_at=datetime.now(timezone.utc) - timedelta(seconds=1)), "expired"),
])
def test_bad_keys_are_refused(store, make, reason):
    key, _ = make(store)
    with pytest.raises(K.KeyRefused) as e:
        _verify(key)
    assert e.value.reason == reason


def test_a_key_with_a_future_expiry_still_works(store):
    key, p = store.add(expires_at=datetime.now(timezone.utc) + timedelta(days=1))
    assert _verify(key) == p


def test_lookups_are_cached_and_revocation_clears_the_cache(store):
    key, p = store.add()
    _verify(key)
    _verify(key)
    assert store.loads == 1
    # Revoked in the database; the admin endpoint clears the cache.
    store.rows[K.hash_key(key)] = K.ApiKeyPrincipal(**{**p.__dict__, "revoked": True})
    K.clear_cache()
    with pytest.raises(K.KeyRefused):
        _verify(key)


def test_scopes_and_tiers_are_validated():
    assert K.clean_scopes(["deals", "nadlan", "nadlan"]) == ["nadlan", "deals"]
    with pytest.raises(ValueError):
        K.clean_scopes(["sql"])
    with pytest.raises(ValueError):
        K.clean_scopes([])
    assert K.clean_tier(None) == K.DEFAULT_TIER
    with pytest.raises(ValueError):
        K.clean_tier("unlimited")


def test_no_scope_opens_the_sql_console_or_the_admin_api():
    for s in K.SCOPES.values():
        assert "data" not in s.mcp_servers and "over" not in s.mcp_servers
        assert not any(p.startswith(("/api/admin", "/api/worker", "/api/auth",
                                     "/api/connector", "/api/nl"))
                       for p in s.rest_prefixes)
    for p in ("/api/admin/api-keys", "/api/admin", "/api/worker/tasks",
              "/api/auth/login", "/api/connector/sql", "/api/nl/ask"):
        assert K.scope_of_path(p) is None, p
    assert K.scope_of_path("/api/nadlan/parcel/1/2") == "nadlan"
    assert K.scope_of_path("/api/nadlanx") is None
    assert K.scope_of_mcp_server("data") is None


def test_the_site_scope_covers_the_general_api_the_map_reads():
    for p in ("/api/tables/geo/layers", "/api/tables/some_table/features",
              "/api/tables/sql", "/api/tables/export.csv", "/api/v1/datasets",
              "/api/append/abc/download.csv", "/api/datasets", "/api/versions/1",
              "/api/knesset-db/sql", "/api/govmap/layers"):
        assert K.scope_of_path(p) == "site", p
    # The other families keep their own scopes.
    assert K.scope_of_path("/api/deals/govmap/x") == "deals"
    assert K.scope_of_path("/api/tablesx") is None
    assert K.clean_scopes(["site", "nadlan"]) == ["nadlan", "site"]
    for t in K.TIERS:
        assert t in K.BYTE_TIERS and t in K.SQL_RUNNING


# ── REST ─────────────────────────────────────────────────────────────────────

nadlan = APIRouter(prefix="/api/nadlan")
deals = APIRouter(prefix="/api/deals")


@nadlan.get("/t/{item_id}")
@limiter.limit("3/minute")
async def _n(request: Request, item_id: int):
    return {"id": item_id}


@deals.get("/t")
@limiter.limit("3/minute")
async def _d(request: Request):
    return {"ok": True}


def _rest_client() -> TestClient:
    app = FastAPI()
    app.state.limiter = limiter
    app.add_exception_handler(RateLimitExceeded, rate_limit_exceeded_handler)
    app.add_middleware(ApiKeyMiddleware)
    app.include_router(nadlan)
    app.include_router(deals)
    return TestClient(app, raise_server_exceptions=False)


def test_rest_accepts_a_key_in_scope_by_either_header(store):
    key, _ = store.add()
    c = _rest_client()
    assert c.get("/api/nadlan/t/1", headers={"X-API-Key": key}).status_code == 200
    assert c.get("/api/nadlan/t/2", headers={"Authorization": f"Bearer {key}"}).status_code == 200


def test_rest_refuses_a_key_outside_its_scopes(store):
    key, _ = store.add(scopes=("nadlan",))
    r = _rest_client().get("/api/deals/t", headers={"X-API-Key": key})
    assert r.status_code == 403 and r.json()["error"] == "insufficient_scope"


@pytest.mark.parametrize("kw", [{"revoked": True},
                                {"expires_at": datetime(2020, 1, 1, tzinfo=timezone.utc)}])
def test_rest_refuses_revoked_and_expired_keys_rather_than_serving_anonymously(store, kw):
    key, _ = store.add(**kw)
    r = _rest_client().get("/api/nadlan/t/1", headers={"X-API-Key": key})
    assert r.status_code == 401
    assert r.json()["error"] in ("revoked", "expired")
    assert key not in r.text


def test_rest_refuses_an_unknown_key(store):
    r = _rest_client().get("/api/nadlan/t/1", headers={"X-API-Key": K.generate_key()})
    assert r.status_code == 401 and r.json()["error"] == "unknown"


def test_rest_limits_count_per_key_at_its_tier(store):
    c = _rest_client()
    # The address's own bucket (3/minute) is used up...
    for i in range(3):
        assert c.get(f"/api/nadlan/t/{i}").status_code == 200
    assert c.get("/api/nadlan/t/9").status_code == 429
    # ...but a key behind that same address is counted apart, at basic x10.
    key, _ = store.add(tier="basic")
    h = {"X-API-Key": key}
    codes = [c.get(f"/api/nadlan/t/{i}", headers=h).status_code for i in range(31)]
    assert codes == [200] * 30 + [429], codes
    r = c.get("/api/nadlan/t/1", headers=h)
    assert "ממפתח ה-API" in r.json()["detail"]
    # A second key has a bucket of its own.
    other, _ = store.add(tier="basic")
    assert c.get("/api/nadlan/t/1", headers={"X-API-Key": other}).status_code == 200


def test_rest_tiers_scale_the_limit(store):
    c = _rest_client()
    key, _ = store.add(tier="standard")
    h = {"X-API-Key": key}
    codes = [c.get(f"/api/nadlan/t/{i}", headers=h).status_code for i in range(61)]
    assert codes.count(200) == 3 * K.TIERS["standard"] and codes[-1] == 429


def test_rest_usage_is_logged_against_the_key_never_the_key_itself(store):
    key, p = store.add(label="my site")
    seen = {}

    async def app(scope, receive, send):
        seen.update(scope.get("state") or {})
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"{}"})

    async def _go():
        scope = {"type": "http", "method": "GET", "path": "/api/nadlan/stats",
                 "headers": [(b"x-api-key", key.encode())], "query_string": b""}

        async def receive():
            return {"type": "http.request", "body": b""}

        async def send(_m):
            pass
        await ApiKeyMiddleware(app)(scope, receive, send)
        return scope

    scope = asyncio.run(_go())
    kind, aid, label = access_log.resolve_actor(scope["state"], {}, "/api/nadlan/stats", "1.2.3.4")
    assert (kind, aid, label) == ("api_key", str(p.id), "my site")
    assert key not in repr(scope["state"]["api_actor"])


# ── MCP ──────────────────────────────────────────────────────────────────────

def _mcp_request(path: str, headers: dict, body=None) -> StarletteRequest:
    raw = json.dumps(body if body is not None else
                     {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).encode()
    scope = {"type": "http", "method": "POST", "path": path, "scheme": "https",
             "server": ("over.org.il", 443), "query_string": b"",
             "headers": [(k.lower().encode(), v.encode()) for k, v in
                         {"host": "over.org.il", **headers}.items()]}

    async def receive():
        return {"type": "http.request", "body": raw, "more_body": False}
    return StarletteRequest(scope, receive)


def _auth(path, headers, body=None):
    async def _go():
        req = _mcp_request(path, headers, body)
        res = await authenticate(req, None)
        return req, res, mcp_usage.current_api_key.get()
    return asyncio.run(_go())


def test_mcp_accepts_a_key_on_its_own_server(store):
    key, p = store.add(scopes=("nadlan",))
    for headers in ({"X-API-Key": key}, {"Authorization": f"Bearer {key}"}):
        req, res, ctx_key = _auth("/nadlan/mcp", headers)
        assert isinstance(res, McpUser)
        assert res.id == API_KEY_USER_ID and res.api_key_id == p.id
        assert ctx_key == p.id                       # → mcp_usage_events.api_key_id
        assert req.state.api_actor == ("api_key", str(p.id), p.label)


@pytest.mark.parametrize("path", ["/deals/mcp", "/data/mcp", "/mcp", "/prices/mcp"])
def test_mcp_refuses_servers_outside_the_key_scopes(store, path):
    key, _ = store.add(scopes=("nadlan",))
    _, res, _ = _auth(path, {"X-API-Key": key})
    assert not isinstance(res, McpUser)
    assert res.status_code == 403
    assert 'error="insufficient_scope"' in res.headers["www-authenticate"]


def test_a_deals_key_opens_the_deals_server(store):
    key, _ = store.add(scopes=("deals",))
    assert isinstance(_auth("/deals/mcp", {"X-API-Key": key})[1], McpUser)


@pytest.mark.parametrize("kw", [{"revoked": True},
                                {"expires_at": datetime(2020, 1, 1, tzinfo=timezone.utc)}])
def test_mcp_refuses_revoked_and_expired_keys(store, kw):
    key, _ = store.add(**kw)
    _, res, ctx_key = _auth("/nadlan/mcp", {"X-API-Key": key})
    assert res.status_code == 401
    assert "resource_metadata" in res.headers["www-authenticate"]
    assert ctx_key is None
    assert key not in res.body.decode()


def test_mcp_key_limit_is_per_key_and_charges_a_batch_per_message(store, monkeypatch):
    monkeypatch.setattr(K, "MCP_PER_MINUTE_BASE", 1)     # basic → 10/minute
    key, _ = store.add(tier="basic")
    h = {"X-API-Key": key}
    batch = [{"jsonrpc": "2.0", "id": i, "method": "ping"} for i in range(8)]
    assert isinstance(_auth("/nadlan/mcp", h, batch)[1], McpUser)     # 8 of 10
    assert isinstance(_auth("/nadlan/mcp", h)[1], McpUser)            # 9
    assert isinstance(_auth("/nadlan/mcp", h)[1], McpUser)            # 10
    _, res, _ = _auth("/nadlan/mcp", h)
    assert res.status_code == 429 and int(res.headers["retry-after"]) >= 1
    # Another key is not affected.
    other, _ = store.add(tier="basic")
    assert isinstance(_auth("/nadlan/mcp", {"X-API-Key": other})[1], McpUser)


def test_a_non_key_bearer_still_takes_the_oauth_path(store):
    _, res, ctx_key = _auth("/nadlan/mcp", {"Authorization": "Bearer eyJnot.a.jwt"})
    assert res.status_code == 401 and ctx_key is None
    assert store.loads == 0


def test_mcp_usage_rows_carry_the_key(monkeypatch):
    added = []

    class _S:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        def add(self, row):
            added.append(row)

        async def commit(self):
            pass

    monkeypatch.setattr(mcp_usage, "async_session", lambda: _S())
    kid = uuid.uuid4()

    async def _go():
        mcp_usage.current_api_key.set(kid)
        await mcp_usage.log_usage(api_user_id=API_KEY_USER_ID, client_id=None, session_id=None,
                                  tool_name="lookup_property", request_params={},
                                  result_count=1, result_bytes=10, latency_ms=5,
                                  status="ok", error_message=None)
    asyncio.run(_go())
    assert added and added[0].api_key_id == kid


def test_cors_covers_the_property_mcp_servers():
    from app.mcp import routes
    for p in ("/nadlan/mcp", "/deals/mcp",
              "/.well-known/oauth-protected-resource/nadlan/mcp"):
        assert routes._is_mcp_path(p), p


# ── admin API ────────────────────────────────────────────────────────────────

def _admin_client(tmp_path):
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
    from sqlalchemy import event
    from sqlalchemy.pool import NullPool

    from app.api.admin_api_keys import router
    from app.auth.dependencies import get_admin_user
    from app.database import get_db
    from app.models.api_key import ApiKey
    from app.models.mcp import ApiUser, McpOauthClient, McpUsageEvent
    from app.models.user import User

    # A file, and no pool: the TestClient runs its own event loop, and an
    # aiosqlite connection opened on one loop cannot be used from another.
    url = f"sqlite+aiosqlite:///{(tmp_path / 'keys.db').as_posix()}"
    engine = create_async_engine(url, poolclass=NullPool)
    auth_db = (tmp_path / "auth.db").as_posix()

    @event.listens_for(engine.sync_engine, "connect")
    def _auth_on_disk(dbapi_connection, _record):
        # conftest attaches `auth` in memory, which a NullPool forgets between
        # connections; keep it in a file beside the main one instead.
        cur = dbapi_connection.cursor()
        try:
            try:
                cur.execute("DETACH DATABASE auth")
            except Exception:  # noqa: BLE001 — not attached yet
                pass
            cur.execute(f"ATTACH DATABASE '{auth_db}' AS auth")
        finally:
            cur.close()

    Session = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    async def _setup():
        async with engine.begin() as conn:
            for t in (User, ApiUser, McpOauthClient, ApiKey, McpUsageEvent):
                await conn.run_sync(lambda c, t=t: t.__table__.create(c))
    asyncio.run(_setup())

    async def _db():
        async with Session() as s:
            yield s

    class _Admin:
        id = uuid.uuid4()

    app = FastAPI()
    app.state.limiter = limiter
    app.add_exception_handler(RateLimitExceeded, rate_limit_exceeded_handler)
    app.include_router(router)
    app.dependency_overrides[get_db] = _db
    app.dependency_overrides[get_admin_user] = lambda: _Admin()
    limiter.reset()
    return TestClient(app), Session


def test_admin_mints_a_key_once_and_stores_only_its_hash(tmp_path):
    from sqlalchemy import select

    from app.models.api_key import ApiKey
    c, Session = _admin_client(tmp_path)
    r = c.post("/api/admin/api-keys", json={"label": "האתר שלי", "scopes": ["nadlan"],
                                            "tier": "high", "expires_in_days": 30})
    assert r.status_code == 201, r.text
    body = r.json()
    key = body["key"]
    assert key.startswith("over_") and body["key_prefix"] == key[:13]
    assert body["scopes"] == ["nadlan"] and body["tier"] == "high"
    assert body["status"] == "active" and body["expires_at"]

    async def _row():
        async with Session() as s:
            return (await s.execute(select(ApiKey))).scalar_one()
    row = asyncio.run(_row())
    assert row.key_hash == K.hash_key(key)
    assert key not in {str(v) for v in row.__dict__.values()}

    listed = c.get("/api/admin/api-keys").json()
    assert len(listed) == 1 and "key" not in listed[0]
    assert key not in json.dumps(listed)


def test_admin_rejects_unknown_scopes_tiers_and_past_expiry(tmp_path):
    c, _ = _admin_client(tmp_path)
    assert c.post("/api/admin/api-keys", json={"label": "x", "scopes": ["sql"]}).status_code == 400
    assert c.post("/api/admin/api-keys", json={"label": "x", "scopes": ["nadlan"],
                                               "tier": "infinite"}).status_code == 400
    assert c.post("/api/admin/api-keys", json={"label": "x", "scopes": ["nadlan"],
                                               "expires_at": "2020-01-01T00:00:00Z"}
                  ).status_code == 400
    assert c.post("/api/admin/api-keys", json={"label": " ", "scopes": ["nadlan"]}
                  ).status_code == 400


def test_admin_edits_and_revokes(store, tmp_path):
    c, _ = _admin_client(tmp_path)
    created = c.post("/api/admin/api-keys", json={"label": "a", "scopes": ["nadlan"]}).json()
    kid = created["id"]
    r = c.patch(f"/api/admin/api-keys/{kid}", json={"label": "b", "scopes": ["nadlan", "deals"],
                                                    "tier": "basic"})
    assert r.status_code == 200 and r.json()["label"] == "b"
    assert r.json()["scopes"] == ["nadlan", "deals"]
    r = c.post(f"/api/admin/api-keys/{kid}/revoke")
    assert r.status_code == 200 and r.json()["status"] == "revoked"
    assert c.patch(f"/api/admin/api-keys/{kid}", json={"label": "c"}).status_code == 409
    opts = c.get("/api/admin/api-keys/options").json()
    assert {s["id"] for s in opts["scopes"]} == set(K.SCOPES)


def test_the_seeded_key_principal_satisfies_the_api_users_tier_check():
    """Migration 080 seeds an api_users row; its tier must pass ck_api_users_tier
    (the first deploy failed at boot because it did not)."""
    import importlib.util
    import pathlib
    import re

    versions = pathlib.Path(__file__).resolve().parents[1] / "alembic" / "versions"
    spec = importlib.util.spec_from_file_location("m080", versions / "080_api_keys.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    # The newest migration's definition wins; within a file the first one is
    # upgrade() (downgrade() restores the older set further down).
    allowed = None
    for f in sorted(versions.glob("*.py")):
        found = re.findall(r'"ck_api_users_tier",\s*"api_users",\s*"tier IN \(([^)]*)\)"',
                           f.read_text(encoding="utf-8"))
        if found:
            allowed = {v.strip(" '") for v in found[0].split(",")}
    assert allowed and m.SEED_TIER in allowed, (m.SEED_TIER, allowed)
    assert m.API_KEY_USER_ID == str(API_KEY_USER_ID)


# ── the general site API: limits, data budget and SQL per key ────────────────

tables = APIRouter(prefix="/api/tables")
_SQL_RATE = "3/minute"


@tables.get("/geo/layers")
@limiter.limit("3/minute")
async def _layers(request: Request):
    return {"layers": []}


def _sql_key(request: Request):
    from app.sql_concurrency import sql_client_key
    return sql_client_key(request)


@tables.post("/sql")
@limiter.limit(_SQL_RATE, key_func=_sql_key)
async def _sql(request: Request):
    return {"rows": []}


def _site_client() -> TestClient:
    app = FastAPI()
    app.state.limiter = limiter
    app.add_exception_handler(RateLimitExceeded, rate_limit_exceeded_handler)
    app.add_middleware(ApiKeyMiddleware)
    app.include_router(tables)
    app.include_router(nadlan)
    return TestClient(app, raise_server_exceptions=False)


def test_a_site_key_raises_the_map_layer_limit_per_key(store):
    c = _site_client()
    for _ in range(3):
        assert c.get("/api/tables/geo/layers").status_code == 200
    assert c.get("/api/tables/geo/layers").status_code == 429
    key, _ = store.add(scopes=("site",), tier="basic")
    h = {"X-API-Key": key}
    codes = [c.get("/api/tables/geo/layers", headers=h).status_code for _ in range(31)]
    assert codes == [200] * 30 + [429], codes
    # A site key does not open another family.
    assert c.get("/api/nadlan/t/1", headers=h).status_code == 403


def test_a_site_key_scales_the_sql_limit_but_an_address_does_not(store):
    c = _site_client()
    codes = [c.post("/api/tables/sql").status_code for _ in range(4)]
    assert codes == [200] * 3 + [429], codes
    key, _ = store.add(scopes=("site",), tier="basic")
    h = {"X-API-Key": key}
    codes = [c.post("/api/tables/sql", headers=h).status_code for _ in range(31)]
    assert codes == [200] * 30 + [429], codes


def test_a_key_has_its_own_sql_slots_sized_by_tier(store):
    from app import sql_concurrency as Q
    p = K.ApiKeyPrincipal(id=uuid.uuid4(), label="m", prefix="over_x", scopes=frozenset({"site"}),
                          tier="high", expires_at=None, revoked=False)
    req = type("R", (), {"state": type("S", (), {"api_key": p})(), "headers": {}})()
    assert Q.sql_client_key(req) == p.rate_key
    assert Q._running_for(p.rate_key) == K.SQL_RUNNING["high"]
    assert Q._running_for("1.2.3.4") == Q.MAX_RUNNING_PER_IP


def test_a_key_has_its_own_data_budget_at_its_tier(monkeypatch):
    from app.api_budget_middleware import _budget_bucket
    from app.config import settings
    monkeypatch.setattr(settings, "api_daily_byte_budget", 1000)
    p = K.ApiKeyPrincipal(id=uuid.uuid4(), label="m", prefix="over_x", scopes=frozenset({"site"}),
                          tier="standard", expires_at=None, revoked=False)
    req = type("R", (), {"state": type("S", (), {"api_key": p})(), "headers": {},
                         "client": type("C", (), {"host": "9.9.9.9"})()})()
    assert _budget_bucket(req, "/api/tables/x/features") == (
        f"key:{p.id}", 1000 * K.BYTE_TIERS["standard"])


def test_main_runs_the_data_budget_inside_the_key_middleware():
    # Starlette's user_middleware lists the outermost first; the key middleware
    # must wrap the budget so the budget sees request.state.api_key.
    from app.main import app
    names = [m.cls.__name__ for m in app.user_middleware]
    assert names.index("ApiKeyMiddleware") < names.index("ApiBudgetMiddleware")
    assert names.index("ApiKeyMiddleware") < names.index("ApiRequestBudgetMiddleware")


def test_cors_preflight_allows_the_key_header():
    from starlette.middleware.cors import CORSMiddleware
    app = FastAPI()
    app.add_middleware(CORSMiddleware, allow_origins=["https://map.example"],
                       allow_credentials=True, allow_methods=["*"], allow_headers=["*"])
    r = TestClient(app).options("/api/tables/geo/layers", headers={
        "Origin": "https://map.example", "Access-Control-Request-Method": "GET",
        "Access-Control-Request-Headers": "x-api-key"})
    assert r.status_code == 200
    assert "x-api-key" in r.headers["access-control-allow-headers"].lower()
