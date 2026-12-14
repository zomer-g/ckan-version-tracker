"""One request budget per caller across the whole /api surface (2026-12-14).

Pins: an address is cut off across routes, not per route; a signed-in user gets
the tier multiple; a personal API key is not counted here; the worker endpoints
are never counted; the 429 says when to come back and that a key is the way."""
import os

os.environ.setdefault("JWT_SECRET_KEY", "test")

from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from starlette.middleware import Middleware

from app import api_request_budget as b
from app.auth.security import create_access_token


def _app() -> TestClient:
    app = FastAPI()

    @app.get("/api/a/{i}")
    async def a(i: int):
        return {"i": i}

    @app.get("/api/b/{i}")
    async def bb(i: int):
        return {"i": i}

    @app.post("/api/worker/progress/{i}")
    async def w(i: int):
        return {"i": i}

    @app.get("/page")
    async def page():
        return {}

    class _Key:
        rate_key = "k:standard:1"

    @app.middleware("http")
    async def fake_key(request: Request, call_next):
        if request.headers.get("x-api-key"):
            request.state.api_key = _Key()
        return await call_next(request)

    # Innermost, as in production: the key middleware (here fake_key) runs first.
    app.user_middleware.append(Middleware(b.ApiRequestBudgetMiddleware))
    b.reset()
    return TestClient(app)


def test_an_address_is_cut_off_across_routes(monkeypatch):
    monkeypatch.setattr(b, "ANON_PER_MINUTE", 1000)
    monkeypatch.setattr(b, "ANON_PER_HOUR", 4)
    c = _app()
    codes = [c.get(f"/api/{'a' if i % 2 else 'b'}/{i}").status_code for i in range(6)]
    assert codes == [200] * 4 + [429, 429], codes
    r = c.get("/api/a/9")
    assert int(r.headers["Retry-After"]) > 0
    body = r.json()
    assert "מפתח API" in body["detail"] and body["bulk"]


def test_the_minute_window_bites_first(monkeypatch):
    monkeypatch.setattr(b, "ANON_PER_MINUTE", 2)
    c = _app()
    assert [c.get(f"/api/a/{i}").status_code for i in range(3)] == [200, 200, 429]


def test_a_signed_in_user_gets_the_multiple(monkeypatch):
    monkeypatch.setattr(b, "ANON_PER_MINUTE", 1000)
    monkeypatch.setattr(b, "ANON_PER_HOUR", 2)
    monkeypatch.setattr(b.settings, "signed_in_rate_multiplier", 3)
    c = _app()
    h = {"Authorization": f"Bearer {create_access_token('u-1')}"}
    codes = [c.get(f"/api/a/{i}", headers=h).status_code for i in range(7)]
    assert codes == [200] * 6 + [429], codes


def test_an_api_key_and_the_worker_are_not_counted(monkeypatch):
    monkeypatch.setattr(b, "ANON_PER_MINUTE", 1)
    c = _app()
    assert all(c.get(f"/api/a/{i}", headers={"x-api-key": "x"}).status_code == 200
               for i in range(5))
    assert all(c.post(f"/api/worker/progress/{i}").status_code == 200 for i in range(5))
    assert all(c.get("/page").status_code == 200 for _ in range(5))


def test_the_production_ceilings():
    assert (b.ANON_PER_MINUTE, b.ANON_PER_HOUR, b.ANON_PER_DAY) == (120, 600, 3000)
    assert b.limits_for("k:standard:1") is None
    assert b.counted("/api/deals/search") and not b.counted("/api/worker/poll")
    assert not b.counted("/data") and not b.counted("/deals/mcp")
    assert not b.counted("/api/connector/rows")


def test_it_runs_inside_the_api_key_middleware():
    from app.api_key_middleware import ApiKeyMiddleware
    from app.main import app
    order = [m.cls for m in app.user_middleware]
    # user_middleware is outermost-first: the budget must come AFTER the key one.
    assert order.index(b.ApiRequestBudgetMiddleware) > order.index(ApiKeyMiddleware)
