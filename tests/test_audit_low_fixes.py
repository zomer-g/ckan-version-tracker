"""Low findings of the 2026-11-29 stability and security audits."""
import asyncio
import os
import sys
import types

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
os.environ.setdefault("JWT_SECRET_KEY", "test")

import httpx  # noqa: E402
import pytest  # noqa: E402

from app.api import oauth  # noqa: E402
from app.api import versions as vapi  # noqa: E402
from app.config import settings  # noqa: E402
from app.mcp import config as mcp_config  # noqa: E402
from app.services import append_store  # noqa: E402


# ── login CSRF: the callback needs this browser's state cookie ───────────────
def _request(cookies=None):
    return types.SimpleNamespace(cookies=cookies or {}, url=types.SimpleNamespace(scheme="https"))


def test_callback_without_the_state_cookie_is_refused():
    fn = getattr(oauth.google_callback, "__wrapped__", oauth.google_callback)
    resp = asyncio.run(fn(_request(), code="c", error="", state="abc.xyz", db=None))
    assert resp.headers["location"] == "/admin/login?error=google_failed"


def test_callback_with_another_browsers_state_is_refused():
    fn = getattr(oauth.google_callback, "__wrapped__", oauth.google_callback)
    resp = asyncio.run(fn(_request({oauth._STATE_COOKIE: "mine"}),
                          code="c", error="", state="theirs", db=None))
    assert resp.headers["location"] == "/admin/login?error=google_failed"


# ── MCP URLs: a forged X-Forwarded-Host does not move the OAuth issuer ───────
def _mcp_request(host):
    return types.SimpleNamespace(
        headers={"x-forwarded-host": host, "x-forwarded-proto": "https"},
        url=types.SimpleNamespace(scheme="https", netloc=host))


def test_forged_forwarded_host_falls_back_to_the_site(monkeypatch):
    monkeypatch.setattr(settings, "app_base_url", "https://www.over.org.il")
    assert mcp_config.base_url(_mcp_request("evil.example")) == "https://www.over.org.il"
    assert mcp_config.base_url(_mcp_request("over.org.il")) == "https://over.org.il"
    assert mcp_config.base_url(_mcp_request("www.over.org.il")) == "https://www.over.org.il"


# ── console: other visitors' queries are not readable ────────────────────────
@pytest.mark.parametrize("sql", [
    "SELECT query FROM pg_stat_activity",
    "SELECT * FROM pg_stat_get_activity(NULL)",
])
def test_console_hides_other_sessions(sql):
    with pytest.raises(ValueError):
        append_store.validate_readonly_sql(sql)


# ── version ZIP: a slot whose generator never ran is reclaimed ───────────────
def test_a_stranded_zip_slot_is_reclaimed(monkeypatch):
    monkeypatch.setattr(vapi, "_zip_in_flight", vapi._ZIP_SLOTS)
    old = vapi.time.monotonic() - vapi._ZIP_SLOT_MAX_AGE_S - 1
    monkeypatch.setattr(vapi, "_zip_reserved_at", [old] * vapi._ZIP_SLOTS)
    assert vapi._reserve_version_zip_slot() is True
    assert vapi._zip_in_flight == 1


def test_a_recent_zip_slot_is_not_reclaimed(monkeypatch):
    monkeypatch.setattr(vapi, "_zip_in_flight", vapi._ZIP_SLOTS)
    monkeypatch.setattr(vapi, "_zip_reserved_at", [vapi.time.monotonic()] * vapi._ZIP_SLOTS)
    assert vapi._reserve_version_zip_slot() is False


# ── whole app: body cap, MCP batch cap, readiness, removed debug route ───────
def _app_client():
    from app.main import app
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


def test_a_huge_public_body_is_refused_before_it_is_read():
    async def go():
        async with _app_client() as c:
            return await c.post("/api/nl/ask", content=b"x" * (2 * 1024 * 1024 + 1),
                                headers={"content-type": "application/json"})
    assert asyncio.run(go()).status_code == 413


def test_an_oversized_mcp_batch_is_refused():
    from app.mcp.routes import MCP_MAX_BATCH, _batch_refused
    resp = _batch_refused()
    assert resp.status_code == 400
    assert str(MCP_MAX_BATCH).encode() in resp.body


def test_the_fdw_debug_route_is_gone():
    from app.main import app
    assert not any(getattr(r, "path", "") == "/api/ocal/_fdw_debug" for r in app.routes)


def test_readyz_is_registered():
    from app.main import app
    assert any(getattr(r, "path", "") == "/readyz" for r in app.routes)


# ── login starts on the callback's host, so the state cookie reaches it ──────
def _login_request(host, query="next=%2Fdata"):
    return types.SimpleNamespace(
        headers={"host": host},
        url=types.SimpleNamespace(scheme="https", path="/api/auth/sso/google", query=query))


@pytest.mark.parametrize("base,host,expected", [
    ("https://over.org.il", "www.over.org.il",
     "https://over.org.il/api/auth/sso/google?next=%2Fdata"),
    ("https://www.over.org.il", "over.org.il",
     "https://www.over.org.il/api/auth/sso/google?next=%2Fdata"),
    ("https://over.org.il", "over.org.il", None),        # already there
    ("https://over.org.il", "OVER.ORG.IL:443", None),   # same host, other spelling
    ("https://over.org.il", "evil.example", None),       # not a variant: no hop
])
def test_login_hops_to_the_callback_host(monkeypatch, base, host, expected):
    monkeypatch.setattr(settings, "app_base_url", base)
    assert oauth._callback_host_hop(_login_request(host)) == expected


def test_login_on_the_other_host_redirects_before_setting_a_cookie(monkeypatch):
    monkeypatch.setattr(settings, "app_base_url", "https://over.org.il")
    monkeypatch.setattr(settings, "google_client_id", "cid")
    fn = getattr(oauth.google_login, "__wrapped__", oauth.google_login)
    resp = asyncio.run(fn(_login_request("www.over.org.il", ""), next_path=""))
    assert resp.headers["location"] == "https://over.org.il/api/auth/sso/google"
    assert "set-cookie" not in resp.headers
