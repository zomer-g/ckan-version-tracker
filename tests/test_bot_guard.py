"""The bot guard (app/bot_guard.py) and the anonymous human pace.

Pins what must never be refused as much as what must: health checks, the worker,
MCP (all of claude.ai is one /24), keyed and signed-in callers, map tiles."""
import os

os.environ.setdefault("JWT_SECRET_KEY", "test")

import ipaddress
import logging

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.middleware import Middleware

from app import api_request_budget as b
from app import bot_guard as g
from app.auth.security import create_access_token

CHROME = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/160.0.0.0 Safari/537.36"
BLOCKED = "172.121.43.7"
OTHER = "8.8.8.8"


@pytest.fixture(autouse=True)
def _clean():
    yield
    g.reset()
    b.reset()


def _client(**env) -> TestClient:
    g.reset(g.read_config({"BOT_GUARD": "enforce",
                           "BOT_BLOCK_CIDRS": "172.121.43.0/24", **env}))
    b.reset()
    app = FastAPI()

    @app.api_route("/{path:path}", methods=["GET", "POST"])
    async def anything(path: str):
        return {"ok": True}

    app.user_middleware = [Middleware(g.BotGuardMiddleware),
                           Middleware(b.ApiRequestBudgetMiddleware)]
    return TestClient(app, base_url="https://www.over.org.il")


def _get(c, path, ip=OTHER, ua=CHROME, **headers):
    h = {"x-forwarded-for": ip, "user-agent": ua}
    h.update({k.replace("_", "-"): v for k, v in headers.items()})
    return c.get(path, headers=h)


def test_a_listed_network_is_refused_on_pages_and_api():
    c = _client()
    assert _get(c, "/data?q=U0VM", ip=BLOCKED).status_code == 403
    r = _get(c, "/api/tables", ip=BLOCKED)
    assert r.status_code == 403 and "מפתח API" in r.json()["detail"]
    assert _get(c, "/data", ip=OTHER).status_code == 200
    # A forged search-engine name does not open the list.
    assert _get(c, "/data", ip=BLOCKED, ua="Googlebot/2.1").status_code == 403


@pytest.mark.parametrize("path", [
    "/healthz", "/readyz", "/api/worker/poll", "/api/admin/stats", "/api/auth/login",
    "/mcp", "/deals/mcp", "/.well-known/oauth-authorization-server/mcp",
    "/robots.txt", "/llms.txt", "/assets/index.js",
    "/api/tables/t/tiles/12/1/2.mvt"])
def test_paths_the_guard_never_touches(path):
    c = _client(BOT_LIMIT_NARROW="1")
    assert [_get(c, path, ip=BLOCKED, ua="").status_code for _ in range(3)] == [200] * 3


def test_other_hosts_and_private_peers_pass():
    c = _client(BOT_LIMIT_NARROW="1")
    assert _get(c, "/", ip=BLOCKED, host="10.0.0.5:8000").status_code == 200
    assert [_get(c, "/", ip="10.78.1.9", ua="").status_code for _ in range(3)] == [200] * 3


def test_scripts_are_refused_on_pages_but_not_on_the_api():
    c = _client()
    for ua in ("python-requests/2.32", "", "Mozilla/5.0 HeadlessChrome/160.0"):
        assert _get(c, "/versions/1", ua=ua).status_code == 403, ua
        assert _get(c, "/api/v1/datasets", ua=ua).status_code == 200, ua
    for ua in (CHROME, "Googlebot/2.1", "Claude-User/1.0"):
        assert _get(c, "/versions/1", ua=ua).status_code == 200, ua


def test_a_network_is_cut_off_across_its_addresses():
    c = _client(BOT_LIMIT_NARROW="3")
    codes = [_get(c, "/versions/1", ip=f"8.8.8.{i}").status_code for i in range(1, 6)]
    assert codes == [200] * 3 + [429] * 2
    assert int(_get(c, "/", ip="8.8.8.9").headers["Retry-After"]) > 0
    assert _get(c, "/", ip="8.8.9.1").status_code == 200


def test_the_wide_budget():
    c = _client(BOT_LIMIT_WIDE="3")
    codes = [_get(c, "/", ip=f"8.8.{i}.1").status_code for i in range(1, 6)]
    assert codes == [200] * 3 + [429] * 2


def test_keyed_and_signed_in_api_callers_skip_the_guard():
    c = _client(BOT_LIMIT_NARROW="1")
    for h in ({"x_api_key": "over_x"},
              {"authorization": f"Bearer {create_access_token('u-1')}"}):
        assert [_get(c, "/api/x", ip=BLOCKED, **h).status_code for _ in range(3)] == [200] * 3
    assert _get(c, "/api/x", ip=BLOCKED, authorization="Bearer junk").status_code == 403
    # On a page a key means nothing.
    assert _get(c, "/data", ip=BLOCKED, x_api_key="over_x").status_code == 403


def test_log_mode_counts_and_lets_through():
    c = _client(BOT_GUARD="log")
    assert _get(c, "/data", ip=BLOCKED).status_code == 200
    assert g.guard().blocked["403 network list"] == 1


def test_config_defaults_and_bad_values():
    d = g.read_config({})
    assert (d.mode, d.cidrs, d.narrow, d.wide) == ("log", (), 1500, 5000)
    bad = g.read_config({"BOT_GUARD": "x", "BOT_BLOCK_CIDRS": "nope, 8.8.8.0/24,",
                         "BOT_BLOCK_UA": "(", "BOT_LIMIT_NARROW": "-3"})
    assert bad.mode == "log" and len(bad.cidrs) == 1 and bad.extra_ua is None
    assert bad.narrow == 1500


def test_the_summary_names_networks_never_addresses(caplog):
    guard = g.Guard(g.read_config({"BOT_GUARD": "enforce", "BOT_BLOCK_CIDRS": "172.121.43.0/24"}), now=0)
    for ip in (BLOCKED, "2a00:1450:4001:80b::200e"):
        guard.check(ipaddress.ip_address(ip), CHROME, "page", now=1)
    guard.note_pace(BLOCKED)
    with caplog.at_level(logging.INFO, logger="app.bot_guard"):
        guard.check(ipaddress.ip_address(OTHER), CHROME, "page", now=601)
    line = caplog.text
    assert "[bot-guard]" in line and "1 403 network list" in line
    assert "172.121.43.0/24" in line and "2a00:1450:4001::/48" in line
    assert BLOCKED not in line and "200e" not in line
    assert guard.seen == 1  # the request that closed the window opens the next


def test_human_pace_enforced_for_scripts_only(monkeypatch):
    monkeypatch.setenv("HUMAN_PACE", "enforce")
    monkeypatch.setattr(b, "HUMAN_PER_MINUTE", 2)
    c = _client()
    assert [_get(c, f"/api/a/{i}", ua="curl/8").status_code for i in range(3)] == [200, 200, 429]
    r = _get(c, "/api/a/9", ua="curl/8")
    assert int(r.headers["Retry-After"]) > 0 and "עוזר AI" in r.json()["detail"]
    ours = [{"sec_fetch_site": "same-origin"}, {"origin": "https://omap.org.il"},
            {"referer": "https://www.over.org.il/"},
            {"authorization": f"Bearer {create_access_token('u-1')}"}]
    for h in ours:
        assert _get(c, "/api/a/1", **h).status_code == 200, h
    for h in ({"origin": "https://evilover.org.il"}, {"referer": "https://example.com/over.org.il"}):
        assert _get(c, "/api/a/1", **h).status_code == 429, h
    assert _get(c, "/api/tables/t/tiles/12/1/2.mvt").status_code == 200


def test_human_pace_logs_by_default(monkeypatch):
    monkeypatch.delenv("HUMAN_PACE", raising=False)
    monkeypatch.setattr(b, "HUMAN_PER_MINUTE", 1)
    c = _client()
    assert [_get(c, "/api/a", ua="curl/8").status_code for _ in range(3)] == [200] * 3
    assert g.guard().pace["8.8.8.0/24"] == 2


def test_the_guard_is_wired_inside_cors_and_outside_the_budgets():
    from app.main import app
    names = [m.cls.__name__ for m in app.user_middleware]
    i = names.index("BotGuardMiddleware")
    assert names.index("CORSMiddleware") < i < names.index("ApiRequestBudgetMiddleware")
    assert names.index("ApiAccessLogMiddleware") < i


# ── omap.org.il (מפה לעם) must never be refused by either mechanism ──────────
# The routes below are the ones its code calls (static/js/*.js, server/*.py).

OMAP_BROWSER = [
    "/api/nadlan/card?gush=6213&helka=1475", "/api/nadlan/point?lat=32&lon=34",
    "/api/nadlan/lookup?city=x", "/api/tables/geo/layers", "/api/tables/t/geo-info",
    "/api/tables/t/features?bbox=1,2,3,4", "/api/tables/t/tiles/12/1/2.mvt",
    "/api/buildings/floors/15/1/2.geojson", "/api/deals/price-map/parcel/15/1/2.geojson",
    "/api/versions/1/download/x"]
OMAP_SERVER = [
    ("/api/feedback", "omap.org.il feedback page"),
    ("/api/nadlan/point?lat=32&lon=34", "omap.org.il (+https://omap.org.il)"),
    ("/api/tables/t/features?limit=500", "topo-il (weather layer)"),
    ("/api/nadlan/card?gush=1&helka=1", "Python-urllib/3.12")]


def _strictest(monkeypatch):
    monkeypatch.setenv("HUMAN_PACE", "enforce")
    monkeypatch.setattr(b, "HUMAN_PER_MINUTE", 1)
    return _client(BOT_LIMIT_NARROW="1", BOT_LIMIT_WIDE="1")


@pytest.mark.parametrize("ip", [OTHER, BLOCKED])  # BLOCKED: a visitor on a VPN
@pytest.mark.parametrize("header", ["origin", "referer"])
@pytest.mark.parametrize("site", ["https://omap.org.il", "https://topo-il-zomerg.xhostd.app"])
def test_omap_pages_are_never_refused(monkeypatch, ip, header, site):
    c = _strictest(monkeypatch)
    h = {header: site + ("/" if header == "referer" else "")}
    for path in OMAP_BROWSER * 3:
        assert _get(c, path, ip=ip, **h).status_code == 200, path


@pytest.mark.parametrize("ip", ["77.216.131.177", "10.78.1.9"])
def test_omap_server_is_never_refused_even_without_a_key(monkeypatch, ip):
    c = _strictest(monkeypatch)
    if ip.startswith("10."):  # the real peer, as uvicorn reports it in production
        c = TestClient(c.app, base_url="https://www.over.org.il", client=(ip, 40000))
    for path, ua in OMAP_SERVER * 5:
        assert _get(c, path, ip=ip, ua=ua).status_code == 200, (path, ua)


def test_the_omap_exemption_does_not_open_the_blocked_pages(monkeypatch):
    c = _strictest(monkeypatch)
    assert _get(c, "/data?q=U0VM", ip=BLOCKED, referer="https://omap.org.il/").status_code == 403
    assert _get(c, "/api/x", ip=BLOCKED, origin="https://notomap.org.il").status_code == 403
    assert _get(c, "/api/x", ip=BLOCKED, origin="https://www.over.org.il").status_code == 403
