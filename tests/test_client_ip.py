"""Tests for the central, spoof-resistant client-IP derivation (app/client_ip.py).

The security properties we assert:
  * forwarding headers are believed only when the immediate peer is a trusted
    proxy (private/loopback, or settings.trusted_proxy_cidrs);
  * from a trusted peer, the client is the right-most untrusted XFF hop, so a
    forged left-hand XFF cannot change the key;
  * CF-Connecting-IP is ignored unless settings.trust_cloudflare is on;
  * two genuinely different clients resolve to two different keys.

NOTE on fixture IPs: RFC 5737 documentation ranges (203.0.113.0/24 etc.) are
classified as *private* by Python's ipaddress module, so they'd be treated as
internal hops and skipped. Real internet clients have globally-routable IPs, so
these tests use real global addresses (8.8.8.8, 9.9.9.9, …) as opaque stand-ins.
"""
import os

os.environ.setdefault("JWT_SECRET_KEY", "test")

import pytest

from app.client_ip import came_through_cloudflare, get_client_ip
from app.config import settings

CF_EDGE = "104.16.5.5"      # inside Cloudflare's 104.16.0.0/13
CADDY = "10.1.2.3"          # the xhostd ingress: a private peer
INTERNAL = "10.0.0.7"


class _Req:
    def __init__(self, headers=None, host="127.0.0.1"):
        # lower-cased keys — matches Starlette's case-insensitive header access
        self.headers = {k.lower(): v for k, v in (headers or {}).items()}
        self.client = type("C", (), {"host": host})() if host else None


@pytest.fixture(autouse=True)
def _defaults(monkeypatch):
    monkeypatch.setattr(settings, "trusted_proxy_cidrs", "")
    monkeypatch.setattr(settings, "trust_cloudflare", False)


# ── Untrusted peer: headers ignored ──────────────────────────────────────────

def test_spoofed_xff_from_public_peer_is_ignored():
    """Someone reaching uvicorn on 0.0.0.0 directly, without Caddy."""
    attacker = "45.79.1.1"
    for forged in ("8.8.8.8", "8.8.8.8, 9.9.9.9", f"1.1.1.1, {attacker}"):
        req = _Req({"X-Forwarded-For": forged}, host=attacker)
        assert get_client_ip(req) == attacker


def test_rotating_xff_from_public_peer_keeps_one_key():
    attacker = "45.79.1.1"
    keys = {get_client_ip(_Req({"X-Forwarded-For": f"8.8.{i}.{i}"}, host=attacker))
            for i in range(50)}
    assert keys == {attacker}


def test_ipv6_public_peer_ignores_xff():
    attacker = "2a00:1450:4001:81c::200e"
    req = _Req({"X-Forwarded-For": "8.8.8.8"}, host=attacker)
    assert get_client_ip(req) == attacker


# ── Trusted peer: right-most untrusted hop ───────────────────────────────────

def test_xff_from_trusted_peer_is_used():
    req = _Req({"X-Forwarded-For": "160.79.106.142"}, host=CADDY)
    assert get_client_ip(req) == "160.79.106.142"


def test_forged_left_xff_behind_caddy_is_ignored():
    real = "160.79.106.142"
    req = _Req({"X-Forwarded-For": f"8.8.4.4, 9.9.9.9, {real}"}, host=CADDY)
    assert get_client_ip(req) == real


def test_multi_hop_chain_skips_trusted_hops_from_the_right():
    real = "8.8.8.8"
    req = _Req({"X-Forwarded-For": f"1.2.3.4, {real}, 172.16.0.9, {INTERNAL}"},
               host=INTERNAL)
    assert get_client_ip(req) == real


def test_forged_private_hop_on_the_left_does_not_help():
    real = "8.8.8.8"
    req = _Req({"X-Forwarded-For": f"10.9.9.9, {real}"}, host=CADDY)
    assert get_client_ip(req) == real


def test_configured_public_proxy_is_trusted(monkeypatch):
    proxy = "51.15.0.10"
    req = _Req({"X-Forwarded-For": f"1.2.3.4, 8.8.8.8, {proxy}"}, host=proxy)
    # Not configured: the public proxy is the client.
    assert get_client_ip(req) == proxy
    monkeypatch.setattr(settings, "trusted_proxy_cidrs", "51.15.0.0/24, bogus")
    assert get_client_ip(req) == "8.8.8.8"


def test_uvicorn_rewritten_client_is_kept():
    """uvicorn --proxy-headers already put the right-most untrusted hop in
    scope["client"]; the (still present) XFF must not be re-read past it."""
    real = "160.79.106.142"
    req = _Req({"X-Forwarded-For": f"8.8.4.4, {real}"}, host=real)
    assert get_client_ip(req) == real


def test_two_real_clients_get_distinct_keys():
    a = get_client_ip(_Req({"X-Forwarded-For": "8.8.8.8"}, host=CADDY))
    b = get_client_ip(_Req({"X-Forwarded-For": "9.9.9.9"}, host=CADDY))
    assert (a, b) == ("8.8.8.8", "9.9.9.9")


def test_no_xff_falls_back_to_peer():
    assert get_client_ip(_Req(headers={}, host="8.8.4.4")) == "8.8.4.4"


def test_all_internal_chain_falls_back_to_peer():
    req = _Req(headers={"X-Forwarded-For": "10.0.0.1, 172.16.0.9"}, host="10.0.0.1")
    assert get_client_ip(req) == "10.0.0.1"


def test_ipv4_with_port_is_normalized():
    req = _Req(headers={"X-Forwarded-For": f"8.8.8.8:54321, {INTERNAL}"}, host=INTERNAL)
    assert get_client_ip(req) == "8.8.8.8"


def test_unknown_when_nothing_available():
    assert get_client_ip(_Req(headers={}, host=None)) == "unknown"


def test_local_transport_peer_trusts_xff():
    """TestClient ("testclient") / a unix socket: not an internet peer."""
    assert get_client_ip(_Req({"X-Forwarded-For": "8.8.8.8"}, host="testclient")) == "8.8.8.8"
    assert get_client_ip(_Req({"X-Forwarded-For": "8.8.8.8"}, host=None)) == "8.8.8.8"
    assert get_client_ip(_Req({}, host="testclient")) == "testclient"


# ── Cloudflare: off by default ───────────────────────────────────────────────

def test_cf_header_ignored_by_default():
    real = "160.79.106.142"
    req = _Req({"X-Forwarded-For": f"9.9.9.9, {real}",
                "CF-Connecting-IP": "9.9.9.9"}, host=CADDY)
    assert get_client_ip(req) == real
    # Even when the hop really is a Cloudflare edge, the header is not believed.
    via_cf = _Req({"X-Forwarded-For": CF_EDGE, "CF-Connecting-IP": "8.8.8.8"}, host=CADDY)
    assert get_client_ip(via_cf) == CF_EDGE
    assert came_through_cloudflare(via_cf) is False


def test_cf_header_from_public_peer_ignored_by_default():
    attacker = "45.79.1.1"
    req = _Req({"CF-Connecting-IP": "8.8.8.8"}, host=attacker)
    assert get_client_ip(req) == attacker


def test_cf_header_used_when_enabled_and_hop_is_cloudflare(monkeypatch):
    monkeypatch.setattr(settings, "trust_cloudflare", True)
    via_cf = _Req({"X-Forwarded-For": f"1.2.3.4, 8.8.8.8, {CF_EDGE}",
                   "CF-Connecting-IP": "8.8.8.8"}, host=CADDY)
    assert get_client_ip(via_cf) == "8.8.8.8"
    assert came_through_cloudflare(via_cf) is True
    # A client can only put a Cloudflare address to the LEFT of its own.
    forged = _Req({"X-Forwarded-For": f"{CF_EDGE}, 160.79.106.142",
                   "CF-Connecting-IP": "9.9.9.9"}, host=CADDY)
    assert get_client_ip(forged) == "160.79.106.142"
    assert came_through_cloudflare(forged) is False


# ── One function for every caller ────────────────────────────────────────────

def test_every_caller_shares_one_derivation():
    import app.api_budget_middleware as budget_mw
    import app.api.connector as connector
    from app.client_ip import client_ip_key

    assert not hasattr(budget_mw, "_client_ip")
    assert budget_mw.get_client_ip is get_client_ip
    assert connector.get_client_ip is get_client_ip
    req = _Req({"X-Forwarded-For": "8.8.8.8"}, host=CADDY)
    assert client_ip_key(req) == get_client_ip(req) == "8.8.8.8"
