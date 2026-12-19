"""Single source of truth for the *real* client IP behind the proxy chain.

The per-route rate limiter (``app/rate_limit.py``), the site-wide request
ceiling (``app/api_request_budget.py``), the per-IP byte budget
(``app/api_budget_middleware.py``), the free-SQL running-query slots
(``app/sql_concurrency.py``), the LLM per-client quota, the worker IP log and the
Looker connector's Google-IP check all key off this value, so it is
security-relevant: a client that could forge its own IP would get a fresh bucket
per request simply by rotating a header. Keep this the ONE place IP is derived.

Deployment history
------------------
* Render (until 2026-11): ``client → Cloudflare edge → Render edge/LB → Render
  internal → app``. The app sat behind several private hops, and Cloudflare's
  ``CF-Connecting-IP`` was believed when the rightmost public hop was a
  Cloudflare edge.
* xhostd (measured 2026-11-07): ``client → Caddy ingress → app``, ONE hop, no
  CDN. The ingress has a private address and writes the connecting peer as the
  rightmost ``X-Forwarded-For`` hop. ``launch.sh`` binds uvicorn to 0.0.0.0.

Trust model — a forwarding header is believed only from a trusted peer
----------------------------------------------------------------------
The *immediate TCP peer* (``request.client.host``) is the one address nobody
can forge. Forwarding headers are believed only when that peer is a trusted
proxy: loopback / private / link-local / reserved ranges (our own ingress) plus
any CIDRs in ``settings.trusted_proxy_cidrs`` (env ``TRUSTED_PROXY_CIDRS``,
comma-separated). A request from any other peer — someone reaching uvicorn on
0.0.0.0 without going through Caddy — is bucketed by that peer, whatever
``X-Forwarded-For`` it carries.

From a trusted peer, ``X-Forwarded-For`` is walked from the RIGHT, skipping
trusted hops, and the first untrusted hop is the client: everything to its left
was supplied by the client and is attacker-controlled. (Never "take XFF[0]".)

uvicorn ``--proxy-headers``: launch.sh (and render.yaml) run uvicorn with
``--proxy-headers --forwarded-allow-ips=<loopback + private ranges>``. For a
peer in that list uvicorn has ALREADY replaced ``scope["client"]`` with the
right-most untrusted XFF hop (uvicorn 0.34 ``get_trusted_client_host``) before
the app runs; for any other peer it leaves the real peer in place. Both cases
come out right here: a rewritten public ``client.host`` is returned as is
(the XFF is not consulted again), and an un-rewritten public peer is the
attacker's own address. Keep ``--forwarded-allow-ips`` no wider than the
trusted set here, and never ``"*"``.

A peer that is not an IP address at all (Starlette's TestClient reports
``"testclient"``; a unix-socket listener reports no client) is a local
transport, not an internet client, and is treated as trusted.

Cloudflare
----------
``CF-Connecting-IP`` is set by Cloudflare only for traffic that really transits
it; anyone else can send the header. With no CDN in front of xhostd, it is
ignored unless ``settings.trust_cloudflare`` (env ``TRUST_CLOUDFLARE``) is on.
When on, it is used only if the client derived above is itself a Cloudflare
edge (Cloudflare's published ranges, override with env ``CLOUDFLARE_IPS``).
Re-measure before turning it on (tests/test_client_ip.py, xhostd).
"""
from __future__ import annotations

import functools
import ipaddress
import logging
import os

from starlette.requests import Request

from app.config import settings

logger = logging.getLogger(__name__)

# Cloudflare's published edge ranges (https://www.cloudflare.com/ips/). Embedded
# so IP derivation has NO network dependency on the request path. Used only
# when settings.trust_cloudflare is on.
_CLOUDFLARE_CIDRS_DEFAULT = (
    # IPv4
    "173.245.48.0/20", "103.21.244.0/22", "103.22.200.0/22", "103.31.4.0/22",
    "141.101.64.0/18", "108.162.192.0/18", "190.93.240.0/20", "188.114.96.0/20",
    "197.234.240.0/22", "198.41.128.0/17", "162.158.0.0/15", "104.16.0.0/13",
    "104.24.0.0/14", "172.64.0.0/13", "131.0.72.0/22",
    # IPv6
    "2400:cb00::/32", "2606:4700::/32", "2803:f800::/32", "2405:b500::/32",
    "2405:8100::/32", "2a06:98c0::/29", "2c0f:f248::/32",
)


def _parse_cidrs(raw: str, source: str) -> tuple:
    nets = []
    for item in (s.strip() for s in (raw or "").split(",")):
        if not item:
            continue
        try:
            nets.append(ipaddress.ip_network(item, strict=False))
        except ValueError:
            logger.warning("client_ip: ignoring invalid CIDR %r in %s", item, source)
    return tuple(nets)


_CF_NETS = _parse_cidrs(os.environ.get("CLOUDFLARE_IPS", "")
                        or ",".join(_CLOUDFLARE_CIDRS_DEFAULT), "CLOUDFLARE_IPS")


@functools.lru_cache(maxsize=8)
def _extra_trusted(raw: str) -> tuple:
    return _parse_cidrs(raw, "TRUSTED_PROXY_CIDRS")


def _parse_ip(token: str | None):
    """Best-effort parse of one XFF/header token into an ip address, or None.

    Tolerates surrounding brackets on ``[IPv6]`` and an optional ``:port`` on an
    IPv4 literal (some proxies emit ``ip:port``); anything unparseable → None.
    """
    if not token:
        return None
    s = token.strip()
    if not s:
        return None
    if s.startswith("["):                        # [2001:db8::1] or [::1]:443
        s = s[1:].split("]", 1)[0]
    elif s.count(":") == 1 and "." in s:         # 203.0.113.7:54321 (ipv4:port)
        s = s.split(":", 1)[0]
    try:
        return ipaddress.ip_address(s)
    except ValueError:
        return None


def _is_internal(ip) -> bool:
    """A non-internet address: loopback, private, link-local, reserved. Our
    own ingress lives here; a public internet client never does."""
    return (
        ip.is_private or ip.is_loopback or ip.is_link_local
        or ip.is_reserved or ip.is_unspecified or ip.is_multicast
    )


def _is_trusted_proxy(ip) -> bool:
    if _is_internal(ip):
        return True
    extra = _extra_trusted(getattr(settings, "trusted_proxy_cidrs", "") or "")
    return any(ip.version == net.version and ip in net for net in extra)


def _in_cloudflare(ip) -> bool:
    return any(ip.version == net.version and ip in net for net in _CF_NETS)


def _peer(request: Request):
    """(raw host string, parsed ip or None) of the immediate peer."""
    client = getattr(request, "client", None)
    host = getattr(client, "host", None) if client else None
    return host, _parse_ip(host)


def _derive(request: Request):
    """The client address as an ip object, or the raw peer string when the
    peer is not an IP and no header names one, or None."""
    host, peer = _peer(request)
    if peer is not None and not _is_trusted_proxy(peer):
        # An untrusted peer: nothing it says about who it forwards is believed.
        return peer
    xff = request.headers.get("x-forwarded-for", "")
    hops = [ip for ip in (_parse_ip(t) for t in xff.split(",")) if ip is not None] if xff else []
    # Right-most untrusted hop: everything to its right was appended by our
    # own proxies, everything to its left by the client.
    for ip in reversed(hops):
        if not _is_trusted_proxy(ip):
            return ip
    if peer is not None:
        return peer          # trusted peer, all-trusted (or empty) chain
    if host:
        return host          # local transport (TestClient), all-internal chain
    return hops[0] if hops else None


def _cloudflare_on() -> bool:
    return bool(getattr(settings, "trust_cloudflare", False))


def get_client_ip(request: Request) -> str:
    """The trustworthy real client IP for rate-limiting / budgeting.

    See the module docstring for the trust model. Returns a printable IP
    string, or ``"unknown"`` when nothing usable is present.
    """
    ip = _derive(request)
    if ip is None:
        return "unknown"
    if isinstance(ip, str):
        return ip
    if _cloudflare_on() and _in_cloudflare(ip):
        cf_ip = _parse_ip(request.headers.get("cf-connecting-ip"))
        if cf_ip is not None:
            return str(cf_ip)
    return str(ip)


def came_through_cloudflare(request: Request) -> bool:
    """True when Cloudflare is trusted (settings.trust_cloudflare) and the
    client hop is a Cloudflare edge, i.e. the Cloudflare-set headers
    (CF-Connecting-IP, CF-IPCountry) can be believed."""
    if not _cloudflare_on():
        return False
    ip = _derive(request)
    return ip is not None and not isinstance(ip, str) and _in_cloudflare(ip)


def client_ip_key(request: Request) -> str:
    """``slowapi`` ``key_func`` and every other per-IP counter key — same
    derivation as everything else, so the rate limiter, the request ceiling,
    the data budget and the SQL slots bucket by an identical key. An IPv6
    client counts as its /64 (app/ip_key.py)."""
    from app.ip_key import ip_bucket
    return ip_bucket(get_client_ip(request))
