"""Bot guard: refuses scripted page loads, blocked networks and network floods.

Why the per-address limits were not enough (measured 2026-12-24): one campaign
opened /data?q=<SQL> 8,670 times in a day from 7,185 addresses, almost every
address once. Each load pulled the whole page (about 15 requests), so it was
about 35% of the site's traffic, and no per-address counter ever saw a second
hit. What the addresses share is the network: ~200 /24s of proxy and hosting
ranges.

What it does, for requests that reach the public host only:

* ``BOT_BLOCK_CIDRS``: comma-separated networks to refuse (403).
* Scripted user agents (built-in list + ``BOT_BLOCK_UA``, a regex) and an empty
  one: 403 on PAGES only. The JSON API is for scripts, and has its own limits
  (app/api_request_budget.py).
* An hourly budget per network, ``BOT_LIMIT_NARROW`` (/24, IPv6 /48) and
  ``BOT_LIMIT_WIDE`` (/16, IPv6 /32): 429 until the hour ends. Pages and /api
  calls count; static files and map tiles do not.

Never touched: the worker and admin routes, sign-in, the MCP servers (every one
needs a sign-in, and all claude.ai users arrive from ONE Anthropic /24, so a
network budget there would lock them out together), health checks, discovery
files, other hosts and private peers.

omap.org.il (מפה לעם) lives on this API and is never refused here, in any mode:
its pages' /api calls (Origin / Referer) skip the guard whatever network the
visitor is on (a VPN exits from the very ranges on the block list), and its
server, which makes some calls without a key, skips both the guard and the human
pace by address: private peers, and ``BOT_ALLOW_CIDRS``. The per-address limits
that applied to it before still do.

An /api request with an API key or a
valid site token skips the guard: those have limits of their own. Search
engines skip the user-agent and budget rules, not the network list, since a
user agent can be forged.

There is deliberately no "Chrome version from the future" rule: Chrome moved to
a two-week cycle in September 2026 (160 was stable on 2026-12-24), so a number
that looks early is usually a real visitor.

``BOT_GUARD``: ``log`` (default; counts what it would refuse), ``enforce``,
``off``. Every ten minutes one ``[bot-guard]`` line goes to the runtime log, by
network prefix only, never a full address. In memory, per process: the site
runs as one instance. Settings are read once: change the variable and restart.
"""
from __future__ import annotations

import ipaddress
import logging
import os
import re
import time
from collections import Counter
from dataclasses import dataclass

from starlette.datastructures import Headers
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse

from app.client_ip import get_client_ip

logger = logging.getLogger(__name__)

GOOD_BOTS = re.compile(
    r"Googlebot|Google-InspectionTool|GoogleOther|Storebot-Google|AdsBot-Google|"
    r"Mediapartners-Google|APIs-Google|bingbot|BingPreview|DuckDuckBot|Applebot|"
    r"YandexBot|facebookexternalhit|Twitterbot|LinkedInBot|WhatsApp|TelegramBot|"
    r"Slackbot|Discordbot|OAI-SearchBot|ChatGPT-User|PerplexityBot|Perplexity-User|"
    r"Claude-User|Claude-SearchBot", re.I)

BAD_UA = re.compile(
    r"HeadlessChrome|PhantomJS|Puppeteer|Playwright|python-requests|python-urllib|"
    r"python-httpx|aiohttp|Go-http-client|okhttp|^Java/|libwww-perl|Scrapy|"
    r"node-fetch|axios/|undici|Bytespider|PetalBot|MJ12bot|DotBot|SemrushBot|"
    r"AhrefsBot|DataForSeoBot|Barkrowler|BLEXBot|serpstatbot|ImagesiftBot|"
    r"Amazonbot|SeekportBot|Sogou|YisouSpider|zoominfobot|MauiBot|AwarioBot", re.I)

PUBLIC_HOSTS = frozenset({"over.org.il", "www.over.org.il"})

# Where omap.org.il's server calls from (xhostd's egress; measured 2026-12-24).
# Its other route in is a private address, which is always let through.
DEFAULT_ALLOW = "77.216.131.177/32"

HOUR = 3600
SUMMARY_EVERY = 600
_MAX_NETWORKS = 200_000

_EXEMPT_PREFIXES = ("/api/worker/", "/api/admin", "/api/auth/", "/api/health",
                    "/api/connector", "/admin", "/login", "/.well-known/", "/assets/")
_EXEMPT_EXACT = frozenset({"/healthz", "/readyz"})
_STATIC = re.compile(r"\.(?:js|css|map|svg|png|jpe?g|gif|webp|ico|woff2?|txt|xml|"
                     r"json|webmanifest|html)$", re.I)


@dataclass(frozen=True)
class GuardConfig:
    mode: str = "log"
    cidrs: tuple = ()
    allow: tuple = ()
    extra_ua: re.Pattern | None = None
    narrow: int = 1500
    wide: int = 5000


def _int(raw: str | None, default: int) -> int:
    try:
        n = int(raw or "")
    except ValueError:
        return default
    return n if n > 0 else default


def _networks(raw: str | None) -> tuple:
    nets = []
    for item in (raw or "").split(","):
        if not item.strip():
            continue
        try:
            nets.append(ipaddress.ip_network(item.strip(), strict=False))
        except ValueError:
            logger.warning("[bot-guard] ignoring invalid network %r", item)
    return tuple(nets)


def read_config(env=os.environ) -> GuardConfig:
    mode = (env.get("BOT_GUARD") or "log").strip().lower()
    if mode not in ("log", "enforce", "off"):
        logger.warning("[bot-guard] unknown BOT_GUARD=%r, using log", mode)
        mode = "log"
    extra = None
    if env.get("BOT_BLOCK_UA"):
        try:
            extra = re.compile(env["BOT_BLOCK_UA"], re.I)
        except re.error:
            logger.warning("[bot-guard] BOT_BLOCK_UA is not a valid regex; ignored")
    return GuardConfig(mode, _networks(env.get("BOT_BLOCK_CIDRS")),
                       _networks(env.get("BOT_ALLOW_CIDRS") or DEFAULT_ALLOW), extra,
                       _int(env.get("BOT_LIMIT_NARROW"), 1500),
                       _int(env.get("BOT_LIMIT_WIDE"), 5000))


def _parse(ip: str):
    try:
        addr = ipaddress.ip_address(ip)
    except ValueError:
        return None
    return getattr(addr, "ipv4_mapped", None) or addr


def networks_of(addr) -> tuple[str, str]:
    bits = (24, 16) if addr.version == 4 else (48, 32)
    return tuple(str(ipaddress.ip_network((addr, b), strict=False)) for b in bits)


def kind_of(path: str) -> str | None:
    """'api' | 'page' for a request the guard looks at, else None."""
    from app.services.api_access_log import is_mcp_path
    if path in _EXEMPT_EXACT or path.startswith(_EXEMPT_PREFIXES) or is_mcp_path(path):
        return None
    if path.startswith("/api/"):
        from app.api_request_budget import is_map_route
        return None if is_map_route(path) else "api"
    return None if _STATIC.search(path) else "page"


class Guard:
    def __init__(self, config: GuardConfig, now: float | None = None):
        now = time.time() if now is None else now
        self.config = config
        self.hour_start = now
        self.counts: Counter = Counter()
        self._new_summary(now)

    def _new_summary(self, now: float) -> None:
        self.summary_start = now
        self.seen = 0
        self.nets: Counter = Counter()
        self.agents: Counter = Counter()
        self.blocked: Counter = Counter()
        self.pace: Counter = Counter()

    def note_pace(self, ip: str) -> None:
        """An anonymous API client over the human pace (api_request_budget)."""
        addr = _parse(ip)
        if addr is not None:
            self.pace[networks_of(addr)[0]] += 1

    def check(self, addr, ua: str, kind: str, now: float | None = None):
        """None to let the request through, else (status, reason)."""
        now = time.time() if now is None else now
        if now - self.hour_start >= HOUR or len(self.counts) > _MAX_NETWORKS:
            self.hour_start = now
            self.counts.clear()
        self._summarize(now)

        ua = (ua or "").strip()
        narrow, wide = networks_of(addr)
        self.seen += 1
        self.nets[narrow] += 1
        self.agents[ua[:110] or "(none)"] += 1

        verdict = self._verdict(addr, ua, kind, narrow, wide)
        if verdict is None:
            return None
        self.blocked[f"{verdict[0]} {verdict[1]}"] += 1
        return verdict if self.config.mode == "enforce" else None

    def _verdict(self, addr, ua, kind, narrow, wide):
        c = self.config
        if any(addr.version == n.version and addr in n for n in c.cidrs):
            return 403, "network list"
        if ua and GOOD_BOTS.search(ua):
            return None
        if kind == "page" and (not ua or BAD_UA.search(ua)
                               or (c.extra_ua and c.extra_ua.search(ua))):
            return 403, "user agent"
        self.counts[narrow] += 1
        self.counts[wide] += 1
        if self.counts[narrow] > c.narrow:
            return 429, f"budget {narrow}"
        if self.counts[wide] > c.wide:
            return 429, f"budget {wide}"
        return None

    def retry_after(self, now: float | None = None) -> int:
        now = time.time() if now is None else now
        return max(1, int(self.hour_start + HOUR - now))

    def _summarize(self, now: float) -> None:
        if now - self.summary_start < SUMMARY_EVERY:
            return
        if self.seen:
            def top(c, n):
                return " | ".join(f"{v} {k}" for k, v in c.most_common(n)) or "none"
            logger.info("[bot-guard] mode=%s %dm: %d requests; refused: %s; "
                        "over human pace: %s; networks: %s; agents: %s",
                        self.config.mode, round((now - self.summary_start) / 60),
                        self.seen, top(self.blocked, 8), top(self.pace, 8),
                        top(self.nets, 15), top(self.agents, 12))
        self._new_summary(now)


_guard: Guard | None = None


def guard() -> Guard:
    global _guard
    if _guard is None:
        _guard = Guard(read_config())
    return _guard


def reset(config: GuardConfig | None = None) -> None:
    """Tests only."""
    global _guard
    _guard = Guard(config) if config else None


def allowed_address(ip: str) -> bool:
    """Our own servers: a private peer, or an address in BOT_ALLOW_CIDRS."""
    addr = _parse(ip)
    if addr is None:
        return False
    return not addr.is_global or any(
        addr.version == n.version and addr in n for n in guard().config.allow)


def _has_credentials(headers: Headers) -> bool:
    from app.auth.security import decode_access_token
    from app.services.api_keys import extract_key
    if extract_key(headers) is not None:
        return True          # verified, or refused with 401, further in
    auth = headers.get("authorization") or ""
    return auth[:7].lower() == "bearer " and bool(decode_access_token(auth[7:].strip()))


def _refusal(status: int, kind: str, retry_after: int):
    headers = {"Cache-Control": "no-store"}
    if status == 429:
        headers["Retry-After"] = str(retry_after)
    if kind == "page":
        return PlainTextResponse(
            "Too many requests" if status == 429 else "Forbidden",
            status_code=status, headers=headers)
    from app.rate_limit import BULK_HINT
    detail = ("יותר מדי בקשות מהרשת שלכם. נסו שוב מאוחר יותר, או השתמשו במפתח API אישי."
              if status == 429 else
              "הגישה מהרשת הזו חסומה בגלל איסוף אוטומטי. לגישה מסודרת בקשו מפתח API אישי.")
    return JSONResponse({"detail": detail, "error": "bot_guard", "bulk": BULK_HINT},
                        status_code=status, headers=headers)


class BotGuardMiddleware:
    """Pure ASGI, so a streamed response passes through untouched."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            refusal = self._check(scope)
            if refusal is not None:
                return await refusal(scope, receive, send)
        return await self.app(scope, receive, send)

    @staticmethod
    def _check(scope):
        g = guard()
        if g.config.mode == "off" or scope.get("method") == "OPTIONS":
            return None
        kind = kind_of(scope.get("path", ""))
        if kind is None:
            return None
        headers = Headers(scope=scope)
        if (headers.get("host") or "").lower().split(":")[0] not in PUBLIC_HOSTS:
            return None
        addr = _parse(get_client_ip(Request(scope)))
        if addr is None or allowed_address(str(addr)):
            return None
        if kind == "api":
            from app.api_request_budget import from_partner_pages
            if from_partner_pages(headers) or _has_credentials(headers):
                return None
        verdict = g.check(addr, headers.get("user-agent") or "", kind)
        return None if verdict is None else _refusal(verdict[0], kind, g.retry_after())
