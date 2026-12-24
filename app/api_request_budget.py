"""A site-wide request ceiling, per caller, across the whole public API.

Every route already has its own per-minute limit (app/rate_limit.py), and the
swept families have hourly ones. Neither stops a caller that spreads itself
across routes, or one that simply never stops: on 2026-12-14 one address read
1,596 building tiles in an hour, another walked the cadastre map, another ran
900+ deal searches — none loading a single page of the site, all of it on a
database that does not fit in memory.

So every caller without a personal API key also has one budget for the whole
``/api`` surface:

* an address (not signed in): ``ANON_PER_MINUTE`` / ``ANON_PER_HOUR`` /
  ``ANON_PER_DAY``;
* a signed-in user: the same × ``settings.signed_in_rate_multiplier``;
* a personal API key: not counted here — its tier limits apply (rate_limit.py).

In the hour measured, 759 of 796 addresses made 20 calls or fewer, and every
address that crossed 600 was a script that loaded no page at all.

Map rendering routes — vector tiles, a layer's geo-info, the layer list and
licences, the building-floors and price-map GeoJSON tiles — are counted in a SEPARATE, larger budget per caller
(``MAP_PER_MINUTE`` / ``MAP_PER_HOUR`` / ``MAP_PER_DAY``). A map in a visitor's
browser (omap.org.il and others) cannot carry a secret key, and one pan or zoom
fetches dozens of tiles: on 2026-12-17 one address with a browser on omap hit
the general hourly ceiling and every layer stopped loading. These routes are
cheap and cached (Cache-Control: public, hours), each still has its own
per-minute limit, and a map on them no longer eats the budget of the bulk
routes (SQL, export, features, item-by-item reads), which keep the general
ceiling. Decided by the route, not by Origin/Referer, which anyone can forge.

An anonymous caller that is not one of our own pages has a third, tighter budget:
the human pace (``HUMAN_PER_MINUTE`` / ``_HOUR`` / ``_DAY``), what a person working
with an AI assistant uses. Scripts at volume belong on a personal API key. "Our
own pages" is read from Sec-Fetch-Site / Origin / Referer, because one page view
makes many calls; a client that forges them only gets the general ceiling above,
as before. ``HUMAN_PACE``: ``log`` (default, counts only), ``enforce``, ``off``.

Not counted: the worker's own endpoints (token-authenticated, and the scrape
pipeline depends on them), sign-in, health checks, and the Looker connector
(its own keyed bucket).
"""
from __future__ import annotations

import logging
import os
import re
import time
from collections import OrderedDict
from urllib.parse import urlsplit

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse

from app.config import settings

logger = logging.getLogger(__name__)

ANON_PER_MINUTE = 120
ANON_PER_HOUR = 600
ANON_PER_DAY = 3000

HUMAN_PER_MINUTE = 20
HUMAN_PER_HOUR = 150
HUMAN_PER_DAY = 400

MAP_PER_MINUTE = 600
MAP_PER_HOUR = 10_000
MAP_PER_DAY = 50_000

# /api/tables/{t}/tiles/{z}/{x}/{y}.mvt, /api/tables/{t}/geo-info,
# /api/tables/geo/layers, /api/tables/geo/licences — and the two GeoJSON tile
# layers a map loads on every pan: /api/buildings/floors/{z}/{x}/{y}.geojson and
# /api/deals/price-map/{level}/{z}/{x}/{y}.geojson. Those two were left on the
# general budget until 2026-12-18; browsing omap at zoom 15 could spend an
# address's 600/hour on them alone. Each keeps its own per-minute limit.
_MAP_ROUTE = re.compile(
    r"^/api/(?:tables/(?:[^/]+/tiles/\d+/\d+/\d+\.mvt|[^/]+/geo-info|geo/layers|geo/licences)"
    r"|nadlan/layer/[a-z0-9_]+/tiles/\d+/\d+/\d+\.mvt"
    r"|buildings/floors/\d+/\d+/\d+\.geojson"
    r"|deals/price-map/[a-z]+/\d+/\d+/\d+\.geojson)$")

_EXEMPT_PREFIXES = ("/api/worker/", "/api/auth/", "/api/health",
                    # Looker Studio: its own shared, keyed bucket (api_budget_middleware).
                    "/api/connector")
_WINDOWS = ((60, "minute"), (3600, "hour"), (86400, "day"))
_MAX_KEYS = 100_000

# key -> [[window_start, count] per window], least recently used first. At
# _MAX_KEYS the least recently used keys are evicted, never the whole table:
# clearing it let anyone with enough addresses (an IPv6 /64 holds 2^64) wipe
# every caller's count, their own included. Keys are already /64 for IPv6
# (app/ip_key.py), so a single subscriber cannot fill it anyway.
_counts: OrderedDict[str, list[list[float]]] = OrderedDict()


def is_map_route(path: str) -> bool:
    return bool(_MAP_ROUTE.match(path))


def limits_for(key: str, map_route: bool = False) -> tuple[int, int, int] | None:
    from app.rate_limit import API_KEY_PREFIX, USER_KEY_PREFIX
    if key.startswith(API_KEY_PREFIX):
        return None
    base = ((MAP_PER_MINUTE, MAP_PER_HOUR, MAP_PER_DAY) if map_route
            else (ANON_PER_MINUTE, ANON_PER_HOUR, ANON_PER_DAY))
    if key.startswith(USER_KEY_PREFIX):
        m = max(1, int(settings.signed_in_rate_multiplier or 1))
        return tuple(x * m for x in base)
    return base


def human_pace_mode() -> str:
    mode = (os.environ.get("HUMAN_PACE") or "log").strip().lower()
    return mode if mode in ("log", "enforce", "off") else "log"


def _host(url: str | None) -> str:
    try:
        return (urlsplit(url or "").hostname or "").lower()
    except ValueError:
        return ""


def _calls_from(headers, sites: set[str]) -> bool:
    host = _host(headers.get("origin")) or _host(headers.get("referer"))
    return bool(host) and any(
        s and (host == s or host.endswith("." + s)) for s in sites)


def from_partner_pages(headers) -> bool:
    """A call made by a page of another site we serve: omap.org.il (מפה לעם),
    or one the CORS policy names. Not our own pages."""
    own = {"over.org.il", "www.over.org.il"}
    return _calls_from(headers, ({"omap.org.il", "topo-il-zomerg.xhostd.app"} | {
        _host(o) for o in settings.get_cors_origins()}) - own)


def from_our_pages(headers) -> bool:
    """A call made by a page of this site, or of a site its CORS policy names
    (omap.org.il), rather than by a script or an assistant."""
    if (headers.get("sec-fetch-site") or "").lower() == "same-origin":
        return True
    return _calls_from(headers, {"over.org.il"}) or from_partner_pages(headers)


def counted(path: str) -> bool:
    return path.startswith("/api/") and not path.startswith(_EXEMPT_PREFIXES)


def take(key: str, limits: tuple[int, int, int], now: float | None = None) -> tuple[str, int] | None:
    """Count one request against ``key``. Returns (window name, seconds to wait)
    when a window is already full (the request is not counted), else None."""
    now = time.time() if now is None else now
    slots = _counts.get(key)
    if slots is None:
        if len(_counts) >= _MAX_KEYS:
            _prune(now)
        slots = _counts[key] = [[now, 0] for _ in _WINDOWS]
    else:
        _counts.move_to_end(key)
    for slot, (span, _) in zip(slots, _WINDOWS):
        if now - slot[0] >= span:
            slot[0], slot[1] = now, 0
    for slot, (span, name), limit in zip(slots, _WINDOWS, limits):
        if slot[1] >= limit:
            return name, max(1, int(slot[0] + span - now))
    for slot in slots:
        slot[1] += 1
    return None


def _prune(now: float) -> None:
    """Make room for one new key: drop keys whose day window has run out, then,
    if still full, the least recently used — a live counter survives."""
    day = _WINDOWS[-1][0]
    for k in [k for k, s in _counts.items() if now - s[-1][0] >= day]:
        del _counts[k]
    while len(_counts) >= _MAX_KEYS:
        _counts.popitem(last=False)


def reset() -> None:
    _counts.clear()


_WINDOW_HE = {"minute": "לדקה", "hour": "לשעה", "day": "ליום"}


def _blocked(name: str, retry_after: int, key: str) -> JSONResponse:
    from app.rate_limit import BULK_HINT, USER_KEY_PREFIX, _humanize
    who = "מהחשבון שלכם" if key.startswith(USER_KEY_PREFIX) else "מכתובת ה-IP שלכם"
    detail = (f"יותר מדי בקשות {who} לממשק של האתר — הגעתם לתקרה הכללית "
              f"{_WINDOW_HE[name]}. נסו שוב בעוד {_humanize(retry_after)}. "
              "לשימוש בהיקף גדול צריך מפתח API אישי.")
    return JSONResponse(
        {"detail": detail, "error": f"Site-wide request ceiling per {name} exceeded",
         "retry_after": retry_after, "bulk": BULK_HINT},
        status_code=429, headers={"Retry-After": str(retry_after)})


def _over_human_pace(name: str, retry_after: int) -> JSONResponse:
    from app.rate_limit import BULK_HINT, _humanize
    detail = (f"הממשק הפתוח מיועד לאנשים, גם כשהם עובדים עם עוזר AI: עד {HUMAN_PER_MINUTE} "
              f"קריאות לדקה, {HUMAN_PER_HOUR} לשעה ו-{HUMAN_PER_DAY} ליום לכתובת. "
              f"נסו שוב בעוד {_humanize(retry_after)}. לכמויות גדולות יותר: הורידו את "
              "הקובץ המלא, התחברו לאתר או בקשו מפתח API אישי.")
    return JSONResponse(
        {"detail": detail, "error": f"Anonymous API pace per {name} exceeded",
         "retry_after": retry_after, "bulk": BULK_HINT},
        status_code=429, headers={"Retry-After": str(retry_after)})


class ApiRequestBudgetMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        if request.method == "OPTIONS" or not counted(request.url.path):
            return await call_next(request)
        from app.rate_limit import limiter, rate_limit_key
        if not limiter.enabled:  # one switch for every rate limit
            return await call_next(request)
        key = rate_limit_key(request)
        map_route = is_map_route(request.url.path)
        limits = limits_for(key, map_route)
        if limits is not None:
            refused = self._human_pace(request, key, map_route)
            if refused is not None:
                return refused
            hit = take(f"map|{key}" if map_route else key, limits)
            if hit is not None:
                name, retry_after = hit
                logger.info("site-wide ceiling per %s hit by %s on %s",
                            name, key, request.url.path)
                return _blocked(name, retry_after, key)
        return await call_next(request)

    @staticmethod
    def _human_pace(request: Request, key: str, map_route: bool):
        from app.rate_limit import USER_KEY_PREFIX
        mode = human_pace_mode()
        if (mode == "off" or map_route or key.startswith(USER_KEY_PREFIX)
                or from_our_pages(request.headers)):
            return None
        from app.bot_guard import allowed_address, guard
        from app.client_ip import get_client_ip
        ip = get_client_ip(request)
        if allowed_address(ip):
            return None
        hit = take(f"human|{key}", (HUMAN_PER_MINUTE, HUMAN_PER_HOUR, HUMAN_PER_DAY))
        if hit is None:
            return None
        guard().note_pace(ip)
        return _over_human_pace(*hit) if mode == "enforce" else None
