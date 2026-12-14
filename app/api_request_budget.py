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

Not counted: the worker's own endpoints (token-authenticated, and the scrape
pipeline depends on them), sign-in, health checks, and the Looker connector
(its own keyed bucket).
"""
from __future__ import annotations

import logging
import time

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse

from app.config import settings

logger = logging.getLogger(__name__)

ANON_PER_MINUTE = 120
ANON_PER_HOUR = 600
ANON_PER_DAY = 3000

_EXEMPT_PREFIXES = ("/api/worker/", "/api/auth/", "/api/health",
                    # Looker Studio: its own shared, keyed bucket (api_budget_middleware).
                    "/api/connector")
_WINDOWS = ((60, "minute"), (3600, "hour"), (86400, "day"))
_MAX_KEYS = 100_000

# key -> [[window_start, count] per window]
_counts: dict[str, list[list[float]]] = {}


def limits_for(key: str) -> tuple[int, int, int] | None:
    from app.rate_limit import API_KEY_PREFIX, USER_KEY_PREFIX
    if key.startswith(API_KEY_PREFIX):
        return None
    base = (ANON_PER_MINUTE, ANON_PER_HOUR, ANON_PER_DAY)
    if key.startswith(USER_KEY_PREFIX):
        m = max(1, int(settings.signed_in_rate_multiplier or 1))
        return tuple(x * m for x in base)
    return base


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
    day = _WINDOWS[-1][0]
    for k in [k for k, s in _counts.items() if now - s[-1][0] >= day]:
        del _counts[k]
    if len(_counts) >= _MAX_KEYS:
        _counts.clear()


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


class ApiRequestBudgetMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        if request.method == "OPTIONS" or not counted(request.url.path):
            return await call_next(request)
        from app.rate_limit import limiter, rate_limit_key
        if not limiter.enabled:  # one switch for every rate limit
            return await call_next(request)
        key = rate_limit_key(request)
        limits = limits_for(key)
        if limits is not None:
            hit = take(key, limits)
            if hit is not None:
                name, retry_after = hit
                logger.info("site-wide ceiling per %s hit by %s on %s",
                            name, key, request.url.path)
                return _blocked(name, retry_after, key)
        return await call_next(request)
