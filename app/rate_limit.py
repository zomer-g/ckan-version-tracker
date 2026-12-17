import re

from fastapi import Request
from fastapi.responses import JSONResponse
from slowapi import Limiter
from slowapi.errors import RateLimitExceeded

from app.client_ip import client_ip_key
from app.config import settings

USER_KEY_PREFIX = "u:"
API_KEY_PREFIX = "k:"   # "k:<tier>:<key id>" — app/services/api_keys.ApiKeyPrincipal.rate_key


def rate_limit_key(request: Request) -> str:
    """Who a per-minute limit counts against.

    A caller with a valid site token is counted per user (``u:<id>``), so a
    signed-in collector is not lumped in with everyone behind its address and
    gets the signed-in tier (see TieredLimiter). Everyone else is counted by the
    REAL client IP (app/client_ip.py), never slowapi's get_remote_address, which
    behind a proxy collapses every limit into one global bucket.

    A personal API key, already verified and scope-checked by
    app/api_key_middleware.py, is counted per KEY at the key's tier.
    """
    principal = getattr(request.state, "api_key", None)
    if principal is not None:
        return principal.rate_key
    auth = request.headers.get("authorization") or ""
    if auth[:7].lower() == "bearer ":
        token = auth[7:].strip()
        if token:
            from app.auth.security import decode_access_token
            uid = decode_access_token(token)
            if uid:
                return f"{USER_KEY_PREFIX}{uid}"
    return client_ip_key(request)


_AMOUNT = re.compile(r"^\s*(\d+)")


def scale_limit(limit: str, factor: int) -> str:
    """``"60/minute"`` × 10 → ``"600/minute"``; every ``;``-separated part."""
    if factor <= 1:
        return limit
    return ";".join(_AMOUNT.sub(lambda m: str(int(m.group(1)) * factor), part)
                    for part in limit.split(";"))


class TieredLimiter(Limiter):
    """slowapi's Limiter with a signed-in tier on every string limit.

    ``@limiter.limit("60/minute")`` (with the default key) becomes a limit whose
    amount depends on who is asking: 60/minute for an address, the configured
    multiple for a signed-in user. slowapi only resolves amounts per key for a
    *callable* limit, so the string is wrapped in one; the declared string is
    kept in ``declared`` for introspection (tests, docs).

    A limit given its own ``key_func`` (SQL's per-client key, the worker
    progress key) keeps its declared amount for every key that key function
    makes — except a personal API key's (``k:…``, which sql_client_key returns
    for a keyed request), which is scaled by the key's tier like anywhere else.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.declared: dict[str, list[str]] = {}         # route's own limits
        self.declared_shared: dict[str, list[str]] = {}  # family-wide (shared_limit)

    def _tiered(self, limit_value, users: bool = True):
        def provider(key: str) -> str:
            if key.startswith(API_KEY_PREFIX):
                from app.services.api_keys import tier_multiplier
                return scale_limit(limit_value, tier_multiplier(key.split(":", 2)[1]))
            if users and key.startswith(USER_KEY_PREFIX):
                return scale_limit(limit_value, int(settings.signed_in_rate_multiplier or 1))
            return limit_value
        return provider

    @staticmethod
    def _record(into: dict, limit_value, decorator):
        def wrap(func):
            if isinstance(limit_value, str):
                into.setdefault(f"{func.__module__}.{func.__name__}", []).append(limit_value)
            return decorator(func)
        return wrap

    def limit(self, limit_value, key_func=None, *args, **kwargs):
        value = self._tiered(limit_value, users=key_func is None) \
            if isinstance(limit_value, str) else limit_value
        return self._record(self.declared, limit_value, super().limit(value, key_func, *args, **kwargs))

    def shared_limit(self, limit_value, scope, key_func=None, *args, **kwargs):
        value = self._tiered(limit_value, users=key_func is None) \
            if isinstance(limit_value, str) else limit_value
        return self._record(self.declared_shared, limit_value, super().shared_limit(value, scope, key_func, *args, **kwargs))

    def declared_amounts(self, name: str) -> list[int]:
        """The anonymous per-period amounts of the route's own limits (not the
        family-wide shared ones) on ``name`` (``module.function``); empty when
        the route has no limit."""
        return [int(_AMOUNT.match(v).group(1)) for v in self.declared.get(name, [])]


# key_style="endpoint": one bucket per ROUTE (the view function), not per URL.
# slowapi's default ("url") keys every bucket by the literal path, so
# /api/nadlan/parcel/1/2 and /api/nadlan/parcel/1/3 each got a fresh 60/minute
# and a sweep over ids was never limited at all — on 25.11 one address made
# 126,746 calls to one such route in nine hours without a single 429.
#
# headers_enabled stays OFF: slowapi injects its X-RateLimit-* headers from
# inside the endpoint wrapper and hard-fails unless every limited endpoint
# declares a `response: Response` parameter — which none of ours do. The 429
# handler below sets Retry-After itself, which is the header that matters.
limiter = TieredLimiter(key_func=rate_limit_key, key_style="endpoint")


# Hourly ceilings for anonymous callers on the routes item-by-item crawlers
# sweep. The per-minute limits stop a burst but not a steady sweep: on
# 2026-12-14 one address read 2,130 parcels an hour at ~35/minute, another ran
# 1,230 deal searches an hour, another walked the cadastre map in ~1 km tiles —
# each under every per-minute limit, around the clock, on a database that does
# not fit in memory. A person browsing stays far below these; a signed-in user
# or an API key gets the usual tier multiple (TieredLimiter), and the 429 says
# where the bulk downloads are.
NADLAN_PER_HOUR = "600/hour"
DEALS_PER_HOUR = "400/hour"
MAP_FEATURES_PER_HOUR = "300/hour"
PRICES_TABLE_PER_HOUR = "300/hour"


# Sent with every 429, so a collector that hits a limit learns the sanctioned
# ways to get data at scale instead of rotating addresses.
BULK_HINT = {
    "he": "לאיסוף בהיקף גדול: התחברו לאתר ושלחו Authorization: Bearer <token>, "
          "או בקשו מפתח API אישי ושלחו X-API-Key — המגבלות גבוהות פי כמה; "
          "או משכו טבלה שלמה בבת אחת "
          "(‎/api/append/{id}/download.csv, קובצי Parquet, או SQL ב-/data) "
          "במקום פריט-פריט. פירוט: https://over.org.il/api#limits",
    "en": "For bulk collection: sign in and send Authorization: Bearer <token>, "
          "or ask for a personal API key and send X-API-Key (limits are several "
          "times higher), or pull a whole table at "
          "once (/api/append/{id}/download.csv, Parquet files, or SQL at /data) "
          "instead of item by item. See https://over.org.il/api#limits",
}


def _retry_after_seconds(request: Request) -> int | None:
    """Seconds until the hit window reopens, or None if the storage can't say."""
    try:
        limit = request.state.view_rate_limit
        reset_at, _remaining = limiter.limiter.get_window_stats(limit[0], *limit[1])
        import time

        return max(1, int(reset_at - time.time()))
    except Exception:
        return None


def _humanize(seconds: int | None) -> str:
    if not seconds:
        return "מעט"
    if seconds < 60:
        return f"{seconds} שניות"
    minutes = (seconds + 59) // 60
    if minutes < 60:
        return f"{minutes} דקות"
    hours = (minutes + 59) // 60
    return f"{hours} שעות"


def rate_limit_exceeded_handler(request: Request, exc: RateLimitExceeded) -> JSONResponse:
    """Answer a 429 in the shape the frontend actually reads.

    slowapi's default handler returns ``{"error": "Rate limit exceeded: …"}``,
    but api/client.ts only looks at ``detail`` — so every rate limit surfaced in
    the UI as a bare "שגיאת שרת (429)" with no hint that waiting fixes it. Same
    status, same headers, but a Hebrew ``detail`` that says how long to wait.
    """
    retry_after = _retry_after_seconds(request)
    rk = rate_limit_key(request)
    who = ("ממפתח ה-API שלכם" if rk.startswith(API_KEY_PREFIX)
           else "מהחשבון שלכם" if rk.startswith(USER_KEY_PREFIX)
           else "מכתובת ה-IP שלכם")
    detail = (
        f"יותר מדי בקשות {who} — הגעתם למגבלת הקצב של הפעולה הזו "
        f"({exc.detail}). נסו שוב בעוד {_humanize(retry_after)}."
    )
    response = JSONResponse(
        {"detail": detail, "error": f"Rate limit exceeded: {exc.detail}",
         "retry_after": retry_after, "bulk": BULK_HINT},
        status_code=429,
    )
    if retry_after:
        response.headers["Retry-After"] = str(retry_after)
    return response
