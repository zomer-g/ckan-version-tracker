"""Personal API keys: minting, hashing, verification, scopes and rate tiers.

A key is ``over_`` + 43 URL-safe characters (256 random bits). Only its
SHA-256 is stored (auth.api_keys.key_hash); the key itself is returned once, by
the admin endpoint that mints it, and is never logged anywhere.

How a key is presented — either header, never the query string (a URL lands in
proxy logs and browser history):
    Authorization: Bearer over_…
    X-API-Key: over_…

What a key opens is decided by its ``scopes``. Each scope is one API family:
its REST prefixes and its MCP servers (``SCOPES``). Adding a family is one
entry here; nothing else needs to know about it. A key never opens the free
SQL console (/data/mcp) or the admin API: neither is in any scope.

Where keys are checked:
  * REST — app/api_key_middleware.py, before the route runs. A valid key in
    scope puts the principal on ``request.state.api_key``; the rate limiter
    then counts per key at the key's tier (app/rate_limit.py).
  * MCP — app/mcp/auth.authenticate, which also applies the per-key MCP limit
    (``check_mcp_rate``).

Lookups are cached in-process for ``CACHE_SECONDS`` so a busy key does not cost
a database round trip per call. Revoking clears this process's cache at once;
other worker processes notice within ``CACHE_SECONDS``. Expiry is checked on
every call, from the cached row, so it is exact.
"""
from __future__ import annotations

import asyncio
import hashlib
import logging
import secrets
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

KEY_PREFIX = "over_"
_RANDOM_BYTES = 32              # token_urlsafe(32) → 43 characters
DISPLAY_CHARS = len(KEY_PREFIX) + 8
CACHE_SECONDS = 30.0
TOUCH_EVERY_SECONDS = 300.0     # last_used_at is written at most this often


# ── scopes: one per API family ───────────────────────────────────────────────

@dataclass(frozen=True)
class Scope:
    label: str
    rest_prefixes: tuple[str, ...]
    mcp_servers: tuple[str, ...]   # app/mcp/usage.server_from_path names


SCOPES: dict[str, Scope] = {
    "nadlan": Scope('נדל"ן לעם', ("/api/nadlan",), ("nadlan",)),
    "deals": Scope('עסקאות נדל"ן ומכרזי רמ"י', ("/api/deals", "/api/michrazim"), ("deals",)),
    "prices": Scope("מחירים לעם", ("/api/prices",), ("prices",)),
    "questions": Scope("שאלות לעם", ("/api/deep-search", "/api/engagements"), ("questions",)),
    # The site's general public data API: dataset tables and their map layers
    # (/api/tables/geo/layers, /api/tables/{t}/features), the read-only SQL on
    # them, exports and downloads, versions, catalogue listings and the public
    # registers. A key here only raises the limits on routes that are already
    # open to everyone: it is checked before the route, and every admin or
    # write route still demands a site login of its own.
    #
    # Left out on purpose: /api/admin, /api/worker and /api/auth (never in any
    # scope); /api/connector (Looker, its own key); the gov.il/CKAN proxies;
    # Google Drive export; and the language-model routes (/api/nl,
    # /api/decision-analysis, /api/cbs), whose cost a higher tier would multiply.
    "site": Scope("ה-API הכללי של האתר (טבלאות, שכבות מפה, SQL, הורדות)", (
        "/api/tables", "/api/v1", "/api/append", "/api/datasets", "/api/versions",
        "/api/diff", "/api/sources", "/api/organizations", "/api/tags",
        "/api/registries", "/api/stats", "/api/home", "/api/resolve",
        "/api/settlements", "/api/govmap", "/api/govmap-abroad", "/api/buildings",
        "/api/knesset", "/api/knesset-db", "/api/knesset-protocols",
        "/api/avodata", "/api/eden", "/api/emun", "/api/hatzav", "/api/idf",
        "/api/jda", "/api/mankal", "/api/mevaker", "/api/munidata", "/api/ocal",
        "/api/ocoi", "/api/servicescompass",
    ), ()),
    # Declarative analysis recipes run on the site's PostGIS (app/api/analysis.py,
    # docs/analysis-api.md). Given to omap.org.il's server key; the route itself
    # also refuses anonymous callers, so this scope is the only way in.
    "analysis": Scope("ניתוח מתכונים על PostGIS (מפה לעם)", ("/api/analysis",), ()),
    # Uploading building models and their permit plans (app/api/building_models.py).
    # Reading them is open to everyone, with or without a key of any scope
    # (READ_FOR_ALL); every write route there demands this scope.
    "models": Scope("העלאת מודלים של בניינים ותוכניות היתר", ("/api/building-models", "/api/building-jobs"), ()),
}

# Paths no scope may ever open, whatever is added to SCOPES (pinned in tests).
NEVER_IN_SCOPE = ("/api/admin", "/api/worker", "/api/auth", "/api/connector")


# Read by GET with a valid key of ANY scope, at that key's rate: public data whose
# scope is about writing. A נדל"ן לעם key follows its links into the models.
READ_FOR_ALL = ("/api/building-models",)


def _under(path: str, prefix: str) -> bool:
    return path == prefix or path.startswith(prefix + "/")


def scope_of_path(path: str) -> str | None:
    """The scope whose REST family ``path`` belongs to, or None."""
    if any(_under(path, p) for p in NEVER_IN_SCOPE):
        return None
    for name, s in SCOPES.items():
        if any(_under(path, p) for p in s.rest_prefixes):
            return name
    return None


def scope_of_mcp_server(server: str | None) -> str | None:
    for name, s in SCOPES.items():
        if server in s.mcp_servers:
            return name
    return None


def clean_scopes(scopes) -> list[str]:
    """Validated, de-duplicated, in registry order. Raises ValueError."""
    wanted = {str(s).strip() for s in (scopes or []) if str(s).strip()}
    unknown = sorted(wanted - set(SCOPES))
    if unknown:
        raise ValueError(f"unknown scope(s): {', '.join(unknown)}")
    if not wanted:
        raise ValueError("a key needs at least one scope")
    return [s for s in SCOPES if s in wanted]


# ── rate tiers ───────────────────────────────────────────────────────────────

# Multiples of every route's ANONYMOUS per-minute limit (a signed-in site user
# gets settings.signed_in_rate_multiplier, 10 by default). The nadlan family
# limit is 300/minute anonymous, so: basic 3,000, standard 6,000, high 15,000.
TIERS: dict[str, int] = {"basic": 10, "standard": 20, "high": 50}
DEFAULT_TIER = "standard"

# MCP tool calls through a key: this many per minute, times the tier multiple
# (standard: 1,200/minute). A JSON-RPC batch counts once per message in it.
MCP_PER_MINUTE_BASE = 60


# The daily DATA budget (bytes streamed from the metered bulk routes,
# app/api_budget_middleware.py) of a key, as a multiple of one address's
# settings.api_daily_byte_budget (2 GB). Smaller multiples than the request
# tiers: bandwidth is what costs money.
BYTE_TIERS: dict[str, int] = {"basic": 2, "standard": 5, "high": 10}

# How many free-SQL statements a key may have RUNNING at once
# (app/sql_concurrency.py; an address gets 4). The database is shared, so the
# step up is small: the key's own bucket, apart from the address, is the gain.
SQL_RUNNING: dict[str, int] = {"basic": 4, "standard": 6, "high": 8}


def byte_multiplier(tier: str | None) -> int:
    return BYTE_TIERS.get(tier or "", 1)


def sql_running(tier: str | None, default: int) -> int:
    return SQL_RUNNING.get(tier or "", default)


def tier_multiplier(tier: str | None) -> int:
    return TIERS.get(tier or "", 1)


def clean_tier(tier: str | None) -> str:
    t = (tier or DEFAULT_TIER).strip()
    if t not in TIERS:
        raise ValueError(f"tier must be one of: {', '.join(TIERS)}")
    return t


# ── the key itself ───────────────────────────────────────────────────────────

def generate_key() -> str:
    return KEY_PREFIX + secrets.token_urlsafe(_RANDOM_BYTES)


def hash_key(key: str) -> str:
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def display_prefix(key: str) -> str:
    return key[:DISPLAY_CHARS]


def looks_like_key(token: str | None) -> bool:
    return bool(token) and token.startswith(KEY_PREFIX) and len(token) <= 200


def extract_key(headers) -> str | None:
    """The key a request presents, or None when it presents none.

    ``X-API-Key`` wins; otherwise a Bearer token counts only when it has the
    key prefix, so a site login JWT on the same header is left alone. A value in
    X-API-Key is returned even when malformed, so the caller is told it is
    wrong rather than silently served as anonymous."""
    x = (headers.get("x-api-key") or "").strip()
    if x:
        return x[:200]
    auth = headers.get("authorization") or ""
    if auth[:7].lower() == "bearer ":
        tok = auth[7:].strip()
        if looks_like_key(tok):
            return tok
    return None


# ── verification ─────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class ApiKeyPrincipal:
    id: uuid.UUID
    label: str
    prefix: str
    scopes: frozenset[str]
    tier: str
    expires_at: datetime | None
    revoked: bool

    def allows_path(self, path: str, method: str = "POST") -> bool:
        if method in ("GET", "HEAD") and any(_under(path, p) for p in READ_FOR_ALL):
            return True
        s = scope_of_path(path)
        return s is not None and s in self.scopes

    def allows_mcp(self, server: str | None) -> bool:
        s = scope_of_mcp_server(server)
        return s is not None and s in self.scopes

    @property
    def rate_key(self) -> str:
        # Read by app/rate_limit.py: "k:<tier>:<id>".
        return f"k:{self.tier}:{self.id}"


class KeyRefused(Exception):
    """reason: unknown | revoked | expired | malformed"""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


REFUSAL_TEXT = {
    "malformed": "מפתח API לא תקין (צריך להתחיל ב-over_).",
    "unknown": "מפתח API לא מוכר.",
    "revoked": "מפתח ה-API בוטל.",
    "expired": "תוקף מפתח ה-API פג.",
}

_cache: dict[str, tuple[float, ApiKeyPrincipal | None]] = {}
_touched: dict[uuid.UUID, float] = {}


def clear_cache() -> None:
    _cache.clear()


async def _load(key_hash: str) -> ApiKeyPrincipal | None:
    """The key's row, or None. Patched out in tests."""
    from sqlalchemy import select

    from app.database import async_session
    from app.models.api_key import ApiKey
    async with async_session() as s:
        row = (await s.execute(select(ApiKey).where(ApiKey.key_hash == key_hash))
               ).scalar_one_or_none()
        if row is None:
            return None
        return ApiKeyPrincipal(
            id=row.id, label=row.label, prefix=row.key_prefix,
            scopes=frozenset(row.scopes or []), tier=row.tier,
            expires_at=row.expires_at, revoked=row.revoked_at is not None)


async def _touch(key_id: uuid.UUID) -> None:
    try:
        from sqlalchemy import update

        from app.database import async_session
        from app.models.api_key import ApiKey
        async with async_session() as s:
            await s.execute(update(ApiKey).where(ApiKey.id == key_id)
                            .values(last_used_at=datetime.now(timezone.utc)))
            await s.commit()
    except Exception as e:  # noqa: BLE001 — bookkeeping, never load-bearing
        logger.warning("api key last_used_at update failed: %s", e)


def _maybe_touch(key_id: uuid.UUID) -> None:
    now = time.monotonic()
    if now - _touched.get(key_id, -1e9) < TOUCH_EVERY_SECONDS:
        return
    _touched[key_id] = now
    try:
        asyncio.get_running_loop().create_task(_touch(key_id))
    except RuntimeError:
        pass


async def verify(key: str) -> ApiKeyPrincipal:
    """The principal behind ``key``, or KeyRefused(reason)."""
    if not looks_like_key(key):
        raise KeyRefused("malformed")
    h = hash_key(key)
    now = time.monotonic()
    hit = _cache.get(h)
    if hit and hit[0] > now:
        p = hit[1]
    else:
        p = await _load(h)
        if len(_cache) > 10_000:
            _cache.clear()
        _cache[h] = (now + CACHE_SECONDS, p)
    # Looked up by the hash of the whole key, so timing reveals nothing about a
    # stored key: an attacker would need a SHA-256 preimage to make use of it.
    if p is None:
        raise KeyRefused("unknown")
    if p.revoked:
        raise KeyRefused("revoked")
    if p.expires_at is not None and p.expires_at <= datetime.now(timezone.utc):
        raise KeyRefused("expired")
    _maybe_touch(p.id)
    return p


# ── per-key MCP limit ────────────────────────────────────────────────────────

def mcp_limit_for(p: ApiKeyPrincipal) -> str:
    return f"{MCP_PER_MINUTE_BASE * tier_multiplier(p.tier)}/minute"


def check_mcp_rate(p: ApiKeyPrincipal, cost: int = 1) -> int | None:
    """None when the call may go ahead; else the seconds until it may.

    Uses the rate limiter's own storage (memory, or the shared store when one
    is configured), in a bucket of its own per key."""
    from limits import parse

    from app.rate_limit import limiter
    item = parse(mcp_limit_for(p))
    strategy = limiter.limiter
    if strategy.hit(item, "mcp-key", str(p.id), cost=max(1, cost)):
        return None
    try:
        reset_at, _ = strategy.get_window_stats(item, "mcp-key", str(p.id))
        return max(1, int(reset_at - time.time()))
    except Exception:  # noqa: BLE001
        return 60
