"""Bearer-token auth for the /mcp endpoint.

Verifies the JWT access token (aud=over-mcp), loads the still-active
``api_users`` row, and returns the authenticated context. On any failure it
returns the RFC-9728 ``WWW-Authenticate`` challenge that tells the MCP client
where to find the OAuth metadata — without it, clients can't discover the
auth server.
"""
from __future__ import annotations

import hmac
import uuid
from dataclasses import dataclass

import jwt
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from app.mcp.config import (
    MCP_JWT_AUDIENCE, mcp_jwt_secret, mcp_service_token, mcp_url,
)
from app.mcp.usage import current_api_key, current_server, server_from_path
from app.services.api_access_log import stamp_actor
from app.models.mcp import ApiUser

# Fixed identity of the machine-to-machine "service gateway" principal. This
# UUID is SEEDED as a real api_users row by migration 024 so tool-call usage
# events (mcp_usage_events.api_user_id → api_users.id, NOT NULL FK) still log
# for service traffic. MUST stay in lockstep with that migration's insert.
SERVICE_USER_ID = uuid.UUID("00000000-0000-4000-8000-000000000001")
# The api_users principal every personal-API-key call is logged under (seeded
# by migration 080, for the same NOT NULL FK). The key itself is recorded in
# mcp_usage_events.api_key_id. MUST stay in lockstep with that migration.
API_KEY_USER_ID = uuid.UUID("00000000-0000-4000-8000-000000000002")


@dataclass
class McpUser:
    id: uuid.UUID
    email: str
    tier: str
    client_id: str | None
    api_key_id: uuid.UUID | None = None


def _batch_cost(request: Request) -> int:
    """How many JSON-RPC messages this request carries (a batch counts each)."""
    body = getattr(request, "_json", None)
    return len(body) if isinstance(body, list) else 1


# ── per-user limits for Google-signed-in (JWT) users and personal keys ──────
# Any Google account can sign in, and /mcp is outside the /api request budget,
# so without these one account could keep the five-connection read-only pool
# busy on its own (parallel run_sql calls, each up to its statement timeout).
# A key already has a per-minute limit (api_keys.check_mcp_rate); JWT users
# get one here, and both get a cap on requests RUNNING at once. A batch is
# processed message by message, so a request is one query at a time: capping
# requests caps the user's queries. The service gateway is exempt.
MCP_USER_RATE = "120/minute"
MCP_USER_RUNNING = 4
MCP_BUSY_RETRY_AFTER = 5

_running: dict[str, int] = {}
_SLOTS_KEY = "_mcp_user_slots"


def check_mcp_user_rate(user_id, cost: int = 1) -> int | None:
    """None when this JWT user's call may go ahead; else the seconds until it
    may. The rate limiter's own storage, a bucket per api_users id; a batch is
    charged once per message, as a key's is."""
    import time

    from limits import parse

    from app.rate_limit import limiter
    item = parse(MCP_USER_RATE)
    strategy = limiter.limiter
    if strategy.hit(item, "mcp-user", str(user_id), cost=max(1, cost)):
        return None
    try:
        reset_at, _ = strategy.get_window_stats(item, "mcp-user", str(user_id))
        return max(1, int(reset_at - time.time()))
    except Exception:  # noqa: BLE001
        return 60


def _take_running_slot(request: Request, who: str) -> bool:
    """Hold one of ``who``'s MCP_USER_RUNNING slots until the request ends
    (McpUserSlotMiddleware releases it). False when all are taken."""
    state = request.scope.get("state")
    held = state.get(_SLOTS_KEY) if isinstance(state, dict) else None
    if held is None:
        # Not under the middleware (a unit test calling authenticate
        # directly): nothing would release the slot, so do not take one.
        return True
    if _running.get(who, 0) >= MCP_USER_RUNNING:
        return False
    _running[who] = _running.get(who, 0) + 1
    held.append(who)
    return True


def _release_slots(held: list) -> None:
    for who in held:
        n = _running.get(who, 0) - 1
        if n > 0:
            _running[who] = n
        else:
            _running.pop(who, None)
    held.clear()


class McpUserSlotMiddleware:
    """Pure ASGI: gives each HTTP request a list for the running-query slots
    authenticate() takes, and releases them when the response is done (or the
    request fails). Pure ASGI, not BaseHTTPMiddleware, so the slot is held for
    the whole handler, in the same scope the route sees."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope.get("type") != "http":
            return await self.app(scope, receive, send)
        held: list = []
        scope.setdefault("state", {})[_SLOTS_KEY] = held
        try:
            await self.app(scope, receive, send)
        finally:
            _release_slots(held)


def _too_many(description: str, wait: int) -> JSONResponse:
    return JSONResponse(status_code=429, headers={"Retry-After": str(wait)},
                        content={"error": "rate_limited", "error_description": description})


async def _peek_body(request: Request) -> None:
    """Parse the body now (Starlette caches it for the route) so a batch is
    charged per message, not as one call."""
    try:
        await request.json()
    except Exception:  # noqa: BLE001 — the route answers a parse error itself
        pass


async def _authenticate_key(request: Request, key: str, challenge_fn) -> McpUser | Response:
    """A personal API key on an MCP server: valid, in scope, under its limit."""
    from app.services import api_keys
    try:
        p = await api_keys.verify(key)
    except api_keys.KeyRefused as e:
        stamp_actor(request, "bearer_invalid", None, f"api-key:{e.reason}")
        return challenge_fn("invalid_token", f"API key {e.reason}")
    stamp_actor(request, "api_key", str(p.id), p.label)
    server = current_server.get()
    if not p.allows_mcp(server):
        resp = challenge_fn("insufficient_scope",
                            f"This API key does not open the {server} MCP server")
        resp.status_code = 403
        return resp
    await _peek_body(request)
    wait = api_keys.check_mcp_rate(p, _batch_cost(request))
    if wait is not None:
        return _too_many(f"API key over its MCP limit "
                         f"({api_keys.mcp_limit_for(p)}); retry in {wait}s", wait)
    if not _take_running_slot(request, f"key:{p.id}"):
        return _too_many(f"At most {MCP_USER_RUNNING} MCP requests of this API key "
                         f"may run at once; retry in {MCP_BUSY_RETRY_AFTER}s",
                         MCP_BUSY_RETRY_AFTER)
    current_api_key.set(p.id)
    return McpUser(id=API_KEY_USER_ID, email=f"api-key:{p.prefix}", tier=f"key:{p.tier}",
                   client_id=None, api_key_id=p.id)


def _service_user() -> "McpUser":
    return McpUser(
        id=SERVICE_USER_ID,
        email="service-gateway@over.org.il",
        tier="service",
        client_id=None,
    )


def challenge(
    request: Request, error: str, description: str, resource_metadata: str | None = None
) -> JSONResponse:
    # Which protected-resource metadata to advertise. Defaults to the main /mcp
    # resource; the CBS MCP passes its own so clients discover the right resource
    # (both point at the same authorization server).
    resource_metadata = resource_metadata or f"{mcp_url(request)}/.well-known/oauth-protected-resource"
    resp = JSONResponse(status_code=401, content={"error": error, "error_description": description})
    resp.headers["WWW-Authenticate"] = (
        f'Bearer realm="over-mcp", error="{error}", '
        f'error_description="{description}", resource_metadata="{resource_metadata}"'
    )
    return resp


async def authenticate(
    request: Request, db: AsyncSession, resource_metadata: str | None = None
) -> McpUser | Response:
    """Return a McpUser, or a 401 challenge Response to send back.

    ``resource_metadata`` overrides the WWW-Authenticate metadata URL (the CBS
    MCP passes its own resource's metadata). Token validation is identical for
    every resource — the JWT audience is resource-agnostic and the api_users
    allow-list is shared."""
    def _challenge(err: str, desc: str) -> JSONResponse:
        return challenge(request, err, desc, resource_metadata)

    # Stamp the server for this request's usage rows (app/mcp/usage.py).
    current_server.set(server_from_path(request.url.path))
    current_api_key.set(None)

    # ── personal API key (X-API-Key, or Bearer over_…) ──
    # Checked first: a key is never a JWT and never the service token. Opens
    # only the servers its scopes name (app/services/api_keys.SCOPES) — never
    # the SQL console, which is in no scope.
    from app.services.api_keys import extract_key
    key = extract_key(request.headers)
    if key is not None:
        return await _authenticate_key(request, key, _challenge)

    header = request.headers.get("authorization") or ""
    if not header.lower().startswith("bearer "):
        return _challenge("invalid_token", "Missing Bearer token")
    token = header[7:].strip()

    # ── service-token path (machine-to-machine; bypasses OAuth) ──
    # A trusted gateway presents a static shared secret instead of a per-user
    # JWT. Checked BEFORE jwt.decode / the api_users lookup so the gateway never
    # needs a Google login. Timing-safe compare (hmac.compare_digest also
    # tolerates unequal lengths). OFF entirely unless MCP_SERVICE_TOKEN is set —
    # an empty configured secret can never match a presented token here.
    #
    # SECURITY — MCP_SERVICE_TOKEN is a crown-jewel secret. Invariants:
    #   * NEVER log it. Do not log the raw Authorization header, `token`, or
    #     `svc` here or in any request/response middleware. There is no
    #     header-logging middleware today — keep it that way, or scrub Bearer
    #     tokens if one is ever added.
    #   * Store it in the secrets manager only (never the repo). Rotate by
    #     changing MCP_SERVICE_TOKEN in Render AND in the gateway together
    #     (see app/config.py::mcp_service_token and docs mcp-service-token).
    #   * UNSCOPED, accepted risk: this single token authenticates as the
    #     `service` principal for EVERY MCP resource — the main /mcp
    #     (routes.py), the CBS MCP (cbs_routes.py), the Knesset MCP
    #     (knesset_routes.py), the Ocal MCP (ocal_routes.py) and the whole-site
    #     SQL MCP (sql_routes.py) all call this same authenticate() and none
    #     gate on tier. So one leaked token grants full access to all of them —
    #     including free read-only SQL over every mirrored table. Per-
    #     resource scoping isn't implementable with a bare shared secret (it
    #     carries no claims); doing it properly means either issuing a signed
    #     service JWT with an `aud`/scope claim checked per resource, or minting
    #     one token per resource. Deferred — revisit if a gateway ever needs
    #     access to only a subset of resources.
    svc = mcp_service_token()
    if svc and hmac.compare_digest(token, svc):
        stamp_actor(request, "mcp_service", None, "service")
        return _service_user()

    # ── otherwise: the normal per-user OAuth flow (JWT + api_users) ──
    try:
        claims = jwt.decode(token, mcp_jwt_secret(), algorithms=["HS256"], audience=MCP_JWT_AUDIENCE)
    except Exception:
        return _challenge("invalid_token", "Token invalid or expired")
    if claims.get("typ") == "refresh":
        return _challenge("invalid_token", "Refresh tokens are not accepted here")
    try:
        uid = uuid.UUID(str(claims.get("sub")))
    except (ValueError, TypeError):
        return _challenge("invalid_token", "Malformed token subject")
    user = (await db.execute(
        select(ApiUser).where(ApiUser.id == uid, ApiUser.is_active.is_(True))
    )).scalar_one_or_none()
    if not user:
        return _challenge("invalid_token", "User no longer active")
    # The access log gets the row id only; the admin view resolves it to the
    # address by joining api_users at read time, so the email is stored in
    # ONE table rather than copied into every request row.
    stamp_actor(request, "mcp_user", str(user.id), None)
    await _peek_body(request)
    wait = check_mcp_user_rate(user.id, _batch_cost(request))
    if wait is not None:
        return _too_many(f"Over the MCP limit of a signed-in user ({MCP_USER_RATE}); "
                         f"retry in {wait}s", wait)
    if not _take_running_slot(request, f"user:{user.id}"):
        return _too_many(f"At most {MCP_USER_RUNNING} MCP requests of one user may "
                         f"run at once; retry in {MCP_BUSY_RETRY_AFTER}s",
                         MCP_BUSY_RETRY_AFTER)
    out = McpUser(id=user.id, email=user.email, tier=user.tier, client_id=claims.get("cid"))
    # The tool call that follows can run for a long time on other pools or
    # outbound HTTP; end this read transaction so the pooled connection is not
    # held idle for it. The session opens a fresh one if a handler needs it.
    from app.database import release_connection
    await release_connection(db)
    return out
