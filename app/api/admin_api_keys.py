"""Admin management of personal API keys (app/services/api_keys.py).

  GET    /api/admin/api-keys          — every key, with usage (REST + MCP)
  GET    /api/admin/api-keys/options  — the scopes and tiers a key can have
  POST   /api/admin/api-keys          — mint a key; the ONLY response that
                                        ever contains the key itself
  PATCH  /api/admin/api-keys/{id}     — label / scopes / tier / expiry
  POST   /api/admin/api-keys/{id}/revoke — revoke (permanent; the row and its
                                        usage history stay)

The key is never stored, logged or returned again after it is minted.
"""
import logging
import uuid
from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.utils import parse_uuid
from app.auth.dependencies import get_admin_user
from app.database import get_db
from app.models.api_key import ApiKey
from app.models.mcp import McpUsageEvent
from app.models.user import User
from app.rate_limit import limiter
from app.services import api_keys

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/admin/api-keys", tags=["admin-api-keys"])

MAX_LABEL = 120


class ApiKeyOut(BaseModel):
    id: str
    label: str
    key_prefix: str
    scopes: list[str]
    tier: str
    status: str                      # active | revoked | expired
    expires_at: str | None
    revoked_at: str | None
    last_used_at: str | None
    created_at: str
    rest_calls_30d: int = 0
    mcp_calls_30d: int = 0
    mcp_calls_total: int = 0


class ApiKeyCreated(ApiKeyOut):
    key: str                         # shown once


class CreateKey(BaseModel):
    label: str
    scopes: list[str]
    tier: str = api_keys.DEFAULT_TIER
    expires_at: datetime | None = None
    expires_in_days: int | None = None


class UpdateKey(BaseModel):
    label: str | None = None
    scopes: list[str] | None = None
    tier: str | None = None
    expires_at: datetime | None = None
    clear_expiry: bool = False


def _iso(d: datetime | None) -> str | None:
    return d.isoformat() if d else None


def _aware(d: datetime | None) -> datetime | None:
    if d is not None and d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return d


def _status(k: ApiKey) -> str:
    if k.revoked_at is not None:
        return "revoked"
    exp = _aware(k.expires_at)
    if exp is not None and exp <= datetime.now(timezone.utc):
        return "expired"
    return "active"


def _out(k: ApiKey, usage: dict | None = None) -> dict:
    u = usage or {}
    return dict(
        id=str(k.id), label=k.label, key_prefix=k.key_prefix,
        scopes=list(k.scopes or []), tier=k.tier, status=_status(k),
        expires_at=_iso(k.expires_at), revoked_at=_iso(k.revoked_at),
        last_used_at=_iso(k.last_used_at), created_at=_iso(k.created_at) or "",
        rest_calls_30d=int(u.get("rest_30d") or 0),
        mcp_calls_30d=int(u.get("mcp_30d") or 0),
        mcp_calls_total=int(u.get("mcp_total") or 0),
    )


def _label(v: str | None) -> str:
    v = (v or "").strip()
    if not v:
        raise HTTPException(status_code=400, detail="נדרש שם (תווית) למפתח")
    return v[:MAX_LABEL]


def _validated(fn, value):
    try:
        return fn(value)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e


def _future(d: datetime | None) -> datetime | None:
    d = _aware(d)
    if d is not None and d <= datetime.now(timezone.utc):
        raise HTTPException(status_code=400, detail="תאריך התפוגה כבר עבר")
    return d


@router.get("/options")
@limiter.limit("60/minute")
async def api_key_options(request: Request, user: User = Depends(get_admin_user)):
    return {
        "scopes": [{"id": k, "label": s.label, "rest": list(s.rest_prefixes),
                    "mcp": list(s.mcp_servers)} for k, s in api_keys.SCOPES.items()],
        "tiers": [{"id": t, "multiplier": m, "mcp_per_minute": api_keys.MCP_PER_MINUTE_BASE * m}
                  for t, m in api_keys.TIERS.items()],
        "default_tier": api_keys.DEFAULT_TIER,
    }


@router.get("", response_model=list[ApiKeyOut])
@limiter.limit("60/minute")
async def list_api_keys(
    request: Request,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    usage: dict[str, dict] = {}
    # First, because a failure here rolls the session back, which would expire
    # any rows already loaded.
    try:
        rows = (await db.execute(text(
            "SELECT actor_id, sum(hits) FROM api_access_log "
            "WHERE actor_kind = 'api_key' AND ts >= now() - interval '30 days' "
            "AND area NOT LIKE 'mcp:%' GROUP BY actor_id"))).all()
        for kid, n in rows:
            usage.setdefault(str(kid), {})["rest_30d"] = n
    except Exception as e:  # noqa: BLE001 — usage is a nicety, the list is not
        logger.warning("api key REST usage query failed: %s", e)
        await db.rollback()
    keys = (await db.execute(select(ApiKey).order_by(ApiKey.created_at.desc()))).scalars().all()
    if keys:
        since = datetime.now(timezone.utc) - timedelta(days=30)
        for kid, total, recent in (await db.execute(
            select(McpUsageEvent.api_key_id, func.count(McpUsageEvent.id),
                   func.count(McpUsageEvent.id).filter(McpUsageEvent.created_at >= since))
            .where(McpUsageEvent.api_key_id.is_not(None))
            .group_by(McpUsageEvent.api_key_id))).all():
            usage.setdefault(str(kid), {}).update(mcp_total=total, mcp_30d=recent)
    return [_out(k, usage.get(str(k.id))) for k in keys]


@router.post("", response_model=ApiKeyCreated, status_code=201)
@limiter.limit("20/minute")
async def create_api_key(
    request: Request,
    body: CreateKey,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    expires_at = body.expires_at
    if expires_at is None and body.expires_in_days:
        if not 1 <= body.expires_in_days <= 3650:
            raise HTTPException(status_code=400, detail="תפוגה: 1 עד 3650 ימים")
        expires_at = datetime.now(timezone.utc) + timedelta(days=body.expires_in_days)
    key = api_keys.generate_key()
    k = ApiKey(
        id=uuid.uuid4(), label=_label(body.label),
        key_prefix=api_keys.display_prefix(key), key_hash=api_keys.hash_key(key),
        scopes=_validated(api_keys.clean_scopes, body.scopes),
        tier=_validated(api_keys.clean_tier, body.tier),
        expires_at=_future(expires_at), created_by=user.id,
    )
    db.add(k)
    await db.commit()
    await db.refresh(k)
    # The id and prefix only — never the key.
    logger.info("API key minted: %s (%s) scopes=%s by admin %s",
                k.id, k.key_prefix, k.scopes, user.id)
    return {**_out(k), "key": key}


async def _get(db: AsyncSession, key_id: str) -> ApiKey:
    k = (await db.execute(select(ApiKey).where(ApiKey.id == parse_uuid(key_id, "key_id"))
                          )).scalar_one_or_none()
    if not k:
        raise HTTPException(status_code=404, detail="מפתח לא נמצא")
    return k


@router.patch("/{key_id}", response_model=ApiKeyOut)
@limiter.limit("30/minute")
async def update_api_key(
    request: Request,
    key_id: str,
    body: UpdateKey,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    k = await _get(db, key_id)
    if k.revoked_at is not None:
        raise HTTPException(status_code=409, detail="מפתח שבוטל אינו ניתן לעריכה")
    if body.label is not None:
        k.label = _label(body.label)
    if body.scopes is not None:
        k.scopes = _validated(api_keys.clean_scopes, body.scopes)
    if body.tier is not None:
        k.tier = _validated(api_keys.clean_tier, body.tier)
    if body.clear_expiry:
        k.expires_at = None
    elif body.expires_at is not None:
        k.expires_at = _future(body.expires_at)
    k.updated_at = datetime.now(timezone.utc)
    await db.commit()
    await db.refresh(k)
    api_keys.clear_cache()
    return _out(k)


@router.post("/{key_id}/revoke", response_model=ApiKeyOut)
@limiter.limit("30/minute")
async def revoke_api_key(
    request: Request,
    key_id: str,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    k = await _get(db, key_id)
    if k.revoked_at is None:
        k.revoked_at = datetime.now(timezone.utc)
        k.updated_at = k.revoked_at
        await db.commit()
        await db.refresh(k)
        logger.info("API key revoked: %s (%s) by admin %s", k.id, k.key_prefix, user.id)
    # This process forgets it now; other worker processes within CACHE_SECONDS.
    api_keys.clear_cache()
    return _out(k)
