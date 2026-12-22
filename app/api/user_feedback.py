"""The public feedback page (/feedback): what users and agents raised, and what was done.

Read side (public, rate-limited):
* ``GET /api/feedback`` — published entries, newest first. The reporter's name
  is included only when they asked to be named (``reporter_public``); otherwise
  the field is absent, not empty, so nothing about them reaches the page.

Write side (admin only):
* ``GET    /api/admin/feedback``       — every entry, drafts and names included.
* ``POST   /api/admin/feedback``       — add one.
* ``PUT    /api/admin/feedback/{id}``  — replace one.
* ``DELETE /api/admin/feedback/{id}``  — remove one.

See app/models/user_feedback.py.
"""
import logging
import uuid
from datetime import date, datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field, field_validator
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.dependencies import get_admin_user
from app.database import get_db
from app.models.user import User
from app.models.user_feedback import UserFeedback
from app.rate_limit import limiter

logger = logging.getLogger(__name__)

PRODUCTS = {"over", "omap", "both"}
VERDICTS = {"correct", "partly", "incorrect", "unclear_docs", "open"}
STATUSES = {"received", "in_progress", "done", "declined"}

router = APIRouter(prefix="/api/feedback", tags=["feedback"])
admin_router = APIRouter(prefix="/api/admin/feedback", tags=["admin"])


class FeedbackIn(BaseModel):
    received_on: date
    product: str = "over"
    topic: str = Field(..., min_length=1, max_length=200)
    summary: str = Field(..., min_length=1, max_length=10000)
    reporter_name: str | None = Field(None, max_length=200)
    reporter_public: bool = False
    verdict: str = "open"
    status: str = "received"
    response: str | None = Field(None, max_length=10000)
    link: str | None = Field(None, max_length=500)
    published: bool = False

    @field_validator("product")
    @classmethod
    def _product(cls, v: str) -> str:
        if v not in PRODUCTS:
            raise ValueError(f"product must be one of {sorted(PRODUCTS)}")
        return v

    @field_validator("verdict")
    @classmethod
    def _verdict(cls, v: str) -> str:
        if v not in VERDICTS:
            raise ValueError(f"verdict must be one of {sorted(VERDICTS)}")
        return v

    @field_validator("status")
    @classmethod
    def _status(cls, v: str) -> str:
        if v not in STATUSES:
            raise ValueError(f"status must be one of {sorted(STATUSES)}")
        return v

    @field_validator("link")
    @classmethod
    def _link(cls, v: str | None) -> str | None:
        v = (v or "").strip() or None
        if v and not v.startswith(("https://", "http://", "/")):
            raise ValueError("link must be an http(s) URL or a site path")
        return v

    @field_validator("reporter_name", "response")
    @classmethod
    def _blank_is_none(cls, v: str | None) -> str | None:
        return (v or "").strip() or None


def public_view(row: UserFeedback) -> dict:
    """What the public page may see of one entry. The name only by consent."""
    out = {
        "id": str(row.id),
        "received_on": row.received_on.isoformat(),
        "product": row.product,
        "topic": row.topic,
        "summary": row.summary,
        "verdict": row.verdict,
        "status": row.status,
        "response": row.response,
        "link": row.link,
        "updated_at": row.updated_at.isoformat() if row.updated_at else None,
    }
    if row.reporter_public and row.reporter_name:
        out["reporter_name"] = row.reporter_name
    return out


def admin_view(row: UserFeedback) -> dict:
    out = public_view(row)
    out.update(
        reporter_name=row.reporter_name,
        reporter_public=row.reporter_public,
        published=row.published,
        updated_by=row.updated_by,
    )
    return out


@router.get("")
@limiter.limit("60/minute")
async def list_feedback(request: Request, db: AsyncSession = Depends(get_db)) -> dict:
    """Published feedback, newest first."""
    rows = (
        await db.execute(
            select(UserFeedback)
            .where(UserFeedback.published.is_(True))
            .order_by(UserFeedback.received_on.desc(), UserFeedback.created_at.desc())
        )
    ).scalars().all()
    return {"items": [public_view(r) for r in rows]}


@admin_router.get("")
async def admin_list_feedback(
    _admin: User = Depends(get_admin_user), db: AsyncSession = Depends(get_db)
) -> dict:
    rows = (
        await db.execute(
            select(UserFeedback).order_by(
                UserFeedback.received_on.desc(), UserFeedback.created_at.desc()
            )
        )
    ).scalars().all()
    return {"items": [admin_view(r) for r in rows]}


def _apply(row: UserFeedback, body: FeedbackIn, admin: User) -> None:
    for k, v in body.model_dump().items():
        setattr(row, k, v)
    row.updated_at = datetime.now(timezone.utc)
    row.updated_by = admin.email


@admin_router.post("")
async def admin_create_feedback(
    body: FeedbackIn,
    admin: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
) -> dict:
    row = UserFeedback(id=uuid.uuid4(), created_at=datetime.now(timezone.utc))
    _apply(row, body, admin)
    db.add(row)
    await db.commit()
    logger.info("user_feedback created %s by %s", row.id, admin.email)
    return admin_view(row)


async def _get(db: AsyncSession, feedback_id: str) -> UserFeedback:
    try:
        fid = uuid.UUID(feedback_id)
    except ValueError:
        raise HTTPException(status_code=404, detail="not found")
    row = await db.get(UserFeedback, fid)
    if row is None:
        raise HTTPException(status_code=404, detail="not found")
    return row


@admin_router.put("/{feedback_id}")
async def admin_update_feedback(
    feedback_id: str,
    body: FeedbackIn,
    admin: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
) -> dict:
    row = await _get(db, feedback_id)
    _apply(row, body, admin)
    await db.commit()
    return admin_view(row)


@admin_router.delete("/{feedback_id}")
async def admin_delete_feedback(
    feedback_id: str,
    admin: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
) -> dict:
    row = await _get(db, feedback_id)
    await db.delete(row)
    await db.commit()
    logger.info("user_feedback deleted %s by %s", feedback_id, admin.email)
    return {"ok": True}
