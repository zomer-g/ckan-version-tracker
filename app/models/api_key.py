"""Personal API keys: a long-lived credential a server can send instead of a login.

An admin mints one in the admin panel (app/api/admin_api_keys.py). The key
itself (``over_`` + 43 random characters) is shown once and never stored: the
row holds its SHA-256 and a short display prefix. Each key opens only the API
families named in ``scopes`` (app/services/api_keys.SCOPES), carries its own
rate tier, and can expire or be revoked.

Lives in ``auth`` with the other credential tables, which the public SQL
console's role can never read (migration 065; main.SENSITIVE_TABLES).
"""
import uuid
from datetime import datetime, timezone

from sqlalchemy import DateTime, ForeignKey, String, Text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base


def _now() -> datetime:
    return datetime.now(timezone.utc)


class ApiKey(Base):
    __tablename__ = "api_keys"
    __table_args__ = {"schema": "auth"}

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    label: Mapped[str] = mapped_column(Text, nullable=False)
    # The first characters of the key ("over_AbCd1234"), so the admin can tell
    # keys apart and a holder can say which one they have. Not enough to use.
    key_prefix: Mapped[str] = mapped_column(String(20), nullable=False)
    # hex SHA-256 of the whole key. The key is 256 random bits, so a plain hash
    # is enough (no salt or slow hash needed: there is nothing to brute-force).
    key_hash: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    scopes: Mapped[list] = mapped_column(JSONB, nullable=False, default=list)
    tier: Mapped[str] = mapped_column(String(20), nullable=False, default="standard")
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_by: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("auth.users.id", ondelete="SET NULL"))
    last_used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now,
                                                 onupdate=_now)
