"""MCP server models: api_users allow-list + OAuth clients/codes + usage log.

Mirrors alembic migration 022. See app/mcp/ for the server + OAuth flow.
"""
import uuid
from datetime import datetime, timezone

from sqlalchemy import (
    BigInteger, Boolean, DateTime, ForeignKey, Identity, Integer, String, Text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base
from app.models import api_key as _api_key  # noqa: F401 — the api_key_id FK target


def _now() -> datetime:
    return datetime.now(timezone.utc)


class ApiUser(Base):
    """Closed-beta invite list — the real MCP access gate.

    Data minimisation (migration 070): the row holds the EMAIL and nothing
    else about the person. The email is the key the gate works on (it is what
    Google asserts on each login and what the admin disables or pre-adds); the
    display name and the Google account id that used to sit beside it served
    no function and were only more to leak, so they are gone and the OAuth
    request no longer asks Google for the ``profile`` scope.
    """
    __tablename__ = "api_users"
    __table_args__ = {"schema": "auth"}

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    email: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    invited_by: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("auth.users.id", ondelete="SET NULL"))
    tier: Mapped[str] = mapped_column(String(20), nullable=False, default="beta")  # beta|free|pro
    monthly_quota: Mapped[int | None] = mapped_column(Integer)
    last_seen_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now, onupdate=_now)


class McpOauthClient(Base):
    """Dynamically-registered OAuth client (RFC 7591). Public (PKCE) by default."""
    __tablename__ = "mcp_oauth_clients"
    __table_args__ = {"schema": "auth"}

    client_id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    client_secret_hash: Mapped[str | None] = mapped_column(Text)
    client_name: Mapped[str] = mapped_column(Text, nullable=False)
    redirect_uris: Mapped[list] = mapped_column(JSONB, nullable=False)
    grant_types: Mapped[list] = mapped_column(JSONB, nullable=False)
    response_types: Mapped[list] = mapped_column(JSONB, nullable=False)
    token_endpoint_auth_method: Mapped[str] = mapped_column(Text, nullable=False, default="none")
    scope: Mapped[str] = mapped_column(Text, nullable=False, default="mcp")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now)


class McpOauthCode(Base):
    """Short-lived single-use PKCE authorization code (10-min TTL)."""
    __tablename__ = "mcp_oauth_codes"
    __table_args__ = {"schema": "auth"}

    code: Mapped[str] = mapped_column(Text, primary_key=True)
    client_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("auth.mcp_oauth_clients.client_id", ondelete="CASCADE"), nullable=False)
    api_user_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("auth.api_users.id", ondelete="CASCADE"), nullable=False)
    redirect_uri: Mapped[str] = mapped_column(Text, nullable=False)
    code_challenge: Mapped[str] = mapped_column(Text, nullable=False)
    code_challenge_method: Mapped[str] = mapped_column(Text, nullable=False, default="S256")
    scope: Mapped[str] = mapped_column(Text, nullable=False, default="mcp")
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now)


class McpUsageEvent(Base):
    """Append-only log of every MCP tool call (for analytics / future billing)."""
    __tablename__ = "mcp_usage_events"
    __table_args__ = {"schema": "auth"}

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    api_user_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("auth.api_users.id", ondelete="CASCADE"), nullable=False)
    client_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("auth.mcp_oauth_clients.client_id", ondelete="SET NULL"))
    mcp_session_id: Mapped[str | None] = mapped_column(Text)
    tool_name: Mapped[str] = mapped_column(Text, nullable=False)
    # Which MCP server served the call ("over", "deals", ...; migration 067).
    mcp_server: Mapped[str | None] = mapped_column(String(40))
    # The personal API key that made the call, when one did (migration 080).
    api_key_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("auth.api_keys.id", ondelete="SET NULL"))
    request_params: Mapped[dict | None] = mapped_column(JSONB)
    result_count: Mapped[int | None] = mapped_column(Integer)
    result_bytes: Mapped[int | None] = mapped_column(Integer)
    latency_ms: Mapped[int | None] = mapped_column(Integer)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="ok")
    error_message: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now)


class McpRefreshToken(Base):
    """One issued MCP refresh token, so each can be used once.

    Refresh tokens are 30-day JWTs; without a record of which ones were spent,
    a leaked one stayed usable for its whole life however often the client
    refreshed. Every refresh now spends its token and issues the next one in
    the same ``family`` (one family per sign-in). A spent token presented
    again after the grace window means two parties hold the chain, so the
    whole family is revoked and the user signs in again (RFC 9700 §4.14).

    ``jti`` is not a secret on its own — the token is a signed JWT — but the
    table sits in ``auth`` with the other credential tables regardless.
    """

    __tablename__ = "mcp_refresh_tokens"
    __table_args__ = {"schema": "auth"}

    jti: Mapped[str] = mapped_column(Text, primary_key=True)
    family: Mapped[str] = mapped_column(Text, nullable=False, index=True)
    api_user_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("auth.api_users.id", ondelete="CASCADE"), nullable=False)
    client_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("auth.mcp_oauth_clients.client_id", ondelete="CASCADE"), nullable=False)
    used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now)
