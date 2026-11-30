"""auth.api_keys: personal API keys, and per-key MCP usage.

* ``auth.api_keys`` — one row per key an admin minted: its SHA-256 (never the
  key), a display prefix, scopes, rate tier, expiry and revocation
  (app/models/api_key.py). In ``auth``, which has no PUBLIC grant (migration
  065); main.SENSITIVE_TABLES names it for the boot proof.
* ``auth.mcp_usage_events.api_key_id`` — which key made a tool call, so the
  admin can see usage per key.
* A fixed ``api_users`` principal for key traffic, because
  mcp_usage_events.api_user_id is NOT NULL. MUST stay in lockstep with
  app/mcp/auth.API_KEY_USER_ID.

Revision ID: 080
Revises: 079
Create Date: 2026-11-30
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

revision = "080"
down_revision = "079"
branch_labels = None
depends_on = None

API_KEY_USER_ID = "00000000-0000-4000-8000-000000000002"
SEED_TIER = "service"


def upgrade() -> None:
    op.create_table(
        "api_keys",
        sa.Column("id", sa.UUID(), primary_key=True),
        sa.Column("label", sa.Text(), nullable=False),
        sa.Column("key_prefix", sa.String(20), nullable=False),
        sa.Column("key_hash", sa.String(64), nullable=False, unique=True),
        sa.Column("scopes", JSONB(), nullable=False, server_default=sa.text("'[]'::jsonb")),
        sa.Column("tier", sa.String(20), nullable=False, server_default="standard"),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_by", sa.UUID(),
                  sa.ForeignKey("auth.users.id", ondelete="SET NULL"), nullable=True),
        sa.Column("last_used_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False,
                  server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False,
                  server_default=sa.text("now()")),
        schema="auth",
    )
    op.add_column(
        "mcp_usage_events",
        sa.Column("api_key_id", sa.UUID(),
                  sa.ForeignKey("auth.api_keys.id", ondelete="SET NULL"), nullable=True),
        schema="auth",
    )
    op.create_index("ix_mcp_usage_events_api_key_id", "mcp_usage_events", ["api_key_id"],
                    schema="auth",
                    postgresql_where=sa.text("api_key_id IS NOT NULL"))
    # tier must satisfy ck_api_users_tier ('beta','free','pro','service' since
    # migration 024). 'service' is the machine-principal tier the gateway row
    # already uses; nothing gates on it. (The first deploy of this migration
    # used 'api_key' and was refused by that constraint.)
    op.execute(f"""
        INSERT INTO auth.api_users (id, email, is_active, tier, created_at, updated_at)
        VALUES ('{API_KEY_USER_ID}', 'api-keys@over.org.il', true, '{SEED_TIER}', now(), now())
        ON CONFLICT (id) DO NOTHING
    """)


def downgrade() -> None:
    op.drop_index("ix_mcp_usage_events_api_key_id", table_name="mcp_usage_events",
                  schema="auth")
    op.drop_column("mcp_usage_events", "api_key_id", schema="auth")
    op.drop_table("api_keys", schema="auth")
    op.execute(f"DELETE FROM auth.api_users WHERE id = '{API_KEY_USER_ID}'")
