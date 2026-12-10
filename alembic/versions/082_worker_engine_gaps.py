"""Worker builds that lack a source's engine (app/models/worker_engine_gap.py).

A small table: one row per (worker git SHA, source key) a worker reported it
cannot run. /api/worker/fail writes it and returns the task to the queue;
/api/worker/poll excludes those sources for that build.

Revision ID: 082
Revises: 081
Create Date: 2026-12-10
"""
from alembic import op
import sqlalchemy as sa

revision = "082"
down_revision = "081"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "worker_engine_gaps",
        sa.Column("worker_version", sa.String(64), primary_key=True),
        sa.Column("source", sa.String(80), primary_key=True),
        sa.Column("first_seen_at", sa.DateTime(timezone=True), nullable=False,
                  server_default=sa.text("now()")),
        schema="app",
    )


def downgrade() -> None:
    op.drop_table("worker_engine_gaps", schema="app")
