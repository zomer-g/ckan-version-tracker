"""scrape_tasks.progress_changed_at: tell a moving run from a hung one.

``updated_at`` moves on every heartbeat, and the worker's heartbeat thread
posts unchanged payloads whatever the scrape is doing, so a run hung inside one
step looked alive forever (a GovMap layer sat at "כתיבת פלט 100%" for 8 days in
December 2026, holding GovMap's worker slot). This column moves only when the
reported phase / percentage / message changes; the scheduler resets a running
task whose column is older than ``SCRAPE_STALL_HOURS`` (app/worker/scheduler.py
reset_stalled_tasks).

Nullable with no default: rows running at deploy start their clock at their
next report, never at a guessed time. ADD COLUMN without a default is
metadata-only, so this is instant on production.

Revision ID: 083
Revises: 082
Create Date: 2026-12-18
"""
from alembic import op
import sqlalchemy as sa

revision = "083"
down_revision = "082"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "scrape_tasks",
        sa.Column("progress_changed_at", sa.DateTime(timezone=True), nullable=True),
        schema="app",
    )


def downgrade() -> None:
    op.drop_column("scrape_tasks", "progress_changed_at", schema="app")
