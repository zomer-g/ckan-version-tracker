"""When a dataset's last_error was recorded.

Revision ID: 094
Revises: 093
Create Date: 2026-12-28

NULL for errors written before this column: their time is unknown, and the
admin list then shows the error without one.
"""
from alembic import op

revision = "094"
down_revision = "093"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TABLE app.tracked_datasets ADD COLUMN IF NOT EXISTS last_error_at timestamptz")


def downgrade() -> None:
    op.execute("ALTER TABLE app.tracked_datasets DROP COLUMN IF EXISTS last_error_at")
