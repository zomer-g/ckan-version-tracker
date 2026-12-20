"""app.db_io_snapshots: hourly readings of Postgres's I/O counters.

Stage 0 of docs/db-hot-set-plan.md. Postgres's per-table and per-statement
counters only grow and reset on restart, so "what read the most today" needs
two readings an interval apart; app/services/db_io.py takes one an hour and
reports the difference. One row per snapshot, the top tables and statements as
JSONB (about 100 KB a row): hourly for a week, then the first of each day, for
120 days.

Revision ID: 085
Revises: 084
Create Date: 2026-12-20
"""
from alembic import op

revision = "085"
down_revision = "084"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        CREATE TABLE IF NOT EXISTS app.db_io_snapshots (
            id          bigserial PRIMARY KEY,
            taken_at    timestamptz NOT NULL DEFAULT now(),
            pg_start    timestamptz,
            totals      jsonb NOT NULL,
            tables      jsonb NOT NULL,
            statements  jsonb,
            note        text
        )
    """)
    op.execute("CREATE INDEX IF NOT EXISTS ix_db_io_snapshots_taken_at "
               "ON app.db_io_snapshots (taken_at)")


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS app.db_io_snapshots")
