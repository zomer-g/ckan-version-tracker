"""The last result of a whole-table aggregate, kept across restarts.

Revision ID: 096
Revises: 095
Create Date: 2026-12-28

Only the table is made here. app/services/stored_aggregates.py fills it.
"""
from alembic import op

revision = "096"
down_revision = "095"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        CREATE TABLE IF NOT EXISTS app.stored_aggregates (
            key          varchar(80)  PRIMARY KEY,
            mark         jsonb,
            value        jsonb        NOT NULL,
            computed_at  timestamptz  NOT NULL DEFAULT now()
        )
    """)
    op.execute("REVOKE ALL ON TABLE app.stored_aggregates FROM PUBLIC")


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS app.stored_aggregates")
