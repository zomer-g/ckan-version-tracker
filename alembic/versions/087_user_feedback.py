"""User feedback: the public record of feedback and what was done about it (/feedback).

Revision ID: 087
Revises: 086
Create Date: 2026-12-22

In schema `app` like every app table since 066: drafts and the names of people
who did not ask to be named must not reach the public SQL console. The public
page reads it only through GET /api/feedback, which leaves both out.
"""
from alembic import op

revision = "087"
down_revision = "086"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE SCHEMA IF NOT EXISTS app")
    op.execute("""
        CREATE TABLE IF NOT EXISTS app.user_feedback (
            id               uuid PRIMARY KEY,
            received_on      date         NOT NULL,
            product          varchar(16)  NOT NULL DEFAULT 'over',
            topic            varchar(200) NOT NULL,
            summary          text         NOT NULL,
            reporter_name    varchar(200),
            reporter_public  boolean      NOT NULL DEFAULT false,
            verdict          varchar(24)  NOT NULL DEFAULT 'open',
            status           varchar(16)  NOT NULL DEFAULT 'received',
            response         text,
            link             varchar(500),
            published        boolean      NOT NULL DEFAULT false,
            created_at       timestamptz  NOT NULL DEFAULT now(),
            updated_at       timestamptz  NOT NULL DEFAULT now(),
            updated_by       varchar(255)
        )
    """)
    op.execute("CREATE INDEX IF NOT EXISTS ix_user_feedback_published_received "
               "ON app.user_feedback (published, received_on)")
    op.execute("REVOKE ALL ON TABLE app.user_feedback FROM PUBLIC")


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS app.user_feedback")
