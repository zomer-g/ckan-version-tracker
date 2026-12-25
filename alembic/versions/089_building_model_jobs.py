"""The queue of building models to make, and what the language model cost.

Revision ID: 089
Revises: 088
Create Date: 2026-12-25

Both tables are in schema `app`, out of the public SQL console.
"""
from alembic import op

revision = "089"
down_revision = "088"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        CREATE TABLE IF NOT EXISTS app.building_model_jobs (
            id          varchar(32)  PRIMARY KEY,
            city        varchar(24)  NOT NULL,
            tik         varchar(40)  NOT NULL,
            state       varchar(12)  NOT NULL,
            step        varchar(8)   NOT NULL,
            lease       varchar(60),
            beat_at     timestamptz,
            tries       integer      NOT NULL DEFAULT 0,
            note        varchar(120),
            err         varchar(300),
            context     jsonb,
            doc         jsonb,
            sheets      jsonb,
            marks       jsonb,
            scale       integer,
            ask         jsonb,
            answer      jsonb,
            crops       jsonb,
            plans       jsonb        NOT NULL DEFAULT '[]',
            usd         double precision NOT NULL DEFAULT 0,
            created_at  timestamptz  NOT NULL DEFAULT now(),
            updated_at  timestamptz  NOT NULL DEFAULT now()
        )
    """)
    op.execute("""
        CREATE TABLE IF NOT EXISTS app.building_model_spend (
            id          uuid PRIMARY KEY,
            ref         varchar(32) NOT NULL,
            usd         double precision NOT NULL,
            open        boolean     NOT NULL DEFAULT true,
            created_at  timestamptz NOT NULL DEFAULT now()
        )
    """)
    op.execute("CREATE INDEX IF NOT EXISTS ix_building_model_spend_ref ON app.building_model_spend (ref)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_building_model_spend_created_at "
               "ON app.building_model_spend (created_at)")
    for t in ("building_model_jobs", "building_model_spend"):
        op.execute(f"REVOKE ALL ON TABLE app.{t} FROM PUBLIC")


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS app.building_model_spend")
    op.execute("DROP TABLE IF EXISTS app.building_model_jobs")
