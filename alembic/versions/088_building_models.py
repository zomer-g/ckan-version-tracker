"""Building models and the permit plans they were read from (/projects/models).

Revision ID: 088
Revises: 087
Create Date: 2026-12-25

The tables are in schema `app`: drafts, unfinished uploads and object keys stay
out of the public SQL console. What is published is read there through three
views in `public` (over_building_*), which run with their owner's rights.
"""
from alembic import op

revision = "088"
down_revision = "087"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE SCHEMA IF NOT EXISTS app")
    op.execute("""
        CREATE TABLE IF NOT EXISTS app.building_plans (
            id          uuid PRIMARY KEY,
            city        varchar(24)  NOT NULL,
            tik         varchar(40)  NOT NULL,
            doc_no      varchar(40),
            source_id   varchar(80),
            source_url  varchar(600) NOT NULL,
            name        varchar(400),
            doc_date    varchar(20),
            ext         varchar(8)   NOT NULL,
            pages       integer,
            size        bigint       NOT NULL,
            sha256      char(64)     NOT NULL,
            ready       boolean      NOT NULL DEFAULT false,
            created_at  timestamptz  NOT NULL DEFAULT now(),
            CONSTRAINT uq_building_plans_file UNIQUE (city, tik, sha256)
        )
    """)
    op.execute("CREATE INDEX IF NOT EXISTS ix_building_plans_sha ON app.building_plans (sha256)")
    op.execute("""
        CREATE TABLE IF NOT EXISTS app.building_models (
            id           varchar(64)  PRIMARY KEY,
            city         varchar(24)  NOT NULL,
            name         varchar(300) NOT NULL,
            tik          varchar(40)  NOT NULL,
            year         integer,
            lng          double precision NOT NULL,
            lat          double precision NOT NULL,
            source_url   varchar(600) NOT NULL,
            status       varchar(12)  NOT NULL DEFAULT 'draft',
            missing_plan varchar(300),
            body         jsonb        NOT NULL,
            created_at   timestamptz  NOT NULL DEFAULT now(),
            updated_at   timestamptz  NOT NULL DEFAULT now(),
            updated_by   varchar(255)
        )
    """)
    op.execute("CREATE INDEX IF NOT EXISTS ix_building_models_status_city "
               "ON app.building_models (status, city)")
    op.execute("""
        CREATE TABLE IF NOT EXISTS app.building_model_plans (
            model_id  varchar(64) NOT NULL REFERENCES app.building_models(id) ON DELETE CASCADE,
            plan_id   uuid        NOT NULL REFERENCES app.building_plans(id),
            position  integer     NOT NULL DEFAULT 0,
            pages     jsonb,
            role      varchar(200),
            PRIMARY KEY (model_id, plan_id)
        )
    """)
    op.execute("CREATE INDEX IF NOT EXISTS ix_building_model_plans_plan "
               "ON app.building_model_plans (plan_id)")
    for t in ("building_plans", "building_models", "building_model_plans"):
        op.execute(f"REVOKE ALL ON TABLE app.{t} FROM PUBLIC")

    op.execute("""
        CREATE OR REPLACE VIEW public.over_building_models AS
        SELECT id AS model_id, city, name, tik, year, lng, lat,
               (body->>'zero')::double precision AS zero_above_sea_m,
               (body->>'floors')::numeric::int AS floors,
               source_url, updated_at,
               'https://www.over.org.il/projects/models/' || id AS page_url,
               body AS model
        FROM app.building_models WHERE status = 'published'
    """)
    op.execute("""
        CREATE OR REPLACE VIEW public.over_building_plans AS
        SELECT p.id AS plan_id, p.city, p.tik, p.doc_no, p.name, p.doc_date, p.ext, p.pages,
               p.size, p.sha256, p.source_url,
               'https://www.over.org.il/api/building-models/plans/' || p.id || '/download'
                   AS download_url
        FROM app.building_plans p
        WHERE p.ready AND EXISTS (
            SELECT 1 FROM app.building_model_plans l
            JOIN app.building_models m ON m.id = l.model_id AND m.status = 'published'
            WHERE l.plan_id = p.id)
    """)
    op.execute("""
        CREATE OR REPLACE VIEW public.over_building_model_plans AS
        SELECT l.model_id, l.plan_id, l.position, l.pages, l.role
        FROM app.building_model_plans l
        JOIN app.building_models m ON m.id = l.model_id AND m.status = 'published'
        JOIN app.building_plans p ON p.id = l.plan_id AND p.ready
    """)


def downgrade() -> None:
    for v in ("over_building_model_plans", "over_building_plans", "over_building_models"):
        op.execute(f"DROP VIEW IF EXISTS public.{v}")
    for t in ("building_model_plans", "building_models", "building_plans"):
        op.execute(f"DROP TABLE IF EXISTS app.{t}")
