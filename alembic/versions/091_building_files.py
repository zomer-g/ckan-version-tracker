"""Building files whose plans are kept before anyone made a model of them.

Revision ID: 091
Revises: 090
Create Date: 2026-12-27

A plan belongs to a building file by (city, tik). Until now it could be listed and
downloaded only through a published model; a row here publishes it by itself.
"""
from alembic import op

revision = "091"
down_revision = "090"
branch_labels = None
depends_on = None

PLANS = """
    CREATE OR REPLACE VIEW public.over_building_plans AS
    SELECT p.id AS plan_id, p.city, p.tik, p.doc_no, p.name, p.doc_date, p.ext, p.pages,
           p.size, p.sha256, p.source_url,
           'https://www.over.org.il/api/building-models/plans/' || p.id || '/download'
               AS download_url
    FROM app.building_plans p
    WHERE p.ready AND ({files} EXISTS (
        SELECT 1 FROM app.building_model_plans l
        JOIN app.building_models m ON m.id = l.model_id AND m.status = 'published'
        WHERE l.plan_id = p.id))
"""


def upgrade() -> None:
    # The sources of a model built without a plan are named there.
    op.execute("ALTER TABLE app.building_models ALTER COLUMN missing_plan TYPE varchar(1500)")
    op.execute("""
        CREATE TABLE IF NOT EXISTS app.building_files (
            city        varchar(24)  NOT NULL,
            tik         varchar(40)  NOT NULL,
            name        varchar(300) NOT NULL,
            place       varchar(24)  NOT NULL,
            lng         double precision,
            lat         double precision,
            gush        integer,
            helka       integer,
            source_url  varchar(600) NOT NULL,
            created_at  timestamptz  NOT NULL DEFAULT now(),
            updated_at  timestamptz  NOT NULL DEFAULT now(),
            updated_by  varchar(255),
            PRIMARY KEY (city, tik)
        )
    """)
    op.execute("REVOKE ALL ON TABLE app.building_files FROM PUBLIC")
    op.execute(PLANS.format(files="""EXISTS (
        SELECT 1 FROM app.building_files f WHERE f.city = p.city AND f.tik = p.tik) OR"""))
    op.execute("""
        CREATE OR REPLACE VIEW public.over_building_files AS
        SELECT f.city, f.tik, f.name, f.place, f.lng, f.lat, f.gush, f.helka, f.source_url,
               f.updated_at
        FROM app.building_files f
        WHERE EXISTS (SELECT 1 FROM app.building_plans p
                      WHERE p.city = f.city AND p.tik = f.tik AND p.ready)
    """)


def downgrade() -> None:
    op.execute("DROP VIEW IF EXISTS public.over_building_files")
    op.execute(PLANS.format(files=""))
    op.execute("DROP TABLE IF EXISTS app.building_files")
