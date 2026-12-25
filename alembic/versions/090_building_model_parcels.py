"""Which parcels (גוש/חלקה) each building model stands on, for נדל"ן לעם.

Revision ID: 090
Revises: 089
Create Date: 2026-12-25

The links are derived: app/services/building_model_links.py fills them from the
parcel layer, so the table may be emptied at any time and is built again.
"""
from alembic import op

revision = "090"
down_revision = "089"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TABLE app.building_models ADD COLUMN IF NOT EXISTS footprint jsonb")
    op.execute("ALTER TABLE app.building_models ADD COLUMN IF NOT EXISTS parcels_at timestamptz")
    op.execute("""
        CREATE TABLE IF NOT EXISTS app.building_model_parcels (
            model_id    varchar(64) NOT NULL REFERENCES app.building_models(id) ON DELETE CASCADE,
            parcel_key  varchar(40) NOT NULL,
            gush        integer     NOT NULL,
            gush_suffix integer     NOT NULL DEFAULT 0,
            helka       integer     NOT NULL,
            share       double precision NOT NULL,
            PRIMARY KEY (model_id, parcel_key)
        )
    """)
    op.execute("CREATE INDEX IF NOT EXISTS ix_building_model_parcels_key "
               "ON app.building_model_parcels (parcel_key)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_building_model_parcels_gh "
               "ON app.building_model_parcels (gush, helka)")
    op.execute("REVOKE ALL ON TABLE app.building_model_parcels FROM PUBLIC")
    op.execute("""
        CREATE OR REPLACE VIEW public.over_building_model_parcels AS
        SELECT p.model_id, p.parcel_key, p.gush, p.gush_suffix, p.helka, p.share
        FROM app.building_model_parcels p
        JOIN app.building_models m ON m.id = p.model_id AND m.status = 'published'
    """)


def downgrade() -> None:
    op.execute("DROP VIEW IF EXISTS public.over_building_model_parcels")
    op.execute("DROP TABLE IF EXISTS app.building_model_parcels")
    op.execute("ALTER TABLE app.building_models DROP COLUMN IF EXISTS parcels_at")
    op.execute("ALTER TABLE app.building_models DROP COLUMN IF EXISTS footprint")
