"""The catalogue of the building models: what each is based on, archive system, use, year, storeys.

Revision ID: 092
Revises: 091
Create Date: 2026-12-27

Only the columns are made here. The scheduler fills them within two minutes of the start
(app/services/building_model_filters.backfill) and again whenever the rules change.
"""
from alembic import op

revision = "092"
down_revision = "091"
branch_labels = None
depends_on = None

COLUMNS = {"place": "varchar(24)", "basis": "varchar(16)", "system": "varchar(16)", "permit": "varchar(16)",
           "uses": "varchar(200)", "period": "varchar(16)", "storeys": "varchar(16)", "plan_file": "varchar(16)",
           "search": "varchar(2000)", "stated": "jsonb", "catalog_rules": "integer"}

VIEW = """
    CREATE OR REPLACE VIEW public.over_building_models AS
    SELECT id AS model_id, city, name, tik, year, lng, lat,
           (body->>'zero')::double precision AS zero_above_sea_m,
           (body->>'floors')::numeric::int AS floors,
           source_url, updated_at,
           'https://www.over.org.il/projects/models/' || id AS page_url,
           body AS model{more}
    FROM app.building_models WHERE status = 'published'
"""


def upgrade() -> None:
    op.execute("ALTER TABLE app.building_models " + ", ".join(
        f"ADD COLUMN IF NOT EXISTS {c} {t}" for c, t in COLUMNS.items()))
    # New columns may only be added at the end of a view that is replaced.
    op.execute(VIEW.format(more=""",
           place, basis, system, permit, string_to_array(btrim(uses), ' ') AS uses,
           period, storeys, plan_file"""))


def downgrade() -> None:
    op.execute("DROP VIEW IF EXISTS public.over_building_models")
    op.execute(VIEW.format(more=""))
    op.execute("ALTER TABLE app.building_models " + ", ".join(f"DROP COLUMN IF EXISTS {c}" for c in COLUMNS))
