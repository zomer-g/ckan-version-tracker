"""One full table of the building models in the SQL console: public.over_building_models.

Revision ID: 097
Revises: 096
Create Date: 2026-12-30

The view keeps its columns and gets new ones at its end: Hebrew names of the categories, height,
location and its accuracy, the parcel, the plan file, links and the outline (geometry_wkt).
Nothing is computed here. The scheduler fills ``facts`` (building_model_filters.backfill) and
``outline_wkt`` (building_model_links.link_pending) within minutes of the start, then with every
upload. Until a model is looked up again its parcels stay as they are.
"""
from alembic import op

revision = "097"
down_revision = "096"
branch_labels = None
depends_on = None

COLUMNS = {"facts": "jsonb", "outline_wkt": "text"}

#: The columns of 092, in their order: a view that is replaced may only grow at its end.
BEFORE = """m.id AS model_id, m.city, m.name, m.tik, m.year, m.lng, m.lat,
           (m.body->>'zero')::double precision AS zero_above_sea_m,
           (m.body->>'floors')::numeric::int AS floors,
           m.source_url, m.updated_at,
           'https://www.over.org.il/projects/models/' || m.id AS page_url,
           m.body AS model,
           m.place, m.basis, m.system, m.permit, string_to_array(btrim(m.uses), ' ') AS uses,
           m.period, m.storeys, m.plan_file"""

VIEW = f"""
    CREATE OR REPLACE VIEW public.over_building_models AS
    SELECT {BEFORE},
           m.facts->>'place_name' AS place_name,
           m.facts->>'city_name' AS city_name,
           m.facts->>'use_names' AS use_names,
           (m.facts->>'height_m')::double precision AS height_m,
           (m.facts->>'area_m2')::double precision AS area_m2,
           (m.facts->>'has_basement')::boolean AS has_basement,
           (m.facts->>'sloped_roof')::boolean AS sloped_roof,
           (m.facts->>'parts')::int AS parts,
           (m.facts->>'top_above_sea_m')::double precision AS top_above_sea_m,
           (m.facts->>'zero_estimated')::boolean AS zero_estimated,
           k.gush, k.helka, k.parcel_key, k.parcels,
           m.facts->>'basis_name' AS basis_name,
           m.facts->>'archive_name' AS archive_name,
           m.facts->>'system_name' AS system_name,
           m.facts->>'request_status' AS request_status,
           m.facts->>'permit_name' AS permit_name,
           m.facts->>'second_tik' AS second_tik,
           coalesce(f.plans, 0) AS plans,
           f.plan_name, f.plan_date, f.plan_url,
           m.facts->>'located_by' AS located_by,
           (m.facts->>'location_accuracy_m')::double precision AS location_accuracy_m,
           m.facts->>'outline_source' AS outline_source,
           m.facts->>'height_source' AS height_source,
           m.facts->>'era_name' AS era_name,
           m.facts->>'note' AS note,
           'https://www.over.org.il/api/building-models/' || m.id || '/geojson' AS geojson_url,
           'https://omap.org.il/?bm=on:1#map=17.5/' || m.lat || '/' || m.lng || '/0/50' AS map_url,
           m.created_at,
           m.outline_wkt AS geometry_wkt
    FROM app.building_models m
    LEFT JOIN LATERAL (
        SELECT (array_agg(p.gush ORDER BY p.share DESC, p.parcel_key))[1] AS gush,
               (array_agg(p.helka ORDER BY p.share DESC, p.parcel_key))[1] AS helka,
               (array_agg(p.parcel_key ORDER BY p.share DESC, p.parcel_key))[1]::text AS parcel_key,
               count(*)::int AS parcels
        FROM app.building_model_parcels p WHERE p.model_id = m.id) k ON true
    LEFT JOIN LATERAL (
        SELECT count(*)::int AS plans,
               (array_agg(p.name ORDER BY l.position, p.id))[1]::text AS plan_name,
               (array_agg(p.doc_date ORDER BY l.position, p.id))[1]::text AS plan_date,
               'https://www.over.org.il/api/building-models/plans/'
                   || (array_agg(p.id ORDER BY l.position, p.id))[1] || '/download' AS plan_url
        FROM app.building_model_plans l JOIN app.building_plans p ON p.id = l.plan_id AND p.ready
        WHERE l.model_id = m.id) f ON true
    WHERE m.status = 'published'
"""


def upgrade() -> None:
    op.execute("ALTER TABLE app.building_models " + ", ".join(
        f"ADD COLUMN IF NOT EXISTS {c} {t}" for c, t in COLUMNS.items()))
    op.execute(VIEW)
    # Look every model up once more, for its outline.
    op.execute("UPDATE app.building_models SET parcels_at = NULL WHERE status = 'published'")


def downgrade() -> None:
    op.execute("DROP VIEW IF EXISTS public.over_building_models")
    op.execute(f"CREATE VIEW public.over_building_models AS SELECT {BEFORE} "
               "FROM app.building_models m WHERE m.status = 'published'")
    op.execute("ALTER TABLE app.building_models " + ", ".join(f"DROP COLUMN IF EXISTS {c}" for c in COLUMNS))
