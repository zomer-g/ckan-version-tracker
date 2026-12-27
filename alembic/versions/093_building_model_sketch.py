"""A small shape of every building model, for the pictures on the list's cards.

Revision ID: 093
Revises: 092
Create Date: 2026-12-27

Filled like the catalogue's columns: by the scheduler, within two minutes of the start
(app/services/building_model_filters.backfill), then with every upload.
"""
from alembic import op

revision = "093"
down_revision = "092"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TABLE app.building_models ADD COLUMN IF NOT EXISTS sketch jsonb")


def downgrade() -> None:
    op.execute("ALTER TABLE app.building_models DROP COLUMN IF EXISTS sketch")
