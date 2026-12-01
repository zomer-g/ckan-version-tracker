"""File names per dataset, for the home-page search.

Adds ``tracked_datasets.file_names`` — the human names of the files a
dataset's versions hold (latest first, at most 60) — so the home search
(app/services/home_catalog.py + hebrew_search.py) finds a dataset by its files,
not only by its title, organisation and tags.

Derived by app/services/dataset_facets.sync_file_formats together with
file_formats, from the same version rows. Resetting ``file_formats_at`` makes
the scheduler's next runs re-derive both for every dataset (the same backfill
migration 076 triggered); until then the column is ``[]`` and search simply
falls back to the other fields.

No index: the column is read once a minute into the in-process home catalog and
searched there, never filtered on in SQL. ADD COLUMN with a constant default is
a metadata-only change in Postgres 11+, so this is instant on production.

Revision ID: 081
Revises: 080
Create Date: 2026-12-01
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

revision = "081"
down_revision = "080"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "tracked_datasets",
        sa.Column("file_names", JSONB(), nullable=False, server_default=sa.text("'[]'::jsonb")),
        schema="app",
    )
    op.execute("UPDATE app.tracked_datasets SET file_formats_at = NULL")


def downgrade() -> None:
    op.drop_column("tracked_datasets", "file_names", schema="app")
