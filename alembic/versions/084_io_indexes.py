"""Indexes for the app-table queries that read the most from disk.

Measured on production 2026-12-20, nine hours after a Postgres restart, with a
512 MB buffer cache in front of a 79 GB database:

* ``tracked_datasets`` is 11 MB of rows and 347 MB of TOAST (the JSONB columns).
  A filter on ``scraper_config ->> 'kind'`` or on the poll checkpoint keys read
  every row's scraper_config: 25 s a call, ~106 GB of TOAST read from disk.
  An expression index on the kind and a partial index on the checkpoint let
  those queries touch only the rows they return.
* ``version_index``: the catalog's "newest version that names its SQL tables"
  (data_catalog._latest_mappings) tested ``resource_mappings ? ...`` on every
  version of every dataset asked about: 42 s a call. A partial index whose
  WHERE is that exact test, ordered by version, answers it from the index.
* ``scrape_tasks`` had no index on ``tracked_dataset_id``, which 25 queries
  filter on (history, last scheduled run, the FK cascade), so each read all
  47 MB of the table: 663 full scans in nine hours.

The WHERE clauses must stay textually identical to what app/sql_literal.py
renders (keys inline), or the planner cannot prove a partial index applies.

Plain CREATE INDEX, not CONCURRENTLY: the tables are small (seconds to build)
and env.py's lock_timeout makes a migration that cannot get its lock fail the
deploy fast instead of queueing writers behind it.

Revision ID: 084
Revises: 083
Create Date: 2026-12-20
"""
from alembic import op

revision = "084"
down_revision = "083"
branch_labels = None
depends_on = None

CHECKPOINT_WHERE = (
    "is_active IS true AND ("
    "(scraper_config ->> 'seed_offset') IS NOT NULL OR "
    "(scraper_config ->> 'neon_multi') IS NOT NULL)"
)
TABLE_MAPPING_WHERE = (
    "(resource_mappings ? 'append_table') OR (resource_mappings ? '_append_tables')"
)


def upgrade() -> None:
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_tracked_datasets_cfg_kind "
        "ON app.tracked_datasets ((scraper_config ->> 'kind'))"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_tracked_datasets_checkpoint "
        f"ON app.tracked_datasets (id) WHERE {CHECKPOINT_WHERE}"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_version_index_table_mapping "
        "ON app.version_index (tracked_dataset_id, version_number DESC) "
        f"WHERE {TABLE_MAPPING_WHERE}"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_scrape_tasks_dataset_created "
        "ON app.scrape_tasks (tracked_dataset_id, created_at DESC)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_scrape_tasks_completed "
        "ON app.scrape_tasks (completed_at DESC) WHERE completed_at IS NOT NULL"
    )


def downgrade() -> None:
    for name in ("ix_scrape_tasks_completed", "ix_scrape_tasks_dataset_created",
                 "ix_version_index_table_mapping", "ix_tracked_datasets_checkpoint",
                 "ix_tracked_datasets_cfg_kind"):
        op.execute(f"DROP INDEX IF EXISTS app.{name}")
