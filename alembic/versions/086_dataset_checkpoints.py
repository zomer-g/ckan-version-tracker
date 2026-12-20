"""app.dataset_checkpoints: an archive source's checkpoint, out of scraper_config.

Four datasets carried 276 MB of checkpoint inside ``tracked_datasets.scraper_config``
(one 196 MB), read through TOAST by every query that loads a dataset and
rewritten on every poll (docs/db-hot-set-plan.md, stage 3.5;
app/services/dataset_checkpoint.py).

This only creates the table. The first version also moved the data and declared
a foreign key to tracked_datasets, and the deploy of 2026-12-20 12:04 failed on
it: both take locks on tracked_datasets, which the container still serving
keeps busy, and rewriting 276 MB does not fit the 120-second boot window. The
transaction rolled back. The rows now move after boot, one dataset per short
transaction (``dataset_checkpoint.move_out``), and until a row has moved its
checkpoint is still read from the config, so nothing waits on the move.

Revision ID: 086
Revises: 085
Create Date: 2026-12-20
"""
from alembic import op

revision = "086"
down_revision = "085"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '10s'")
    op.execute("""
        CREATE TABLE IF NOT EXISTS app.dataset_checkpoints (
            dataset_id  uuid PRIMARY KEY,
            checkpoint  jsonb NOT NULL,
            updated_at  timestamptz NOT NULL DEFAULT now()
        )
    """)


def downgrade() -> None:
    op.execute("""
        UPDATE app.tracked_datasets t
        SET scraper_config = coalesce(t.scraper_config, '{}'::jsonb)
                             || jsonb_build_object('checkpoint', c.checkpoint)
        FROM app.dataset_checkpoints c
        WHERE c.dataset_id = t.id
    """)
    op.execute("DROP TABLE IF EXISTS app.dataset_checkpoints")
