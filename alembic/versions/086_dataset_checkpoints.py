"""app.dataset_checkpoints: an archive source's checkpoint, out of scraper_config.

Four datasets carried 276 MB of checkpoint inside ``tracked_datasets.scraper_config``
(one 196 MB), read through TOAST by every query that loads a dataset and
rewritten on every poll (docs/db-hot-set-plan.md, stage 3.5;
app/services/dataset_checkpoint.py). This moves each one to its own row and
takes the key out of the config. The worker still receives it in the task.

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
    op.execute("""
        CREATE TABLE IF NOT EXISTS app.dataset_checkpoints (
            dataset_id  uuid PRIMARY KEY
                        REFERENCES app.tracked_datasets (id) ON DELETE CASCADE,
            checkpoint  jsonb NOT NULL,
            updated_at  timestamptz NOT NULL DEFAULT now()
        )
    """)
    op.execute("""
        INSERT INTO app.dataset_checkpoints (dataset_id, checkpoint)
        SELECT id, scraper_config -> 'checkpoint'
        FROM app.tracked_datasets
        WHERE scraper_config ? 'checkpoint'
          AND jsonb_typeof(scraper_config -> 'checkpoint') <> 'null'
        ON CONFLICT (dataset_id) DO UPDATE SET checkpoint = EXCLUDED.checkpoint
    """)
    op.execute("""
        UPDATE app.tracked_datasets
        SET scraper_config = scraper_config - 'checkpoint'
        WHERE scraper_config ? 'checkpoint'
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
