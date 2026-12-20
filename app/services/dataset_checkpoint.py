"""An archive source's checkpoint, kept beside its dataset instead of inside it.

The worker (GOVSCRAPER) keeps, for an archive-mode source, the list of every
item it has already seen, and sends it back after each run as
``scraper_config_patch = {"checkpoint": ...}``. It used to be merged into
``tracked_datasets.scraper_config``, which made four rows carry 276 MB of
JSONB between them (one alone 196 MB, measured 2026-12-20 through
``/api/admin/storage/io/columns``). Every query that loads a dataset, and the
admin lists and the scheduler load many, read that value through TOAST, and
every poll wrote a fresh copy of it: about 7 GB an hour of the database's disk
reads were the TOAST of that table (docs/db-hot-set-plan.md, stage 3.5).

So the checkpoint lives in ``app.dataset_checkpoints``, one row per dataset,
read only when a task is handed to the worker and written only when the worker
reports one. The worker sees no change: the task's ``scraper_config`` still
carries ``checkpoint``, filled from here.
"""
from __future__ import annotations

import json
import logging
import uuid

from sqlalchemy import text

logger = logging.getLogger(__name__)

KEY = "checkpoint"
TABLE = "app.dataset_checkpoints"


def split_patch(patch: dict | None) -> tuple[bool, object, dict]:
    """(has a checkpoint, the checkpoint, the rest of the patch)."""
    rest = dict(patch or {})
    if KEY not in rest:
        return False, None, rest
    return True, rest.pop(KEY), rest


async def load(db, dataset_id) -> object | None:
    row = (await db.execute(
        text(f"SELECT checkpoint FROM {TABLE} WHERE dataset_id = :id"),
        {"id": _uuid(dataset_id)})).first()
    if row is None:
        return None
    v = row[0]
    return json.loads(v) if isinstance(v, str) else v


async def save(db, dataset_id, checkpoint) -> None:
    """Store (or, for ``None``, clear) a dataset's checkpoint. Caller commits."""
    if checkpoint is None:
        await db.execute(text(f"DELETE FROM {TABLE} WHERE dataset_id = :id"),
                         {"id": _uuid(dataset_id)})
        return
    await db.execute(text(f"""
        INSERT INTO {TABLE} (dataset_id, checkpoint, updated_at)
        VALUES (:id, CAST(:cp AS jsonb), now())
        ON CONFLICT (dataset_id) DO UPDATE
          SET checkpoint = EXCLUDED.checkpoint, updated_at = now()
    """), {"id": _uuid(dataset_id), "cp": json.dumps(checkpoint, ensure_ascii=False)})


async def apply_patch(db, ds, patch: dict | None) -> dict:
    """Apply a worker's ``scraper_config_patch`` to ``ds``: the checkpoint to its
    own table, everything else merged into ``scraper_config`` as before. Returns
    the part merged into the config. Caller commits."""
    from sqlalchemy.orm.attributes import flag_modified

    has_cp, cp, rest = split_patch(patch)
    current = dict(ds.scraper_config or {})
    if has_cp:
        await save(db, ds.id, cp)
        # A config written before the move, or by mmm_activate, still holds one:
        # the table is now the copy that counts.
        current.pop(KEY, None)
    current.update(rest)
    if has_cp or rest:
        ds.scraper_config = current
        try:
            flag_modified(ds, "scraper_config")
        except Exception:  # noqa: BLE001 — a plain object in tests
            pass
    return rest


async def with_checkpoint(db, ds, cfg: dict) -> dict:
    """The config the worker gets: ``cfg`` with the stored checkpoint in it.

    A checkpoint still inside the config wins: it is newer than the table's,
    since ``apply_patch`` takes it out of the config the next time the worker
    reports one (``mmm_activate`` writes a fresh baseline there)."""
    if KEY in cfg:
        return cfg
    try:
        cp = await load(db, ds.id)
    except Exception as e:  # noqa: BLE001 — the run starts from scratch, which is safe
        logger.warning("checkpoint: could not read for %s: %s", ds.id, e)
        return cfg
    if cp is not None:
        cfg = {**cfg, KEY: cp}
    return cfg


def _uuid(v):
    return v if isinstance(v, uuid.UUID) else uuid.UUID(str(v))
