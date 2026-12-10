"""A task whose worker has no engine for it goes back to the queue.

The fleet updates itself one machine at a time, and a machine whose
self-update is stuck can run an old build for weeks (NucBox_G10 was 28 merges
behind on 2026-12-10). A source registered by a newer worker's manifest sync is
offered to every worker, so the stale one claims its tasks and can only answer
``No engine for kind='…'``. Recording that as a failure was wrong twice over:
the dataset is fine, and it then waited a full poll interval (a week for most
manifest sources) before anyone tried again.

Now ``/fail`` hands such a task back (status ``pending``) and records the gap
(:class:`~app.models.worker_engine_gap.WorkerEngineGap`), and ``/poll`` leaves
that source out for that build. The task waits for a worker that can run it;
the stale build never sees it again; once the machine updates, its new SHA has
no gaps.

A worker that sends no ``X-Worker-Version`` cannot be told apart from the
others, so its report stays a plain failure — handing the task back would only
let it claim the same task again on its next poll.
"""
from __future__ import annotations

import logging
import re
from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.worker_engine_gap import WorkerEngineGap

logger = logging.getLogger(__name__)

# The worker's wording (govscraper/legacy/over_worker.py:_registry_scraper_for).
_NO_ENGINE_RX = re.compile(r"No engine for kind='([a-z][a-z0-9_]{1,30})'")


def missing_engine_kind(error: str | None) -> str | None:
    """The source a failure report says this worker has no engine for."""
    m = _NO_ENGINE_RX.search(error or "")
    return m.group(1) if m else None


async def gaps_for(db: AsyncSession, worker_version: str) -> set[str]:
    """The sources this build has reported it cannot run."""
    if not worker_version:
        return set()
    # Never let this stop dispatch: a missing table (a deploy whose migration
    # has not run yet) or any other error means "no known gaps". In a
    # savepoint, so a failed read does not abort the poll's transaction.
    try:
        async with db.begin_nested():
            rows = await db.execute(
                select(WorkerEngineGap.source).where(
                    WorkerEngineGap.worker_version == worker_version[:64]))
            return {r for (r,) in rows.all()}
    except Exception:  # noqa: BLE001
        logger.warning("worker_engine_gaps unreadable — dispatching without it",
                       exc_info=True)
        return set()


async def requeue_for_missing_engine(db: AsyncSession, task, *, worker_version: str,
                                     worker_id: str, error: str | None) -> str | None:
    """Return ``task`` to the queue if ``error`` is a missing engine.

    Returns the source key when it did (and recorded the gap), else None and
    leaves the task alone for the ordinary failure path.
    """
    kind = missing_engine_kind(error)
    if kind is None or not worker_version:
        return None
    version = worker_version[:64]
    # Record the gap first, in a savepoint: without it the task must NOT go
    # back to the queue (this build would claim it again at once), so any
    # error here means the ordinary failure path.
    try:
        async with db.begin_nested():
            exists = await db.scalar(select(WorkerEngineGap.source).where(
                WorkerEngineGap.worker_version == version,
                WorkerEngineGap.source == kind))
            if exists is None:
                db.add(WorkerEngineGap(worker_version=version, source=kind,
                                       first_seen_at=datetime.now(timezone.utc)))
    except Exception:  # noqa: BLE001
        logger.warning("Could not record engine gap %s/%s — failing the task as before",
                       version[:12], kind, exc_info=True)
        return None
    task.status = "pending"
    task.phase = None
    task.progress = 0
    task.error = None
    task.completed_at = None
    task.worker_id = None
    task.worker_ip = None
    task.message = (f"הוחזר לתור: ל-worker {worker_id or '?'} ({version[:12]}) "
                    f"אין מנוע ל-{kind}; ימתין ל-worker מעודכן")[:500]
    await db.commit()
    logger.warning("Task %s returned to the queue: build %s has no engine for %s",
                   task.id, version[:12], kind)
    return kind
