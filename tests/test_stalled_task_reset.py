"""A running task that heartbeats but no longer moves is reset as stalled.

On 2026-12-09 a GovMap layer that normally takes 11-28 minutes hung at
"כתיבת פלט 100%" for 8 days. Its worker kept posting the same heartbeat every
~30 s, so the silence sweeper (10 minutes without a report) never fired, and the
task held GovMap's worker slot: no other GovMap layer was dispatched meanwhile.
"""
import asyncio
import os
import sys
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
os.environ.setdefault("JWT_SECRET_KEY", "test")

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine  # noqa: E402

from app.api.worker import progress_moved, progress_verdict  # noqa: E402
from app.config import settings  # noqa: E402
from app.models.scrape_task import PHASE_STALLED, ScrapeTask  # noqa: E402
from app.models.tag import Tag, dataset_tags  # noqa: E402
from app.models.tracked_dataset import TrackedDataset  # noqa: E402
from app.worker.scheduler import reset_stalled_tasks  # noqa: E402

NOW = datetime(2026, 12, 17, 22, 0, tzinfo=timezone.utc)


# ── what counts as progress ─────────────────────────────────────────────

def _t(**kw):
    base = dict(phase="כתיבת פלט", progress=100, message="37887 rows @abc123",
                progress_changed_at=NOW)
    base.update(kw)
    return SimpleNamespace(**base)


def test_an_identical_heartbeat_is_not_progress():
    assert not progress_moved(_t(), "כתיבת פלט", 100, "37887 rows @abc123")


def test_a_new_phase_percentage_or_message_is_progress():
    assert progress_moved(_t(), "uploading", 100, "37887 rows @abc123")
    assert progress_moved(_t(), "כתיבת פלט", 99, "37887 rows @abc123")
    assert progress_moved(_t(), "כתיבת פלט", 100, "upload 12 MB @abc123")


def test_a_task_without_a_stamp_starts_its_clock_at_its_first_report():
    assert progress_moved(_t(progress_changed_at=None), "כתיבת פלט", 100, "37887 rows @abc123")


def test_a_stalled_task_is_not_reclaimed_by_its_worker():
    task = SimpleNamespace(status="failed", phase=PHASE_STALLED, worker_id="NucBox#1")
    assert progress_verdict(task, "NucBox#1", superseded=False) == "stop"


# ── the sweep ───────────────────────────────────────────────────────────

def _ds(name):
    return TrackedDataset(id=uuid.uuid4(), ckan_id=name, ckan_name=name, title=name,
                          source_type="govmap", poll_interval=604800, is_active=True,
                          status="active", storage_mode="full_snapshot", source_url="u")


def _running(ds, *, moved_hours_ago):
    return ScrapeTask(
        id=uuid.uuid4(), tracked_dataset_id=ds.id, status="running",
        phase="כתיבת פלט", progress=100, params={},
        created_at=NOW - timedelta(days=8), updated_at=NOW - timedelta(seconds=30),
        progress_changed_at=(None if moved_hours_ago is None
                             else NOW - timedelta(hours=moved_hours_ago)),
    )


def _sweep(monkeypatch, tasks_by_name, stall_hours=6.0):
    monkeypatch.setattr(settings, "scrape_stall_hours", stall_hours)

    async def go():
        engine = create_async_engine("sqlite+aiosqlite://")
        async with engine.begin() as conn:
            for t in (Tag.__table__, dataset_tags, TrackedDataset.__table__, ScrapeTask.__table__):
                await conn.run_sync(lambda c, t=t: t.create(c))
        S = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
        ids = {}
        async with S() as db:
            for name, moved in tasks_by_name.items():
                ds = _ds(name)
                task = _running(ds, moved_hours_ago=moved)
                db.add_all([ds, task])
                ids[name] = task.id
            await db.commit()
            n = await reset_stalled_tasks(db, NOW)
            await db.commit()
        async with S() as db:
            out = {name: await db.get(ScrapeTask, tid) for name, tid in ids.items()}
        return n, out

    return asyncio.run(go())


def test_a_heartbeating_task_stuck_for_days_is_reset(monkeypatch):
    n, tasks = _sweep(monkeypatch, {"blue_lines": 8 * 24, "moving": 0.5, "new": None})
    assert n == 1
    stuck = tasks["blue_lines"]
    assert stuck.status == "failed" and stuck.phase == PHASE_STALLED
    assert "כתיבת פלט" in stuck.error and "192.0 שעות" in stuck.error
    # Moving, and not-yet-stamped, tasks are left alone.
    assert tasks["moving"].status == "running"
    assert tasks["new"].status == "running"


def test_zero_hours_disables_the_reset(monkeypatch):
    n, tasks = _sweep(monkeypatch, {"blue_lines": 8 * 24}, stall_hours=0)
    assert n == 0
    assert tasks["blue_lines"].status == "running"
