"""A worker with no engine for a task hands it back instead of failing it.

2026-12-10: four moc_cellmaps tasks went to NucBox_G10, a worker 28 merges
behind, which answered "No engine for kind='moc_cellmaps'". /fail recorded them
as failed, so the datasets — never broken — waited a week for a retry the same
stale worker could grab again. Pinned here:

  1. the missing-engine wording is recognised, and nothing else is;
  2. such a report puts the task back to pending, clears the run's traces and
     records the gap for that build (once);
  3. without X-Worker-Version the task is NOT handed back (the worker cannot be
     kept away from it, so it would just claim it again);
  4. the claim query leaves a gap source out for that build, and only for it.

In-memory SQLite, asyncio.run, in the style of tests/test_worker_only_sources.py.
"""
import asyncio
import os
import sys
import uuid
from datetime import datetime, timezone

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

os.environ.setdefault("JWT_SECRET_KEY", "test")

from sqlalchemy import select  # noqa: E402
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine  # noqa: E402

from app.api.worker import next_pending_task_q  # noqa: E402
from app.models.scrape_task import ScrapeTask  # noqa: E402
from app.models.tag import Tag, dataset_tags  # noqa: E402
from app.models.tracked_dataset import TrackedDataset  # noqa: E402
from app.models.worker_engine_gap import WorkerEngineGap  # noqa: E402
from app.services.engine_gaps import (gaps_for, missing_engine_kind,  # noqa: E402
                                      requeue_for_missing_engine)

OLD = "2be164d0e036aaaaaaaaaaaaaaaaaaaaaaaaaaaa"
NEW = "7f7255ef59b05c7b0f61660c9b9238cee36a748b"
ERR = ("No engine for kind='moc_cellmaps' on this worker (version 2be164d0e036). "
       "The source was registered by a newer worker build; this one will pick it "
       "up after its next self-update.  [worker: NucBox_G10]")


def _run(coro):
    return asyncio.run(coro)


async def _session_factory():
    engine = create_async_engine("sqlite+aiosqlite://")
    async with engine.begin() as conn:
        for table in (Tag.__table__, dataset_tags, TrackedDataset.__table__,
                      ScrapeTask.__table__, WorkerEngineGap.__table__):
            await conn.run_sync(lambda c, t=table: t.create(c))
    return async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


def _ds(ckan_id: str) -> TrackedDataset:
    return TrackedDataset(id=uuid.uuid4(), ckan_id=ckan_id, ckan_name=ckan_id,
                          title=ckan_id, source_type="scraper", is_active=True)


def test_missing_engine_kind():
    assert missing_engine_kind(ERR) == "moc_cellmaps"
    assert missing_engine_kind("HTTP 500 from upstream") is None
    assert missing_engine_kind(None) is None
    assert missing_engine_kind("No engine for kind='Bad Kind'") is None


def test_requeue_hands_the_task_back_and_records_the_gap_once():
    async def go():
        S = await _session_factory()
        async with S() as db:
            ds = _ds("moc_cellmaps-scraper-a")
            task = ScrapeTask(id=uuid.uuid4(), tracked_dataset_id=ds.id, status="running",
                              phase="exporting", progress=40, worker_id="NucBox_G10#d62fe5",
                              worker_ip="1.2.3.4")
            db.add_all([ds, task])
            await db.commit()
            for _ in range(2):          # a second report from the same build
                task.status = "running"
                kind = await requeue_for_missing_engine(
                    db, task, worker_version=OLD, worker_id="NucBox_G10#d62fe5", error=ERR)
                assert kind == "moc_cellmaps"
            await db.refresh(task)
            assert task.status == "pending" and task.error is None
            assert task.completed_at is None and task.worker_id is None and task.progress == 0
            assert "moc_cellmaps" in task.message
            rows = (await db.execute(select(WorkerEngineGap))).scalars().all()
            assert [(r.worker_version, r.source) for r in rows] == [(OLD, "moc_cellmaps")]
            assert await gaps_for(db, OLD) == {"moc_cellmaps"}
            assert await gaps_for(db, NEW) == set()
            assert await gaps_for(db, "") == set()
    _run(go())


def test_no_requeue_without_a_version_or_for_other_errors():
    async def go():
        S = await _session_factory()
        async with S() as db:
            ds = _ds("moc_cellmaps-scraper-a")
            task = ScrapeTask(id=uuid.uuid4(), tracked_dataset_id=ds.id, status="running")
            db.add_all([ds, task])
            await db.commit()
            assert await requeue_for_missing_engine(
                db, task, worker_version="", worker_id="x", error=ERR) is None
            assert await requeue_for_missing_engine(
                db, task, worker_version=OLD, worker_id="x", error="timeout") is None
            assert task.status == "running"
            assert (await db.execute(select(WorkerEngineGap))).first() is None
    _run(go())


def test_the_claim_skips_a_gap_source_for_that_build_only():
    async def go():
        S = await _session_factory()
        async with S() as db:
            cell, other = _ds("moc_cellmaps-scraper-a"), _ds("gsi_eq-scraper-b")
            t_cell = ScrapeTask(id=uuid.uuid4(), tracked_dataset_id=cell.id, status="pending",
                                created_at=datetime(2026, 12, 10, 8, 0, tzinfo=timezone.utc))
            t_other = ScrapeTask(id=uuid.uuid4(), tracked_dataset_id=other.id, status="pending",
                                 created_at=datetime(2026, 12, 10, 9, 0, tzinfo=timezone.utc))
            db.add_all([cell, other, t_cell, t_other,
                        WorkerEngineGap(worker_version=OLD, source="moc_cellmaps")])
            await db.commit()

            async def first_for(version):
                row = (await db.execute(next_pending_task_q(await gaps_for(db, version)))).first()
                return row[0].id

            assert await first_for(OLD) == t_other.id      # the older task is skipped
            assert await first_for(NEW) == t_cell.id       # an up-to-date build gets it
    _run(go())


def test_a_missing_table_means_no_gaps_not_a_broken_poll():
    async def go():
        engine = create_async_engine("sqlite+aiosqlite://")       # no tables at all
        S = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
        async with S() as db:
            assert await gaps_for(db, OLD) == set()
    _run(go())


def test_no_requeue_when_the_gap_cannot_be_recorded():
    async def go():
        engine = create_async_engine("sqlite+aiosqlite://")
        async with engine.begin() as conn:           # every table but the gaps
            for table in (Tag.__table__, dataset_tags, TrackedDataset.__table__,
                          ScrapeTask.__table__):
                await conn.run_sync(lambda c, t=table: t.create(c))
        S = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
        async with S() as db:
            ds = _ds("moc_cellmaps-scraper-a")
            task = ScrapeTask(id=uuid.uuid4(), tracked_dataset_id=ds.id, status="running")
            db.add_all([ds, task])
            await db.commit()
            assert await requeue_for_missing_engine(
                db, task, worker_version=OLD, worker_id="x", error=ERR) is None
            assert task.status == "running"
    _run(go())
