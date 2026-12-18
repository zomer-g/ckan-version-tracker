"""Scrape task queue for external worker integration."""
import uuid
from datetime import datetime, timezone
from sqlalchemy import DateTime, ForeignKey, Index, Integer, SmallInteger, String, Text, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column
from app.database import Base

# Priority bands. The worker claims the highest priority pending task, oldest
# first within a band (app/api/worker.py). One queue, two kinds of work: a bulk
# backfill can be dumped in wholesale without ever delaying a routine poll,
# because a band-0 task is only claimed when nothing above it is pending.
#
# NOTE what priority does NOT do: a task that is already RUNNING cannot be
# preempted. A heavy GovMap layer holds its worker for up to ~75 min, so when
# every live worker happens to be mid-backfill a routine poll still waits for
# one of them to finish. Priority governs the queue, not the fleet.
#
# PROMOTED is the band the admin queue panel writes by hand (the "⬆ לראש התור"
# button), and nothing else writes it — that is what makes it a reliable "next
# out": no scheduled job can ever land alongside it. It sits above MANUAL so a
# hand-picked row also beats a "דגום" click someone made an hour ago. Inside
# the band the ordinary rule still applies, oldest-queued first: promote three
# rows and all three go before everything else, among themselves in the order
# they entered the queue.
PRIORITY_PROMOTED = 300    # admin picked this row OUT of the queue: strictly next
PRIORITY_MANUAL = 200      # admin "דגום" — a human is watching, jump the queue
PRIORITY_ROUTINE = 100     # scheduled polls: the normal cadence of the system
# A GovMap layer we have never captured at all. Above the rollout's refresh
# band: a layer with NO copy is a gap, one with an old copy is only stale — and
# a layer can be withdrawn from the catalog before the refresh band drains.
PRIORITY_NEW_LAYER = 50
PRIORITY_COVERAGE = 10     # GovMap coverage rollout's routine quarterly refresh
PRIORITY_BACKFILL = 0      # one-shot whole-catalog re-scrapes; strictly last
# Below BOTH GovMap bands on purpose: a GovMap layer entering the queue must be
# claimed before the next geocoding batch. Geocoding is open-ended enrichment —
# it must never delay the catalogue work the queue exists for.
PRIORITY_GEOCODE = -10     # GovMap address geocoding batches; yields to everything


# ── interrupted runs ────────────────────────────────────────────────────
# A worker that stops reporting is NOT a scrape that failed. The common cause
# is mundane: the operator closed the worker, or the machine went to sleep,
# part-way through a layer that takes hours. Recording that as a failure puts it
# in the same list as GeometryFetchError and a short extraction, so a real
# defect and a closed laptop look identical — and the dataset reads as broken
# when nothing is wrong with it.
#
# These tasks keep status='failed' (every queue query, retry path and
# terminal-state check already reasons about that) and are told apart by PHASE.
# `is_interrupted` also matches the historical error text, so rows written
# before this existed classify correctly without a migration.
PHASE_INTERRUPTED = "interrupted"

# Substring present in every auto-reset message ever written, old and new.
INTERRUPTED_MARKER = "no heartbeat"

INTERRUPTED_MESSAGE = (
    "הריצה נקטעה: הוורקר הפסיק לדווח במשך {hb} דקות (הריצה נמשכה {age} דקות). "
    "זו אינה שגיאת גרידה — בדרך כלל הוורקר נסגר או שהמחשב כובה באמצע שכבה "
    "ארוכה. אפשר להריץ שוב; סריקות GovMap ממשיכות מהמקום שבו נעצרו."
)


# ── stalled runs ────────────────────────────────────────────────────────
# The opposite case to an interrupted run: the worker is alive and keeps
# heartbeating, but the scrape itself has stopped moving. The worker's
# heartbeat thread posts an identical payload every ~30 s whatever the main
# thread is doing, so a run hung inside one step looks alive forever and the
# silence sweeper never touches it. On 2026-12-09 a GovMap layer that takes
# 11-28 minutes hung at "כתיבת פלט 100%" for 8 days, holding GovMap's worker
# slot, so no other GovMap layer was dispatched in that time.
#
# A stalled task is a real failure (not "interrupted"): it is never reclaimed
# by its worker, whose next report is answered "stop".
PHASE_STALLED = "stalled"

STALLED_MESSAGE = (
    "הריצה נתקעה: הוורקר המשיך לשלוח דופק, אבל השלב וההתקדמות לא השתנו "
    "במשך {stall_h} שעות (שלב אחרון: \"{phase}\", {pct}%). המשימה אופסה כדי "
    "לשחרר את התור; המאגר ייסרק שוב בתזמון הרגיל."
)


def is_interrupted(phase: str | None, error: str | None) -> bool:
    """Was this task cut off, rather than failed?

    Phase is the signal going forward; the error substring covers the rows
    written before the phase existed.
    """
    if (phase or "") == PHASE_INTERRUPTED:
        return True
    return INTERRUPTED_MARKER in (error or "")


class ScrapeTask(Base):
    __tablename__ = "scrape_tasks"

    # At most one ACTIVE (pending/running) task per dataset. The app-side check
    # in poll_job._create_scrape_task ("is there already a task?") is a
    # check-then-act race: two concurrent polls both read "none" and both
    # INSERT, producing duplicate scrapes of the same dataset. The in-process
    # single-flight guard on poll_dataset covers the single-dyno case; this
    # partial unique index is the DB-level backstop for the cross-process case
    # (a losing INSERT hits a unique violation, handled as a skip).
    __table_args__ = (
        Index(
            "uq_scrape_tasks_active_per_dataset",
            "tracked_dataset_id",
            unique=True,
            postgresql_where=text("status IN ('pending','running')"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    tracked_dataset_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tracked_datasets.id", ondelete="CASCADE"), nullable=False)
    status: Mapped[str] = mapped_column(String(20), default="pending")  # pending/running/completed/failed
    # Claim order: higher first, then oldest. See the PRIORITY_* bands above.
    priority: Mapped[int] = mapped_column(
        SmallInteger, default=PRIORITY_ROUTINE, server_default=text("100"), nullable=False
    )
    phase: Mapped[str | None] = mapped_column(String(50))
    progress: Mapped[int] = mapped_column(Integer, default=0)
    message: Mapped[str | None] = mapped_column(String(500))
    error: Mapped[str | None] = mapped_column(Text)
    # Which worker machine is running (or ran) this task.
    #   worker_ip — client IP the worker polled from (Cloudflare/Render
    #     forwarding headers). Can't tell two workers apart behind a shared NAT.
    #   worker_id — explicit identity the worker sends in X-Worker-Id
    #     (``hostname#short`` or the OVER_WORKER_ID override), which DOES
    #     distinguish co-located workers. Preferred for display; IP kept as a
    #     fallback for older workers that don't send the header.
    # Both are set on assignment and refreshed on every progress report.
    worker_ip: Mapped[str | None] = mapped_column(String(64))
    worker_id: Mapped[str | None] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    # updated_at is bumped on every progress report — used to detect crashed
    # workers (no heartbeat for >10 min means the worker died).
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc),
        nullable=True,
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # When the reported phase / percentage / message last CHANGED (migration
    # 083). updated_at moves on every heartbeat; this moves only on real
    # progress, so the two together tell "alive" from "alive and moving".
    # See PHASE_STALLED.
    progress_changed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True)
    # Per-RUN overrides, merged OVER the dataset's scraper_config in the /poll
    # response (migration 047). This is what makes one dataset samplable several
    # ways — "only what's new", "only the files at status X", "just this one" —
    # without forking it into several datasets or mutating its stored config.
    # None means the routine full poll, which is what every task was before.
    params: Mapped[dict | None] = mapped_column(JSONB, nullable=True)
