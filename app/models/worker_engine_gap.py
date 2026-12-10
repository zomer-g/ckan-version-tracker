"""A worker build that has no engine for a source.

The queue hands the next task to whoever polls first, and a worker on an old
build gets tasks for sources registered after it was built (by a newer worker's
manifest sync). It can only answer ``No engine for kind='…'``. That answer used
to be a terminal failure: the dataset then waited a full poll interval (a week,
for most manifest sources) for a retry that the stale worker could grab again.

A row here says "build ``worker_version`` cannot run ``source``". ``/fail``
writes it when a worker reports the missing engine, and puts the task back in
the queue; ``/poll`` excludes those sources for that build, so the task waits
for a worker that can run it. Keyed by the build (git SHA), not the machine: a
machine that self-updates reports a new SHA and is offered everything again.
"""
from datetime import datetime, timezone

from sqlalchemy import DateTime, String
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base


class WorkerEngineGap(Base):
    __tablename__ = "worker_engine_gaps"

    worker_version: Mapped[str] = mapped_column(String(64), primary_key=True)
    # The source key (app/services/source_load.source_key) — for a manifest
    # source, its id, which is also scraper_config["kind"].
    source: Mapped[str] = mapped_column(String(80), primary_key=True)
    first_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(timezone.utc), nullable=False
    )
