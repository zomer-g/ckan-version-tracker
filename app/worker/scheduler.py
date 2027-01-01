import logging
from datetime import datetime, timedelta, timezone

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.date import DateTrigger
from sqlalchemy import select

from app.config import settings
from app.database import background_session
from app.services import heap, run_problems
from app.models.scrape_task import INTERRUPTED_MESSAGE, PHASE_INTERRUPTED, ScrapeTask
from app.models.tracked_dataset import TrackedDataset
from app.worker.poll_job import poll_dataset, resume_interrupted_appends
from app.worker.datastore_push_runner import (
    cleanup_stuck_push_jobs,
    drain_one_job,
)
from app.worker.drive_export_runner import (
    cleanup_stuck_drive_exports,
    drain_one_drive_export,
)

logger = logging.getLogger(__name__)

scheduler = AsyncIOScheduler()


async def reset_stalled_tasks(db, now: datetime) -> int:
    """Fail running tasks that heartbeat but have not progressed for
    ``settings.scrape_stall_hours`` (see PHASE_STALLED). Does not commit.

    A task with no ``progress_changed_at`` (running when migration 083 landed,
    and not reported on since) is left alone: its clock starts at its next
    report or claim, never at a guess."""
    from app.config import settings as _s
    from app.models.scrape_task import PHASE_STALLED, STALLED_MESSAGE

    hours = float(_s.scrape_stall_hours or 0)
    if hours <= 0:
        return 0
    cutoff = now - timedelta(hours=hours)
    rows = (await db.execute(
        select(ScrapeTask).where(
            ScrapeTask.status == "running",
            ScrapeTask.progress_changed_at.is_not(None),
            ScrapeTask.progress_changed_at < cutoff,
        )
    )).scalars().all()
    for task in rows:
        moved_at = task.progress_changed_at
        if moved_at.tzinfo is None:  # SQLite hands timestamps back naive
            moved_at = moved_at.replace(tzinfo=timezone.utc)
        stall_h = round((now - moved_at).total_seconds() / 3600, 1)
        last_phase = (task.phase or "?")[:40]
        task.error = STALLED_MESSAGE.format(
            stall_h=stall_h, phase=last_phase, pct=task.progress or 0)
        task.status = "failed"
        task.phase = PHASE_STALLED
        task.completed_at = now
        ds = await db.get(TrackedDataset, task.tracked_dataset_id)
        if ds is not None:
            run_problems.record(ds, task.error)
        logger.warning(
            "Scheduler reset stalled task %s (worker %s): no progress for %.1fh at %r",
            task.id, task.worker_id or task.worker_ip, stall_h, last_phase,
        )
    return len(rows)


async def cleanup_stuck_scrape_tasks() -> None:
    """Periodically mark 'running' scrape tasks as failed when the worker
    has stopped sending progress updates. Runs independently of worker polls,
    so stuck tasks get cleaned even when no worker is online.

    Liveness is determined solely by heartbeat (updated_at): if the worker
    is still posting progress, the task is alive — long-but-healthy scrapes
    (e.g. tens of thousands of attachments behind a slow upstream) are fine.
    """
    now = datetime.now(timezone.utc)
    heartbeat_cutoff = now - timedelta(minutes=10)
    async with background_session() as db:
        result = await db.execute(
            select(ScrapeTask).where(
                ScrapeTask.status == "running",
                ScrapeTask.updated_at < heartbeat_cutoff,
            )
        )
        stuck = result.scalars().all()
        stalled = await reset_stalled_tasks(db, now)
        if not stuck:
            if stalled:
                await db.commit()
            return
        for task in stuck:
            age_min = int((now - task.created_at).total_seconds() / 60) if task.created_at else 0
            hb_min = int((now - task.updated_at).total_seconds() / 60) if task.updated_at else age_min
            # An interrupted run, not a failed scrape — see PHASE_INTERRUPTED.
            task.status = "failed"
            task.phase = PHASE_INTERRUPTED
            task.error = INTERRUPTED_MESSAGE.format(hb=hb_min, age=age_min)
            task.completed_at = now
            logger.warning(
                "Scheduler auto-reset stuck task %s (age=%dmin, no heartbeat for %dmin)",
                task.id, age_min, hb_min,
            )
        await db.commit()


async def init_scheduler() -> None:
    """Load all active tracked datasets and schedule their poll jobs."""
    async with background_session() as db:
        result = await db.execute(
            select(TrackedDataset).where(
                TrackedDataset.is_active.is_(True),
                TrackedDataset.status == "active",
            )
        )
        datasets = result.scalars().all()

        for ds in datasets:
            # GovMap coverage datasets are driven ONLY by the twice-daily
            # coverage rollout (below), never by a per-dataset poll job — skip
            # them here so we don't also fire them on their own interval (and
            # never mass-fire the whole catalog on a deploy).
            if (ds.scraper_config or {}).get("coverage_managed"):
                continue
            schedule_dataset(ds)
            logger.info(
                "Scheduled poll for %s every %ss (last=%s)",
                ds.ckan_name, effective_poll_interval(ds), ds.last_polled_at,
            )

    # The boot-time proof that the public console role reads nothing private,
    # repeated: a grant made after boot would otherwise go unseen until a
    # restart. It logs CRITICAL on an exposure; the next boot refuses to start.
    async def recheck_console_role() -> None:
        from app.main import _prove_console_role_cannot_read_secrets
        try:
            await _prove_console_role_cannot_read_secrets()
        except RuntimeError:
            pass  # already logged as CRITICAL with the table names

    scheduler.add_job(
        recheck_console_role,
        trigger=IntervalTrigger(minutes=15),
        id="recheck_console_role",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=300,
    )

    # API access log retention, nightly. A cron, not a 24h interval: an interval
    # restarts from zero on every deploy and would never fire.
    from app.services.api_access_log import purge_old as purge_api_access_log
    scheduler.add_job(
        purge_api_access_log,
        trigger=CronTrigger(hour=3, minute=17, timezone="Asia/Jerusalem"),
        id="purge_api_access_log",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=3600,
    )

    # Search facets (app/services/dataset_facets.py). file_formats: every 20
    # minutes, re-reading only datasets that gained a version — the first runs
    # after migration 076 backfill everything. field_flags: all flags nightly
    # (and once shortly after boot), so a dataset tracked today is findable by
    # its fields tomorrow. Nightly is enough by choice — a collection that needs
    # its chips sooner gets them from the admin endpoint, which recomputes on
    # demand.
    async def facets_file_formats_job() -> None:
        try:
            from app.services import dataset_facets
            async with background_session() as db:
                await dataset_facets.sync_file_formats(db)
        except Exception:  # noqa: BLE001
            logger.exception("dataset_facets file_formats sync failed")

    async def facets_field_flags_job() -> None:
        try:
            from app.services import field_flags
            async with background_session() as db:
                await field_flags.recompute(db, fields=field_flags.ALL_FIELDS)
        except Exception:  # noqa: BLE001
            logger.exception("field_flags scheduled recompute failed")

    # Israel's outline and the GovMap features outside it
    # (app/services/govmap_abroad.py): nightly, after the field-flags recompute,
    # and once after boot. Incremental — only layers whose mirrored version
    # changed are re-checked — so a quiet night costs a few catalog reads.
    async def govmap_abroad_job() -> None:
        if not settings.append_database_url:
            return
        try:
            from app.services import govmap_abroad
            async with background_session() as db:
                await govmap_abroad.run(db)
        except Exception:  # noqa: BLE001
            logger.exception("govmap_abroad scheduled run failed")

    scheduler.add_job(
        govmap_abroad_job,
        trigger=CronTrigger(hour=4, minute=53, timezone="Asia/Jerusalem"),
        id="govmap_abroad",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=6 * 3600,
    )
    scheduler.add_job(
        govmap_abroad_job,
        trigger=DateTrigger(run_date=datetime.now(timezone.utc) + timedelta(minutes=25)),
        id="govmap_abroad_catch_up",
        replace_existing=True,
    )

    # The name index behind /api/tables/geo/search (app/services/geo_names.py):
    # nightly, after govmap_abroad. Incremental: only layers whose version
    # changed are re-read, so a quiet night costs a catalogue read and one
    # query per layer for its stamp. The first full index (every layer) is
    # paced and split over nights by geo_names.NIGHTLY_BUDGET_S.
    async def geo_names_job() -> None:
        if not settings.append_database_url:
            return
        try:
            from app.services import geo_names
            async with background_session() as db:
                # paced, and at most NIGHTLY_BUDGET_S a night: the first full
                # build spreads over a few early mornings instead of one long run
                await geo_names.run(db, max_seconds=geo_names.NIGHTLY_BUDGET_S)
        except Exception:  # noqa: BLE001
            logger.exception("geo_names scheduled run failed")

    scheduler.add_job(
        geo_names_job,
        trigger=CronTrigger(hour=5, minute=23, timezone="Asia/Jerusalem"),
        id="geo_names",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=6 * 3600,
    )

    # דוחות התקשרויות (app/services/engagements.py): the reports' Excel files,
    # unified into public.over_engagements. Hourly, but a tick is one catalog
    # read unless the dataset has a version that is not fully loaded yet; then
    # only files with an unseen hash are parsed, 400 per tick at most so the
    # first load is spread over a few hours instead of one long one.
    async def engagements_job() -> None:
        if not settings.append_database_url:
            return
        try:
            from app.services import engagements
            async with background_session() as db:
                out = await engagements.load(db, limit=400)
            if out.get("parsed") or not out.get("ok"):
                logger.info("engagements tick: %s",
                            {k: v for k, v in out.items() if k != "unmatched_members"})
        except Exception:  # noqa: BLE001
            logger.exception("engagements scheduled load failed")

    scheduler.add_job(
        engagements_job,
        trigger=IntervalTrigger(minutes=60),
        id="engagements_load",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=3600,
    )

    # Table profiles (/data's per-table "ID card"): a sweep for tables with no
    # profile or a changed shape, 100 a run. The per-push hook profiles a
    # dataset as its version lands; this is the backstop and the backfill.
    async def profile_sweep_job() -> None:
        if not getattr(settings, "profiler_auto_enabled", True) or not settings.append_database_url:
            return
        try:
            from app.services import table_profiler
            async with background_session() as db:
                await table_profiler.sweep(db, limit=100)
        except Exception:  # noqa: BLE001
            logger.exception("table profile sweep failed")

    scheduler.add_job(
        profile_sweep_job,
        trigger=IntervalTrigger(minutes=30, start_date=datetime.now(timezone.utc) + timedelta(minutes=15)),
        id="table_profile_sweep",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=600,
    )
    scheduler.add_job(
        facets_file_formats_job,
        trigger=IntervalTrigger(minutes=20, start_date=datetime.now(timezone.utc) + timedelta(minutes=4)),
        id="facets_file_formats",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=600,
    )
    scheduler.add_job(
        facets_field_flags_job,
        trigger=CronTrigger(hour=4, minute=23, timezone="Asia/Jerusalem"),
        id="facets_field_flags",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=6 * 3600,
    )
    scheduler.add_job(
        facets_field_flags_job,
        trigger=DateTrigger(run_date=datetime.now(timezone.utc) + timedelta(minutes=9)),
        id="facets_field_flags_catch_up",
        replace_existing=True,
    )

    # Closed history to Parquet on R2 (docs/history-phase2-plan.md), daily, and
    # a weekly HEAD of every catalog key. Crons, for the same reason as above.
    # Off until HISTORY_EXPORT_ENABLED; the admin storage tab runs it by hand.
    if settings.history_export_enabled:
        from app.services import history_export
        scheduler.add_job(
            history_export.run,
            trigger=CronTrigger(hour=settings.history_export_hour_utc, minute=30,
                                timezone="UTC"),
            id="history_export",
            replace_existing=True,
            max_instances=1,
            misfire_grace_time=3600,
        )
        scheduler.add_job(
            history_export.audit_history_parts,
            trigger=CronTrigger(day_of_week="sun", hour=5, minute=0, timezone="UTC"),
            id="history_audit",
            replace_existing=True,
            max_instances=1,
            misfire_grace_time=3600,
        )

    # Periodic cleanup of stuck scrape tasks (every 5 min)
    scheduler.add_job(
        cleanup_stuck_scrape_tasks,
        trigger=IntervalTrigger(minutes=5),
        id="cleanup_stuck_scrape_tasks",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=60,
    )

    # Give the OS its pages back (every 5 min).
    #
    # This dyno was being OOM-killed ~19 times a day by what looked like a
    # leak and measurably isn't one: over a window where RSS grew 24MB,
    # tracemalloc saw 3.3MB more live Python bytes and the GC-tracked object
    # count went DOWN. Python frees the memory; glibc keeps the pages. Every
    # transient burst — the dataset-sizes fan-out, a NEON push, decoding a
    # large JSON body — permanently raises an arena's high-water mark, and
    # RSS ends up being the sum of every arena's worst moment.
    #
    # malloc_trim is the only thing that reverses that, and Python exposes no
    # way to call it, so app/services/heap.py reaches it through ctypes. The
    # cadence just needs to be shorter than the time it takes a plateau to
    # reach 512Mi; 5 minutes turns a one-way ratchet into a sawtooth. Cheap
    # (it walks free lists, no I/O) and a no-op off glibc, so local dev and
    # any future musl image simply skip it.
    async def trim_heap_job() -> None:
        heap.trim_and_log("scheduled trim")

    scheduler.add_job(
        trim_heap_job,
        trigger=IntervalTrigger(minutes=5),
        id="trim_heap",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=60,
    )

    # Durable datastore-push queue runner. Drains one pending job per
    # 30s tick — keeps RSS bounded because the push itself is the
    # heavy work and we never want two of them racing on the same
    # dyno. ``max_instances=1`` is the safety belt (overlapping fires
    # would otherwise stack up if a tick takes >30s).
    scheduler.add_job(
        drain_one_job,
        trigger=IntervalTrigger(seconds=30),
        id="drain_datastore_push_queue",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=120,
    )
    # And the matching stuck-job rescuer. Same pattern as
    # cleanup_stuck_scrape_tasks above.
    scheduler.add_job(
        cleanup_stuck_push_jobs,
        trigger=IntervalTrigger(minutes=5),
        id="cleanup_stuck_push_jobs",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=60,
    )

    # Resume driver for interrupted giant append polls. A full content-diff
    # scan of a multi-million-row datastore dataset can't finish in one
    # web-process invocation (a dyno recycle/deploy kills it partway); the
    # delta archiver checkpoints seed_offset so this driver re-runs the poll to
    # resume from the checkpoint, one dataset per tick, until the scan
    # completes and clears the checkpoint. ``max_instances=1`` guarantees we
    # never run two heavy streams at once (RSS/OOM safety). 3-minute cadence:
    # long enough that a still-running resume isn't nagged, short enough that a
    # killed scan restarts promptly.
    scheduler.add_job(
        resume_interrupted_appends,
        trigger=IntervalTrigger(minutes=3),
        id="resume_interrupted_appends",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=120,
    )

    # Durable Drive-export queue runner + its stuck-job rescuer. Same
    # one-job-per-tick shape as the datastore-push queue above; the work is
    # IO-bound (R2 → dyno → Drive) so it doesn't block other scheduler jobs.
    scheduler.add_job(
        drain_one_drive_export,
        trigger=IntervalTrigger(seconds=30),
        id="drain_drive_export_queue",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=120,
    )
    scheduler.add_job(
        cleanup_stuck_drive_exports,
        trigger=IntervalTrigger(minutes=5),
        id="cleanup_stuck_drive_exports",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=60,
    )

    # GovMap full-coverage rollout: a TOP-UP queue for the worker fleet. Every
    # 3 min the tick refills the active coverage tasks up to
    # GOVMAP_COVERAGE_CONCURRENCY (default 6 — the operator runs 4 OVER
    # workers on 3 machines; a small buffer above the fleet size keeps a
    # finishing worker claiming instantly), never-triggered layers first,
    # then stalest. 10-min ticks left the fleet idle most of each window:
    # small layers finish in 1-3 min, so 4 workers drained the batch and
    # waited ~7 min for the next one (observed ~17 layers/h vs the fleet's
    # ~60/h capacity). The tick is cheap (two SELECTs) and self-skips at the
    # concurrency target. See app/services/govmap_coverage.py.
    from app.services.govmap_coverage import scrape_next_layer
    scheduler.add_job(
        scrape_next_layer,
        trigger=IntervalTrigger(minutes=3),
        id="govmap_coverage_rollout",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=120,
    )

    # Hourly reading of Postgres's I/O counters (app/services/db_io.py): which
    # tables and statements read the most from disk, kept so a day or a week
    # can be compared (docs/db-hot-set-plan.md, stage 0). Reads only pg_stat*
    # views, about a second a run.
    async def db_io_snapshot_job() -> None:
        try:
            from app.services import db_io
            async with background_session() as db:
                await db_io.snapshot(db)
        except Exception:  # noqa: BLE001
            logger.exception("db_io snapshot failed")

    scheduler.add_job(
        db_io_snapshot_job,
        trigger=IntervalTrigger(
            minutes=60, start_date=datetime.now(timezone.utc) + timedelta(minutes=1)),
        id="db_io_snapshot",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=600,
    )

    # Archive checkpoints out of scraper_config, after the boot burst and then
    # daily for any a running poll held (app/services/dataset_checkpoint.py).
    async def checkpoint_move_job() -> None:
        try:
            from app.services import dataset_checkpoint
            await dataset_checkpoint.move_out(background_session)
        except Exception:  # noqa: BLE001
            logger.exception("checkpoint move failed")

    scheduler.add_job(
        checkpoint_move_job,
        trigger=IntervalTrigger(
            hours=24, start_date=datetime.now(timezone.utc) + timedelta(minutes=6)),
        id="checkpoint_move",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=3600,
    )

    # After a crash Postgres starts with every table's activity counters at
    # zero, and autovacuum, which reads them, then ignores tables already full
    # of dead rows. Once per boot, after the boot burst, re-sample the tables
    # that lost them and are in use (app/services/stats_recovery.py). A normal
    # restart keeps the counters, and then this finds nothing to do.
    from app.services import stats_recovery
    scheduler.add_job(
        stats_recovery.run,
        trigger="date",
        run_date=datetime.now(timezone.utc) + timedelta(minutes=30),
        id="stats_recovery",
        replace_existing=True,
    )

    # GovMap's deals table (app/services/govmap_deals.py): load the latest
    # layer-16 version once after boot if the table is behind it — which is how
    # the first load happens, and how a load cut short by a restart recovers.
    from app.services import govmap_deals
    scheduler.add_job(
        govmap_deals.boot_check,
        trigger="date",
        run_date=datetime.now(timezone.utc) + timedelta(minutes=10),
        id="govmap_deals_boot_check",
        replace_existing=True,
    )

    # Daily catalog watch: re-read GovMap's layer catalog (new layers join the
    # rollout above, never-triggered first) and the watched data.gov.il orgs.
    # First run a few minutes after boot, so a deploy is also a check.
    # See app/services/catalog_watch.py.
    if settings.catalog_watch_enabled:
        from app.services.catalog_watch import run_catalog_watch
        scheduler.add_job(
            run_catalog_watch,
            trigger=IntervalTrigger(
                hours=settings.catalog_watch_interval_hours,
                start_date=datetime.now(timezone.utc) + timedelta(minutes=5),
            ),
            id="catalog_watch",
            replace_existing=True,
            max_instances=1,
            misfire_grace_time=3600,
        )

    # Levels of roads read from plans: made from the file in data/roads when it changed.
    from app.services import bridge_elements, rail_tracks, road_plans, station_elements
    scheduler.add_job(
        road_plans.boot_load,
        trigger="date",
        run_date=datetime.now(timezone.utc) + timedelta(minutes=2),
        id="road_plans_boot_load",
        replace_existing=True,
    )
    scheduler.add_job(
        bridge_elements.boot_load,
        trigger="date",
        run_date=datetime.now(timezone.utc) + timedelta(minutes=2, seconds=20),
        id="bridge_elements_boot_load",
        replace_existing=True,
    )
    scheduler.add_job(
        station_elements.boot_load,
        trigger="date",
        run_date=datetime.now(timezone.utc) + timedelta(minutes=2, seconds=40),
        id="station_elements_boot_load",
        replace_existing=True,
    )
    scheduler.add_job(
        rail_tracks.boot_load,
        trigger="date",
        run_date=datetime.now(timezone.utc) + timedelta(minutes=3),
        id="rail_tracks_boot_load",
        replace_existing=True,
    )

    # OpenStreetMap layers: once a week, Geofabrik's Israel extract into
    # public.osm_* (app/services/osm_layers.py). The heavy part runs in a child
    # process; the swap per table is one short transaction.
    if settings.osm_layers_enabled:
        from app.services import osm_layers
        scheduler.add_job(
            osm_layers.run_weekly,
            trigger=CronTrigger.from_crontab(settings.osm_layers_cron, timezone="UTC"),
            id="osm_layers_weekly",
            replace_existing=True,
            max_instances=1,
            misfire_grace_time=6 * 3600,
        )
        scheduler.add_job(
            osm_layers.boot_check,
            trigger="date",
            run_date=datetime.now(timezone.utc) + timedelta(minutes=15),
            id="osm_layers_boot_check",
            replace_existing=True,
        )

    # GovMap's parcel address sweep: fold what arrived into over_re_addresses.
    #
    # The ingest is continuous — the sweep on the worker posts every checkpoint,
    # about once a minute for the ~51 days the walk takes — but the merge was
    # admin-only, so the rows it delivered sat in the ledger until a person
    # pressed a button. "Continuously updated" was the requirement, and half a
    # pipeline does not meet it.
    #
    # Hourly, and with no cheap "has anything changed" precheck, deliberately.
    # The merge is idempotent, single-flight, and cost about 13 s over 36,360
    # ingested rows; the obvious precheck would be a remembered high-water mark,
    # i.e. a second copy of state that is free to disagree with the table. The
    # scan is the honest price of not keeping one, and an hour of sweeping only
    # adds ~900 rows to it.
    from app.services import address_govmap_parcels as _gmp

    async def govmap_parcels_merge_job() -> None:
        if not settings.append_database_url:
            return
        try:
            # Skipped when nothing it reads changed (merge_if_changed): a no-op
            # full pass had grown to 11 minutes of disk by 2026-12-14.
            res = await _gmp.merge_if_changed()
            # Silence when nothing moved: this runs 24 times a day and a log
            # line per no-op would bury the runs that did something.
            if res and any(res.values()):
                logger.info("govmap_parcels scheduled merge: %s", res)
        except Exception:  # noqa: BLE001 — a bad merge must not kill the job
            logger.exception("govmap_parcels scheduled merge failed")

    scheduler.add_job(
        govmap_parcels_merge_job,
        trigger=IntervalTrigger(
            hours=1,
            # An IntervalTrigger with no start_date first fires a full interval
            # after BOOT, so every deploy pushed the next merge an hour out. On
            # 2026-09-21 there were several deploys within an hour and the
            # merge went 28 minutes without running while the sweep kept
            # posting. Five minutes after boot, clear of the +2/+3 minute
            # registration burst above; hourly from there.
            start_date=datetime.now(timezone.utc) + timedelta(minutes=5),
        ),
        id="govmap_parcels_merge",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=600,
    )

    # The deals register's indexes, re-checked after every boot and daily. They
    # went missing once without anything noticing (the stage that makes them was
    # a one-off), and every settlement page then scanned 3.84 M rows. The check
    # is one pg_indexes SELECT; only a missing index costs a build.
    from app.services import nadlan_index as _nadlan_index

    async def deals_indexes_job() -> None:
        if not settings.append_database_url:
            return
        try:
            res = await _nadlan_index.ensure_deals_indexes()
            if res["made"] or res["failed"]:
                logger.warning("deals indexes: %s", res)
        except Exception:  # noqa: BLE001
            logger.exception("deals indexes check failed")
        # The רמ"י tenders register: the per-parcel lookup (a cube on every
        # property page) is an equality on (גוש, חלקה), every tender page one
        # on the tender id. Same check, same cost when they already exist.
        try:
            from app.services import michrazim as _michrazim
            res = await _michrazim.ensure_indexes()
            if res["made"] or res["failed"]:
                logger.warning("michrazim indexes: %s", res)
        except Exception:  # noqa: BLE001
            logger.exception("michrazim indexes check failed")
        # Any other large append table that is a גוש/חלקה register with no
        # index to find a parcel by (append_repair.ensure_cadastral_indexes).
        try:
            from app.services import append_repair as _append_repair
            res = await _append_repair.ensure_cadastral_indexes()
            if res["made"] or res["failed"]:
                logger.warning("cadastral indexes: %s", res)
        except Exception:  # noqa: BLE001
            logger.exception("cadastral indexes check failed")

    # The נדל"ן לעם crosswalk of the layers too large for the idx mirror: the
    # first build of the next layer in settings.nadlan_layer_links_autobuild,
    # then a rebuild of any built layer a newer version of it has landed for.
    # Hourly, so a rollout of several layers moves along; a tick with nothing
    # to build is two small queries.
    async def layer_links_job() -> None:
        if not settings.append_database_url:
            return
        from app.services import nadlan_layer_links
        try:
            first = await nadlan_layer_links.build_pending()
            if first:
                logger.info("layer links first build: %s", first)
            res = await nadlan_layer_links.refresh_stale()
            if res:
                logger.info("layer links refresh: %s", res)
        except Exception:  # noqa: BLE001
            logger.exception("layer links job failed")

    # Ownership per parcel (נדל"ן לעם /ownership/features): the land registry's
    # per-sub-parcel register folded to one row per גוש+חלקה. Daily; the
    # register itself changes monthly at most.
    async def parcel_ownership_job() -> None:
        if not settings.append_database_url:
            return
        from app.services import parcel_ownership
        try:
            logger.info("parcel ownership: %s", await parcel_ownership.build())
        except Exception:  # noqa: BLE001
            logger.exception("parcel ownership build failed")

    scheduler.add_job(
        parcel_ownership_job,
        trigger=IntervalTrigger(
            hours=24,
            start_date=datetime.now(timezone.utc) + timedelta(minutes=15),
        ),
        id="parcel_ownership", replace_existing=True, max_instances=1,
        misfire_grace_time=3600,
    )

    scheduler.add_job(
        layer_links_job,
        trigger=IntervalTrigger(
            hours=1,
            start_date=datetime.now(timezone.utc) + timedelta(minutes=10),
        ),
        id="nadlan_layer_links",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=3600,
    )

    # The גוש/חלקה registers of נדל"ן לעם (app/services/nadlan_registers.py):
    # every has_parcel dataset linked to the parcels it names. Nightly, half an
    # hour after the field-flags recompute that decides which datasets qualify,
    # and once after boot for any table not linked yet.
    async def registers_job(only_missing: bool = False) -> None:
        if not settings.append_database_url:
            return
        from app.services import nadlan_registers
        try:
            await nadlan_registers.build(only_missing=only_missing)
        except Exception:  # noqa: BLE001
            logger.exception("registers build failed")

    scheduler.add_job(
        registers_job,
        trigger=CronTrigger(hour=4, minute=53, timezone="Asia/Jerusalem"),
        id="nadlan_registers",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=6 * 3600,
    )
    scheduler.add_job(
        registers_job,
        trigger=DateTrigger(run_date=datetime.now(timezone.utc) + timedelta(minutes=20)),
        kwargs={"only_missing": True},
        id="nadlan_registers_catch_up",
        replace_existing=True,
    )

    scheduler.add_job(
        deals_indexes_job,
        trigger=IntervalTrigger(
            hours=24,
            start_date=datetime.now(timezone.utc) + timedelta(minutes=4),
        ),
        id="deals_indexes",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=3600,
    )

    # The curated settlement aliases (data/settlement_aliases_manual.json),
    # upserted once after boot. The full index rebuild is an admin action, so
    # without this a historical name added to the JSON (צור יגאל → כוכב יאיר)
    # would not resolve until someone remembered to run it.
    from app.services import settlement_index as _settlement_index

    async def settlement_aliases_job() -> None:
        if not settings.append_database_url:
            return
        try:
            n = await _settlement_index.ensure_manual_aliases()
            logger.info("settlement aliases: %d curated rows ensured", n)
            # The deals settlement list caches each name's resolution for an
            # hour; one filled before this ran would still show צור יגאל as
            # unresolved. Only that entry: clearing the whole cache also threw
            # away the unfiltered series, whose recompute then timed out (a 500
            # on /api/deals/series, 2026-09-29 08:37).
            from app.services import deals_query as _deals_query
            _deals_query._cache.pop("settlements", None)
        except Exception:  # noqa: BLE001
            logger.exception("settlement aliases upsert failed")
        try:
            # over_stat_area_code(): otherwise created only by an index rebuild.
            await _settlement_index.ensure_stat_area_function()
        except Exception:  # noqa: BLE001
            logger.exception("over_stat_area_code create failed")

    scheduler.add_job(
        settlement_aliases_job,
        trigger=DateTrigger(run_date=datetime.now(timezone.utc) + timedelta(minutes=3)),
        id="settlement_aliases",
        replace_existing=True,
        misfire_grace_time=3600,
    )

    # Which tables each settlement spelling was found in (over_settlement_found).
    # Was only an admin action, so it covered the tables of the day it last ran.
    # Weekly, at night: one read-only GROUP BY per locality column, 60 s cap each.
    async def settlement_provenance_job() -> None:
        if not settings.append_database_url:
            return
        try:
            from app.services import settlement_harvest
            res = await settlement_harvest.harvest_provenance()
            logger.info("settlement provenance: %s", res)
        except Exception:  # noqa: BLE001
            logger.exception("settlement provenance harvest failed")

    scheduler.add_job(
        settlement_provenance_job,
        trigger=CronTrigger(day_of_week="sun", hour=3, minute=41, timezone="Asia/Jerusalem"),
        id="settlement_provenance",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=6 * 3600,
    )

    from app.config import settings as _settings
    # Knesset ODATA mirror: the sync runs on the worker fleet now
    # (knesset.gov.il geo-blocks this server; app/services/knesset_sync_queue.py).
    # Here we only QUEUE it: once a day for what is new, on Saturday a weekly
    # look-back for rows updated after the fact. A run that is overdue (process
    # down at the hour, first deploy) is queued a few minutes after boot.
    if _settings.knesset_db_enabled and _settings.append_database_url:
        from app.services import knesset_sync_queue
        scheduler.add_job(
            knesset_sync_queue.scheduled,
            trigger=CronTrigger(hour=5, minute=47, timezone="Asia/Jerusalem"),
            id="knesset_db_sync",
            replace_existing=True,
            max_instances=1,
            misfire_grace_time=6 * 3600,
        )
        scheduler.add_job(
            knesset_sync_queue.catch_up,
            trigger=DateTrigger(run_date=datetime.now(timezone.utc) + timedelta(minutes=6)),
            id="knesset_db_sync_catch_up",
            replace_existing=True,
        )

    # MMM document catalog → knesset.mmm_documents. Local work (no Knesset
    # request): version-gated, a single SELECT until the MMM dataset publishes
    # a new version. It used to ride the 3-minute ODATA tick.
    async def knesset_mmm_sync_job() -> None:
        try:
            from app.services import knesset_mmm_db
            if _settings.knesset_db_enabled and _settings.append_database_url:
                await knesset_mmm_db.sync_if_due()
        except Exception:  # noqa: BLE001
            logger.exception("knesset_mmm_db sync failed")

    scheduler.add_job(
        knesset_mmm_sync_job,
        trigger=IntervalTrigger(minutes=30),
        id="knesset_mmm_sync",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=600,
    )

    # Index-CSV mirror → the `idx` schema, so /data can search inside the
    # collections. Version-gated: `pending` is three SELECTs and an in-memory
    # diff, so a tick where nothing new landed costs almost nothing — which is
    # the normal case (GovMap polls every 90 days). A small per-tick chunk keeps
    # each run's memory to ONE streaming CSV at a time and lets a large backfill
    # advance steadily in the background instead of in one long blocking job.
    async def index_mirror_sync_job() -> None:
        if not _settings.append_database_url:
            return
        from app.database import background_session
        from app.services import index_mirror
        try:
            async with background_session() as db:
                await index_mirror.sync_due(db, limit=_settings.index_mirror_chunk)
        except Exception:  # noqa: BLE001 — never let one bad CSV kill the job
            logger.exception("index_mirror sync tick failed")
        # Geometry backfill: bring already-mirrored layers up to the current
        # PostGIS setting without waiting for a new version to land on each one
        # (GovMap polls every 90 days, so that wait is effectively forever).
        #
        # Deliberately its own try: a backfill problem must not be mistaken for
        # a sync problem, and vice versa. Self-terminating — candidates are
        # layers MISSING the column, so once the corpus is converted every tick
        # costs one cheap catalog query and stops. All the work is database-side.
        try:
            s = await index_mirror.backfill_geometry(
                limit=_settings.index_mirror_geom_backfill_chunk)
            if s.get("converted"):
                logger.info("index_mirror geometry backfill: converted=%d remaining=%d",
                            s["converted"], s.get("remaining"))
        except Exception:  # noqa: BLE001 — never let it kill the sync job
            logger.exception("index_mirror geometry backfill tick failed")

    if settings.index_mirror_enabled:
        scheduler.add_job(
            index_mirror_sync_job,
            trigger=IntervalTrigger(minutes=_settings.index_mirror_interval_minutes),
            id="index_mirror_sync",
            replace_existing=True,
            max_instances=1,
            misfire_grace_time=300,
        )

    # Column captions: lift each GovMap layer's Hebrew field dictionary out of
    # the documentation bundle already archived on its latest version, so /data
    # can label machine-named columns. Version-gated and chunked like the mirror
    # above — once a layer is ingested at its current version the tick skips it,
    # so the steady state is two queries and the backfill advances a slice at a
    # time instead of pulling ~810 ZIPs in one run.
    async def column_alias_job() -> None:
        if not _settings.append_database_url:
            return
        from app.database import background_session
        from app.services import column_aliases
        try:
            async with background_session() as db:
                r = await column_aliases.refresh(db, limit=40)
            if r.get("columns"):
                logger.info("column_aliases tick: %s", r)
        except Exception:  # noqa: BLE001 — a bad bundle must not kill the job
            logger.exception("column_aliases refresh tick failed")

    if settings.index_mirror_enabled:
        scheduler.add_job(
            column_alias_job,
            trigger=IntervalTrigger(minutes=10),
            id="column_aliases",
            replace_existing=True,
            max_instances=1,
            misfire_grace_time=300,
        )

    # Append geometry: give `public.append_*` tables that carry a coordinate
    # pair (lat/lon, X/Y, GisX/GisY, ITM_X/ITM_Y ...) their PostGIS `geom`, so
    # they become map layers without an admin calling the backfill endpoint.
    # The load-time fill covers new loads; this covers tables that loaded before
    # their column names were recognised and will not load again soon.
    # Self-terminating: candidates are tables MISSING `geom`. Tables that
    # cannot be converted are remembered for the life of the process so they
    # do not take every tick's slots.
    _append_geom_seen: set[str] = set()

    async def append_geom_backfill_job() -> None:
        if not (_settings.append_database_url and _settings.append_postgis_enabled):
            return
        from app.services import append_geometry
        try:
            s = await append_geometry.backfill(limit=50, exclude=_append_geom_seen)
            if s.get("built") or s.get("failed"):
                logger.info("append geometry backfill tick: built=%s failed=%s "
                            "remaining=%s", s.get("built"), s.get("failed"),
                            s.get("remaining"))
        except Exception:  # noqa: BLE001 — never let it kill the scheduler
            logger.exception("append geometry backfill tick failed")

    scheduler.add_job(
        append_geom_backfill_job,
        trigger=IntervalTrigger(minutes=15),
        id="append_geom_backfill",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=300,
    )

    # The site's own index (public.over_datasets / over_dataset_files): what each
    # dataset holds, how big, in which formats, and whether it is queryable here.
    # Wholly derived — every refresh replaces it — so the cadence is a freshness
    # choice, not a correctness one. Hourly: nothing in it moves faster than a
    # poll landing, and the build is one pass over the catalog plus two grouped
    # queries.
    async def site_index_job() -> None:
        if not _settings.append_database_url:
            return
        from app.database import background_session
        from app.services import site_index
        try:
            async with background_session() as db:
                await site_index.refresh(db)
        except Exception:  # noqa: BLE001 — a derived index must never kill a tick
            logger.exception("site_index refresh tick failed")

    scheduler.add_job(
        site_index_job,
        trigger=IntervalTrigger(minutes=60),
        id="site_index",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=600,
    )

    # נדל"ן לעם address geocoding: keep exactly ONE batch of 10k in the queue.
    # This tick is the pacing mechanism — enqueue_next_batch() is a no-op while a
    # batch is still pending or running, so the rate is set by how fast the
    # worker drains one (~85 min at 2 req/s), not by this interval. It also
    # does nothing at all until an admin has created the tracked dataset, so the
    # feature stays off until someone turns it on.
    async def geocode_enqueue_job() -> None:
        if not _settings.append_database_url:
            return
        from app.database import background_session
        from app.models.tracked_dataset import TrackedDataset
        from sqlalchemy import select as _select
        from app.services import geocode_queue
        try:
            async with background_session() as db:
                ds = (await db.execute(
                    _select(TrackedDataset).where(
                        TrackedDataset.ckan_name == geocode_queue.DATASET_SLUG)
                )).scalar_one_or_none()
                if ds is None:
                    return          # not switched on
                await geocode_queue.ensure_tables()
                # Circuit breaker. Note it does NOT look at the hit rate:
                # measured per-locality rates run 6.9% to 64.4%, so any
                # threshold that would catch a block also stalls the periphery.
                # Only a near-total zero asks GovMap directly.
                rate = await geocode_queue.recent_hit_rate(2)
                if rate is not None and rate < 0.01 and                         await geocode_queue.govmap_is_answering() is False:
                    logger.warning(
                        "geocode: skipping enqueue — GovMap is not answering its "
                        "own control addresses")
                else:
                    await geocode_queue.enqueue_next_batch(db)
                # Fold in whatever the last batch returned, so coverage moves
                # without waiting for a manual merge — and link it to its
                # parcel in the same tick, because a point with no גוש-חלקה is
                # only half an answer on נדל"ן לעם.
                await geocode_queue.merge_and_link()
        except Exception:  # noqa: BLE001 — enrichment must never kill a tick
            logger.exception("geocode enqueue tick failed")

    scheduler.add_job(
        geocode_enqueue_job,
        trigger=IntervalTrigger(minutes=15),
        id="geocode_enqueue",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=600,
    )

    # נדל"ן לעם address spine → a tracked dataset with real version history.
    # The interval is NOT the publish schedule: address_dataset.snapshot()
    # refuses on its own count gate whenever the corpus is mid-build (a rebuild
    # before the geocoded points are merged back is 20.8% short, and looks like
    # a healthy build from every stage's own account). So this tick only asks;
    # the answer is usually "not yet", and the cost of asking is two counts.
    async def address_dataset_snapshot_job() -> None:
        if not _settings.append_database_url:
            return
        from app.database import background_session
        from app.services import address_dataset
        try:
            async with background_session() as db:
                res = await address_dataset.snapshot(db)
                await db.commit()
            if res.get("published"):
                logger.info("address_dataset: published v%s (%s rows)",
                            res.get("version"), res.get("rows"))
        except Exception:  # noqa: BLE001 — never kill the scheduler
            logger.exception("address dataset snapshot tick failed")

    scheduler.add_job(
        address_dataset_snapshot_job,
        trigger=IntervalTrigger(hours=6),
        id="address_dataset_snapshot",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=3600,
    )

    # The extended address gazetteer (app/services/address_extended.py): reads
    # the same spine, publishes only when the content changed. Nightly by the
    # clock and not every 24h, because an interval restarts with every deploy.
    # The one-shot after boot exists for the first version alone.
    async def address_gazetteer_job(first_only: bool = False) -> None:
        if not _settings.append_database_url:
            return
        from app.services import address_extended
        try:
            if first_only and await address_extended.has_version():
                return
            res = await address_extended.snapshot()
            logger.info("address gazetteer: %s", res)
        except Exception:  # noqa: BLE001 — never kill the scheduler
            logger.exception("address gazetteer snapshot failed")

    scheduler.add_job(
        address_gazetteer_job,
        trigger=CronTrigger(hour=4, minute=40, timezone="Asia/Jerusalem"),
        id="address_gazetteer_snapshot",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=3600,
    )
    scheduler.add_job(
        address_gazetteer_job,
        trigger=DateTrigger(run_date=datetime.now(timezone.utc) + timedelta(minutes=15)),
        kwargs={"first_only": True},
        id="address_gazetteer_first",
        replace_existing=True,
        misfire_grace_time=3600,
    )

    # Admin "dataset sizes" cache: one package_show per active dataset on the
    # odata mirror, fanned out with a small concurrency cap (see
    # app/api/admin.py _compute_dataset_sizes). Used to run inline from the
    # /admin/dataset-sizes route on a stale-cache hit — that let it land at
    # an unpredictable moment (whenever an admin loaded the page), which
    # sometimes coincided with other memory-heavy work already in flight and
    # contributed to 512MB-dyno OOM crashes. Now it's just another scheduled
    # job like the ones above: predictable cadence, max_instances=1, never
    # triggered by request traffic.
    #
    # Hourly, not every 20 minutes. A run was measured outliving 20 minutes in
    # production (2026-10-31: the next tick skipped 7 times in 15 h, "maximum
    # number of running instances reached"), because it re-HEADed every R2
    # object of every version on every run. Those sizes are now remembered
    # between runs (admin._r2_object_size_cache), so a warm run is short — but
    # the first run after a boot still starts cold and sizes everything, and a
    # byte total on an admin page does not need to be fresher than an hour.
    # The cache the page reads is unchanged: it is replaced only by a
    # finished run, and an empty list before the first one.
    from app.api.admin import refresh_dataset_sizes_job
    scheduler.add_job(
        refresh_dataset_sizes_job,
        trigger=IntervalTrigger(
            minutes=60,
            # Populate the cache a couple minutes after boot rather than
            # waiting the full hour — but not immediately, so it doesn't
            # compete with the poll-job registration burst just above.
            start_date=datetime.now(timezone.utc) + timedelta(minutes=2),
        ),
        id="refresh_dataset_sizes",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=300,
    )

    # Scheduled targeted sampling. A source too big to re-read whole says so in
    # its manifest (``sampling.schedule = {"new": 604800}``) and OVER keeps that
    # cadence for it — the weekly "which files opened since we last looked",
    # alongside the far rarer full pass the poll job already runs.
    #
    # Why this is not just a shorter poll_interval: on the register that forced
    # it (Jerusalem building licensing) a full pass is 48 hours and re-reads
    # 100k files, while the walk that finds the ~15 genuinely new ones is under
    # a minute. Running the former weekly would spend a fifth of the fleet's
    # year re-reading files nobody claimed had changed.
    #
    # The tick is far shorter than any cadence it serves, and each dataset's own
    # last-queued time is what decides — so a deploy can never reset a weekly
    # run into never firing (the trap add_poll_job documents), and a missed tick
    # costs at most one tick.
    async def sampling_schedule_job() -> None:
        from app.models.scrape_task import PRIORITY_ROUTINE
        from app.services import sampling_runs

        now = datetime.now(timezone.utc)
        async with background_session() as db:
            datasets = (await db.execute(
                select(TrackedDataset).where(
                    TrackedDataset.is_active.is_(True),
                    TrackedDataset.status == "active",
                    TrackedDataset.source_type == "scraper",
                )
            )).scalars().all()
            for ds in datasets:
                # A source can want several cadences at once, and they are not
                # one per mode: the Jerusalem register wants its numbering
                # walked weekly, its publication clocks read every three days
                # and its year's movers read weekly. Each is due on its own
                # clock, and only ONE can be queued per tick because a dataset
                # holds at most one active task — the rest come round again.
                for run in sampling_runs.scheduled_runs(ds):
                    last = await sampling_runs.last_run_at(
                        db, ds.id, run["mode"], run["group"])
                    if last and (now - last).total_seconds() < run["interval"]:
                        continue
                    try:
                        _task, summary, _p = await sampling_runs.queue_run(
                            ds, db, mode=run["mode"], group=run["group"],
                            priority=PRIORITY_ROUTINE, actor="scheduler",
                            reaim=False, note="דגימה מתוזמנת",
                        )
                    except sampling_runs.SamplingBusy:
                        break      # dataset is occupied — every run here waits
                    except sampling_runs.SamplingError as e:
                        logger.warning("Scheduled %s for %s refused: %s",
                                       run["key"], ds.ckan_name, e)
                        continue
                    except Exception:  # noqa: BLE001 — one bad dataset, not the tick
                        logger.exception("Scheduled %s for %s failed",
                                         run["key"], ds.ckan_name)
                        await db.rollback()
                        continue
                    logger.info("Queued scheduled %s for %s (every %ds) — %s",
                                run["key"], ds.ckan_name, run["interval"], summary)
                    break          # one run per dataset per tick

    # Building models and the parcels they stand on, for נדל"ן לעם. Nothing to
    # do on most ticks: one indexed query for models without links.
    async def building_model_links_job() -> None:
        from app.services import building_model_filters, building_model_links
        await building_model_filters.backfill()
        await building_model_links.link_pending()

    scheduler.add_job(
        building_model_links_job,
        trigger=IntervalTrigger(
            minutes=2, start_date=datetime.now(timezone.utc) + timedelta(seconds=90)),
        id="building_model_links",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=60,
    )

    # The same models as a dataset with versions (building_model_dataset.py): nightly by the
    # clock, published only when something changed. The one after boot is for the first version.
    async def building_model_dataset_job(first_only: bool = False) -> None:
        from app.services import building_model_dataset
        try:
            if first_only and await building_model_dataset.has_version():
                return
            logger.info("building models dataset: %s", await building_model_dataset.snapshot())
        except Exception:  # noqa: BLE001 — never kill the scheduler
            logger.exception("building models dataset failed")

    scheduler.add_job(
        building_model_dataset_job,
        trigger=CronTrigger(hour=5, minute=10, timezone="Asia/Jerusalem"),
        id="building_model_dataset",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=3600,
    )
    scheduler.add_job(
        building_model_dataset_job,
        trigger=DateTrigger(run_date=datetime.now(timezone.utc) + timedelta(minutes=6)),
        kwargs={"first_only": True},
        id="building_model_dataset_first",
        replace_existing=True,
        misfire_grace_time=3600,
    )

    scheduler.add_job(
        sampling_schedule_job,
        trigger=IntervalTrigger(
            minutes=30,
            # A few minutes after boot, clear of the poll-job registration
            # burst — but soon enough that a dataset whose cadence came due
            # while the dyno was down does not wait another half hour.
            start_date=datetime.now(timezone.utc) + timedelta(minutes=3),
        ),
        id="sampling_schedule",
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=600,
    )

    # Auto-discovery: every N hours, map the full data.gov.il catalog and
    # onboard ONE random untracked dataset as a NEON-archived tracked dataset.
    # Off unless AUTO_DISCOVER_ENABLED is set. max_instances=1 + the job's own
    # duplicate guard keep it single-flight. See app/services/auto_discovery.py.
    if settings.auto_discover_enabled:
        from app.services.auto_discovery import discover_and_onboard_one
        scheduler.add_job(
            discover_and_onboard_one,
            trigger=IntervalTrigger(hours=settings.auto_discover_interval_hours),
            id="auto_discover",
            replace_existing=True,
            max_instances=1,
            misfire_grace_time=600,
        )
        logger.info(
            "Auto-discovery enabled — onboarding one dataset every %.1fh",
            settings.auto_discover_interval_hours,
        )

    # יומן לעם (Ocal) diary auto-import: discover new diary resources on
    # odata.org.il and onboard a bounded few per tick into the ocal DB (reuses
    # odata_import's parser). No-op unless OCAL_DATABASE_URL is set and the
    # feature flag is on. Rejected candidates are recorded so it converges.
    async def ocal_import_job() -> None:
        from app.services import ocal_db, ocal_import
        if not (settings.ocal_import_enabled and ocal_db.is_configured()):
            return
        try:
            auto = await ocal_import.get_automation_settings()
            if not auto.get("auto_scan_enabled", True):
                return  # runtime kill-switch from the admin automation tab
            r = await ocal_import.scan_once(trigger="scheduler")
            if r.get("imported") or r.get("skipped"):
                logger.info("ocal_import tick: %s", r)
        except Exception:  # noqa: BLE001 — never let a bad scan kill the job
            logger.exception("ocal_import scan tick failed")

    if settings.ocal_import_enabled:
        scheduler.add_job(
            ocal_import_job,
            trigger=IntervalTrigger(hours=settings.ocal_import_interval_hours),
            id="ocal_import",
            replace_existing=True,
            max_instances=1,
            misfire_grace_time=600,
        )
        logger.info("Ocal diary auto-import enabled — every %.1fh",
                    settings.ocal_import_interval_hours)

    # System health checks (app/services/health_checks.py, docs/health-checks.md):
    # a light pass every morning and the full pass once a week, each recorded in
    # app.health_runs for the admin "בדיקות מערכת" tab. Crons, not intervals —
    # an interval restarts on every deploy and a weekly one would never fire.
    if settings.health_checks_enabled:
        from app.services import health_checks
        scheduler.add_job(
            health_checks.scheduled,
            trigger=CronTrigger(hour=settings.health_daily_hour,
                                minute=settings.health_daily_minute,
                                timezone="Asia/Jerusalem"),
            args=["daily"],
            id="health_daily",
            replace_existing=True,
            max_instances=1,
            misfire_grace_time=3 * 3600,
        )
        scheduler.add_job(
            health_checks.scheduled,
            trigger=CronTrigger(day_of_week=settings.health_weekly_day,
                                hour=settings.health_weekly_hour,
                                minute=settings.health_weekly_minute,
                                timezone="Asia/Jerusalem"),
            args=["weekly"],
            id="health_weekly",
            replace_existing=True,
            max_instances=1,
            misfire_grace_time=6 * 3600,
        )
        # A pass that is overdue (first deploy, or the process was down at its
        # hour) runs once, a while after boot — clear of the boot burst.
        scheduler.add_job(
            health_checks.catch_up,
            trigger=DateTrigger(run_date=datetime.now(timezone.utc) + timedelta(minutes=8)),
            id="health_catch_up",
            replace_existing=True,
        )

    scheduler.start()
    logger.info("Scheduler started with %d jobs", len(scheduler.get_jobs()))


_ISRAEL_TZ = "Asia/Jerusalem"


def poll_at_hour(ds) -> int | None:
    """The Israel-time hour a dataset asked to be polled at, or None.

    ``scraper_config["poll_at_hour"]`` (0-23). For a source whose upstream is
    only complete at a certain time of day — a price file published at 03:00,
    a listing that holds TODAY's files only and is empty just after midnight —
    "every 24 hours from whenever it was approved" is the wrong cadence: the
    retail-prices datasets were approved near midnight and every one of them
    then ran at 00:04, when laibcatalog's list is empty."""
    value = (getattr(ds, "scraper_config", None) or {}).get("poll_at_hour")
    try:
        hour = int(value)
    except (TypeError, ValueError):
        return None
    return hour if 0 <= hour <= 23 else None


def _next_at_hour(hour: int, now: datetime) -> datetime:
    from zoneinfo import ZoneInfo

    local = now.astimezone(ZoneInfo(_ISRAEL_TZ))
    target = local.replace(hour=hour, minute=0, second=0, microsecond=0)
    if target <= local:
        target += timedelta(days=1)
    return target.astimezone(timezone.utc)


#: How often a dataset whose source is GONE (``TrackedDataset.source_gone_at``)
#: is still polled. Not never: layer ids get renumbered and pages come back,
#: and only a poll can notice — a version landing clears the mark. But not on
#: the routine cadence either: ~30 removed GovMap layers were each failing
#: their daily/weekly poll with "layer N is not in the catalog", a certain
#: verdict that the next poll a day later will only repeat, filling the
#: failures list with the same dead layers. A quarter matches the coverage
#: rollout's own refresh (``govmap_coverage.GONE_LAYER_RECHECK_DAYS``).
GONE_SOURCE_INTERVAL_SECONDS = 90 * 86400


def effective_poll_interval(ds) -> int | None:
    """The interval a dataset is actually polled at: its own, or the long
    gone-source cadence if the source was confirmed removed. Never SHORTER
    than its own — a dataset already polled less often than quarterly keeps
    its interval, and an unpolled one (0/None) stays unpolled."""
    interval = ds.poll_interval
    if getattr(ds, "source_gone_at", None) is not None and interval and interval > 0:
        return max(int(interval), GONE_SOURCE_INTERVAL_SECONDS)
    return interval


def schedule_dataset(ds) -> None:
    """(Re)register a dataset's poll job from the dataset itself.

    The ONE place that turns a dataset row into a job, so every caller gets
    the gone-source cadence for free. A gone source is not pinned to its
    hour: the pin exists for a source whose upstream is complete at a time
    of day, and the point of this poll is only to see whether it exists."""
    gone = getattr(ds, "source_gone_at", None) is not None
    add_poll_job(str(ds.id), effective_poll_interval(ds),
                 last_polled_at=ds.last_polled_at,
                 at_hour=None if gone else poll_at_hour(ds))


def reschedule_after_gone_change(ds) -> None:
    """Re-register a dataset's job after ``source_gone_at`` was set or cleared.

    Without this the change only takes effect at the next deploy (when
    init_scheduler re-reads every row): a layer marked gone would go on
    failing on its routine cadence until then, and — the direction that
    matters more — a layer that came BACK would stay on the quarterly
    cadence, missing a quarter of updates. Coverage-managed datasets have no
    per-dataset job (the rollout drives them), and an inactive dataset has
    none to re-register. Never raises: a push or a failure report must not
    fail over a scheduling nicety."""
    try:
        if (ds.scraper_config or {}).get("coverage_managed"):
            return
        if not getattr(ds, "is_active", True) or getattr(ds, "status", "active") != "active":
            return
        schedule_dataset(ds)
        logger.info("Rescheduled %s every %ss (source %s)", ds.id,
                    effective_poll_interval(ds),
                    "gone" if ds.source_gone_at is not None else "present")
    except Exception as e:  # noqa: BLE001
        logger.warning("could not reschedule %s after a source-gone change: %s", ds.id, e)


def add_poll_job(
    dataset_id: str,
    interval_seconds: int,
    last_polled_at: datetime | None = None,
    at_hour: int | None = None,
) -> None:
    """Add or replace a poll job for a dataset.

    Anchors the schedule to `last_polled_at + interval_seconds` (or
    fires immediately when overdue / never polled), not "now + interval".
    This matters on Render: every deploy/restart re-runs init_scheduler,
    and a bare IntervalTrigger(seconds=N) starts counting from
    registration time. For datasets configured with weekly/monthly
    intervals — and a deploy cadence faster than that — the timer never
    accumulates enough wall-clock to fire.

    Computing start_date for the "fire immediately" case is fiddly.
    APScheduler's IntervalTrigger.get_next_fire_time has two branches:
      - start_date > now → next_fire = start_date (exact)
      - else → next_fire = start_date + ceil(diff/interval) * interval

    The "else" branch is unusable for "fire on next tick" — float drift
    between add_job and the trigger evaluation means diff is tiny but
    positive, so ceil rounds up to 1, and next_fire ends up start_date
    + one full interval. Confirmed empirically: weekly datasets we
    intended to fire immediately got "next_run = deploy_time + 7 days"
    and never ran.

    Use the deterministic "future" branch instead: start_date =
    now + 1s. Then start_date > now strictly, next_fire = start_date,
    and the trigger fires on the next scheduler tick (~1s later).
    Subsequent fires anchor off previous_fire_time, so the chosen
    1-second offset doesn't propagate into the cadence.
    """
    # A non-positive interval means "do not poll this", and it must not be
    # handed to APScheduler: IntervalTrigger(seconds=0) is silently rewritten to
    # ONE SECOND. That is how the נדל"ן לעם address dataset — registered with
    # poll_interval=0 precisely because nothing polls it — was polled every
    # second from the moment it existed, each poll queueing a scrape task that
    # a worker claimed and failed ("no engine for kind='over_internal'"),
    # 20 failures in 40 seconds on 2026-09-22 and filling the admin's
    # recent-failures panel. It was the only dataset in the catalog with a
    # zero interval, so this changes nothing else.
    if not interval_seconds or interval_seconds <= 0:
        remove_poll_job(dataset_id)
        logger.info("No poll job for %s: interval %r means not polled",
                    dataset_id, interval_seconds)
        return

    now = datetime.now(timezone.utc)
    interval = timedelta(seconds=interval_seconds)
    immediate = now + timedelta(seconds=1)
    if at_hour is not None and interval_seconds % 86400 == 0:
        # Pinned to a time of day: the next occurrence of that hour, and every
        # interval after it. An overdue dataset waits for its hour rather than
        # firing now — firing now is exactly what would move it off the hour.
        start_date = _next_at_hour(at_hour, now)
    elif last_polled_at is None:
        # Brand-new dataset — fire on next tick.
        start_date = immediate
    else:
        candidate = last_polled_at + interval
        if candidate > now:
            # Not overdue — fire at the natural time.
            start_date = candidate
        else:
            # Overdue — fire on next tick.
            start_date = immediate

    scheduler.add_job(
        poll_dataset,
        trigger=IntervalTrigger(
            seconds=interval_seconds,
            start_date=start_date,
        ),
        id=f"poll_{dataset_id}",
        args=[dataset_id],
        replace_existing=True,
        max_instances=1,
        misfire_grace_time=60,
    )


def remove_poll_job(dataset_id: str) -> None:
    """Remove a poll job for a dataset."""
    job_id = f"poll_{dataset_id}"
    if scheduler.get_job(job_id):
        scheduler.remove_job(job_id)


def shutdown_scheduler() -> None:
    if scheduler.running:
        scheduler.shutdown(wait=False)
