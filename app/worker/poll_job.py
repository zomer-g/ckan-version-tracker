import asyncio
import hashlib
import json
import logging
import uuid
from types import SimpleNamespace
from datetime import datetime, timezone

from sqlalchemy import func, or_, select
from sqlalchemy.exc import IntegrityError

from app.config import settings
from app.database import async_session
from app.models.tracked_dataset import TrackedDataset
from app.sql_literal import json_text
from app.models.version_index import VersionIndex
from app.services.ckan_client import ckan_client
from app.services.version_detector import (
    compute_change_summary,
    compute_new_rows,
    detect_resource_changes,
    has_metadata_changed,
)
from app.services.snapshot_service import (
    append_new_rows_to_shared_resource,
    create_version_snapshot,
)
from app.services import blocked_resources, conditional_archiver
from app.services.archive_state import ROW_ARCHIVE_KEYS
from app.services.storage_client import (
    dataset_archives_neon,
    dataset_stores_files,
    dataset_uses_r2,
)

logger = logging.getLogger(__name__)


# In-process single-flight guard. Every poll — the per-dataset weekly job, the
# resume driver below, and manual /poll triggers — runs poll_dataset on the SAME
# web-dyno event loop, so a plain module-level set is enough to guarantee we
# never run two scans of the same dataset at once. That matters most for the
# giant append datasets (4.1M-row vehicle registry): two concurrent datastore
# streams would double RSS and OOM the dyno. The set is process-local, so a
# recycle clears it — no risk of a stale lock stranding a dataset.
_active_polls: set[str] = set()

# Blocked files a poll found missing, handed to a worker once that poll is
# done — see _assess_files_beside_row_archive.
_files_after_poll: dict[str, tuple] = {}

# Global concurrency cap across DIFFERENT datasets. `_active_polls` above only
# stops the SAME dataset overlapping itself; it does nothing when a deploy
# re-schedules every overdue dataset to fire at once (scheduler.add_poll_job
# uses start_date=now+1s), so dozens of poll_dataset coroutines — each parsing a
# full CSV or streaming a datastore into memory — run together and OOM the
# 512MB dyno. This semaphore bounds how many heavy polls run concurrently;
# queued ones await here holding only a coroutine frame. Sized by
# settings.poll_max_concurrency (default 1 = fully serialized). Constructed at
# import (no running loop needed on Python ≥3.10) and used on the app's single
# event loop.
_POLL_SEMAPHORE = asyncio.Semaphore(max(1, settings.poll_max_concurrency))


def _restate_blocked(ds: TrackedDataset) -> None:
    """Carry the standing "files are being withheld" notice across a shortcut
    return, which never reaches the detection that produces it.

    Deliberately ADDITIVE. This runs on paths that verified nothing, so it must
    not overwrite a real failure recorded by the last poll that did the work,
    and must not clear the field on its own authority — the "it is fixed now"
    answer can only come from a poll that actually re-downloaded. It writes
    only when there is something to say and it is not already said.
    """
    note = blocked_resources.note_for(blocked_resources.stored(ds))
    if note and note != (ds.last_error or ""):
        ds.last_error = note[:2000]


async def _assess_files_beside_row_archive(ds: TrackedDataset, pkg: dict,
                                           new_modified: str, db) -> bool:
    """Hand a row-archived dataset's FILES to a worker, on every poll.

    A dataset whose rows stream to the SQL archive (``archive_neon``) never
    downloads anything inline, so detection never sees its SHP/KMZ/PDF — and
    the streaming branches used to record that as "checked, nothing blocked".
    rail_stat (2026-10-01) held its two tables and not the map; ~40 packages
    the same. data.gov.il serves every one of these files from behind the same
    wall, so no download is spent here: each file resource is simply listed as
    the worker's work, which tries a direct fetch before a browser anyway.

    Runs BEFORE the unchanged-source shortcuts, because the gap is ours, not
    the source's — a package that never moves again would otherwise never be
    asked. Cheap: no I/O beyond one query when stamps exist. Stamps survive
    while the package revision holds, except stamps whose delivery was empty.
    """
    tracked = set(ds.resource_ids or ([ds.resource_id] if ds.resource_id else []))
    resources = [r for r in pkg.get("resources", []) if not tracked or r.get("id") in tracked]
    # Only where the poll will NOT download inline: the multi-resource rows
    # branch. One tracked resource is either a table (no file to miss) or a
    # file, which the snapshot path downloads and assesses itself.
    if len(resources) < 2 or not any(r.get("datastore_active") for r in resources):
        return False
    files = blocked_resources.file_resources(resources)
    await blocked_resources.unstamp_empty_deliveries(db, [ds])
    entries = blocked_resources.carry_fetch_state(
        blocked_resources.describe(resources, {r["id"] for r in files}),
        blocked_resources.stored(ds), modified=new_modified)
    if entries != blocked_resources.stored(ds) or not blocked_resources.assessed(ds):
        blocked_resources.remember(ds, entries)
    missing = blocked_resources.pending(entries)
    if missing:
        # Queued only when this poll is over (poll_dataset's finally): a worker
        # that started now finished its push while this poll was still
        # streaming the tables, both took the same version number, and the
        # poll died on version_index's unique key (accid_taz,
        # road_strat_2030, mataan_ashkelon on 2026-10-01).
        _files_after_poll[str(ds.id)] = (
            SimpleNamespace(id=ds.id, ckan_name=ds.ckan_name), missing)
        _restate_blocked(ds)
    return True


async def poll_dataset(
    dataset_id: str, force: bool = False, priority: int | None = None
) -> None:
    """Poll a single tracked dataset for changes (single-flight wrapper).

    ``force=True`` (a manual "retry" from the admin) bypasses the
    unchanged-metadata short-circuits so a genuinely stuck dataset actually
    re-runs the download/upload instead of no-opping.

    ``priority`` sets the queue band of the scrape task this poll creates for
    scraper/govmap datasets (None → routine). Only relevant on that path; a
    CKAN dataset is snapshotted inline and never touches the queue.
    """
    if dataset_id in _active_polls:
        logger.info(
            "Poll for %s already running in this process; skipping duplicate",
            dataset_id,
        )
        return
    _active_polls.add(dataset_id)
    try:
        if force:
            # Manual admin trigger ("דגום"): run immediately, bypassing the
            # concurrency semaphore. A user click must never be starved behind a
            # long-running automatic stream (e.g. the 4.1M-row vehicle registry
            # holds a slot for its whole invocation). Single-flight (_active_polls)
            # still prevents this dataset overlapping itself; a manually-polled
            # dataset is the user's explicit choice, so its memory cost is
            # accepted.
            await _poll_dataset(dataset_id, force=force, priority=priority)
        else:
            # Automatic poll: bound global concurrency BEFORE any heavy work so a
            # deploy-time stampede queues here instead of all spiking memory.
            async with _POLL_SEMAPHORE:
                await _poll_dataset(dataset_id, force=force, priority=priority)
    finally:
        _active_polls.discard(dataset_id)
        queued = _files_after_poll.pop(dataset_id, None)
        if queued:
            await _queue_blocked_files_task(*queued)


async def resume_interrupted_appends() -> None:
    """Scheduler tick: continue ONE append/delta poll that was interrupted
    mid-scan, so a giant datastore-backed dataset finishes even though it can't
    complete in a single web-process invocation.

    A full content-diff scan of a 4.1M-row dataset (e.g. the vehicle registry)
    runs for tens of minutes; a dyno recycle or deploy kills it partway. The
    delta archiver checkpoints its datastore offset in
    ``scraper_config.seed_offset`` after every flush and clears it only on a
    completed scan (see delta_archiver). So a lingering ``seed_offset`` is the
    marker of an interrupted poll: re-running poll_dataset resumes from the
    checkpoint (ON CONFLICT makes replayed rows a cheap no-op), and successive
    ticks drive it to completion — which clears seed_offset and refreshes
    last_polled_at.

    One dataset per tick, guarded by ``max_instances=1`` on the scheduler job,
    so we never run two heavy streams concurrently (RSS/OOM safety) — the same
    one-job-per-tick shape as drain_one_job. The single-flight guard in
    poll_dataset additionally prevents colliding with the dataset's own
    scheduled poll.
    """
    async with async_session() as db:
        row = (
            await db.execute(
                select(TrackedDataset.id)
                .where(
                    TrackedDataset.is_active.is_(True),
                    # A non-null checkpoint == interrupted mid-scan. Two shapes:
                    #  - seed_offset  → single-resource delta archive
                    #  - neon_multi   → multi-resource NEON archive (per-resource
                    #    table + combined {done,cur,offset} checkpoint)
                    # Keys inline (app/sql_literal.py), so this matches the
                    # partial index of migration 084 instead of detoasting
                    # every dataset's scraper_config on each tick.
                    or_(
                        json_text(TrackedDataset.scraper_config, "seed_offset").isnot(None),
                        json_text(TrackedDataset.scraper_config, "neon_multi").isnot(None),
                    ),
                )
                .order_by(TrackedDataset.id)
                .limit(1)
            )
        ).first()
    if not row:
        return
    dataset_id = str(row[0])
    if dataset_id in _active_polls:
        # Its scheduled poll is already resuming it — nothing to do this tick.
        return
    logger.info(
        "Resuming interrupted append poll for %s (checkpoint present)", dataset_id
    )
    await poll_dataset(dataset_id)


async def _poll_dataset(
    dataset_id: str, force: bool = False, priority: int | None = None
) -> None:
    """Poll a single tracked dataset for changes."""
    logger.info("Polling dataset %s%s", dataset_id, " (forced)" if force else "")

    async with async_session() as db:
        result = await db.execute(
            select(TrackedDataset).where(TrackedDataset.id == uuid.UUID(dataset_id))
        )
        ds = result.scalar_one_or_none()
        if not ds or not ds.is_active:
            logger.info("Dataset %s not found or inactive, skipping", dataset_id)
            return

        # A dataset in the cold tier (docs/history-phase4-plan.md) loads nothing
        # until it is back in SQL: rehydrated here when the admin promised it,
        # otherwise the poll is skipped (a scrape task would only end in a 409).
        from app.services.history_export import cold_poll_gate
        why = await cold_poll_gate(ds)
        if why:
            logger.warning("Poll of %s skipped: %s", dataset_id, why)
            return

        # For scraper-type datasets (gov.il collectors, govmap layers, etc.),
        # create a task instead of polling CKAN. The external GOV SCRAPER
        # worker dispatches to the right per-domain scraper based on the
        # source_url + scraper_config.kind it receives in the poll response.
        #
        # Exception: raw CollectorsWebApi URLs are handled locally because
        # the external scraper only knows about the SPA URLs and was
        # returning HTML for these. We pick the local path when either
        # (a) scraper_config.kind explicitly says so (new datasets created
        # after this change) or (b) the source URL matches the raw API
        # pattern (older datasets created before the validator update,
        # currently stuck on "returned HTML instead of JSON").
        if ds.source_type == "scraper" and _is_datacollector_api(ds):
            await _collect_datacollector_api(ds, db)
            return
        if ds.source_type in ("scraper", "govmap"):
            await _create_scrape_task(ds, db, priority=priority)
            return

        if ds.status != "active":
            logger.info("Dataset %s status is '%s', skipping poll", dataset_id, ds.status)
            return

        # Conditional archiver. Cheap HEAD / datastore_info probes
        # short-circuit the legacy download-and-hash pipeline when no
        # tracked resource actually changed (the common "metadata
        # bumped but bytes identical" case). CREATED / NO_CHANGE are
        # terminal — the archiver already committed. FALLBACK means
        # the probes were unverifiable or detected a real change, in
        # which case we silently drop into the legacy path below.
        # A forced retry must re-run the full download/upload, so skip the
        # cheap "nothing changed" archiver that would otherwise no-op.
        if not force:
            _result = await conditional_archiver.try_conditional_archive(ds, db)
            if _result in (conditional_archiver.Result.CREATED, conditional_archiver.Result.NO_CHANGE):
                return

        try:
            # Fetch current state from data.gov.il
            pkg = await ckan_client.package_show(ds.ckan_id)
            new_modified = pkg.get("metadata_modified", "")

            # Capture the data.gov.il dataset UUID (pkg["id"]) so an API consumer
            # holding a data.gov.il id (e.g. from a catalog's download URLs) can
            # resolve it back to this OVER record via /api/v1/datasets?ckan_id=.
            gov_uuid = pkg.get("id")
            if gov_uuid and (ds.scraper_config or {}).get("ckan_dataset_uuid") != gov_uuid:
                ds.scraper_config = {**(ds.scraper_config or {}), "ckan_dataset_uuid": gov_uuid}

            # append_only datasets re-scan the datastore on EVERY poll: their
            # rows accumulate independently of metadata_modified, and a seed may
            # be mid-flight, so the metadata-unchanged short-circuits below must
            # not strand them. Dedup is the append DB's job (ON CONFLICT), so
            # re-scanning an unchanged source is a cheap no-op insert.
            is_append = ds.storage_mode == "append_only"

            # Rows go to the SQL archive, files go to a worker — see helper.
            # A file stamped fetched that arrived as 0 bytes is not archived;
            # elsewhere it must be asked for again, and the shortcuts below
            # would otherwise keep it stamped forever.
            requeued_empty = 0
            if not (dataset_archives_neon(ds)
                    and await _assess_files_beside_row_archive(ds, pkg, new_modified, db)):
                requeued_empty = await blocked_resources.unstamp_empty_deliveries(db, [ds])

            # Get the latest version to compare against
            latest_result = await db.execute(
                select(VersionIndex)
                .where(VersionIndex.tracked_dataset_id == ds.id)
                .order_by(VersionIndex.version_number.desc())
                .limit(1)
            )
            latest_version = latest_result.scalar_one_or_none()

            # The plan says rows go to NEON, but no version carries a row-archive
            # marker: the archive is BEHIND the plan. That happens whenever the
            # plan changes after the last poll (an admin switching a dataset to
            # r2+neon, migration 048) — and for a source that never changes
            # again, "nothing changed at the source" would mean the NEON half
            # never runs at all. Treat it as work to do, not as nothing to do.
            #
            # Gated on the source actually having a datastore behind a tracked
            # resource, so a dataset whose files can't feed NEON (SHP/PDF, no
            # datastore) keeps the cheap unchanged-skip instead of re-polling
            # forever. Once the archive exists the flag clears itself.
            tracked_only = set(ds.resource_ids or ([ds.resource_id] if ds.resource_id else []))
            neon_pending = (
                dataset_archives_neon(ds)
                and not (ROW_ARCHIVE_KEYS & set((latest_version.resource_mappings or {})
                                                if latest_version else {}))
                and any(
                    r.get("datastore_active")
                    for r in pkg.get("resources", [])
                    if not tracked_only or r.get("id") in tracked_only
                )
            )

            # Never checked whether data.gov.il is withholding this dataset's
            # files. Same shape as neon_pending above — what we hold is behind
            # what we should hold, even though the source did not move — so it
            # is work to do, not nothing to do. Without it a dataset whose
            # metadata has not changed since the detection shipped would take
            # the shortcut below forever and never learn it is losing files.
            # Costs one full poll per dataset, once: detection then stores its
            # answer (an empty list included) and the shortcut resumes.
            # Narrowed to datasets that actually carry a downloadable FILE: a
            # purely datastore-backed package has nothing that can be withheld,
            # and forcing a full poll on one buys nothing while costing a
            # re-archive of a potentially huge table.
            blocked_unknown = not blocked_resources.assessed(ds) and any(
                r.get("url") and not r.get("datastore_active")
                for r in pkg.get("resources", [])
            )

            # Quick check: has anything changed? (Skipped on a forced retry.)
            if (
                not force
                and not is_append
                and not neon_pending
                and not blocked_unknown
                and not requeued_empty
                and not has_metadata_changed(ds.last_modified, new_modified)
            ):
                logger.info("Dataset %s unchanged (modified=%s)", ds.ckan_name, new_modified)
                ds.last_polled_at = datetime.now(timezone.utc)
                _restate_blocked(ds)
                await db.commit()
                return

            # Skip if a version already exists with this exact metadata_modified.
            # Exceptions, all meaning "the archive is behind what's configured,
            # even though the source didn't move":
            #   • force — the admin pressed דגום and is watching. This gate used
            #     to ignore `force` (only the NULL-last_modified proxy below
            #     bypassed it), so a manual re-poll of an unchanged dataset
            #     returned "Poll triggered" and then did nothing at all.
            #   • neon_pending — the plan gained its NEON half after the last
            #     poll (see above).
            #   • last_modified reset to NULL by the admin (e.g. they changed
            #     resource_ids): the existing version was built against a
            #     different tracked set.
            #   • blocked_unknown — we have never checked whether this
            #     dataset's files are being withheld (see above).
            forced_repoll = (force or neon_pending or blocked_unknown or bool(requeued_empty)
                             or ds.last_modified is None)
            if (
                not is_append
                and not forced_repoll
                and latest_version
                and latest_version.metadata_modified == new_modified
            ):
                logger.info("Version already exists for %s with modified=%s, skipping", ds.ckan_name, new_modified)
                ds.last_polled_at = datetime.now(timezone.utc)
                ds.last_modified = new_modified
                _restate_blocked(ds)
                await db.commit()
                return

            old_mappings = latest_version.resource_mappings if latest_version else None
            next_version = (latest_version.version_number + 1) if latest_version else 1

            # Detect resource-level changes
            all_source_resources = pkg.get("resources", [])
            resources = list(all_source_resources)

            # Resource selection precedence:
            #   1. resource_ids (new): explicit subset chosen by admin
            #   2. resource_id (legacy): single-resource tracking
            #   3. None: track every resource at the source (legacy default)
            tracked_ids: set[str] | None = None
            if ds.resource_ids:
                tracked_ids = set(ds.resource_ids)
                resources = [r for r in resources if r["id"] in tracked_ids]
                if not resources:
                    logger.warning(
                        "None of the tracked resources %s were found in dataset %s",
                        ds.resource_ids, ds.ckan_name,
                    )
            elif ds.resource_id:
                tracked_ids = {ds.resource_id}
                resources = [r for r in resources if r["id"] == ds.resource_id]
                if not resources:
                    logger.warning(
                        "Tracked resource %s not found in dataset %s",
                        ds.resource_id, ds.ckan_name,
                    )

            # New-resources-at-source detection. If the admin opted into a
            # specific subset (tracked_ids set), surface anything at the
            # source not in that subset so they can choose to add it. For
            # legacy "track all" datasets there's nothing to alert on.
            if tracked_ids is not None:
                new_at_source = [
                    {
                        "id": r["id"],
                        "name": r.get("name") or r["id"],
                        "format": (r.get("format") or "").upper() or None,
                    }
                    for r in all_source_resources
                    if r["id"] not in tracked_ids
                ]
                ds.new_resources_at_source = new_at_source or None

            # Check if this is a large dataset.
            # Lightweight path handles a single tracked resource at a
            # time. The legacy condition only checked ds.resource_id
            # (the old single-resource field), so datasets that opted
            # into the new ds.resource_ids array were silently routed
            # to the heavy snapshot path even when they tracked exactly
            # one resource — with no chance of falling back to the
            # metadata+sample treatment when ODATA's upload limit
            # rejected the file. We trigger lightweight whenever the
            # tracked subset is exactly one resource, regardless of
            # which field expressed it.
            resource_to_check = resources[0] if len(resources) == 1 else None
            if resource_to_check:
                target_rid = resource_to_check["id"]
                ds_info = None
                try:
                    ds_info = await ckan_client.datastore_info(target_rid)
                    total_rows = ds_info["total"]
                except Exception:
                    total_rows = 0

                # Route to the datastore-streaming path (_poll_large_dataset →
                # delta_archiver) when EITHER the dataset is too big for the
                # file-download snapshot, OR it's an append_only dataset backed
                # by a live datastore. The append_only branch matters even for
                # SMALL datasets because some sources IAP-block the file
                # download (the flights board returns Google-OAuth HTML), so
                # the datastore API is the only way to read them — and it lets
                # small append_only datasets reuse the same keyless/windowed
                # delta path as the huge vehicle registry.
                appendonly_datastore = (
                    ds.storage_mode == "append_only"
                    and ds_info is not None
                    and bool(resource_to_check.get("datastore_active"))
                )
                # NEON archive (admin-chosen storage plan): a datastore-backed
                # dataset whose plan streams rows to NEON ('neon' / 'r2+neon' /
                # 'odata+neon') routes to the streaming path regardless of size
                # or storage_mode, so the rows actually reach the append DB.
                neon_datastore = (
                    dataset_archives_neon(ds)
                    and ds_info is not None
                    and bool(resource_to_check.get("datastore_active"))
                )
                if ds_info is not None and (
                    total_rows >= settings.large_dataset_threshold
                    or appendonly_datastore
                    or neon_datastore
                ):
                    # This path archives ROWS through the datastore API and
                    # never downloads a file, so there is nothing here for the
                    # blocked-file check to see. Record that as its answer:
                    # left unassessed it would read as "never checked" and
                    # force this expensive poll on every tick forever.
                    blocked_resources.remember(ds, [])
                    await _poll_large_dataset(ds, pkg, resource_to_check, ds_info, next_version, old_mappings, db)
                    return

            # MULTI-resource NEON archive. The single-resource block above only
            # fires for len==1; a dataset flagged archive_neon with SEVERAL
            # datastore resources otherwise falls through to the file-snapshot
            # path — which can't reach these (their direct file URLs are
            # Imperva-blocked) and crash-loops the dyno on large files. Stream
            # each datastore-active resource to its own NEON table instead
            # (resumable, so it converges instead of looping). Rows→NEON is the
            # queryable archive; there is no per-version file for these.
            if dataset_archives_neon(ds) and len(resources) > 1:
                ds_resources: list[tuple[dict, dict]] = []
                for r in resources:
                    if not r.get("datastore_active"):
                        continue
                    try:
                        info = await ckan_client.datastore_info(r["id"])
                    except Exception as e:  # noqa: BLE001 — one bad resource mustn't sink the rest
                        logger.warning("multi-neon: datastore_info failed for %s (%s): %s",
                                       r.get("name") or r["id"], ds.ckan_name, e)
                        continue
                    if info is not None:
                        ds_resources.append((r, info))
                if ds_resources:
                    from app.services.delta_archiver import (
                        archive_multi_via_datastore_streaming,
                    )
                    handled = await archive_multi_via_datastore_streaming(
                        ds=ds, resources_info=ds_resources,
                        next_version=next_version, new_modified=new_modified, db=db,
                    )
                    if handled:
                        # Rows only. The files beside them were already listed
                        # for a worker by _assess_files_beside_row_archive —
                        # recording [] here is what hid rail_stat's map.
                        await db.commit()
                        return
                    logger.info(
                        "multi-neon declined for %s (no append DB?) — snapshot path",
                        ds.ckan_name,
                    )

            # Per-dataset download-cap override. The global cap
            # (max_resource_download_size, 200MB) also guards the in-memory
            # CSV parse paths (append_only / ODATA datastore push), so it stays
            # conservative. An R2-file dataset only streams bytes to disk→R2
            # (never parsed), so it can opt into a larger cap via
            # scraper_config.max_download_bytes to archive >200MB files.
            dl_cap = (ds.scraper_config or {}).get("max_download_bytes")
            # Resources that are links to another site's web page (the
            # Knesset's lawlaws.aspx), not files. Neither an error nor blocked:
            # they are left out of what this version is expected to hold, so a
            # package whose only "file" is such a link still versions instead
            # of aborting 0/1 every day.
            external_ids: set[str] = set()
            changed_resources, hash_map, detect_errors, blocked_ids = await detect_resource_changes(
                old_mappings, resources, max_bytes=dl_cap, external_ids=external_ids
            )

            # Standing indication: non-datastore FILES (SHP/KMZ/ZIP…) that
            # data.gov.il ACTUALLY gated behind its Imperva/OAuth wall this
            # poll — the headless download came back as an HTML challenge, not
            # the file. Only genuinely-blocked files are listed: a non-datastore
            # file that downloads fine (e.g. a plain PDF attachment) is not
            # flagged. These await the browser extension (they're NOT lost, just
            # not server-archivable); tabular/datastore resources are unaffected.
            # Remembered on the dataset, not recomputed from scratch each time:
            # the wall is a property of the resource, and the two shortcuts
            # above return long before this line. Storing it is also what gives
            # a worker a structured work-list (id, name, format, url) instead of
            # a Hebrew sentence to parse. See app/services/blocked_resources.py.
            blocked_entries = blocked_resources.describe(resources, blocked_ids)
            # Detection has no memory, so without this a file the worker already
            # rescued would be reported as missing again on the very next poll.
            # The stamp survives only while the package's revision has not moved.
            blocked_entries = blocked_resources.carry_fetch_state(
                blocked_entries, blocked_resources.stored(ds), modified=new_modified)
            blocked_resources.remember(ds, blocked_entries)
            pending_note = blocked_resources.note_for(blocked_entries)
            link_note = blocked_resources.external_note(resources, external_ids)
            if link_note:
                pending_note = f"{pending_note} | {link_note}" if pending_note else link_note
            # …and hand the ones still missing to a worker that can reach them.
            rescue_queued = await _queue_blocked_files_task(
                ds, blocked_resources.pending(blocked_entries))

            is_first_version = latest_version is None

            # Append-only path: only handles a single tabular resource. For
            # multi-resource or non-tabular datasets the shape doesn't match
            # row-level append semantics, so we silently fall through to the
            # snapshot path below.
            if ds.storage_mode == "append_only" and (is_first_version or changed_resources):
                appended = await _poll_append_only(
                    ds, pkg, resources, changed_resources, hash_map,
                    old_mappings, next_version, new_modified, latest_version, db,
                )
                if appended:
                    # Refresh the table profile (ranges/formats/entities) now that
                    # new rows landed; LLM enrichment only if new/schema-changed.
                    try:
                        from app.services import table_profiler
                        table_profiler.kick_profile_after_poll(ds.id, is_first_version)
                    except Exception:  # noqa: BLE001 — never break a poll
                        logger.exception("kick_profile_after_poll (append_only) failed for %s", ds.id)
                    return

            # If detect_resource_changes saw failures but nothing changed
            # (e.g. every resource is blocked at the source), surface the
            # reason on last_error and stop here. Without this, a forced
            # re-poll would silently no-op and the admin would have no
            # idea why no new version appeared.
            if not is_first_version and not changed_resources and detect_errors:
                msg = "; ".join(detect_errors)[:2000]
                ds.last_error = msg
                logger.error(
                    "Poll for %s: 0 resources usable, errors: %s",
                    ds.ckan_name, msg,
                )
                ds.last_polled_at = datetime.now(timezone.utc)
                ds.last_modified = new_modified
                await db.commit()
                return

            # Whether to advance ds.last_modified (the "already processed this
            # metadata revision" watermark) at the end. A poll that fails to
            # archive ANYTHING must NOT advance it — otherwise the next poll
            # sees "metadata unchanged", short-circuits, and the dataset is
            # stuck forever on the failure instead of retrying. Defined here so
            # it's in scope for both the create-version and the no-op branches.
            advance_watermark = True
            version_created = False  # set True only when a version row is added

            if is_first_version or changed_resources:
                logger.info(
                    "Creating version %d for %s (%d resources changed)",
                    next_version, ds.ckan_name, len(changed_resources),
                )

                errors: list[str] = list(detect_errors)
                # Resources quietly skipped because data.gov.il IAP-blocks the
                # headless download of a non-datastore FILE (SHP/KMZ/XLSX/PDF…).
                # Tracked so a 0-success version can explain WHY instead of the
                # opaque "no detail" — these files need the browser extension.
                skipped_iap: list[str] = []

                # Every resource to snapshot was ALREADY downloaded to a temp
                # file by detect_resource_changes above — on the FIRST version
                # old_mappings is None, so every resource hashes as "changed"
                # and lands in changed_resources with its {file_path, byte_count,
                # sha256}. So just reuse those; the temp files are cleaned up
                # after the snapshot upload (snapshot_service's finally block).
                #
                # We must NOT re-download here. The old first-version branch
                # re-fetched every resource a SECOND time, so a large multi-file
                # dataset (e.g. תיקופי מסלקה: 8×~190MB CSVs) held ~2× its bytes
                # on the dyno's ephemeral disk at once — detect's copies (kept,
                # since "changed" files aren't dropped) PLUS the re-downloaded
                # copies, ~3GB — which exhausted the disk and crash-looped the
                # whole web dyno (init_scheduler re-fired the never-completed
                # poll on every restart).
                resources_to_upload = changed_resources
                # Resources detect couldn't fetch (IAP-blocked non-datastore
                # files) never made it into changed_resources — surface them so
                # the version warning explains what's missing (data still comes
                # via the datastore API for tabular resources).
                # Read straight off blocked_ids: inferring it ("not fetched, not
                # failed, not datastore") also swept in external page links, and
                # missed walled files of datastore-backed resources.
                for r in resources:
                    if r["id"] in blocked_ids:
                        skipped_iap.append(
                            f"{r.get('name', r['id'][:8])} ({r.get('format') or '?'})"
                        )

                # Storage routing: a dataset pinned to R2 stores its files in
                # the object store and never touches the ODATA mirror, so we
                # skip mirror creation entirely for it. A NEON-only dataset
                # stores NO file snapshot at all (its archive is the row table).
                use_r2 = dataset_uses_r2(ds)
                stores_files = dataset_stores_files(ds)

                # Lazily create mirror dataset if it doesn't exist yet (ODATA
                # backend only). Never for R2 or NEON-only datasets.
                if stores_files and not use_r2 and not ds.odata_dataset_id and settings.odata_api_key:
                    from app.services.odata_client import odata_client
                    from app.api.utils import sanitize_ckan_name
                    mirror_name = f"gov-versions-{sanitize_ckan_name(ds.ckan_name)}"
                    try:
                        mirror = await odata_client.create_dataset(
                            name=mirror_name,
                            title=f"[Versions] {ds.title}",
                            owner_org=settings.odata_owner_org,
                        )
                        ds.odata_dataset_id = mirror["id"]
                        logger.info("Lazily created mirror dataset %s", mirror_name)
                    except Exception as e1:
                        logger.warning("Mirror create failed for %s: %s", mirror_name, e1)
                        try:
                            mirror = await odata_client.package_show(mirror_name)
                            ds.odata_dataset_id = mirror["id"]
                        except Exception as e2:
                            logger.error("Mirror find also failed for %s: %s", mirror_name, e2)
                            errors.append(f"mirror create/find: {e2}")

                # Upload snapshot — to R2 (object store) or the ODATA mirror.
                # NEON-only datasets skip this entirely (no file snapshot).
                if stores_files and (use_r2 or ds.odata_dataset_id):
                    meta_resource_id, resource_mappings, upload_errors = await create_version_snapshot(
                        odata_dataset_id=ds.odata_dataset_id,
                        version_number=next_version,
                        metadata=pkg,
                        changed_resources=resources_to_upload,
                        hash_map=hash_map,
                        old_mappings=old_mappings,
                        use_r2=use_r2,
                        tracked_dataset_id=str(ds.id) if use_r2 else None,
                    )
                    errors.extend(upload_errors)
                else:
                    meta_resource_id = None
                    resource_mappings = {"_hashes": hash_map, "_resource_ids": [r["id"] for r in resources]}

                # Count actual successful resource mappings (anything that's
                # not a bookkeeping key like _hashes / _resource_ids).
                successes = sum(1 for k in resource_mappings if not k.startswith("_"))
                # A link to an external web page is not something this version
                # was ever going to hold; counting it made a package whose only
                # resource is such a link abort as 0/1 on every poll.
                expected = sum(1 for r in resources
                               if r.get("url") and r["id"] not in external_ids)

                # If we expected to upload something and ended up with zero
                # working resources, do NOT create a misleading empty version.
                # Persist the failure so the user can see it in the UI.
                if expected > 0 and successes == 0:
                    # Build an ACTIONABLE message — never opaque. Distinguish
                    # real download/upload errors from resources skipped because
                    # data.gov.il IAP-blocks their headless file download (those
                    # need the browser extension, not a server-side fix).
                    parts: list[str] = []
                    if errors:
                        parts.append("; ".join(errors))
                    if skipped_iap:
                        parts.append(
                            f"{len(skipped_iap)} file(s) blocked by data.gov.il "
                            f"(headless download not possible — use the browser "
                            f"extension): " + ", ".join(skipped_iap)
                        )
                    detail = " | ".join(parts) or "no per-resource detail captured"
                    msg = f"0/{expected} resources archived — {detail}"[:2000]
                    ds.last_error = msg
                    # Don't advance the watermark — leave the dataset eligible
                    # to retry on the next poll instead of stranding it here.
                    advance_watermark = False
                    logger.error(
                        "Aborting version %d for %s — 0/%d resources succeeded: %s",
                        next_version, ds.ckan_name, expected, msg,
                    )
                    from app.services.activity_log import log_event
                    if rescue_queued:
                        # Not a failure — a handover. This process genuinely
                        # cannot fetch the file, and that is exactly what put a
                        # worker on it seconds ago; אסטרטגית לדרכים 2050 went
                        # from this line to "version 1 created" in 29 seconds.
                        # Logging it red made a working system read as a
                        # collapsing one: five red rows a cycle, each one
                        # immediately followed by the rescue that succeeded.
                        await log_event(
                            event="queued", dataset=ds, status="info",
                            actor="system",
                            message="הקבצים חסומים לשרת — הועברו לגירוד בדפדפן",
                            detail=msg,
                        )
                        ds.last_error = blocked_resources.note_for(blocked_entries)
                    elif errors and not skipped_iap and all(
                            blocked_resources.DEAD_HOST_MARKER in e for e in errors):
                        # Every failure is the publisher's host no longer
                        # existing in DNS (אתרים לאומיים). The link is dead at
                        # the source; nothing here failed and nothing here can
                        # fix it, so it is recorded on last_error (the archive
                        # really did not grow) but not logged as our failure.
                        # The watermark still stays put, so a host that comes
                        # back is picked up by the next poll.
                        await log_event(
                            event="skipped", dataset=ds, status="info",
                            actor="system",
                            message="הקישור במקור מת — כתובת המפרסם אינה קיימת עוד",
                            detail=msg,
                        )
                    else:
                        await log_event(
                            event="failed", dataset=ds, status="error",
                            actor="system",
                            message="הגירוד נכשל — אף משאב לא נשמר",
                            detail=msg,
                        )
                else:
                    # Compute change summary
                    change_summary = compute_change_summary(
                        old_mappings, resources, changed_resources, hash_map
                    )
                    if errors:
                        change_summary["errors"] = errors

                    # Save version index
                    version = VersionIndex(
                        tracked_dataset_id=ds.id,
                        version_number=next_version,
                        metadata_modified=new_modified,
                        odata_metadata_resource_id=meta_resource_id,
                        change_summary=change_summary,
                        resource_mappings=resource_mappings,
                    )
                    db.add(version)
                    version_created = True
                    # Partial success → keep last_error so the user knows
                    # something didn't make it; full success → clear it.
                    if errors:
                        ds.last_error = ("; ".join(errors) + (f" | {pending_note}" if pending_note else ""))[:2000]
                    else:
                        ds.last_error = pending_note[:2000] if pending_note else None
                    logger.info(
                        "Version %d created for %s (%d/%d resources)",
                        next_version, ds.ckan_name, successes, expected,
                    )
                    from app.services.activity_log import log_event
                    await log_event(
                        event="completed", dataset=ds,
                        status="ok" if not errors else "info", actor="system",
                        message=f"גירוד הסתיים — גרסה {next_version} נוצרה ({successes}/{expected} משאבים)",
                        detail="; ".join(errors)[:2000] if errors else None,
                    )
            else:
                logger.info(
                    "Metadata changed but no resource content changed for %s",
                    ds.ckan_name,
                )
                # Keep the extension-pending indication current even when no new
                # version is created (the CSV was unchanged this poll).
                ds.last_error = pending_note[:2000] if pending_note else None

            # Update tracking state
            ds.last_polled_at = datetime.now(timezone.utc)
            if advance_watermark:
                ds.last_modified = new_modified
            await db.commit()

            # A new version landed for a snapshot/NEON dataset → refresh its
            # table profile in the background (SQL ranges always; LLM only on a
            # new dataset or schema change). Guarded so it can't break the poll.
            if version_created:
                try:
                    from app.services import table_profiler
                    table_profiler.kick_profile_after_poll(ds.id, is_first_version)
                except Exception:  # noqa: BLE001
                    logger.exception("kick_profile_after_poll failed for %s", ds.id)

        except Exception as exc:
            logger.exception("Error polling dataset %s", ds.ckan_name)
            ds.last_polled_at = datetime.now(timezone.utc)
            ds.last_error = f"{type(exc).__name__}: {exc}"[:2000]
            await db.commit()
            from app.services.activity_log import log_event
            await log_event(
                event="failed", dataset=ds, status="error", actor="system",
                message="הגירוד נכשל (שגיאה בלתי צפויה)",
                detail=f"{type(exc).__name__}: {exc}",
            )


def _is_datacollector_api(ds: TrackedDataset) -> bool:
    """True if this scraper dataset should be collected by the local path.

    Two opt-ins, in order:
      1. ``scraper_config.kind == "datacollector_api"`` — explicit marker
         set at dataset-create time for raw API URLs.
      2. Source URL matches the raw collector-API regex
         (``/CollectorsWebApi/...`` or ``/ContentPageWebApi/...``) —
         covers datasets created before (1) was wired up.

    A previous rule routed Traditional/Dynamic SPA URLs with a
    ``Type=`` query parameter to the local path because the external
    GOV SCRAPER's SPA→API translation was dropping ``Type=`` and gov.il
    returned its SPA shell as HTML. That regression is now handled by
    the engine's CF/HTML recovery layer (`_safe_json` + stealth
    Playwright in legacy_engine.py), so the SPA path correctly produces
    full results including attachments. The local path only extracts
    the API rows themselves — no per-item content-page fetches — so
    routing SPA URLs here loses the PDF/DOC attachments the operator
    expects ("CSV דל בלי מסמכים"). Keep this rule out unless that
    decision needs to be revisited.
    """
    if (ds.scraper_config or {}).get("kind") == "datacollector_api":
        return True
    if not ds.source_url:
        return False
    from app.api.govil import RE_COLLECTOR_API
    url = ds.source_url.strip()
    if RE_COLLECTOR_API.match(url):
        return True
    return False


async def _collect_datacollector_api(ds: TrackedDataset, db) -> None:
    """In-process collector for raw gov.il CollectorsWebApi URLs.

    Pulls every page of the configured API URL, hashes the result to
    detect no-op runs, and on change pushes a fresh CSV to the dataset's
    odata mirror through the same path the external worker would use.

    Errors are recorded on ``ds.last_error`` so the admin sees them in
    the recent-failures panel; the function never raises out of poll.
    """
    from app.services.datacollector_client import fetch_all_records
    from app.services.odata_client import odata_client
    from app.services.snapshot_service import _timestamp
    from app.api.utils import sanitize_ckan_name

    if not ds.source_url:
        ds.last_error = "datacollector_api: source_url is empty"
        ds.last_polled_at = datetime.now(timezone.utc)
        await db.commit()
        return

    # 1) Fetch + normalise. Any HTML response, transport error, or
    # unrecognised JSON envelope surfaces as a clean error string.
    try:
        records, fields, meta = await fetch_all_records(ds.source_url)
    except Exception as e:
        msg = f"datacollector_api fetch failed: {e}"[:2000]
        logger.error("Local collect failed for %s: %s", ds.ckan_name, e)
        ds.last_error = msg
        ds.last_polled_at = datetime.now(timezone.utc)
        await db.commit()
        return

    if not records:
        ds.last_error = "datacollector_api: 0 rows returned (endpoint reachable but empty)"
        ds.last_polled_at = datetime.now(timezone.utc)
        await db.commit()
        logger.info("Local collect for %s: 0 rows, skipping version", ds.ckan_name)
        return

    # 2) Hash for change detection. We hash the normalised JSON of the
    # rows so equivalent re-orderings count as "no change". (The first
    # record's field order is what we surface as the schema, but we
    # sort keys here so a server-side key reordering doesn't churn.)
    content_hash = hashlib.sha256(
        json.dumps(records, sort_keys=True, ensure_ascii=False).encode("utf-8")
    ).hexdigest()

    latest_result = await db.execute(
        select(VersionIndex)
        .where(VersionIndex.tracked_dataset_id == ds.id)
        .order_by(VersionIndex.version_number.desc())
        .limit(1)
    )
    latest_version = latest_result.scalar_one_or_none()
    old_hash = None
    if latest_version and latest_version.resource_mappings:
        old_hash = (latest_version.resource_mappings.get("_hashes") or {}).get("scraper")

    if old_hash == content_hash:
        logger.info(
            "Local collect for %s: %d rows unchanged (hash %s)",
            ds.ckan_name, len(records), content_hash[:8],
        )
        ds.last_error = None
        ds.last_polled_at = datetime.now(timezone.utc)
        await db.commit()
        return

    next_version = (latest_version.version_number + 1) if latest_version else 1

    # 3) Lazily create the odata mirror dataset on first version, same
    # pattern as the CKAN poll path.
    if not ds.odata_dataset_id and settings.odata_api_key:
        mirror_name = f"gov-versions-scraper-{sanitize_ckan_name(ds.ckan_name)}"
        try:
            mirror = await odata_client.create_dataset(
                name=mirror_name,
                title=f"[Versions] {ds.title}",
                owner_org=settings.odata_owner_org,
            )
            ds.odata_dataset_id = mirror["id"]
            logger.info("Lazily created mirror %s for %s", mirror_name, ds.ckan_name)
        except Exception as e1:
            logger.warning("Mirror create failed for %s: %s", mirror_name, e1)
            try:
                mirror = await odata_client.package_show(mirror_name)
                ds.odata_dataset_id = mirror["id"]
            except Exception as e2:
                ds.last_error = f"mirror create/find: {e2}"[:2000]
                ds.last_polled_at = datetime.now(timezone.utc)
                await db.commit()
                return

    # 4) Push the CSV to odata. Wraps the same call the external
    # scraper's push-version endpoint would make.
    resource_mappings: dict = {"_hashes": {"scraper": content_hash}, "_resource_ids": []}
    push_error: str | None = None
    odata_resource_id: str | None = None
    if ds.odata_dataset_id:
        try:
            ts = _timestamp()
            res_name = ds.title or ds.ckan_name
            odata_result = await odata_client.push_csv_to_datastore(
                dataset_id=ds.odata_dataset_id,
                version_number=next_version,
                resource_name=res_name,
                fields=fields,
                records=records,
                resource_format="CSV",
                timestamp=ts,
            )
            odata_resource_id = odata_result["id"]
            resource_mappings[res_name] = odata_resource_id
            logger.info(
                "Local collect: pushed %d rows to odata for %s (resource %s)",
                len(records), ds.ckan_name, odata_resource_id,
            )
        except Exception as e:
            push_error = f"odata push: {e}"[:2000]
            logger.error("Local collect odata push failed for %s: %s", ds.ckan_name, e)

    if push_error and not odata_resource_id:
        ds.last_error = push_error
        ds.last_polled_at = datetime.now(timezone.utc)
        await db.commit()
        return

    # 5) Persist the version. metadata_modified isn't supplied by the
    # API, so we synthesise one from the content hash — keeps the
    # dedup-by-metadata_modified logic in worker/push-version happy if
    # this dataset is ever migrated back to the scraper path.
    new_modified = f"local:{content_hash[:16]}"
    change_summary = {
        "type": "datacollector_api",
        "total_rows": len(records),
        "fields": [f["id"] for f in fields],
        "pages_walked": meta.get("pages_walked"),
        "server_total": meta.get("total_from_server"),
        "resources_added": [odata_resource_id] if odata_resource_id else [],
        "resources_removed": [],
        "resources_modified": [],
    }
    version = VersionIndex(
        tracked_dataset_id=ds.id,
        version_number=next_version,
        metadata_modified=new_modified,
        odata_metadata_resource_id=None,
        change_summary=change_summary,
        resource_mappings=resource_mappings,
    )
    db.add(version)
    ds.last_error = None
    ds.last_polled_at = datetime.now(timezone.utc)
    ds.last_modified = new_modified
    await db.commit()
    logger.info(
        "Local collect: version %d created for %s (%d rows)",
        next_version, ds.ckan_name, len(records),
    )


BLOCKED_FILES_KIND = "ckan_blocked_files"


async def _queue_blocked_files_task(ds: TrackedDataset, entries: list[dict]) -> bool:
    """Ask a worker to fetch the files data.gov.il will not serve this server.

    CKAN is polled INLINE, in the web process, where Playwright cannot run — and
    getting past the wall needs a real headful browser. So the inline poll keeps
    doing everything it can (datastore rows, files that download fine) and this
    hands the remainder to the worker fleet. Additive on purpose: the existing
    CKAN path is not re-routed, it just stops being the only attempt.

    The resource list travels in the task's own ``params`` rather than being
    read off the dataset later. ``params`` is merged over ``scraper_config`` in
    the /poll response (``_poll_scraper_config``), so the worker receives it
    with no migration and no new endpoint — and the task stays truthful about
    what it was queued for even if the dataset's assessment changes underneath
    it.

    Its OWN session, so nothing here can reach the poll's transaction. A
    duplicate insert loses to ``uq_scrape_tasks_active_per_dataset`` (one active
    task per dataset), and inside the poll's session that IntegrityError would
    abort the whole commit — the archive would be lost to a bookkeeping row.
    Nothing in this function is allowed to matter that much.
    """
    if not entries or not settings.ckan_blocked_files_enabled:
        return False
    from app.models.scrape_task import PRIORITY_ROUTINE, ScrapeTask

    try:
        async with async_session() as task_db:
            existing = await task_db.execute(
                select(ScrapeTask).where(
                    ScrapeTask.tracked_dataset_id == ds.id,
                    ScrapeTask.status.in_(["pending", "running"]),
                )
            )
            if existing.scalar_one_or_none():
                # Already queued or being worked. Re-queuing every poll would
                # pile up one task per cadence for a wall that is not moving.
                return True
            task_db.add(ScrapeTask(
                tracked_dataset_id=ds.id,
                status="pending",
                priority=PRIORITY_ROUTINE,
                phase="queued",
                params={"kind": BLOCKED_FILES_KIND, "blocked_resources": entries},
                message=(f"{len(entries)} file(s) blocked by data.gov.il — "
                         f"queued for browser fetch")[:500],
            ))
            await task_db.commit()
            logger.info("Queued %s task for %s (%d blocked file(s))",
                        BLOCKED_FILES_KIND, ds.ckan_name, len(entries))
            return True
    except IntegrityError:
        logger.info("Blocked-files task already queued for %s (index race)",
                    ds.ckan_name)
    except Exception:  # noqa: BLE001 — the poll must survive this
        logger.warning("Could not queue blocked-files task for %s",
                       ds.ckan_name, exc_info=True)
    return False


async def _create_scrape_task(
    ds: TrackedDataset, db, priority: int | None = None
) -> None:
    """Create a scrape task for the worker to pick up.

    ``priority`` selects the claim band (app/models/scrape_task.py); the
    default is routine work. Bulk backfills pass PRIORITY_BACKFILL so they
    queue behind everything the system does on its normal cadence.
    """
    from app.models.scrape_task import PRIORITY_ROUTINE, ScrapeTask

    # An externally-pushed dataset has no worker in the fleet that can scrape
    # it (see TrackedDataset.is_externally_pushed), so a task for it is work
    # nobody can do: it is claimed by whichever worker asks first and comes
    # back "no engine for kind=…", once per poll_interval, forever. Record the
    # poll and queue nothing.
    if ds.is_externally_pushed:
        logger.info(
            "Dataset %s is externally pushed — no scrape task queued", ds.ckan_name
        )
        ds.last_polled_at = datetime.now(timezone.utc)
        await db.commit()
        return

    # Check if there's already a pending/running task
    existing = await db.execute(
        select(ScrapeTask).where(
            ScrapeTask.tracked_dataset_id == ds.id,
            ScrapeTask.status.in_(["pending", "running"]),
        )
    )
    prio = PRIORITY_ROUTINE if priority is None else priority
    existing_task = existing.scalar_one_or_none()
    if existing_task:
        # At most one active task per dataset (uq_scrape_tasks_active_per_dataset),
        # so we can't queue a second one at the higher band — PROMOTE the one
        # that's there instead. Without this, a layer sitting in the band-0
        # backfill queue would ignore a manual "דגום" until the whole backfill
        # drained. Only ever raises the band; a routine poll must not demote a
        # task a human is waiting on. Running tasks are already claimed, so the
        # bump is a no-op for them (harmless).
        if existing_task.status == "pending" and prio > (existing_task.priority or 0):
            logger.info(
                "Scrape task for %s already queued at priority %d — promoting to %d",
                ds.ckan_name, existing_task.priority or 0, prio,
            )
            existing_task.priority = prio
        else:
            logger.info("Scrape task already exists for %s, skipping", ds.ckan_name)
        ds.last_polled_at = datetime.now(timezone.utc)
        await db.commit()
        return

    task = ScrapeTask(
        tracked_dataset_id=ds.id,
        status="pending",
        priority=prio,
        phase="queued",
        # `message` is String(500); some source URLs are far longer than that
        # (e.g. idf.il unit pages whose percent-encoded Hebrew+Arabic paths run
        # 750+ chars), and an over-length value makes the INSERT fail with
        # StringDataRightTruncation — silently aborting the whole poll so no
        # task is ever created. Cap it to fit the column.
        message=f"Queued for scraping: {ds.source_url}"[:500],
    )
    db.add(task)
    ds.last_polled_at = datetime.now(timezone.utc)
    try:
        await db.commit()
    except IntegrityError:
        # Lost a cross-process race to the partial unique index
        # (uq_scrape_tasks_active_per_dataset): another poll already queued the
        # one allowed active task for this dataset. Same outcome as the
        # check-then-act skip above — no duplicate scrape, just record the poll.
        await db.rollback()
        logger.info(
            "Scrape task already exists for %s (unique-index race), skipping",
            ds.ckan_name,
        )
        ds.last_polled_at = datetime.now(timezone.utc)
        await db.commit()
        return
    logger.info("Created scrape task for %s (source: %s)", ds.ckan_name, ds.source_url)
    from app.services.activity_log import log_event
    await log_event(
        event="queued", dataset=ds, status="info", actor="system",
        message="המאגר נכנס לתור הגירוד",
    )


async def _poll_append_only(
    ds: TrackedDataset,
    pkg: dict,
    resources: list[dict],
    changed_resources: list[dict],
    hash_map: dict,
    old_mappings: dict | None,
    next_version: int,
    new_modified: str,
    latest_version: VersionIndex | None,
    db,
) -> bool:
    """Append-only CKAN poll: parse the (one) tabular resource and insert
    only rows whose identity wasn't seen in any previous version.

    Returns True if the append path handled this poll (caller should stop),
    False if the dataset doesn't fit the append shape and the caller should
    continue with the regular snapshot path.
    """
    from app.services.snapshot_service import TABULAR_FORMATS
    from app.services.csv_parser import parse_csv

    # Append needs exactly one tabular resource. Most odata.gov.il datasets
    # tracked at the resource level (ds.resource_id set) match this; package-
    # level tracking with multiple files does not.
    if len(resources) != 1:
        logger.info("Append: %s has %d resources, falling back to snapshot",
                    ds.ckan_name, len(resources))
        return False

    resource = resources[0]
    fmt = (resource.get("format", "") or "").lower().strip()
    if fmt not in TABULAR_FORMATS:
        logger.info("Append: %s format %r is not tabular, falling back to snapshot",
                    ds.ckan_name, fmt)
        return False

    # On version 1 we always need to download. On subsequent versions,
    # only if the file hash actually changed (changed_resources is the
    # diff). Either way the bytes live in a temp file we have to clean
    # up after parsing.
    import os as _os
    file_path: str | None = None
    own_file = False
    if changed_resources:
        file_path = changed_resources[0].get("file_path")
    else:
        try:
            file_path, sha, _n = await ckan_client.download_resource(
                resource["url"], resource_id=resource["id"],
            )
            hash_map[resource["id"]] = sha
            own_file = True
        except Exception as e:
            logger.warning("Append: failed to download %s: %s", resource["id"], e)
            return False

    try:
        if not file_path:
            return False
        with open(file_path, "rb") as fh:
            content = fh.read()
        fields, records = parse_csv(content)
    except Exception as e:
        logger.warning("Append: failed to parse CSV for %s: %s", ds.ckan_name, e)
        return False
    finally:
        # We re-downloaded just for this poll; the snapshot path also
        # cleans up its own temp files, so only delete here when we
        # owned this download.
        if own_file and file_path:
            try:
                _os.unlink(file_path)
            except OSError:
                pass

    append_key = (ds.scraper_config or {}).get("append_key")
    seen_keys = list((latest_version.resource_mappings or {}).get("_appendonly_seen", []) or []) if latest_version else []
    new_rows, seen_keys = compute_new_rows(seen_keys, records, append_key)

    # Lazily create mirror dataset (mirrors the snapshot path's behavior)
    if not ds.odata_dataset_id and settings.odata_api_key:
        from app.services.odata_client import odata_client
        from app.api.utils import sanitize_ckan_name
        mirror_name = f"gov-versions-{sanitize_ckan_name(ds.ckan_name)}"
        try:
            mirror = await odata_client.create_dataset(
                name=mirror_name,
                title=f"[Versions] {ds.title}",
                owner_org=settings.odata_owner_org,
            )
            ds.odata_dataset_id = mirror["id"]
        except Exception:
            try:
                from app.services.odata_client import odata_client as _oc
                mirror = await _oc.package_show(mirror_name)
                ds.odata_dataset_id = mirror["id"]
            except Exception as e:
                logger.error("Append: mirror create/find failed for %s: %s", mirror_name, e)
                return False

    rid: str | None = ds.appendonly_resource_id
    rows_inserted = 0
    if ds.odata_dataset_id:
        try:
            rid, rows_inserted = await append_new_rows_to_shared_resource(
                odata_dataset_id=ds.odata_dataset_id,
                appendonly_resource_id=ds.appendonly_resource_id,
                version_number=next_version,
                resource_name=resource.get("name", ds.ckan_name),
                fields=fields,
                new_rows=new_rows,
                resource_format=fmt.upper(),
                add_first_seen=True,
            )
            if rid and not ds.appendonly_resource_id:
                ds.appendonly_resource_id = rid
        except Exception as e:
            logger.error("Append: failed to push rows for %s: %s", ds.ckan_name, e)
            return False

    resource_mappings = {
        "_hashes": hash_map,
        "_resource_ids": [resource["id"]],
        "_appendonly_seen": seen_keys,
    }
    if rid:
        resource_mappings[resource["id"]] = rid

    version = VersionIndex(
        tracked_dataset_id=ds.id,
        version_number=next_version,
        metadata_modified=new_modified,
        odata_metadata_resource_id=None,
        change_summary={
            "type": "append",
            "rows_added": rows_inserted,
            "rows_total": len(seen_keys),
            "key": append_key or "_hash",
            "resources_added": [],
            "resources_removed": [],
            "resources_modified": [],
        },
        resource_mappings=resource_mappings,
    )
    db.add(version)
    ds.last_polled_at = datetime.now(timezone.utc)
    ds.last_modified = new_modified
    await db.commit()
    logger.info("Append version %d created for %s (%d new rows, %d total)",
                next_version, ds.ckan_name, rows_inserted, len(seen_keys))
    return True


async def _poll_large_dataset(
    ds: TrackedDataset,
    pkg: dict,
    resource: dict,
    ds_info: dict,
    next_version: int,
    old_mappings: dict | None,
    db,
):
    """Handle large datasets — and append_only datastore-backed datasets of
    any size (the caller also routes small append_only sources here so they
    read via the datastore API instead of an IAP-blocked file download).

    Default path: metadata-only versioning (record count + sample rows).
    Cheap and safe but doesn't actually preserve data — every version is
    a few KB instead of the source's 100s of MB.

    Opt-in path: when the operator sets storage_mode='append_only', we stream
    the dataset out of CKAN's datastore and append only the new rows to a
    shared odata resource (the "delta archive" mode). Dedup is by
    scraper_config.append_key when set (vehicle registry), else by full-row
    hash (flights board); scraper_config.seen_window_versions bounds the
    seen-set for high-churn boards. See delta_archiver.
    """
    total_rows = ds_info["total"]
    fields = ds_info["fields"]

    # Delta-archive opt-in. Skips the metadata-stub path below. append_key is
    # OPTIONAL now: with it, delta dedups by that column (vehicle registry);
    # without it, delta dedups by full-row hash (flights board). The streaming
    # path reads via the datastore API, so it also covers append_only sources
    # whose file download is IAP-blocked regardless of size.
    #
    # Also runs when the admin's storage plan archives rows to NEON
    # ('neon' / 'r2+neon' / 'odata+neon') — independent of storage_mode — so a
    # full-snapshot tabular dataset still gets its queryable NEON row table.
    if ds.storage_mode == "append_only" or dataset_archives_neon(ds):
        from app.services.delta_archiver import archive_via_datastore_streaming
        latest_result = await db.execute(
            select(VersionIndex)
            .where(VersionIndex.tracked_dataset_id == ds.id)
            .order_by(VersionIndex.version_number.desc())
            .limit(1)
        )
        latest_version = latest_result.scalar_one_or_none()
        try:
            handled = await archive_via_datastore_streaming(
                ds=ds,
                resource=resource,
                ds_info=ds_info,
                next_version=next_version,
                latest_version=latest_version,
                new_modified=pkg.get("metadata_modified", ""),
                db=db,
            )
        except Exception as e:
            logger.exception(
                "Delta archive crashed for %s; falling back to metadata stub: %s",
                ds.ckan_name, e,
            )
            handled = False
        if handled:
            return
        logger.info(
            "Delta archive declined for %s; using metadata-only stub",
            ds.ckan_name,
        )

    # Check if record count changed from previous version
    previous_count = None
    if old_mappings:
        prev_summary = old_mappings.get("_large_dataset_info", {})
        previous_count = prev_summary.get("record_count")

    new_modified = pkg.get("metadata_modified", "")

    # Get sample data (first 100 + last 100 rows). Use the resource
    # passed in rather than ds.resource_id so this works for datasets
    # tracked via the new resource_ids array (where ds.resource_id is
    # NULL).
    target_rid = resource.get("id") or ds.resource_id
    try:
        head_records, tail_records = await ckan_client.datastore_sample(target_rid)
    except Exception as e:
        logger.warning("Failed to get sample for large dataset %s: %s", ds.ckan_name, e)
        head_records, tail_records = [], []

    # Compute a lightweight hash from record count + field names + sample
    lightweight_data = json.dumps({
        "total": total_rows,
        "fields": [f["id"] for f in fields],
        "head_sample": head_records[:5],  # first 5 for hash
    }, sort_keys=True)
    sha256 = hashlib.sha256(lightweight_data.encode()).hexdigest()

    # Check against previous hash
    old_hash = (old_mappings or {}).get("_hashes", {}).get("lightweight")
    if old_hash == sha256 and previous_count == total_rows:
        logger.info("Large dataset %s unchanged (count=%d, hash=%s)", ds.ckan_name, total_rows, sha256[:8])
        ds.last_polled_at = datetime.now(timezone.utc)
        ds.last_modified = new_modified
        await db.commit()
        return

    logger.info("Large dataset %s changed: %s rows (prev=%s)", ds.ckan_name, total_rows, previous_count)

    # Create lightweight snapshot on odata.org.il
    odata_resource_id = None
    if ds.odata_dataset_id:
        try:
            from app.services.snapshot_service import create_lightweight_snapshot
            odata_resource_id = await create_lightweight_snapshot(
                odata_dataset_id=ds.odata_dataset_id,
                version_number=next_version,
                resource_name=resource.get("name", ds.ckan_name),
                total_rows=total_rows,
                fields=fields,
                head_records=head_records,
                tail_records=tail_records,
            )
        except Exception as e:
            logger.error("Failed to create lightweight snapshot: %s", e)

    delta = total_rows - previous_count if previous_count is not None else total_rows

    # Save version
    version = VersionIndex(
        tracked_dataset_id=ds.id,
        version_number=next_version,
        metadata_modified=new_modified,
        odata_metadata_resource_id=None,
        change_summary={
            "type": "large_dataset",
            "record_count": total_rows,
            "previous_count": previous_count,
            "delta": delta,
            "fields": [f["id"] for f in fields],
            "sample_rows": len(head_records) + len(tail_records),
            "resources_added": [],
            "resources_removed": [],
            "resources_modified": [],
        },
        resource_mappings={
            "_hashes": {"lightweight": sha256},
            "_resource_ids": [resource.get("id", "")],
            "_large_dataset_info": {
                "record_count": total_rows,
                "fields": [f["id"] for f in fields],
            },
            **({"sample": odata_resource_id} if odata_resource_id else {}),
        },
    )
    db.add(version)

    ds.last_polled_at = datetime.now(timezone.utc)
    ds.last_modified = new_modified
    await db.commit()

    logger.info("Large dataset version %d created for %s (%d rows, delta=%d)",
                next_version, ds.ckan_name, total_rows, delta)
