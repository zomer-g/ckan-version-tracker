"""Admin endpoints for approving/rejecting dataset tracking requests."""

import asyncio
import logging
import re
import uuid
from datetime import datetime, timezone

from fastapi import (
    APIRouter, BackgroundTasks, Depends, File, Form, HTTPException, Request,
    UploadFile,
)
from pydantic import BaseModel
from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import load_only

from app.api.utils import parse_uuid, sanitize_ckan_name
from app.auth.dependencies import get_admin_user
from app.config import settings
from app.database import get_db
from app.models.organization import Organization
from app.models.tracked_dataset import TrackedDataset
from app.models.user import User
from app.rate_limit import limiter
from app.api.datasets import (
    DatasetResponse,
    apply_storage_target,
    dataset_is_neon_eligible,
    default_storage_target,
    storage_target_of,
)
from app.services.odata_client import odata_client
from app.services import run_problems
from app.services import storage_client as storage_lib
from app.services.storage_client import storage_client
from app.services.r2_backfill import (
    backfill_dataset_to_r2,
    consolidate_dataset_versions,
    repair_dataset_r2,
    rebuild_dataset_versions,
    seed_neon_from_versions,
)
from app.worker.scheduler import add_poll_job, poll_at_hour, schedule_dataset, scheduler

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/admin", tags=["admin"])


class ApproveRequest(BaseModel):
    poll_interval: int | None = None
    title: str | None = None
    organization_id: str | None = None  # "" or null to leave as-is; UUID to assign
    # Optional override for the user's submitted resource selection.
    # null = keep what's already on the dataset row.
    resource_ids: list[str] | None = None
    # Storage destination chosen at approval: "odata" | "r2" | "local".
    # Honored for scraper/govmap datasets; ckan datasets are forced to odata.
    # null → default ("r2" for scraper/govmap).
    storage_target: str | None = None


class PendingRequest(BaseModel):
    id: str
    ckan_id: str
    ckan_name: str
    title: str
    organization: str | None
    organization_id: str | None = None
    organization_title: str | None = None
    poll_interval: int
    status: str
    created_at: str
    requester_email: str
    requester_name: str
    source_type: str = "ckan"
    source_url: str | None = None
    storage_mode: str = "full_snapshot"
    # The unified storage plan this request will actually be approved with —
    # `default_storage_target`, the same call approve makes. It is what the
    # approval card displays, so it must not be a second opinion: it used to be
    # the raw derived plan, which read "r2" for a data.gov.il request that
    # approve would (correctly) turn into "r2+neon". The admin can override it.
    storage_target: str = "r2+neon"
    # Whether the NEON (tabular-rows) plans are offered for this source (CKAN
    # only). The approval UI greys NEON out when false.
    neon_eligible: bool = True
    resource_ids: list[str] | None = None  # what the requester chose
    resource_id: str | None = None  # legacy single-resource selection


@router.get("/pending", response_model=list[PendingRequest])
@limiter.limit("30/minute")
async def list_pending(
    request: Request,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """List all pending dataset tracking requests."""
    result = await db.execute(
        select(TrackedDataset, User, Organization)
        .outerjoin(User, TrackedDataset.created_by == User.id)
        .outerjoin(Organization, TrackedDataset.organization_id == Organization.id)
        .where(TrackedDataset.status == "pending")
        .order_by(TrackedDataset.created_at.desc())
    )
    rows = result.all()
    return [
        PendingRequest(
            id=str(ds.id),
            ckan_id=ds.ckan_id,
            ckan_name=ds.ckan_name,
            title=ds.title,
            organization=ds.organization,
            organization_id=str(ds.organization_id) if ds.organization_id else None,
            organization_title=org.title if org else None,
            poll_interval=ds.poll_interval,
            status=ds.status,
            created_at=ds.created_at.isoformat(),
            requester_email=requester.email if requester else "אנונימי",
            requester_name=requester.display_name if requester else "אנונימי",
            source_type=ds.source_type or "ckan",
            source_url=ds.source_url,
            storage_mode=ds.storage_mode or "full_snapshot",
            storage_target=default_storage_target(
                ds.source_type, ds.scraper_config, dataset_is_neon_eligible(ds)
            ),
            neon_eligible=dataset_is_neon_eligible(ds),
            resource_ids=ds.resource_ids,
            resource_id=ds.resource_id,
        )
        for ds, requester, org in rows
    ]


@router.post("/approve/{dataset_id}")
@limiter.limit("30/minute")
async def approve_request(
    request: Request,
    dataset_id: str,
    background_tasks: BackgroundTasks,
    body: ApproveRequest | None = None,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Approve a pending dataset tracking request."""
    uid = parse_uuid(dataset_id, "dataset_id")
    result = await db.execute(
        select(TrackedDataset).where(TrackedDataset.id == uid)
    )
    ds = result.scalar_one_or_none()
    if not ds:
        raise HTTPException(status_code=404, detail="Dataset not found")
    if ds.status != "pending":
        raise HTTPException(status_code=400, detail="Dataset is not pending")

    # Override poll interval if admin specified one
    if body and body.poll_interval is not None:
        ds.poll_interval = max(body.poll_interval, settings.min_poll_interval)

    # Override resource selection if admin specified one
    if body and body.resource_ids is not None:
        cleaned = [rid.strip() for rid in body.resource_ids if isinstance(rid, str) and rid.strip()]
        # Remove dupes preserving order.
        seen: set[str] = set()
        deduped = [rid for rid in cleaned if not (rid in seen or seen.add(rid))]
        if not deduped:
            raise HTTPException(
                status_code=400,
                detail="resource_ids must contain at least one resource id",
            )
        ds.resource_ids = deduped

    # Override title if admin specified one (applied BEFORE mirror creation
    # so the mirror gets the new title from the start)
    if body and body.title is not None and body.title.strip():
        ds.title = body.title.strip()

    # Assign organization if admin specified one
    if body and body.organization_id:
        org_uid = parse_uuid(body.organization_id, "organization_id")
        org_row = (await db.execute(
            select(Organization).where(Organization.id == org_uid)
        )).scalar_one_or_none()
        if not org_row:
            raise HTTPException(status_code=404, detail="Organization not found")
        ds.organization_id = org_row.id
        ds.organization = org_row.name

    # Resolve + pin the unified storage plan. The admin's explicit choice wins
    # for every source type; with no choice the shared default applies — the
    # same one GET /pending showed on the card, so approving without touching
    # the select does what the card said it would.
    if body and body.storage_target:
        target = body.storage_target
    else:
        target = default_storage_target(
            ds.source_type, ds.scraper_config, dataset_is_neon_eligible(ds)
        )
    if "neon" in target and not dataset_is_neon_eligible(ds):
        raise HTTPException(
            status_code=400,
            detail=(
                "SQL row tables are only available for CKAN (data.gov.il) "
                "tabular datasets; this source archives files/catalog data."
            ),
        )
    ds.scraper_config = apply_storage_target(ds.scraper_config, target)
    # The file-snapshot destination drives whether an ODATA mirror is needed.
    file_target = "odata" if target.startswith("odata") else (
        "local" if target == "local" else ("neon" if target == "neon" else "r2")
    )

    # Update status to active
    ds.status = "active"

    # Create odata mirror dataset only when this dataset stores files on ODATA.
    # R2 / local / neon datasets need no CKAN mirror (files go to R2, stay on
    # the worker, or there's no file snapshot at all for neon-only).
    if file_target == "odata" and not ds.odata_dataset_id and settings.odata_api_key:
        if ds.source_type == "scraper":
            mirror_name = f"gov-versions-scraper-{sanitize_ckan_name(ds.ckan_name)}"
            extras = [
                {"key": "source_type", "value": "scraper"},
                {"key": "source_url", "value": ds.source_url or ""},
                {"key": "auto_managed", "value": "true"},
            ]
        else:
            mirror_name = f"gov-versions-{sanitize_ckan_name(ds.ckan_name)}"
            if ds.resource_id:
                mirror_name = f"{mirror_name}-{ds.resource_id[:8]}"
            extras = [
                {"key": "source_ckan_id", "value": ds.ckan_id},
                {"key": "source_url", "value": f"{settings.data_gov_il_url}/dataset/{ds.ckan_name}"},
                {"key": "auto_managed", "value": "true"},
            ]
        # Build notes with explicit links back to the source page on gov.il /
        # data.gov.il AND to this dataset's version-history view on over.org.il.
        # Users reading the ODATA page should be able to jump both ways.
        source_url_for_notes = (
            ds.source_url if ds.source_type == "scraper"
            else f"{settings.data_gov_il_url}/dataset/{ds.ckan_name}"
        )
        tracker_url = f"{settings.app_base_url.rstrip('/')}/versions/{ds.id}"
        notes = odata_client.build_notes(
            source_type=ds.source_type,
            source_url=source_url_for_notes,
            tracker_url=tracker_url,
        )
        try:
            mirror = await odata_client.create_dataset(
                name=mirror_name,
                title=f"[Versions] {ds.title}",
                owner_org=settings.odata_owner_org,
                notes=notes,
                extras=extras,
            )
            ds.odata_dataset_id = mirror["id"]
        except Exception as e1:
            logger.warning("Mirror create failed on approve: %s", e1)
            try:
                mirror = await odata_client.package_show(mirror_name)
                ds.odata_dataset_id = mirror["id"]
            except Exception as e2:
                logger.error("Mirror find also failed on approve: %s", e2)

    ds.updated_at = datetime.now(timezone.utc)
    await db.commit()

    # Add poll job to scheduler
    add_poll_job(str(ds.id), ds.poll_interval, at_hour=poll_at_hour(ds))

    # Auto-trigger first poll immediately after approval
    from app.worker.poll_job import poll_dataset
    background_tasks.add_task(poll_dataset, str(ds.id))

    from app.services.activity_log import log_event
    await log_event(
        event="approved", dataset=ds, status="ok", actor=user.email,
        message=f"הבקשה אושרה (אחסון: {target}) — נשלחה לגירוד",
    )

    return {"message": "Dataset approved", "dataset_id": str(ds.id)}


@router.post("/reject/{dataset_id}")
@limiter.limit("30/minute")
async def reject_request(
    request: Request,
    dataset_id: str,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Reject a pending dataset tracking request."""
    uid = parse_uuid(dataset_id, "dataset_id")
    result = await db.execute(
        select(TrackedDataset).where(TrackedDataset.id == uid)
    )
    ds = result.scalar_one_or_none()
    if not ds:
        raise HTTPException(status_code=404, detail="Dataset not found")
    if ds.status != "pending":
        raise HTTPException(status_code=400, detail="Dataset is not pending")

    ds.status = "rejected"
    ds.updated_at = datetime.now(timezone.utc)
    await db.commit()

    from app.services.activity_log import log_event
    await log_event(
        event="rejected", dataset=ds, status="error", actor=user.email,
        message="הבקשה נדחתה",
    )

    return {"message": "Dataset rejected", "dataset_id": str(ds.id)}


@router.post("/backfill/{dataset_id}")
@limiter.limit("5/minute")
async def backfill_versions(
    request: Request,
    dataset_id: str,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """
    Backfill version_index entries from existing odata.org.il resources.
    Reads the mirror dataset on odata.org.il and creates a version entry
    for each resource that has a date in its name.
    """
    import re
    from app.models.version_index import VersionIndex

    uid = parse_uuid(dataset_id, "dataset_id")
    result = await db.execute(
        select(TrackedDataset).where(TrackedDataset.id == uid)
    )
    ds = result.scalar_one_or_none()
    if not ds or not ds.odata_dataset_id:
        raise HTTPException(status_code=404, detail="Dataset not found or no odata mirror")

    # Fetch all resources from the odata mirror dataset
    try:
        pkg = await odata_client.package_show(ds.odata_dataset_id)
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"Failed to fetch odata dataset: {e}")

    resources = pkg.get("resources", [])
    date_pattern = re.compile(r"(\d{4}-\d{2}-\d{2})")

    # Get existing version numbers
    existing = await db.execute(
        select(VersionIndex)
        .where(VersionIndex.tracked_dataset_id == ds.id)
        .order_by(VersionIndex.version_number)
    )
    existing_versions = existing.scalars().all()
    existing_dates = {v.metadata_modified for v in existing_versions}
    max_version = max((v.version_number for v in existing_versions), default=0)

    created = 0
    for r in sorted(resources, key=lambda x: x.get("name", "")):
        name = r.get("name", "")
        fmt = (r.get("format") or "").upper()

        # Skip metadata JSONs
        if fmt == "JSON" or "metadata" in name.lower():
            continue

        # Extract date from name
        match = date_pattern.search(name)
        if not match:
            continue

        date_str = match.group(1)
        if date_str in existing_dates:
            continue

        max_version += 1
        try:
            detected_at = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        except ValueError:
            continue

        version = VersionIndex(
            tracked_dataset_id=ds.id,
            version_number=max_version,
            metadata_modified=date_str,
            detected_at=detected_at,
            odata_metadata_resource_id=None,
            change_summary={
                "resources_added": [r["id"]],
                "resources_removed": [],
                "resources_modified": [],
                "total_resources": 1,
                "note": f"Backfilled from odata.org.il resource: {name}",
            },
            resource_mappings={
                "backfilled": r["id"],
                "_hashes": {},
                "_resource_ids": [],
            },
        )
        db.add(version)
        existing_dates.add(date_str)
        created += 1

    await db.commit()
    return {"message": f"Backfilled {created} versions", "dataset_id": str(ds.id)}


async def _run_migrate_r2_bg(ds_uuid: uuid.UUID, activate: bool, who: str) -> None:
    """Background runner for the ODATA→R2 migration. Opens its own DB session
    (the request's session is closed once the 202 response is sent) and runs
    the full download+upload+repoint, which can exceed the HTTP timeout."""
    from app.database import async_session
    async with async_session() as db:
        try:
            s = await backfill_dataset_to_r2(
                db, ds_uuid, apply=True, activate=activate,
            )
            logger.info(
                "R2 migrate for %s by %s: migrated=%s repointed=%s failed=%s "
                "activated=%s committed=%s",
                ds_uuid, who, s.get("migrated"), s.get("repointed_values"),
                len(s.get("failed") or []), s.get("activated"), s.get("committed"),
            )
        except Exception:
            logger.exception("R2 migrate background task failed for %s", ds_uuid)


@router.post("/datasets/{dataset_id}/migrate-r2")
@limiter.limit("5/minute")
async def migrate_dataset_to_r2(
    request: Request,
    dataset_id: str,
    background_tasks: BackgroundTasks,
    apply: bool = False,
    activate: bool = False,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Migrate a dataset's file history from the ODATA mirror onto R2.

    See ``app.services.r2_backfill`` for mechanics. Dates/metadata already live
    in Postgres and are untouched; ODATA originals are kept as a backup.

    - ``apply=false`` (default): DRY-RUN. Returns the full plan inline (every
      unique ODATA resource → its target R2 key) without uploading or writing.
    - ``apply=true``: runs in the BACKGROUND (the download+upload of every
      version's files can exceed the HTTP request timeout) and returns 202.
      Verify completion via the versions API — mappings flip to ``r2:`` once
      done — or the server logs.
    - ``activate=true`` (with apply): also sets ``storage_backend=r2`` and
      ``is_active=true`` so future polls archive straight to R2.
    """
    uid = parse_uuid(dataset_id, "dataset_id")
    if not storage_client.is_configured():
        raise HTTPException(status_code=503, detail="R2 storage is not configured")

    if not apply:
        s = await backfill_dataset_to_r2(db, uid, apply=False, activate=False)
        if s.get("error"):
            raise HTTPException(status_code=404, detail=s["error"])
        return s

    # apply=true → validate the dataset exists, then hand off to the background.
    ds = (await db.execute(
        select(TrackedDataset).where(TrackedDataset.id == uid)
    )).scalar_one_or_none()
    if not ds:
        raise HTTPException(status_code=404, detail="dataset not found")
    background_tasks.add_task(_run_migrate_r2_bg, uid, activate, user.email)
    logger.info("R2 migrate started for %s (activate=%s) by %s",
                uid, activate, user.email)
    return {
        "status": "started",
        "dataset_id": str(uid),
        "activate": activate,
        "message": (
            "Migration running in the background. Re-check the versions API; "
            "resource_mappings flip to r2:<key> as it completes."
        ),
    }


@router.post("/register-append-datasets")
@limiter.limit("5/minute")
async def register_append_datasets_endpoint(
    request: Request,
    background_tasks: BackgroundTasks,
    poll: bool = False,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Idempotently register the APPEND-set datasets (flights + vehicle
    registry) as tracked append_only sources. Same server-side-via-admin
    pattern as the R2 backfill, so prod can run it without shell access.

    For each newly-created dataset we schedule its recurring poll job
    immediately (don't wait for the next deploy's init_scheduler). With
    ``poll=true`` we also kick an initial seeding poll in the background
    (the vehicle seed streams ~4.1M rows — it runs detached, not inline).
    Re-running is safe: already-tracked datasets are skipped.
    """
    from app.services.append_registrar import register_append_datasets

    results = await register_append_datasets(db)

    # Schedule recurring polls for the rows that were just created (or already
    # exist but might be missing a job after a cold start). add_poll_job
    # anchors to last_polled_at=None → fires on the next due tick.
    for r in results:
        if r.get("status") in ("created", "skipped") and r.get("id"):
            try:
                ds = (await db.execute(
                    select(TrackedDataset).where(TrackedDataset.id == parse_uuid(r["id"], "id"))
                )).scalar_one_or_none()
                if ds:
                    schedule_dataset(ds)   # honours the gone-source cadence
                    if poll:
                        from app.worker.poll_job import poll_dataset
                        background_tasks.add_task(poll_dataset, str(ds.id))
            except Exception:
                logger.exception("register-append: scheduling failed for %s", r.get("ckan_id"))

    logger.info("register-append-datasets by %s: %s", user.email, results)
    return {"results": results, "polled": poll}


@router.post("/datasets/{dataset_id}/repair-r2")
@limiter.limit("5/minute")
async def repair_dataset_r2_endpoint(
    request: Request,
    dataset_id: str,
    apply: bool = False,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Post-migration repair for an R2-backed dataset (see
    ``app.services.r2_backfill.repair_dataset_r2``):

    1. Recover any version still pointing at a 404-deleted ODATA resource by
       relinking it to an existing R2 object with identical content (matched on
       the per-resource sha256 in ``_hashes``) — recovers historical bytes with
       zero new upload.
    2. Capture a friendly ``_names`` map (mapping key → clean Hebrew resource
       name) from ODATA while it's still readable, so the UI can label files by
       name instead of opaque source UUIDs.

    Idempotent. ``apply=false`` (default) reports what it would do. Runs inline
    (only resource_show round-trips + a DB write — no file transfers).
    """
    uid = parse_uuid(dataset_id, "dataset_id")
    if not storage_client.is_configured():
        raise HTTPException(status_code=503, detail="R2 storage is not configured")
    s = await repair_dataset_r2(db, uid, apply=apply)
    if s.get("error"):
        raise HTTPException(status_code=404, detail=s["error"])
    logger.info("R2 repair for %s by %s: recovered=%s named=%s unrecoverable=%s apply=%s",
                uid, user.email, s.get("recovered"), s.get("named"),
                len(s.get("unrecoverable") or []), apply)
    return s


@router.post("/datasets/{dataset_id}/rebuild-versions")
@limiter.limit("5/minute")
async def rebuild_versions_endpoint(
    request: Request,
    dataset_id: str,
    apply: bool = False,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Rebuild a dataset's version history into a clean, deduplicated,
    date-numbered series (see ``app.services.r2_backfill.rebuild_dataset_versions``).

    DESTRUCTIVE on apply: deletes and recreates the dataset's VersionIndex rows
    (R2 bytes untouched) and retracks only the live resource going forward.
    ``apply=false`` (default) returns the proposed timeline without changing
    anything — always review it first.
    """
    uid = parse_uuid(dataset_id, "dataset_id")
    s = await rebuild_dataset_versions(db, uid, apply=apply)
    if s.get("error") and not s.get("timeline"):
        raise HTTPException(status_code=400, detail=s["error"])
    logger.info("Rebuild versions for %s by %s: %s→%s versions, apply=%s",
                uid, user.email, s.get("old_version_count"),
                s.get("new_version_count"), apply)
    return s


@router.post("/datasets/{dataset_id}/consolidate-versions")
@limiter.limit("5/minute")
async def consolidate_versions_endpoint(
    request: Request,
    dataset_id: str,
    dedup_key: str,
    apply: bool = False,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Merge a batched-bootstrap dataset's per-batch versions into ONE.

    A size-capped archive run publishes one version per batch; for a
    whole-corpus snapshot source that leaves N partial versions on the page
    (each with the full index CSV + only its batch's ZIP parts). This builds
    one complete index CSV from the deduped NEON rows and references it plus
    EVERY batch's ZIP parts under a single version, removing the old rows in
    place (R2 ZIP bytes untouched — see
    ``app.services.r2_backfill.consolidate_dataset_versions``).

    ``dedup_key`` is the column identifying a logical item (one row per item in
    the merged CSV), e.g. ``מספר הסכם``. ``apply=false`` (default) returns the
    plan without writing. Follow a successful apply with
    ``/seed-neon?apply=true&reset=true`` to rebuild the NEON table deduped.
    """
    uid = parse_uuid(dataset_id, "dataset_id")
    s = await consolidate_dataset_versions(db, uid, dedup_key=dedup_key, apply=apply)
    if s.get("error"):
        raise HTTPException(status_code=400, detail=s["error"])
    logger.info("Consolidate versions for %s by %s: %s→1, zip_parts=%s, apply=%s",
                uid, user.email, s.get("old_version_count"), s.get("zip_parts"), apply)
    return s


async def _run_seed_neon_bg(ds_uuid: uuid.UUID, who: str, reset: bool) -> None:
    """Background runner for the NEON seed (replaying ~25 snapshots + NEON
    inserts can exceed the HTTP timeout). Opens its own DB session."""
    from app.database import async_session
    async with async_session() as db:
        try:
            s = await seed_neon_from_versions(db, ds_uuid, apply=True, reset=reset)
            logger.info(
                "Seed NEON for %s by %s: inserted=%s table_total=%s skipped=%s archive_neon=%s",
                ds_uuid, who, s.get("rows_inserted"), s.get("table_total"),
                len(s.get("skipped") or []), s.get("archive_neon_enabled"),
            )
        except Exception:
            logger.exception("Seed NEON background task failed for %s", ds_uuid)


@router.post("/datasets/{dataset_id}/seed-neon")
@limiter.limit("3/minute")
async def seed_neon_endpoint(
    request: Request,
    dataset_id: str,
    background_tasks: BackgroundTasks,
    apply: bool = False,
    reset: bool = False,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Replay a dataset's per-version R2 snapshots into its NEON append table with
    historical first_seen, and enable the r2+neon dual-write going forward
    (see ``app.services.r2_backfill.seed_neon_from_versions``).

    Idempotent (ON CONFLICT DO NOTHING). ``apply=false`` (default) returns the
    per-version plan inline without writing. ``apply=true`` runs in the
    BACKGROUND (replaying snapshots + NEON inserts can exceed the HTTP timeout)
    and returns 'started'; verify via GET /api/append/{id}/schema (total grows
    as it runs). ``reset=true`` drops the table first (clean re-seed)."""
    uid = parse_uuid(dataset_id, "dataset_id")
    from app.services import append_store as _as
    if not _as.is_configured():
        raise HTTPException(status_code=409, detail="The SQL archive database is not configured")
    if not apply:
        s = await seed_neon_from_versions(db, uid, apply=False)
        if s.get("error"):
            raise HTTPException(status_code=400, detail=s["error"])
        return s
    ds = (await db.execute(
        select(TrackedDataset).where(TrackedDataset.id == uid)
    )).scalar_one_or_none()
    if not ds:
        raise HTTPException(status_code=404, detail="dataset not found")
    if request.query_params.get("sync") in ("1", "true", "yes"):
        # Diagnostic: run inline and return the full summary (incl. per-version
        # skip reasons). Use only when the background run isn't inserting, since
        # a healthy seed can exceed the HTTP timeout.
        try:
            return await seed_neon_from_versions(db, uid, apply=True, reset=reset)
        except Exception as e:  # noqa: BLE001 — surface the real error for diagnosis
            import traceback
            logger.exception("seed_neon sync crashed for %s", uid)
            return {"error": f"{type(e).__name__}: {e}", "trace": traceback.format_exc()[-2500:]}
    background_tasks.add_task(_run_seed_neon_bg, uid, user.email, reset)
    logger.info("Seed NEON started for %s by %s", uid, user.email)
    return {"status": "started", "dataset_id": str(uid),
            "message": "Seeding NEON in the background; check /api/append/{id}/schema."}


# The queue panels show a dataset's id and title, nothing else. Loading the whole
# tracked_datasets row (scraper_config, field_flags, metadata JSON …) for every
# pending task — ~2,700 rows, every 5 s while an admin tab was open — cost 5–8 s
# of database time per call and kept the database busy on its own (2026-12-14).
_DS_TITLE = load_only(TrackedDataset.id, TrackedDataset.title)


async def _open_failures(db, now: datetime | None = None, limit: int = 20):
    """The last 24h's failed scrape tasks that no later run has resolved, and
    how many were left out because one did."""
    # Failed tasks in the last 24 hours (max 20) that are still failures: a
    # failure whose dataset completed a task AFTER it has been resolved by that
    # run. Listing it anyway kept the panel "full of errors" a day after a fix —
    # on 2026-10-02 all 20 rows were data.gov.il WAF failures from the morning
    # before, every one of them since archived (see the blocked-files fixes).
    from datetime import timedelta

    from sqlalchemy import exists
    from sqlalchemy.orm import aliased

    from app.models.scrape_task import ScrapeTask

    cutoff = (now or datetime.now(timezone.utc)) - timedelta(hours=24)
    later = aliased(ScrapeTask)
    resolved = exists().where(and_(
        later.tracked_dataset_id == ScrapeTask.tracked_dataset_id,
        later.status == "completed",
        later.completed_at > ScrapeTask.completed_at,
    ))
    rows = (await db.execute(
        select(ScrapeTask, TrackedDataset)
        .join(TrackedDataset, ScrapeTask.tracked_dataset_id == TrackedDataset.id)
        .where(
            ScrapeTask.status == "failed",
            ScrapeTask.completed_at >= cutoff,
            ~resolved,
        )
        .order_by(ScrapeTask.completed_at.desc())
        .options(_DS_TITLE)
        .limit(limit)
    )).all()
    resolved_count = (await db.execute(
        select(func.count()).select_from(ScrapeTask).where(
            ScrapeTask.status == "failed",
            ScrapeTask.completed_at >= cutoff,
            resolved,
        )
    )).scalar() or 0
    return rows, resolved_count


@router.get("/scrape-tasks")
@limiter.limit("60/minute")
async def list_scrape_tasks(
    request: Request,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Return current scrape queue: running tasks, pending tasks, and recent failures.

    Used by the admin Queue panel to show scrape progress and history.
    """
    from datetime import timedelta
    from app.models.scrape_task import ScrapeTask

    # All running tasks (typically 0-1 — only one worker active)
    running_result = await db.execute(
        select(ScrapeTask, TrackedDataset)
        .join(TrackedDataset, ScrapeTask.tracked_dataset_id == TrackedDataset.id)
        .where(ScrapeTask.status == "running")
        .order_by(ScrapeTask.created_at.asc())
        .options(_DS_TITLE)
    )
    running = [
        {
            "task_id": str(t.id),
            "dataset_id": str(ds.id),
            "dataset_title": ds.title,
            "priority": t.priority,
            "phase": t.phase,
            "progress": t.progress,
            "message": t.message,
            "worker_ip": t.worker_ip,
            "worker_id": t.worker_id,
            "created_at": t.created_at.isoformat() if t.created_at else None,
            # Last heartbeat (bumped by every progress report). This — not the
            # task's AGE — is what says whether a run is alive: a GovMap layer
            # with half a million features legitimately runs for hours while
            # reporting every few seconds.
            "updated_at": t.updated_at.isoformat() if t.updated_at else None,
        }
        for t, ds in running_result.all()
    ]

    # Pending tasks, in the order the worker will actually claim them:
    # priority band first, oldest-first inside a band. Matching the claim query
    # in app/api/worker.py matters — a panel that showed plain FIFO would say a
    # backfill layer is "next" when a routine poll behind it is what really
    # goes out next.
    pending_result = await db.execute(
        select(ScrapeTask, TrackedDataset)
        .join(TrackedDataset, ScrapeTask.tracked_dataset_id == TrackedDataset.id)
        .where(ScrapeTask.status == "pending")
        .order_by(ScrapeTask.priority.desc(), ScrapeTask.created_at.asc())
        .options(_DS_TITLE)
    )
    pending = [
        {
            "task_id": str(t.id),
            "dataset_id": str(ds.id),
            "dataset_title": ds.title,
            "priority": t.priority,
            "worker_ip": t.worker_ip,
            "worker_id": t.worker_id,
            "created_at": t.created_at.isoformat() if t.created_at else None,
        }
        for t, ds in pending_result.all()
    ]

    failed_rows, resolved_count = await _open_failures(db)
    # A run the operator cut short is not a scrape that failed. Split the two so
    # a closed laptop stops sitting in the same list as GeometryFetchError — see
    # PHASE_INTERRUPTED. Classified on read, so rows written before the phase
    # existed land in the right bucket too.
    from app.models.scrape_task import is_interrupted

    failed, interrupted = [], []
    for t, ds in failed_rows:
        row = {
            "task_id": str(t.id),
            "dataset_id": str(ds.id),
            "dataset_title": ds.title,
            "phase": t.phase,
            "error": t.error,
            "worker_ip": t.worker_ip,
            "worker_id": t.worker_id,
            "completed_at": t.completed_at.isoformat() if t.completed_at else None,
        }
        (interrupted if is_interrupted(t.phase, t.error) else failed).append(row)

    return {"running": running, "pending": pending,
            "failed": failed, "interrupted": interrupted,
            # Failures of the last 24h that a later successful run resolved —
            # counted, not listed.
            "failed_resolved": resolved_count}


@router.delete("/scrape-tasks/{task_id}")
@limiter.limit("30/minute")
async def cancel_scrape_task(
    request: Request,
    task_id: str,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Cancel or dismiss a scrape task.

    - Pending → deleted from queue
    - Running → marked as failed (so a new task can be queued on next poll)
    - Failed → deleted (admin clears it from the recent-failures panel)
    - Completed → 400 (nothing to do)
    """
    from app.models.scrape_task import ScrapeTask

    tid = parse_uuid(task_id, "task_id")
    result = await db.execute(select(ScrapeTask).where(ScrapeTask.id == tid))
    task = result.scalar_one_or_none()
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    if task.status == "pending":
        await db.delete(task)
        await db.commit()
        return {"status": "deleted", "was": "pending"}
    elif task.status == "running":
        task.status = "failed"
        task.phase = "cancelled"
        task.error = f"Cancelled by admin ({user.email})"
        task.completed_at = datetime.now(timezone.utc)
        await db.commit()
        return {"status": "failed", "was": "running"}
    elif task.status == "failed":
        await db.delete(task)
        await db.commit()
        return {"status": "deleted", "was": "failed"}
    else:
        raise HTTPException(status_code=400, detail=f"Cannot cancel task with status '{task.status}'")


@router.get("/workers")
@limiter.limit("60/minute")
async def list_workers(
    request: Request,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """The scraping fleet: which machines are alive, on what code, doing what.

    ``drained`` is the field to watch when updating a worker — paused AND
    holding nothing, i.e. safe to restart.
    """
    from app.services.worker_fleet import fleet

    return {"workers": await fleet(db)}


class WorkerPauseRequest(BaseModel):
    paused: bool = True


@router.put("/workers/{worker_key}/pause")
@limiter.limit("30/minute")
async def pause_worker(
    request: Request,
    worker_key: str,
    payload: WorkerPauseRequest,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Stop giving one worker new tasks — or start again.

    The task it is running right now is NOT touched: pausing takes effect the
    next time that worker asks for work. So the sequence for a code update is
    pause → wait for `drained` → restart the machine → un-pause.
    """
    from app.models.worker_node import WorkerNode

    node = await db.get(WorkerNode, worker_key)
    if not node:
        raise HTTPException(status_code=404, detail=f"worker לא מוכר: '{worker_key}'")

    node.paused = payload.paused
    node.paused_at = datetime.now(timezone.utc) if payload.paused else None
    node.paused_by = user.email if payload.paused else None
    await db.commit()
    logger.info(
        "Worker %s %s by %s", worker_key,
        "paused (no new tasks)" if payload.paused else "resumed", user.email,
    )
    return {"worker_key": worker_key, "paused": node.paused}


@router.delete("/workers/{worker_key}")
@limiter.limit("30/minute")
async def forget_worker(
    request: Request,
    worker_key: str,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Drop a machine from the fleet list (retired, renamed, one-off).

    Purely a display cleanup: if that worker polls again it re-registers on its
    next poll — and re-registers UNPAUSED, so this is not a way to un-pause a
    machine you meant to keep drained.
    """
    from app.models.worker_node import WorkerNode

    node = await db.get(WorkerNode, worker_key)
    if not node:
        raise HTTPException(status_code=404, detail=f"worker לא מוכר: '{worker_key}'")
    if node.paused:
        raise HTTPException(
            status_code=400,
            detail="ה-worker מושהה. הסרה תמחק את ההשהיה ברגע שיפנה שוב — יש לבטל את ההשהיה במפורש קודם.",
        )
    await db.delete(node)
    await db.commit()
    logger.info("Worker %s forgotten by %s", worker_key, user.email)
    return {"worker_key": worker_key, "status": "forgotten"}


@router.get("/source-limits")
@limiter.limit("60/minute")
async def list_source_limits(
    request: Request,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Load per upstream source, with the worker cap configured for each.

    The counts are the point: a cap is a decision about a source you can see
    is eating the fleet, so the panel has to show live `running` next to the
    number being set, not just the number.
    """
    from app.services.source_load import source_load

    return {"sources": await source_load(db)}


class SourceLimitRequest(BaseModel):
    # None removes the cap. 0 is a real setting — stop giving this source work.
    max_workers: int | None = None


@router.put("/source-limits/{source_key}")
@limiter.limit("30/minute")
async def set_source_limit(
    request: Request,
    source_key: str,
    payload: SourceLimitRequest,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Cap (or uncap) how many workers may scrape one source concurrently.

    Takes effect on the next claim. It does NOT stop tasks already running —
    a cap that killed live scrapes would throw away hours of work to enforce a
    number, so lowering one drains instead: the source keeps its current workers
    and is handed nothing new until it is back under the cap.
    """
    from app.models.source_limit import SourceLimit
    from app.services.source_load import source_load

    key = (source_key or "").strip()
    known = {r["source_key"] for r in await source_load(db)}
    # Sources are DERIVED from dataset columns, so a key that matches nothing is
    # a typo that would sit in the table forever capping an imaginary upstream.
    if key not in known:
        raise HTTPException(
            status_code=404,
            detail=f"מקור לא מוכר: '{key}'. המקורות הקיימים: {', '.join(sorted(known))}",
        )

    existing = await db.get(SourceLimit, key)
    if payload.max_workers is None:
        if existing:
            await db.delete(existing)
            await db.commit()
        logger.info("Source limit cleared for %s by %s", key, user.email)
        return {"source_key": key, "max_workers": None}

    if payload.max_workers < 0 or payload.max_workers > 99:
        raise HTTPException(status_code=400, detail="max_workers חייב להיות בין 0 ל-99")

    if existing:
        existing.max_workers = payload.max_workers
        existing.updated_by = user.email
    else:
        db.add(SourceLimit(
            source_key=key, max_workers=payload.max_workers, updated_by=user.email,
        ))
    await db.commit()
    logger.info("Source limit for %s set to %d by %s", key, payload.max_workers, user.email)
    return {"source_key": key, "max_workers": payload.max_workers}


class PromoteTaskRequest(BaseModel):
    # False restores the task to the routine band — an "undo" for a promotion
    # made in error, which matters because promoting a heavy layer can hold a
    # worker for over an hour once it is claimed.
    promote: bool = True


@router.post("/scrape-tasks/{task_id}/promote")
@limiter.limit("30/minute")
async def promote_scrape_task(
    request: Request,
    task_id: str,
    payload: PromoteTaskRequest | None = None,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Move one pending task to the head of the scrape queue (or back).

    The queue is drained by band, then oldest-first (app/api/worker.py
    ``next_pending_task_q``), so jumping the queue is a band change and nothing
    more: PRIORITY_PROMOTED, which only this endpoint ever writes.

    Two things this deliberately does NOT do, both reported back so the panel
    can say them out loud rather than let the admin infer a lie from a green
    toast:

    * It cannot preempt a RUNNING task — hence the 400 on one. Under load every
      worker may be mid-scrape, and the promoted task waits for a free one just
      like everything else; ``running`` in the response is how many it's behind.
    * It does not make the task *unique*ly first — ``ahead`` counts the pending
      tasks that still outrank it (other promotions), which is 0 for the common
      case of promoting a single row.
    """
    from app.models.scrape_task import PRIORITY_PROMOTED, PRIORITY_ROUTINE, ScrapeTask

    promote = payload.promote if payload else True
    tid = parse_uuid(task_id, "task_id")
    result = await db.execute(select(ScrapeTask).where(ScrapeTask.id == tid))
    task = result.scalar_one_or_none()
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    if task.status != "pending":
        raise HTTPException(
            status_code=400,
            detail=(
                "רק משימה שממתינה בתור אפשר להעלות לראש התור — "
                f"המשימה הזו בסטטוס '{task.status}'"
            ),
        )

    task.priority = PRIORITY_PROMOTED if promote else PRIORITY_ROUTINE
    await db.commit()
    logger.info(
        "Scrape task %s %s by %s (priority=%d)",
        tid, "promoted to head of queue" if promote else "restored to routine band",
        user.email, task.priority,
    )

    # Where it actually lands, in the worker's own claim order — the same
    # (priority DESC, created_at ASC) comparison, expressed as a count.
    ahead = await db.scalar(
        select(func.count())
        .select_from(ScrapeTask)
        .where(
            ScrapeTask.status == "pending",
            ScrapeTask.id != task.id,
            or_(
                ScrapeTask.priority > task.priority,
                and_(
                    ScrapeTask.priority == task.priority,
                    ScrapeTask.created_at < task.created_at,
                ),
            ),
        )
    )
    running = await db.scalar(
        select(func.count()).select_from(ScrapeTask).where(ScrapeTask.status == "running")
    )
    return {
        "status": "promoted" if promote else "restored",
        "priority": task.priority,
        "ahead": ahead or 0,
        "running": running or 0,
    }


@router.get("/datasets/{dataset_id}/scrape-tasks")
@limiter.limit("30/minute")
async def all_scrape_tasks_for_dataset(
    request: Request,
    dataset_id: str,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """All ScrapeTask rows for one dataset, every status, no time filter.

    Diagnostic for the symptom "I clicked 'דגום' and the response is OK but
    nothing shows in the queue panel" — the queue panel filters by
    status='pending'/'running'/failed-in-last-24h with an INNER JOIN to
    TrackedDataset; a row with a weird status, a NULL tracked_dataset_id,
    or just one created hours ago and short-circuiting _create_scrape_task
    will be invisible there but blocks new task creation. This endpoint
    cuts past all of that and shows the raw truth.
    """
    from app.models.scrape_task import ScrapeTask

    ds_uid = parse_uuid(dataset_id, "dataset_id")
    result = await db.execute(
        select(ScrapeTask)
        .where(ScrapeTask.tracked_dataset_id == ds_uid)
        .order_by(ScrapeTask.created_at.desc())
    )
    tasks = result.scalars().all()
    return {
        "dataset_id": dataset_id,
        "total": len(tasks),
        "tasks": [
            {
                "task_id": str(t.id),
                "status": t.status,
                "phase": t.phase,
                "message": t.message,
                "error": t.error,
                "progress": t.progress,
                "worker_ip": t.worker_ip,
                "worker_id": t.worker_id,
                "created_at": t.created_at.isoformat() if t.created_at else None,
                "updated_at": t.updated_at.isoformat() if t.updated_at else None,
                "completed_at": t.completed_at.isoformat() if t.completed_at else None,
            }
            for t in tasks
        ],
    }


# ---------------------------------------------------------------------------
# GovMap full-coverage rollout (throttled — 2 layers/day, morning + evening)
# ---------------------------------------------------------------------------

@router.post("/govmap-coverage/populate")
@limiter.limit("6/minute")
async def govmap_coverage_populate(
    request: Request,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Fetch GovMap's layer catalog and upsert the coverage inventory. Safe to
    re-run (idempotent). The twice-daily scheduler then walks this inventory."""
    from app.services.govmap_coverage import populate_from_catalog
    return await populate_from_catalog(db)


@router.get("/govmap-coverage/status")
@limiter.limit("60/minute")
async def govmap_coverage_status_ep(
    request: Request,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Rollout progress: total layers, how many have ever been triggered, etc."""
    from app.services.govmap_coverage import coverage_status
    return await coverage_status(db)


@router.post("/govmap-coverage/scrape-next")
@limiter.limit("6/minute")
async def govmap_coverage_scrape_next(
    request: Request,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Manually run one coverage tick now (same logic as the scheduled job:
    skips if the worker is busy, else scrapes the next layer). For testing /
    kicking off the rollout without waiting for the next 08:00/20:00 tick."""
    from app.services.govmap_coverage import scrape_next_layer
    return await scrape_next_layer()


@router.get("/catalog-watch")
@limiter.limit("60/minute")
async def catalog_watch_status(
    request: Request,
    user: User = Depends(get_admin_user),
):
    """The newest daily catalog-watch summary (new GovMap layers, republished
    layers, data.gov.il datasets/resources added). Null until the first run."""
    from app.services import catalog_watch
    return {"last_result": catalog_watch.last_result,
            "last_blocked_retry": catalog_watch.last_retry_result}


@router.post("/catalog-watch/run-once")
@limiter.limit("3/minute")
async def catalog_watch_run_once(
    request: Request,
    user: User = Depends(get_admin_user),
):
    """Run the daily catalog watch now, even if CATALOG_WATCH_ENABLED is off."""
    from app.services.catalog_watch import run_catalog_watch
    return await run_catalog_watch(force=True)


@router.get("/discovery/coverage")
@limiter.limit("6/minute")
async def discovery_coverage(
    request: Request,
    user: User = Depends(get_admin_user),
):
    """Live data.gov.il catalog-coverage map: how many datasets exist, how many
    are already tracked here, and a sample of untracked slugs. Computed on the
    fly (no persistence) — a fresh package_list each call, so rate-limited."""
    from app.services.auto_discovery import coverage_summary
    return await coverage_summary()


@router.post("/discovery/run-once")
@limiter.limit("3/minute")
async def discovery_run_once(
    request: Request,
    user: User = Depends(get_admin_user),
):
    """Run one auto-discovery pass NOW (map the catalog + onboard one random
    untracked dataset), regardless of the 6-hourly schedule. Returns the
    onboarded dataset summary, or {"onboarded": null} when nothing was added.
    Ignores AUTO_DISCOVER_ENABLED so an admin can trigger it manually even
    while the scheduled job is off."""
    from app.services import auto_discovery
    result = await auto_discovery.discover_and_onboard_one(force=True)
    return {"onboarded": result}


_dataset_sizes_cache: dict = {"at": 0.0, "payload": None}

# Sizes of R2 objects already HEADed by an earlier refresh, keyed by the full
# "r2:<key>" mapping value.
#
# The per-run cost of _compute_dataset_sizes was dominated by these HEADs, not
# by the package_show calls: every run sized EVERY object of EVERY version of
# every active dataset again (~10,800 versions catalog-wide, several objects
# each), four at a time. On 2026-10-31 that pushed a run past its own 20-minute
# interval and APScheduler skipped the next tick 7 times in 15 hours
# ("maximum number of running instances reached").
#
# Caching is safe because an R2 object's size cannot change under its key:
# storage_client.build_key mints a fresh random component for every upload, so
# a new file is always a new key and an existing key is never rewritten with
# different content (a "rename" is a copy to a new key). Only a definite size
# is cached — a HEAD that failed or found nothing (None) is retried next run,
# so a transient R2 error does not freeze a 0 into the admin page.
#
# Bounded: after each run the cache is narrowed to the values that run saw, so
# deleted versions and deactivated datasets fall out instead of accumulating
# for the life of the process. A few MB at most on today's catalog, against a
# saving of every HEAD but the new objects' on each tick.
_r2_object_size_cache: dict[str, int] = {}


async def _compute_dataset_sizes(db: AsyncSession) -> dict:
    """Do the actual odata fan-out + size aggregation. Pulled out of the
    route so it can run in a detached background task on a stale-cache hit
    (see dataset_sizes) without holding up the request that triggered it."""
    import asyncio

    from app.models.version_index import VersionIndex

    # All active datasets we'll size up. Same committee-singles exclusion as
    # list_tracked/list_scheduled_jobs — sizing ~2,900 auto-generated
    # per-committee-meeting mirrors on top of everything else this job does
    # (a package_show per dataset, plus a full version_index scan below) is
    # unnecessary load even though this now only runs on its own hourly
    # schedule rather than per admin page load.
    ds_result = await db.execute(
        select(TrackedDataset).where(
            TrackedDataset.is_active.is_(True),
            TrackedDataset.status == "active",
            TrackedDataset.ckan_name.notlike("knesset-committee-single-%"),
        )
    )
    datasets = ds_result.scalars().all()

    # Per-dataset version rows (single query, group in Python).
    #
    # Columns, not ORM entities, and joined to the same dataset predicate as
    # above. This used to be `select(VersionIndex)` over the whole table: it
    # hydrated every one of ~15,600 rows into a mapped instance — each with
    # its own instance state, held in the session identity map — including
    # the rows of the ~2,900 committee singles and the inactive datasets
    # that the loop below never looks up. Measured against production, that
    # read alone cost +94MB RSS every time this job ticked, and the dyno
    # never gave it all back: the 20-minute cadence ratcheted the floor up
    # until a routine NEON push (~100MB) tipped a 512MB instance into OOM.
    #
    # change_summary is reduced to its "type" key in SQL because that is the
    # only key read here; the rest of that JSONB (~6MB catalog-wide) was
    # being parsed into Python dicts and thrown away. resource_mappings is
    # still needed whole — the totals below sum over its values.
    v_result = await db.execute(
        select(
            VersionIndex.id,
            VersionIndex.tracked_dataset_id,
            VersionIndex.version_number,
            VersionIndex.resource_mappings,
            VersionIndex.change_summary["type"].astext.label("v_type"),
        )
        .join(TrackedDataset, TrackedDataset.id == VersionIndex.tracked_dataset_id)
        .where(
            TrackedDataset.is_active.is_(True),
            TrackedDataset.status == "active",
            TrackedDataset.ckan_name.notlike("knesset-committee-single-%"),
        )
        .order_by(VersionIndex.version_number.asc())
    )
    versions_by_ds: dict[str, list] = {}
    for v in v_result.all():
        versions_by_ds.setdefault(str(v.tracked_dataset_id), []).append(v)

    # Both reads are done; nothing below touches the session again. Give the
    # connection back before the fan-out: it awaits odata and R2 for minutes,
    # and a session holds its connection, idle in transaction, until it ends.
    # Behind a transaction-mode pooler (xhostd, 2026-10-05) that one held
    # transaction was one of the write role's five server slots for the whole
    # wait, and this job alone could take the pooler down for every request.
    from app.database import release_connection
    await release_connection(db)

    # Capped low (not 10) — this fan-out shares a 512MB dyno with scheduled
    # poll jobs; too much concurrency here was a contributor to OOM crashes.
    sem = asyncio.Semaphore(4)

    async def _fetch_resource_sizes(ds: TrackedDataset) -> dict[str, int]:
        sizes: dict[str, int] = {}
        if ds.odata_dataset_id:
            async with sem:
                try:
                    pkg = await odata_client.package_show(ds.odata_dataset_id)
                    sizes.update({
                        r["id"]: int(r.get("size") or 0)
                        for r in (pkg.get("resources") or [])
                        if r.get("id")
                    })
                except Exception as e:
                    logger.warning("package_show failed for %s: %s", ds.ckan_name, e)
        # R2 backend: size objects via HEAD. Keyed by the FULL mapping value
        # ("r2:<key>") so the per-version sum below works unchanged. Fail-open
        # (missing → 0). Bounded: a version has a handful of objects.
        if storage_client.is_configured():
            r2_values: set[str] = set()
            for v in versions_by_ds.get(str(ds.id), []):
                for val in (v.resource_mappings or {}).values():
                    if storage_lib.is_storage_value(val):
                        r2_values.add(val)
                    elif isinstance(val, list):
                        r2_values.update(x for x in val if storage_lib.is_storage_value(x))
            seen_r2_values.update(r2_values)
            unknown = []
            for val in r2_values:
                cached = _r2_object_size_cache.get(val)
                if cached is None:
                    unknown.append(val)
                else:
                    sizes[val] = cached
            if unknown:
                async with sem:
                    for val in unknown:
                        try:
                            size = await storage_client.object_size(val)
                        except Exception:
                            size = None
                        if size is not None:
                            _r2_object_size_cache[val] = int(size)
                        sizes[val] = int(size or 0)
        return sizes

    seen_r2_values: set[str] = set()

    rid_size_lists = await asyncio.gather(
        *[_fetch_resource_sizes(ds) for ds in datasets],
        return_exceptions=False,
    )
    # Drop what this run no longer references (see _r2_object_size_cache).
    # Only after a run that actually sized R2: with storage unconfigured
    # nothing was seen, and that says nothing about which objects still exist.
    if seen_r2_values:
        for stale in set(_r2_object_size_cache) - seen_r2_values:
            _r2_object_size_cache.pop(stale, None)

    out_datasets = []
    for ds, rid_to_size in zip(datasets, rid_size_lists):
        ds_total = sum(rid_to_size.values())
        ds_versions: list[dict] = []
        latest_type: str | None = None
        latest_v_num = -1
        for v in versions_by_ds.get(str(ds.id), []):
            mappings = v.resource_mappings or {}
            seen: set[str] = set()
            v_total = 0
            for val in mappings.values():
                if isinstance(val, str):
                    if val and val not in seen:
                        seen.add(val)
                        v_total += rid_to_size.get(val, 0)
                elif isinstance(val, list):
                    for rid in val:
                        if isinstance(rid, str) and rid and rid not in seen:
                            seen.add(rid)
                            v_total += rid_to_size.get(rid, 0)
            v_type = v.v_type  # change_summary->>'type', projected in SQL above
            ds_versions.append({
                "version_id": str(v.id),
                "version_number": v.version_number,
                "total_bytes": v_total,
                "type": v_type,
            })
            if v.version_number > latest_v_num:
                latest_v_num = v.version_number
                latest_type = v_type
        # Suggest the delta-archive flow when a dataset is being stored
        # only as metadata-stubs (the >50k-row path) AND the operator
        # hasn't already opted in via storage_mode/append_key. This is
        # the visible signal that "this dataset deserves real archiving".
        suggest_delta = (
            latest_type == "large_dataset"
            and (ds.storage_mode != "append_only"
                 or not ((ds.scraper_config or {}).get("append_key")))
        )
        out_datasets.append({
            "dataset_id": str(ds.id),
            "title": ds.title,
            "total_bytes": ds_total,
            "version_count": len(ds_versions),
            "versions": ds_versions,
            "latest_version_type": latest_type,
            "suggest_delta_archive": suggest_delta,
        })

    return {"datasets": out_datasets}


async def refresh_dataset_sizes_job() -> None:
    """Scheduled job (see app/worker/scheduler.py) that recomputes the
    dataset-sizes cache on a fixed cadence, independent of admin traffic.

    This used to be triggered from the /dataset-sizes route itself on a
    stale-cache hit (fire-and-forget asyncio.create_task per request). That
    still let the odata package_show fan-out land at an unpredictable moment
    — e.g. right when other memory-heavy work (a worker streaming a large
    dataset, other scheduled jobs) was already running — and contributed to
    a 512MB-dyno OOM crash even with concurrency capped. Running it as its
    own APScheduler job (max_instances=1, like every other periodic job
    here) makes it happen once, on a known cadence, never overlapping
    itself and never piggybacking on a page load.
    """
    import time

    from app.database import async_session
    from app.services import heap

    async with async_session() as db:
        try:
            payload = await _compute_dataset_sizes(db)
            _dataset_sizes_cache["payload"] = payload
            _dataset_sizes_cache["at"] = time.time()
        except Exception:
            logger.exception("Scheduled dataset-sizes refresh failed")

    # Still the largest transient allocation this process makes on a timer,
    # even at half its former size, so hand the pages back immediately
    # rather than waiting up to five minutes for the periodic trim. This is
    # the burst that takes RSS from ~185MB to ~330MB within 90 seconds of
    # boot; without a trim, that peak is simply where the floor stays.
    heap.trim_and_log("dataset-sizes refresh")


@router.get("/dataset-sizes")
@limiter.limit("30/minute")
async def dataset_sizes(
    request: Request,
    summary: bool = False,
    user: User = Depends(get_admin_user),
):
    """Resource sizes per active dataset, plus per-version breakdown.

    Used by the admin UI's Datasets tab to surface "this dataset's mirror
    is now 4.2 GB across 7 versions" at a glance, and by the VersionsPage
    (admin only) to show "this version: 312 MB".

    Pure cache read — NEVER computes here. The odata package_show fan-out
    (one call per active dataset) runs only from the scheduled
    refresh_dataset_sizes_job (app/worker/scheduler.py), on its own
    cadence. This endpoint used to fan out inline (first synchronously,
    later via a fire-and-forget background task on a stale hit) — either
    way that let the fan-out land at an unpredictable moment driven by
    admin traffic, which coincided with other memory-heavy activity
    (worker streams, other scheduled jobs) and helped tip a 512MB dyno
    into OOM. Returns an empty list on a cold boot before the job's first
    tick has run yet, rather than block the page.

    ``summary=1`` drops the per-version breakdown, which is ~10,800 entries
    catalog-wide (~1MB). The admin datasets tab only shows the per-dataset
    total, so it asks for the summary; the VersionsPage needs the breakdown.
    """
    payload = _dataset_sizes_cache["payload"] or {"datasets": []}
    if summary:
        return {
            "datasets": [
                {k: v for k, v in d.items() if k != "versions"}
                for d in payload.get("datasets", [])
            ]
        }
    return payload


@router.get("/scheduled-jobs")
@limiter.limit("60/minute")
async def list_scheduled_jobs(
    request: Request,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Return the live in-memory APScheduler job state joined with dataset
    metadata. Used by the admin UI's "תזמון משימות" section to confirm
    which datasets are actually scheduled, when their next poll fires,
    and how long ago they were last polled.

    APScheduler is the source of truth for `next_run_at` (its trigger
    state is what actually decides when poll_dataset fires). The DB is
    the source of truth for `last_polled_at` and the dataset's
    configured interval. We join the two so the admin sees, at a
    glance, every active dataset and any drift between its configured
    cadence and its actual schedule.
    """
    # Pull DB rows for active datasets. Excludes the ~2,900 auto-generated
    # one-per-Knesset-committee-meeting rows (see the same exclusion in
    # app/api/datasets.py list_tracked) — they dwarf the rest of the catalog
    # and this endpoint is polled every 5s while the admin Datasets tab is
    # open, so scanning+serializing all of them repeatedly was a major
    # contributor to the 512MB-dyno OOM crashes.
    db_result = await db.execute(
        select(TrackedDataset)
        .where(
            TrackedDataset.is_active.is_(True),
            TrackedDataset.status == "active",
            TrackedDataset.ckan_name.notlike("knesset-committee-single-%"),
        )
        .order_by(TrackedDataset.title.asc())
        .options(load_only(TrackedDataset.id, TrackedDataset.title,
                           TrackedDataset.source_type, TrackedDataset.poll_interval,
                           TrackedDataset.last_polled_at))
    )
    datasets = db_result.scalars().all()
    by_id: dict[str, TrackedDataset] = {str(d.id): d for d in datasets}

    # Pull APScheduler's view of pending fires
    job_next: dict[str, datetime] = {}
    if scheduler.running:
        for job in scheduler.get_jobs():
            jid = (job.id or "")
            if jid.startswith("poll_"):
                ds_id = jid[len("poll_"):]
                if job.next_run_time:
                    job_next[ds_id] = job.next_run_time

    now = datetime.now(timezone.utc)
    rows = []
    for ds_id, ds in by_id.items():
        next_run = job_next.get(ds_id)
        seconds_until = (
            int((next_run - now).total_seconds()) if next_run else None
        )
        rows.append({
            "dataset_id": ds_id,
            "title": ds.title,
            "source_type": ds.source_type,
            "poll_interval": ds.poll_interval,
            "last_polled_at": ds.last_polled_at.isoformat() if ds.last_polled_at else None,
            "next_run_at": next_run.isoformat() if next_run else None,
            "seconds_until_next_run": seconds_until,
            "scheduled": ds_id in job_next,
        })

    # Datasets with a job but no DB row would be orphans — surface them
    # so the operator can clean them up.
    orphans = [
        {"job_id": f"poll_{ds_id}", "next_run_at": dt.isoformat()}
        for ds_id, dt in job_next.items() if ds_id not in by_id
    ]

    rows.sort(key=lambda r: (
        r["seconds_until_next_run"] if r["seconds_until_next_run"] is not None else 10**12
    ))
    return {
        "scheduler_running": scheduler.running,
        "now": now.isoformat(),
        "jobs": rows,
        "orphan_jobs": orphans,
    }


# ---------------------------------------------------------------------------
# Datastore-push queue admin
# ---------------------------------------------------------------------------
#
# The durable queue that replaced FastAPI's BackgroundTasks for the
# datastore ingest step (see app/worker/datastore_push_runner.py).
# Two endpoints:
#   GET  /api/admin/datastore-jobs            — list recent jobs
#   POST /api/admin/datastore-jobs/{id}/retry — flip failed → pending

class DatastorePushJobOut(BaseModel):
    id: str
    tracked_dataset_id: str | None
    tracked_dataset_title: str | None
    resource_id: str
    csv_path: str
    csv_is_gzipped_in_source: bool
    status: str
    attempts: int
    rows_pushed: int
    total_rows: int | None
    error: str | None
    created_at: str
    started_at: str | None
    completed_at: str | None
    updated_at: str


@router.get("/datastore-jobs", response_model=list[DatastorePushJobOut])
@limiter.limit("60/minute")
async def list_datastore_jobs(
    request: Request,
    status: str | None = None,
    limit: int = 100,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Recent datastore push jobs, newest first.

    Optional ``?status=pending|running|success|failed`` filter for the
    "show me only the broken ones" view.
    """
    from app.models.datastore_push_job import DatastorePushJob

    q = select(DatastorePushJob).order_by(DatastorePushJob.created_at.desc())
    if status:
        q = q.where(DatastorePushJob.status == status)
    q = q.limit(min(limit, 500))
    rows = (await db.execute(q)).scalars().all()

    # Resolve dataset titles in one extra query so the admin UI can
    # show "which dataset is this push for" without N+1 round-trips.
    ds_ids = {r.tracked_dataset_id for r in rows if r.tracked_dataset_id}
    ds_titles: dict = {}
    if ds_ids:
        ds_rows = (
            await db.execute(
                select(TrackedDataset.id, TrackedDataset.title).where(
                    TrackedDataset.id.in_(ds_ids)
                )
            )
        ).all()
        ds_titles = {str(r.id): r.title for r in ds_rows}

    return [
        DatastorePushJobOut(
            id=str(r.id),
            tracked_dataset_id=str(r.tracked_dataset_id) if r.tracked_dataset_id else None,
            tracked_dataset_title=ds_titles.get(str(r.tracked_dataset_id)) if r.tracked_dataset_id else None,
            resource_id=r.resource_id,
            csv_path=r.csv_path,
            csv_is_gzipped_in_source=r.csv_is_gzipped_in_source,
            status=r.status,
            attempts=r.attempts,
            rows_pushed=r.rows_pushed,
            total_rows=r.total_rows,
            error=r.error,
            created_at=r.created_at.isoformat() if r.created_at else "",
            started_at=r.started_at.isoformat() if r.started_at else None,
            completed_at=r.completed_at.isoformat() if r.completed_at else None,
            updated_at=r.updated_at.isoformat() if r.updated_at else "",
        )
        for r in rows
    ]


@router.post("/datastore-jobs/{job_id}/retry")
@limiter.limit("30/minute")
async def retry_datastore_job(
    request: Request,
    job_id: str,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Flip a failed job back to ``pending`` so the runner re-attempts.

    Resets ``attempts`` to 0 — otherwise a job that already burned
    through MAX_ATTEMPTS would be skipped by the runner. Keeps the
    previous error in the column for audit (cleared once the new run
    succeeds; overwritten if it fails again).
    """
    from app.models.datastore_push_job import DatastorePushJob

    try:
        jid = uuid.UUID(job_id)
    except ValueError:
        raise HTTPException(status_code=400, detail="invalid job id")
    job = (
        await db.execute(
            select(DatastorePushJob).where(DatastorePushJob.id == jid)
        )
    ).scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="job not found")
    if job.status not in ("failed", "success"):
        # Already pending or running — no-op.
        return {"status": job.status, "id": str(job.id)}
    job.status = "pending"
    job.attempts = 0
    job.started_at = None
    job.completed_at = None
    job.updated_at = datetime.now(timezone.utc)
    await db.commit()
    logger.info("Admin %s retried datastore push job %s", user.email, job.id)
    return {"status": "pending", "id": str(job.id)}


# ---------------------------------------------------------------------------
# OVER full-version coverage audit (requirement: every dataset must hold at
# least one full version archived on OVER, not just a request with no data).
# ---------------------------------------------------------------------------

class CoverageDataset(BaseModel):
    id: str
    title: str
    source_type: str
    storage_target: str
    version_count: int
    reason: str  # why it's listed (no_version | local_only)


class CoverageReport(BaseModel):
    total_active: int
    covered: int
    missing: list[CoverageDataset]       # active, on-OVER, but 0 versions
    local_only: list[CoverageDataset]    # intentionally not on OVER (local plan)


async def _coverage_scan(db: AsyncSession) -> CoverageReport:
    """Classify every active dataset by whether it has ≥1 version on OVER.

    'On OVER' = any storage plan except 'local' (local keeps files on the
    worker only). A dataset with 0 versions and a non-local plan is a real
    gap. Local-plan datasets are reported separately (off-OVER by design),
    not as gaps.
    """
    from sqlalchemy import func
    from app.models.version_index import VersionIndex

    rows = (await db.execute(
        select(TrackedDataset, func.count(VersionIndex.id))
        .outerjoin(VersionIndex, VersionIndex.tracked_dataset_id == TrackedDataset.id)
        .where(TrackedDataset.is_active.is_(True), TrackedDataset.status == "active")
        .group_by(TrackedDataset.id)
    )).all()

    missing: list[CoverageDataset] = []
    local_only: list[CoverageDataset] = []
    covered = 0
    for ds, vcount in rows:
        plan = storage_target_of(ds.scraper_config)
        brief = CoverageDataset(
            id=str(ds.id),
            title=ds.title,
            source_type=ds.source_type or "ckan",
            storage_target=plan,
            version_count=int(vcount or 0),
            reason="",
        )
        if plan == "local":
            brief.reason = "local_only"
            local_only.append(brief)
        elif (vcount or 0) == 0:
            brief.reason = "no_version"
            missing.append(brief)
        else:
            covered += 1
    return CoverageReport(
        total_active=len(rows),
        covered=covered,
        missing=missing,
        local_only=local_only,
    )


@router.get("/over-coverage", response_model=CoverageReport)
@limiter.limit("30/minute")
async def over_coverage(
    request: Request,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Report which active datasets still lack a full version archived on OVER."""
    return await _coverage_scan(db)


@router.post("/over-coverage/fix", response_model=CoverageReport)
@limiter.limit("10/minute")
async def over_coverage_fix(
    request: Request,
    background_tasks: BackgroundTasks,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Force a full snapshot for every active on-OVER dataset that has 0
    versions. Mirrors the per-dataset force_repoll + poll: nulls last_modified
    (so the unchanged-metadata guard is bypassed) and enqueues a poll, which
    creates a scrape task for scraper/govmap or runs the CKAN snapshot inline.
    Returns the coverage report AS OF BEFORE triggering (so the caller sees
    exactly what was kicked off)."""
    report = await _coverage_scan(db)
    if not report.missing:
        return report

    from app.worker.poll_job import poll_dataset

    ids = [m.id for m in report.missing]
    for did in ids:
        ds = (await db.execute(
            select(TrackedDataset).where(TrackedDataset.id == uuid.UUID(did))
        )).scalar_one_or_none()
        if ds:
            ds.last_modified = None   # force re-snapshot (bypass no-change guard)
            ds.last_error = None
    await db.commit()
    for did in ids:
        background_tasks.add_task(poll_dataset, did)
    logger.info(
        "Admin %s triggered full-snapshot for %d uncovered datasets: %s",
        user.email, len(ids), ", ".join(i[:8] for i in ids),
    )
    return report


# ---------------------------------------------------------------------------
# Paginated + searchable active-dataset list for the admin "מאגרים פעילים" tab.
#
# The tab used to render the WHOLE catalog from the public GET /api/datasets:
# ~1,100 active datasets in one 1MB response, each one a card carrying an
# organization <select> (164 options), a tag picker and four more controls —
# hundreds of thousands of DOM nodes on every admin page load. This endpoint
# does the filtering and slicing in SQL so the tab fetches one page at a time.
# ---------------------------------------------------------------------------

class AdminDatasetsPage(BaseModel):
    items: list[DatasetResponse]
    total: int
    limit: int
    offset: int


# Free-text tokens that should match a storage plan, so a single search box can
# serve "לפי מילים בשם המאגר, תגיות, ארגון או אופן שמירה". Values are the
# unified storage targets (see VALID_STORAGE_TARGETS in app/api/datasets.py).
_STORAGE_TARGET_KEYWORDS: dict[str, tuple[str, ...]] = {
    "local": ("local", "מקומי", "מקומית"),
    "r2": ("r2",),
    "neon": ("neon", "ניאון"),
    "odata": ("odata", "אודטה"),
}
# ...and the two storage MODES (the "אופן שמירה" selector proper).
_STORAGE_MODE_KEYWORDS: dict[str, tuple[str, ...]] = {
    "append_only": ("append", "תוספת", "אפנד"),
    "full_snapshot": ("full_snapshot", "snapshot", "מלאה", "מלא"),
}


def _txt(value: str):
    """A string constant Postgres can type on sight.

    asyncpg sends every bound value as an untyped parameter and lets Postgres
    infer what it is. Compared against a column that always works. But these
    constants are also SELECTed and GROUPed BY — the facet counts read the
    derived storage plan as a column — and there Postgres has nothing to infer
    from: ``SELECT CASE WHEN … THEN $1 END … GROUP BY …`` fails outright with
    "could not determine data type of parameter". The cast supplies the type
    that the position doesn't.

    Invisible on SQLite, which types parameters from the value it was handed —
    which is why the unit tests passed while production 500'd.
    """
    from sqlalchemy import String, cast, literal

    return cast(literal(value, String), String)


def _storage_target_expr():
    """SQL twin of ``storage_target_of`` — the derived storage plan as a column.

    Keep in lockstep with app/api/datasets.py: the plan is encoded across three
    scraper_config keys (upload_mode / storage_backend / archive_neon) and falls
    back to the global STORAGE_BACKEND default when nothing is pinned.
    """
    from sqlalchemy import String, case, cast, func

    sc = TrackedDataset.scraper_config
    backend = func.coalesce(sc["storage_backend"].astext, _txt(settings.storage_backend))
    # Postgres renders a JSON true as the text 'true'; SQLite (the unit-test DB)
    # yields the integer 1, which never compares equal to a string there — cast
    # first and accept both spellings so the expression is dialect-portable.
    archive_neon = func.lower(cast(sc["archive_neon"].astext, String))
    parquet_only = func.lower(cast(sc["parquet_only"].astext, String))
    return case(
        (sc["upload_mode"].astext == "local_only", _txt("local")),
        (backend == "neon", _txt("neon")),
        (parquet_only.in_(("true", "1")), backend),
        (archive_neon.in_(("true", "1")), backend + _txt("+neon")),
        else_=backend,
    )


def _admin_dataset_conds(
    *,
    q: str | None = None,
    storage: str | None = None,
    mode: str | None = None,
    source: str | None = None,
    source_type: str | None = None,
    source_gone: str | None = None,
    import_warning: str | None = None,
    problem: str | None = None,
    skip: str | None = None,
) -> list:
    """WHERE clauses for the admin datasets tab — the ONE definition of what
    each filter means, shared by the list and by the facet counts.

    ``skip`` lifts a single dimension ("source", "storage", "mode",
    "source_gone", "import_warning"). That is what makes the counts next to
    each option honest: a facet must be counted with its OWN filter removed,
    otherwise picking "GOVMAP" would report every other source as 0 and the
    dropdown would collapse to whatever is already selected.
    """
    from sqlalchemy import exists, or_

    from app.models.tag import Tag, dataset_tags
    from app.services.source_load import source_filter

    storage_expr = _storage_target_expr()

    conds = [
        # 'hidden' is unpublished, NOT untracked: it must stay administrable,
        # which is the difference between this and the public list's
        # `status IN (active, pending)`.
        TrackedDataset.status.in_(("active", "hidden")),
        # Same exclusion as the public list: ~2,900 auto-generated
        # one-per-committee-meeting rows are bulk-managed, not individually
        # administered, and would drown the tab.
        TrackedDataset.ckan_name.notlike("knesset-committee-single-%"),
    ]
    # `source` is the UPSTREAM SITE (govmap / munidata / mankal / …), derived
    # from the ckan_id prefix exactly as the worker's load control derives it.
    # `source_type` is the coarse engine kind (ckan / scraper / govmap / cbs)
    # and is kept only so an old bookmarked URL still resolves: on its own it
    # buries ~20 distinct sites under one "scraper" option.
    if source and skip != "source":
        conds.append(source_filter(source.strip()))
    if source_type and skip != "source":
        conds.append(TrackedDataset.source_type == source_type)
    if import_warning and skip != "import_warning":
        w = import_warning.strip().lower()
        if w in ("only", "1", "true", "yes"):
            conds.append(TrackedDataset.import_warning.isnot(None))
        elif w in ("exclude", "0", "false", "no"):
            conds.append(TrackedDataset.import_warning.is_(None))
    if problem and skip != "problem":
        w = problem.strip().lower()
        if w in ("only", "1", "true", "yes"):
            conds.append(run_problems.open_problem())
        elif w in ("exclude", "0", "false", "no"):
            conds.append(~run_problems.open_problem())
    if source_gone and skip != "source_gone":
        g = source_gone.strip().lower()
        if g in ("only", "1", "true", "yes"):
            conds.append(TrackedDataset.source_gone_at.isnot(None))
        elif g in ("exclude", "0", "false", "no"):
            conds.append(TrackedDataset.source_gone_at.is_(None))
    if mode and skip != "mode":
        conds.append(_storage_mode_expr() == mode.strip())
    if storage and skip != "storage":
        # "r2+neon" typed into a URL arrives as "r2 neon" — a bare "+" in a
        # query string IS a space. No storage target contains one, so reading a
        # space as the "+" it must have been costs nothing and stops a
        # hand-written /admin?storage=r2+neon from silently matching zero rows.
        s = storage.strip().replace(" ", "+")
        # A storage MODE sent on the `storage` param (how the old single
        # dropdown spoke) still works — modes and targets share no values.
        if s in ("append_only", "full_snapshot"):
            if skip != "mode":
                conds.append(_storage_mode_expr() == s)
        else:
            conds.append(storage_expr == s)
    if q and q.strip():
        term = q.strip()
        like = f"%{term}%"
        lowered = term.lower()
        matches = [
            TrackedDataset.title.ilike(like),
            TrackedDataset.ckan_name.ilike(like),
            TrackedDataset.organization.ilike(like),
            Organization.title.ilike(like),
            # Tags: EXISTS, not a join — a dataset with 3 matching tags must
            # still be ONE row (and must not skew the total count).
            exists(
                select(1)
                .select_from(dataset_tags)
                .join(Tag, Tag.id == dataset_tags.c.tag_id)
                .where(
                    dataset_tags.c.dataset_id == TrackedDataset.id,
                    Tag.name.ilike(like),
                )
            ),
        ]
        targets = [
            t for t, words in _STORAGE_TARGET_KEYWORDS.items()
            if any(w in lowered for w in words)
        ]
        if targets:
            # "neon" must also match the r2+neon / odata+neon combos.
            matches.append(or_(*[storage_expr.like(f"%{t}%") for t in targets]))
        modes = [
            m for m, words in _STORAGE_MODE_KEYWORDS.items()
            if any(w in lowered for w in words)
        ]
        if modes:
            matches.append(_storage_mode_expr().in_(modes))
        conds.append(or_(*matches))
    return conds


def _storage_mode_expr():
    """``storage_mode``, with a NULL reading as the column's own default.

    Rows created before the column existed can still carry NULL, and a NULL
    silently drops out of both ``== 'full_snapshot'`` and a GROUP BY facet —
    the dataset would be filtered into nothing and counted nowhere.
    """
    from sqlalchemy import func

    return func.coalesce(TrackedDataset.storage_mode, _txt("full_snapshot"))


@router.get("/datasets", response_model=AdminDatasetsPage)
@limiter.limit("60/minute")
async def admin_datasets(
    request: Request,
    q: str | None = None,
    storage: str | None = None,
    mode: str | None = None,
    source: str | None = None,
    source_type: str | None = None,
    source_gone: str | None = None,
    import_warning: str | None = None,
    problem: str | None = None,
    limit: int = 25,
    offset: int = 0,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """One page of active datasets, newest-first, for the admin datasets tab.

    ``q`` matches (case-insensitively, anywhere) the dataset title, its CKAN
    name, its organization (slug or title), any of its tags, or a storage-plan
    keyword ("neon", "r2", "מקומי", "תוספת", …). ``storage`` filters exactly on
    a storage target ("r2+neon"), ``mode`` on a storage mode ("append_only") —
    two axes, independently combinable, because "every append-only dataset
    living on NEON" is a real question the single old dropdown couldn't ask.

    ``source`` is the upstream site (see app/services/source_load.source_key):
    "govmap", "munidata", "mankal", … — the distinction the coarse
    ``source_type`` throws away by calling all ~20 scraped sites "scraper".

    ``source_gone`` narrows to datasets whose SOURCE the publisher has removed:
    "only" for those alone, "exclude" to hide them. They stay `status='active'`
    on purpose — the archive is still the point, and for a removed source it may
    be the last public copy — so without this filter they are indistinguishable
    from datasets that are merely between polls.
    """
    from sqlalchemy import func
    from sqlalchemy.orm import selectinload

    from app.api.datasets import build_dataset_response, latest_mappings_for
    from app.models.user import User as UserModel
    from app.models.version_index import VersionIndex

    limit = max(1, min(int(limit or 25), 200))
    offset = max(0, int(offset or 0))

    conds = _admin_dataset_conds(
        q=q, storage=storage, mode=mode, source=source, source_type=source_type,
        source_gone=source_gone, import_warning=import_warning, problem=problem,
    )

    base = (
        select(TrackedDataset, UserModel, Organization)
        .outerjoin(UserModel, TrackedDataset.created_by == UserModel.id)
        .outerjoin(Organization, TrackedDataset.organization_id == Organization.id)
        .where(*conds)
    )

    total = (await db.execute(
        select(func.count()).select_from(
            select(TrackedDataset.id)
            .outerjoin(Organization, TrackedDataset.organization_id == Organization.id)
            .where(*conds)
            .subquery()
        )
    )).scalar() or 0

    rows = (await db.execute(
        base.options(selectinload(TrackedDataset.tags))
        .order_by(TrackedDataset.created_at.desc())
        .limit(limit)
        .offset(offset)
    )).unique().all()

    # Version counts for THIS page only — the public list groups over the whole
    # VersionIndex table, which is the expensive part of that endpoint.
    ds_ids = [ds.id for ds, _u, _o in rows]
    version_counts: dict = {}
    if ds_ids:
        version_counts = dict((await db.execute(
            select(VersionIndex.tracked_dataset_id, func.count(VersionIndex.id))
            .where(VersionIndex.tracked_dataset_id.in_(ds_ids))
            .group_by(VersionIndex.tracked_dataset_id)
        )).all())

    # Latest version's mappings for THIS page — what the plan-vs-reality column
    # is derived from. Bounded by `limit`, which is why the admin tab can afford
    # this and the unpaginated public catalog can't.
    latest_mappings = await latest_mappings_for(db, ds_ids)
    # Which of them now hold part of their history only in R2 (fidelity
    # "tiered"); one grouped query for the page, empty when nothing was deleted.
    from app.services.history_export import datasets_with_deleted_parts
    tiered = await datasets_with_deleted_parts(db, ds_ids)

    return AdminDatasetsPage(
        items=[
            build_dataset_response(
                ds, requester, org, version_counts.get(ds.id, 0),
                latest_mappings=latest_mappings.get(ds.id),
                with_archive=True,
                with_requester=True,
                has_deleted_parts=str(ds.id) in tiered,
            )
            for ds, requester, org in rows
        ],
        total=int(total),
        limit=limit,
        offset=offset,
    )


class AdminDatasetFacet(BaseModel):
    value: str
    count: int


class AdminDatasetFacets(BaseModel):
    """The option lists behind the datasets tab's filters, with live counts."""
    total: int
    sources: list[AdminDatasetFacet]
    storage_targets: list[AdminDatasetFacet]
    storage_modes: list[AdminDatasetFacet]
    source_gone: int
    import_warning: int
    problem: int
    # Per-dimension failures, {dimension: "ErrorType: message"}. One dimension
    # that cannot be computed must not take the other four down with it — the
    # whole filter bar went blank in production because a single failing GROUP
    # BY 500'd the endpoint, and the tab then looked like a catalog with no
    # sources rather than a query that died. Admin-only, so the database's own
    # words go straight through: whoever can read this page is the person who
    # would otherwise be reading the server log.
    errors: dict[str, str] = {}


@router.get("/dataset-facets", response_model=AdminDatasetFacets)
@limiter.limit("60/minute")
async def admin_dataset_facets(
    request: Request,
    q: str | None = None,
    storage: str | None = None,
    mode: str | None = None,
    source: str | None = None,
    source_type: str | None = None,
    source_gone: str | None = None,
    import_warning: str | None = None,
    problem: str | None = None,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """What the datasets tab is allowed to filter BY, counted against what is
    actually in the catalog.

    The tab used to offer four hardcoded source options ("ckan / scraper /
    govmap / cbs") while the catalog holds ~20 distinct upstream sites, so the
    16 scraped sources were unreachable: picking "סקרייפר" returned munidata,
    idf, mankal, jda, mevaker … in one undifferentiated list, and no choice
    narrowed it further. Every option here is derived from the rows themselves,
    so a source added tomorrow appears without a frontend release.

    Each facet is counted with ITS OWN filter lifted (see ``skip`` in
    _admin_dataset_conds) and every other filter applied — the standard
    faceted-search rule, which is what makes a count a promise: "12" next to
    GOVMAP means picking GOVMAP yields 12 rows, not 12 rows before whatever
    else is selected.
    """
    from sqlalchemy import func

    from app.services.source_load import source_key

    errors: dict[str, str] = {}

    async def _dimension(name: str, run, default):
        """Compute one facet, or record why it could not be computed.

        A rollback is not optional: on Postgres a failed statement poisons the
        transaction, so without it every dimension after the first failure
        would fail too and the error would name the wrong query.
        """
        try:
            return await run()
        except Exception as e:  # noqa: BLE001 — one dead facet, not a dead tab
            logger.exception("dataset facet %r failed", name)
            errors[name] = f"{type(e).__name__}: {e}"
            try:
                await db.rollback()
            except Exception:  # noqa: BLE001
                pass
            return default

    def _conds(skip: str | None = None):
        return _admin_dataset_conds(
            q=q, storage=storage, mode=mode, source=source,
            source_type=source_type, source_gone=source_gone,
            import_warning=import_warning, problem=problem, skip=skip,
        )

    async def _count(conds) -> int:
        return int((await db.execute(
            select(func.count()).select_from(
                select(TrackedDataset.id)
                .outerjoin(Organization, TrackedDataset.organization_id == Organization.id)
                .where(*conds)
                .subquery()
            )
        )).scalar() or 0)

    # Sources: keyed in Python, not SQL. source_key splits on "-scraper-",
    # which needs split_part — absent from the SQLite the tests run on — and
    # the row set here is the ~1.1k administrable datasets, two small columns.
    async def _src_rows():
        return (await db.execute(
            select(TrackedDataset.ckan_id, TrackedDataset.source_type)
            .outerjoin(Organization, TrackedDataset.organization_id == Organization.id)
            .where(*_conds(skip="source"))
        )).all()

    src_rows = await _dimension("sources", _src_rows, [])
    src_counts: dict[str, int] = {}
    for ckan_id, st in src_rows:
        k = source_key(ckan_id, st)
        src_counts[k] = src_counts.get(k, 0) + 1

    async def _target_rows():
        expr = _storage_target_expr()
        return (await db.execute(
            select(expr, func.count())
            .select_from(TrackedDataset)
            .outerjoin(Organization, TrackedDataset.organization_id == Organization.id)
            .where(*_conds(skip="storage"))
            .group_by(expr)
        )).all()

    async def _mode_rows():
        expr = _storage_mode_expr()
        return (await db.execute(
            select(expr, func.count())
            .select_from(TrackedDataset)
            .outerjoin(Organization, TrackedDataset.organization_id == Organization.id)
            .where(*_conds(skip="mode"))
            .group_by(expr)
        )).all()

    target_rows = await _dimension("storage_targets", _target_rows, [])
    mode_rows = await _dimension("storage_modes", _mode_rows, [])

    def _facets(pairs) -> list[AdminDatasetFacet]:
        # Biggest first: the filter is a "take me to the interesting pile"
        # control, and alphabetical order buries govmap's 866 under avodata's 2.
        return sorted(
            [AdminDatasetFacet(value=str(v), count=int(c)) for v, c in pairs if v],
            key=lambda f: (-f.count, f.value),
        )

    # Building the conditions happens INSIDE each guard too, not just running
    # them: _admin_dataset_conds composes SQL expressions, and an expression
    # that cannot be built takes the endpoint down just as thoroughly as a
    # query that cannot run.
    return AdminDatasetFacets(
        total=await _dimension("total", lambda: _count(_conds()), 0),
        sources=_facets(src_counts.items()),
        storage_targets=_facets(target_rows),
        storage_modes=_facets(mode_rows),
        source_gone=await _dimension(
            "source_gone",
            lambda: _count([
                *_conds(skip="source_gone"), TrackedDataset.source_gone_at.isnot(None),
            ]),
            0,
        ),
        import_warning=await _dimension(
            "import_warning",
            lambda: _count([
                *_conds(skip="import_warning"), TrackedDataset.import_warning.isnot(None),
            ]),
            0,
        ),
        problem=await _dimension(
            "problem",
            lambda: _count([*_conds(skip="problem"), run_problems.open_problem()]),
            0,
        ),
        errors=errors,
    )


# ---------------------------------------------------------------------------
# Activity log — append-only event stream of the dataset/scrape lifecycle
# (requested / approved / rejected / queued / started / completed / failed),
# with the error message on failed or rejected steps. See
# app/models/activity_log.py and app/services/activity_log.py.
# ---------------------------------------------------------------------------

class ActivityLogEntry(BaseModel):
    id: str
    tracked_dataset_id: str | None
    dataset_title: str | None
    source_type: str | None
    event: str
    status: str
    message: str | None
    detail: str | None
    actor: str | None
    created_at: str


class ActivityLogPage(BaseModel):
    entries: list[ActivityLogEntry]
    total: int
    limit: int
    offset: int


@router.get("/activity-log", response_model=ActivityLogPage)
@limiter.limit("60/minute")
async def activity_log(
    request: Request,
    dataset_id: str | None = None,
    event: str | None = None,
    status: str | None = None,
    q: str | None = None,
    limit: int = 100,
    offset: int = 0,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Newest-first page of activity-log events. Optional filters: a specific
    dataset, an event type, a status (ok/error/info), or a free-text match on
    the dataset title / message / detail."""
    from sqlalchemy import func, or_
    from app.models.activity_log import ActivityLog

    limit = max(1, min(int(limit or 100), 500))
    offset = max(0, int(offset or 0))

    conds = []
    if dataset_id:
        try:
            conds.append(ActivityLog.tracked_dataset_id == uuid.UUID(dataset_id))
        except ValueError:
            raise HTTPException(status_code=400, detail="invalid dataset_id")
    if event:
        conds.append(ActivityLog.event == event)
    if status:
        conds.append(ActivityLog.status == status)
    if q and q.strip():
        like = f"%{q.strip()}%"
        conds.append(or_(
            ActivityLog.dataset_title.ilike(like),
            ActivityLog.message.ilike(like),
            ActivityLog.detail.ilike(like),
        ))

    base = select(ActivityLog)
    for c in conds:
        base = base.where(c)

    total = (await db.execute(
        select(func.count()).select_from(base.subquery())
    )).scalar() or 0

    rows = (await db.execute(
        base.order_by(ActivityLog.created_at.desc()).limit(limit).offset(offset)
    )).scalars().all()

    return ActivityLogPage(
        entries=[
            ActivityLogEntry(
                id=str(e.id),
                tracked_dataset_id=str(e.tracked_dataset_id) if e.tracked_dataset_id else None,
                dataset_title=e.dataset_title,
                source_type=e.source_type,
                event=e.event,
                status=e.status,
                message=e.message,
                detail=e.detail,
                actor=e.actor,
                created_at=e.created_at.isoformat() if e.created_at else "",
            )
            for e in rows
        ],
        total=int(total),
        limit=limit,
        offset=offset,
    )


@router.post("/backfill-ckan-uuids")
@limiter.limit("2/minute")
async def backfill_ckan_uuids(
    request: Request,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """One-time: populate each CKAN dataset's data.gov.il dataset UUID
    (scraper_config.ckan_dataset_uuid) by calling package_show, so the
    /api/v1/datasets ?ckan_id= bridge resolves a data.gov.il UUID. Idempotent —
    skips datasets that already have it. New datasets fill in on their next poll."""
    from app.services.ckan_client import ckan_client

    rows = (await db.execute(
        select(TrackedDataset).where(TrackedDataset.source_type == "ckan")
    )).scalars().all()
    updated = skipped = 0
    failed: list[dict] = []
    for ds in rows:
        sc = ds.scraper_config or {}
        if sc.get("ckan_dataset_uuid"):
            skipped += 1
            continue
        try:
            pkg = await ckan_client.package_show(ds.ckan_id)
            gov = pkg.get("id")
            if gov:
                ds.scraper_config = {**sc, "ckan_dataset_uuid": gov}
                updated += 1
            else:
                failed.append({"id": str(ds.id), "ckan_id": ds.ckan_id, "error": "no id in package"})
        except Exception as e:  # noqa: BLE001
            failed.append({"id": str(ds.id), "ckan_id": ds.ckan_id, "error": str(e)[:150]})
    await db.commit()
    logger.info("Admin %s backfilled %d ckan_dataset_uuid (%d skipped, %d failed)",
                user.email, updated, skipped, len(failed))
    return {"total_ckan": len(rows), "updated": updated, "skipped": skipped, "failed": failed}


# ── index mirror (idx schema) ────────────────────────────────────────────────

_IDX_BG: set = set()


async def _run_index_sync_bg(limit: int, who: str, max_csv_mb: int | None = None,
                             dataset_id=None, force_rebuild: bool = False) -> None:
    """Background runner for a backfill chunk. Opens its own DB session — a
    multi-GB layer can stream for far longer than an HTTP request may live."""
    from app.database import async_session
    from app.services import index_mirror
    async with async_session() as db:
        try:
            s = await index_mirror.sync_due(db, limit=limit, dataset_id=dataset_id,
                                            max_csv_mb=max_csv_mb,
                                            force_rebuild=force_rebuild)
            logger.info("Index mirror sync by %s: synced=%s failed=%s rows=%s "
                        "new=%s appended=%s rebuilt=%s",
                        who, s.get("synced"), s.get("failed"), s.get("rows"),
                        s.get("new_rows"), s.get("appended"), s.get("rebuilt"))
        except Exception:
            logger.exception("Index mirror background sync failed")


@router.get("/index-mirror/status")
@limiter.limit("30/minute")
async def index_mirror_status(
    request: Request,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """What the ``idx`` mirror holds vs what is still pending.

    Read-only and cheap: three SELECTs and an in-memory diff, no object storage."""
    from app.services import index_mirror
    mirrored = await index_mirror.list_tables()
    todo = await index_mirror.pending(db)
    deferred = await index_mirror.list_deferred()
    return {
        "mirrored": len(mirrored),
        "mirrored_rows": sum(m.get("rows") or 0 for m in mirrored),
        "pending": len(todo),
        "deferred": len(deferred),
        "deferred_bytes": sum(d.get("csv_bytes") or 0 for d in deferred),
        "max_csv_mb": settings.index_mirror_max_csv_mb,
        "incremental": settings.index_mirror_incremental,
        # Are the mapping layers uniform? `without_geom` > 0 means that many
        # layers answer a spatial question differently from their neighbours.
        "geometry": await index_mirror.geometry_coverage(),
        "pending_sample": [
            {"title": t["title"], "table": t["table"], "version": t["version_number"]}
            for t in todo[:20]
        ],
        "deferred_sample": deferred[:20],
    }


@router.post("/index-mirror/retry-deferred")
@limiter.limit("3/minute")
async def index_mirror_retry_deferred(
    request: Request,
    max_csv_mb: int | None = None,
    dataset_id: str | None = None,
    force: bool = False,
    user: User = Depends(get_admin_user),
):
    """Re-queue what was deferred (oversized / repeatedly failed).

    Clearing a deferral only re-OFFERS the dataset — the size gate still runs, so
    a re-queue without a matching ``max_csv_mb`` on the following sync call just
    defers it again (at the cost of one HEAD).

    Both filters take a tier at a time instead of the whole 9GB backlog:
    ``?max_csv_mb=250`` re-queues only what fits under 250MB, ``?dataset_id=…``
    exactly one dataset.

    ``?force=true`` (dataset_id required) also clears a CLEAN checkpoint, so one
    dataset is re-mirrored at the version it already holds."""
    from app.services import index_mirror
    uid = parse_uuid(dataset_id, "dataset_id") if dataset_id else None
    try:
        n = await index_mirror.retry_deferred(dataset_id=uid,
                                              max_csv_mb=max_csv_mb, force=force)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    logger.info("Index mirror retry-deferred by %s: cleared %d (max_csv_mb=%s, "
                "dataset_id=%s, force=%s)", user.email, n, max_csv_mb,
                dataset_id, force)
    return {"cleared": n, "max_csv_mb": max_csv_mb, "force": force,
            "dataset_id": str(uid) if uid else None}


@router.post("/index-mirror/sync")
@limiter.limit("6/minute")
async def index_mirror_sync(
    request: Request,
    background_tasks: BackgroundTasks,
    limit: int = 20,
    dataset_id: str | None = None,
    max_csv_mb: int | None = None,
    wait: bool = False,
    force_rebuild: bool = False,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Mirror the next ``limit`` datasets whose index CSV moved (§10.4 rollout).

    Idempotent and resumable — the checkpoint means a re-run skips whatever is
    already at the current version, so this is safe to call repeatedly until
    ``pending`` reaches 0. ``wait=true`` runs inline (small chunks only);
    otherwise it returns immediately and streams in the background.

    ``max_csv_mb`` overrides ``INDEX_MIRROR_MAX_CSV_MB`` for THIS run only, which
    is what makes a tiered rollout possible without a deploy: pair it with
    ``retry-deferred?max_csv_mb=…`` and a small ``limit`` to work off the backlog
    a step at a time, watching the dyno's memory between steps. Nothing about it
    is sticky — the scheduler keeps using the configured cap.
    """
    from app.services import append_store, index_mirror
    if not append_store.is_configured():
        raise HTTPException(status_code=409, detail="Append archive DB is not configured")
    limit = max(1, min(int(limit), 200))
    uid = parse_uuid(dataset_id, "dataset_id") if dataset_id else None
    if wait:
        s = await index_mirror.sync_due(db, limit=limit, dataset_id=uid,
                                        max_csv_mb=max_csv_mb,
                                        force_rebuild=force_rebuild)
        logger.info("Index mirror sync (inline) by %s: %s", user.email,
                    {k: v for k, v in s.items() if k != "results"})
        return s
    todo = await index_mirror.pending(db, limit=limit, dataset_id=uid,
                                      force=force_rebuild)
    background_tasks.add_task(_run_index_sync_bg, limit, user.email, max_csv_mb,
                              uid, force_rebuild)
    return {"started": True, "queued": len(todo),
            "note": "running in the background — poll /index-mirror/status"}


@router.post("/index-mirror/backfill-geometry")
@limiter.limit("6/minute")
async def index_mirror_backfill_geometry(
    request: Request,
    limit: int = 25,
    user: User = Depends(get_admin_user),
):
    """Add PostGIS ``geom`` to already-mirrored layers that lack it.

    Call repeatedly until ``remaining`` reaches 0 — each call converts up to
    ``limit`` layers, smallest first. Idempotent: candidates are chosen by the
    absence of the column, so nothing is converted twice and a re-run simply
    continues.

    Cheap on purpose: the alternative (clearing checkpoints so the sync engine
    rebuilds each table) would re-download ~710 MB of index CSVs to produce
    content that is already correct. All the work here is database-side; the
    dyno only issues SQL.
    """
    from app.services import index_mirror
    s = await index_mirror.backfill_geometry(limit=max(1, min(int(limit), 200)))
    logger.info("Index mirror geometry backfill by %s: %s", user.email,
                {k: v for k, v in s.items()
                 if k not in ("results", "failures", "skips")})
    return s


@router.post("/append/backfill-geometry")
@limiter.limit("6/minute")
async def append_backfill_geometry(
    request: Request,
    limit: int = 25,
    user: User = Depends(get_admin_user),
):
    """Add PostGIS ``geom`` to `public.append_*` tables that already hold rows.

    The sibling of ``/index-mirror/backfill-geometry``, for the tables the
    blocked-file rescue produces. It exists because the ordinary fill runs off a
    LOAD, and these load exactly once: the files were fetched, so nothing
    re-queues the dataset, and an append table dedups even if something did. The
    first rescued spatial dataset sat on 11,578 rows of geometry_wkt with no
    route to a geometry column — re-scraping could not have produced one,
    because there was nothing left to scrape.

    Call repeatedly until ``remaining`` is 0. Idempotent: candidates are chosen
    by the absence of the column.
    """
    from app.services import append_geometry
    s = await append_geometry.backfill(limit=max(1, min(int(limit), 200)))
    logger.info("Append geometry backfill by %s: %s", user.email,
                {k: v for k, v in s.items()
                 if k not in ("results", "failures", "skips")})
    return s


@router.post("/site-index/refresh")
@limiter.limit("6/minute")
async def site_index_refresh(
    request: Request,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Rebuild ``public.over_datasets`` + ``public.over_dataset_files`` now.

    The site's own index, queryable from /data: one row per dataset saying what
    it holds and what can be done with it here. Refreshed hourly by the
    scheduler; this is for when you want it to reflect a change immediately.
    Wholly derived — a rebuild is always safe."""
    from app.services import site_index
    s = await site_index.refresh(db)
    logger.info("Site index refreshed by %s: %s", user.email, s)
    return s


@router.post("/datasets/{dataset_id}/purge-orphan-tables")
@limiter.limit("3/minute")
async def purge_orphan_append_tables_endpoint(
    request: Request,
    dataset_id: str,
    apply: bool = False,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Drop this dataset's per-resource append tables that no version names.

    The companion to merging a partitioned source into one table: the reseed
    moves the rows and retargets the versions, and this clears the tables it
    emptied, which are otherwise invisible in /data and still paid for.

    ``apply=false`` (default) reports the plan without dropping anything. It
    drops nothing until a reseed has actually retargeted the versions, so
    running it on a half-finished migration is a no-op rather than a loss.
    """
    uid = parse_uuid(dataset_id, "dataset_id")
    from app.services.r2_backfill import purge_orphan_append_tables
    s = await purge_orphan_append_tables(db, uid, apply=apply)
    if s.get("error"):
        raise HTTPException(status_code=409, detail=s["error"])
    logger.info("Orphan append-table purge by %s: dataset=%s orphans=%d dropped=%d apply=%s",
                user.email, dataset_id, len(s.get("orphans") or []),
                len(s.get("dropped") or []), apply)
    return s


@router.get("/parquet/tables")
@limiter.limit("10/minute")
async def parquet_tables(
    request: Request,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Which tables are big enough to deserve a Parquet mirror, and the state
    of each one's file. Read-only: nothing is built by asking."""
    from app.services import parquet_export
    ok, why = parquet_export.is_available()
    rows = await parquet_export.eligible_tables(db)
    for r in rows:
        key = parquet_export.parquet_key(r["table"])
        try:
            size = await storage_client.object_size("r2:" + key)
        except Exception:  # noqa: BLE001
            size = None
        r["parquet_key"] = key
        r["parquet_bytes"] = size
        r["built"] = size is not None
    return {"available": ok, "unavailable_reason": why or None,
            "min_rows": parquet_export.PARQUET_MIN_ROWS,
            "tables": rows,
            "built": sum(1 for r in rows if r["built"]), "total": len(rows)}


async def _run_parquet_build_bg(tables: list[str], who: str) -> None:
    from app.services import parquet_export
    done, failed = 0, 0
    for t in tables:
        res = await parquet_export.build_table_parquet(t)
        if res.get("error"):
            failed += 1
        elif res.get("key"):
            done += 1
    logger.info("Parquet build by %s finished: %d built, %d failed, %d requested",
                who, done, failed, len(tables))


@router.post("/parquet/build")
@limiter.limit("3/minute")
async def parquet_build(
    request: Request,
    background_tasks: BackgroundTasks,
    table: str | None = None,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Build the Parquet mirror of one table, or of every eligible table.

    Always background: a 5.6M-row table takes minutes, far past any HTTP
    timeout. Poll GET /api/admin/parquet/tables to watch the files appear.
    """
    from app.services import parquet_export
    ok, why = parquet_export.is_available()
    if not ok:
        raise HTTPException(status_code=409, detail=why)

    if table:
        wanted = [table]
    else:
        wanted = [r["table"] for r in await parquet_export.eligible_tables(db)]
    if not wanted:
        raise HTTPException(status_code=404, detail=(
            f"no table has more than {parquet_export.PARQUET_MIN_ROWS:,} rows"))

    background_tasks.add_task(_run_parquet_build_bg, wanted, user.email)
    logger.info("Parquet build started by %s: %d table(s)", user.email, len(wanted))
    return {"status": "started", "tables": len(wanted),
            "message": "Building in the background; poll GET /api/admin/parquet/tables."}


@router.post("/index-mirror/purge-ineligible")
@limiter.limit("3/minute")
async def index_mirror_purge(
    request: Request,
    apply: bool = False,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Drop mirrored ``idx`` tables whose dataset is no longer eligible.

    Run after tightening eligibility (see index_mirror.EXCLUDED_SCRAPER_KINDS) so
    stale duplicates stop showing up in /data. ``apply=false`` (default) reports
    the plan without dropping anything."""
    from app.services import index_mirror
    s = await index_mirror.purge_ineligible(db, apply=apply)
    if s.get("error"):
        raise HTTPException(status_code=409, detail=s["error"])
    logger.info("Index mirror purge by %s: purged=%s apply=%s",
                user.email, s.get("purged"), apply)
    return s


# ── append-table repair — mojibake purge + join-key indexes ──────────────────

@router.post("/append-tables/{table}/purge-mojibake")
@limiter.limit("3/minute")
async def append_purge_mojibake(
    request: Request,
    table: str,
    apply: bool = False,
    allow_empty: bool = False,
    user: User = Depends(get_admin_user),
):
    """Delete rows whose text was decoded with the wrong codepage (U+FFFD).

    For shapefiles ingested before GOVSCRAPER 169d98c, whose Hebrew columns
    arrived as `????`. An append table keeps the corrupt row alongside its
    correctly-decoded twin after a re-scrape — different bytes, different
    row_hash — so both answer every query until the bad one is removed.

    ``apply=false`` (default) reports the count without deleting. A purge that
    would empty the table is refused; re-poll the dataset first."""
    from app.services import append_repair
    s = await append_repair.purge(table, apply=apply, allow_empty=allow_empty)
    if s.get("error"):
        raise HTTPException(status_code=409, detail=s["error"])
    logger.info("Mojibake purge by %s: table=%s corrupt=%s applied=%s",
                user.email, table, s.get("corrupt"), s.get("applied"))
    return s


@router.post("/append-tables/{table}/index")
@limiter.limit("3/minute")
async def append_create_index(
    request: Request,
    table: str,
    columns: str,
    apply: bool = False,
    user: User = Depends(get_admin_user),
):
    """Index a lookup/join key on an append table. ``columns`` is comma-separated.

    Append tables ship with a unique index on row_hash and a GiST index on geom;
    neither serves a filter by cadastral key, which leaves a large register
    scannable only end-to-end and effectively unjoinable inside the /data
    console's statement timeout."""
    from app.services import append_repair
    cols = [c.strip() for c in columns.split(",") if c.strip()]
    if not cols:
        raise HTTPException(status_code=400, detail="columns is required")
    s = await append_repair.ensure_index(table, cols, apply=apply)
    if s.get("error"):
        raise HTTPException(status_code=409, detail=s["error"])
    logger.info("Append index by %s: %s", user.email, s)
    return s


@router.post("/append-tables/{table}/collapse-duplicates")
@limiter.limit("2/minute")
async def append_collapse_duplicates(
    request: Request,
    table: str,
    stamp_col: str = "",
    apply: bool = False,
    user: User = Depends(get_admin_user),
):
    """Keep one row per distinct CONTENT, dropping re-readings of it.

    The repair for tables filled before a sampling stamp was excluded from the
    dedup identity, when every pass filed a fresh row for an unchanged item. The
    survivor is the earliest sighting and inherits the latest stamp, so a cleaned
    table matches one that was never broken.

    ``apply=false`` (default) reports what it would remove."""
    from app.services import append_repair
    s = await append_repair.collapse_duplicates(
        table, stamp_col=stamp_col or None, apply=apply)
    if s.get("error"):
        raise HTTPException(status_code=409, detail=s["error"])
    logger.info("Collapse duplicates by %s: table=%s would_delete=%s applied=%s",
                user.email, table, s.get("would_delete"), s.get("applied"))
    return s


# ── מידע לעם (odata) import — admin-curated processed-data tables ────────────

class OdataImportRequest(BaseModel):
    resource_id: str


@router.get("/odata/imports")
@limiter.limit("30/minute")
async def odata_imports_list(
    request: Request,
    user: User = Depends(get_admin_user),
):
    """Resources already imported from מידע לעם into queryable ``odata`` tables."""
    from app.services import odata_import
    items = await odata_import.list_imports()
    return {"imports": items, "count": len(items)}


@router.post("/odata/import")
@limiter.limit("12/minute")
async def odata_import_resource(
    request: Request,
    body: OdataImportRequest,
    user: User = Depends(get_admin_user),
):
    """Pull one odata datastore resource into a real ``odata.<table>`` (processed
    data, badged "מידע לעם" in /data). Replaces the table if re-imported."""
    from app.services import odata_import
    rid = (body.resource_id or "").strip()
    if not rid:
        raise HTTPException(status_code=400, detail="resource_id is required")
    try:
        res = await odata_import.import_resource(rid)
    except ValueError as e:
        raise HTTPException(status_code=422, detail=str(e))
    except Exception as e:  # noqa: BLE001
        logger.exception("odata import failed for %s", rid)
        raise HTTPException(status_code=502, detail=f"ייבוא נכשל: {e}")
    logger.info("odata import by %s: %s -> odata.%s (%s rows)",
                user.email, rid, res["table"], res["rows"])
    return res


@router.delete("/odata/imports/{resource_id}")
@limiter.limit("30/minute")
async def odata_import_delete(
    request: Request,
    resource_id: str,
    user: User = Depends(get_admin_user),
):
    """Drop an imported odata table and forget it."""
    from app.services import odata_import
    ok = await odata_import.delete_import(resource_id)
    if not ok:
        raise HTTPException(status_code=404, detail="not imported")
    logger.info("odata import deleted by %s: %s", user.email, resource_id)
    return {"deleted": True}


# ── יומן לעם (Ocal) diary import — admin triggers over the scheduled auto-import ─

class OcalImportRequest(BaseModel):
    resource_id: str


@router.get("/ocal/candidates")
@limiter.limit("10/minute")
async def ocal_import_candidates(
    request: Request,
    limit: int = 50,
    user: User = Depends(get_admin_user),
):
    """New diary resources on odata.org.il not yet imported or rejected."""
    from app.services import ocal_import
    cands = await ocal_import.discover_candidates(limit=max(1, min(limit, 200)))
    return {"candidates": cands, "count": len(cands)}


@router.post("/ocal/import")
@limiter.limit("12/minute")
async def ocal_import_one(
    request: Request,
    body: OcalImportRequest,
    user: User = Depends(get_admin_user),
):
    """Force-import one diary resource into the ocal DB (bypasses the auto gate)."""
    from app.services import ocal_import
    rid = (body.resource_id or "").strip()
    if not rid:
        raise HTTPException(status_code=400, detail="resource_id is required")
    try:
        res = await ocal_import.import_resource(rid, force=True)
    except ocal_import.SkipImport as e:
        raise HTTPException(status_code=422, detail=str(e))
    except Exception as e:  # noqa: BLE001
        logger.exception("ocal admin import failed: %s", rid)
        raise HTTPException(status_code=500, detail=str(e))
    logger.info("ocal diary imported by %s: %s", user.email, rid)
    return res


@router.post("/ocal/scan")
@limiter.limit("3/minute")
async def ocal_import_scan(
    request: Request,
    max_import: int = 5,
    user: User = Depends(get_admin_user),
):
    """Kick off the diary discovery+import scan in the BACKGROUND, return at once.

    A full scan (discover hundreds of candidates on odata + import up to N, each a
    download + parse + LLM field-map + enrich + matview refresh) runs for minutes —
    well past the Cloudflare/gateway request timeout — so running it inline returned
    a 504 surfaced as 500. We fire it as a background task instead; results appear in
    the יומנים / נדחו tabs (refresh to see them). The scheduler runs the same scan
    automatically every few hours."""
    from app.services import ocal_import
    cap = max(1, min(max_import, 20))
    email = user.email

    async def _run() -> None:
        try:
            r = await ocal_import.scan_once(max_import=cap, trigger="manual")
            logger.info("ocal diary scan (bg) by %s: %s", email,
                        {k: r.get(k) for k in ("candidates", "imported", "skipped", "errors")})
        except Exception:  # noqa: BLE001 — background task must swallow its own errors
            logger.exception("ocal diary scan (bg) failed")

    asyncio.create_task(_run())
    return {"started": True, "max_import": cap,
            "message": f"הסריקה רצה ברקע (עד {cap} יבואים) — רענן בעוד דקה לראות תוצאות."}


class OcalAutomationSettings(BaseModel):
    auto_scan_enabled: bool | None = None
    interval_hours: float | None = None
    confidence: float | None = None
    min_rows: int | None = None


@router.get("/ocal/automation/settings")
@limiter.limit("30/minute")
async def ocal_automation_get(request: Request, user: User = Depends(get_admin_user)):
    """Effective auto-import settings (DB overrides, else env defaults)."""
    from app.services import ocal_import
    return await ocal_import.get_automation_settings()


@router.put("/ocal/automation/settings")
@limiter.limit("20/minute")
async def ocal_automation_put(request: Request, body: OcalAutomationSettings,
                             user: User = Depends(get_admin_user)):
    """Update auto-import settings. auto_scan_enabled/confidence/min_rows take
    effect immediately (read per run/import); interval_hours applies on next boot."""
    from app.services import ocal_import
    res = await ocal_import.update_automation_settings(
        auto_scan_enabled=body.auto_scan_enabled, interval_hours=body.interval_hours,
        confidence=body.confidence, min_rows=body.min_rows)
    logger.info("ocal automation settings updated by %s", user.email)
    return res


@router.get("/ocal/automation/logs")
@limiter.limit("30/minute")
async def ocal_automation_logs(request: Request, limit: int = 50,
                              user: User = Depends(get_admin_user)):
    """Recent auto-import scan runs (scheduler + manual)."""
    from app.services import ocal_db, ocal_import
    await ocal_import.ensure_automation_tables()
    rows = await ocal_db.fetch(
        "SELECT id, started_at, finished_at, trigger, candidates, imported, skipped, errors "
        "FROM auto_import_logs ORDER BY started_at DESC LIMIT $1", max(1, min(limit, 200)))
    return {"logs": [dict(r) for r in rows]}


@router.get("/ocal/automation/status")
@limiter.limit("30/minute")
async def ocal_automation_status(request: Request, user: User = Depends(get_admin_user)):
    """Scheduler + last-run snapshot for the automation tab."""
    from app.services import ocal_db, ocal_import
    settingsd = await ocal_import.get_automation_settings()
    last = None
    running = False
    try:
        await ocal_import.ensure_automation_tables()
        last = await ocal_db.fetchrow(
            "SELECT started_at, finished_at, trigger, candidates, imported, skipped, errors "
            "FROM auto_import_logs ORDER BY started_at DESC LIMIT 1")
        running = bool(await ocal_db.fetchval(
            "SELECT EXISTS(SELECT 1 FROM auto_import_logs WHERE finished_at IS NULL "
            "AND started_at > now() - interval '30 min')"))
    except Exception:  # noqa: BLE001
        pass
    return {
        "settings": settingsd,
        "scheduler_interval_hours": settings.ocal_import_interval_hours,
        "per_tick": settings.ocal_import_per_tick,
        "scan_running": running,
        "last_run": dict(last) if last else None,
    }


class FieldFlagsRecomputeRequest(BaseModel):
    # Which flag keys to (re)compute + merge. Defaults to the first flag we
    # enabled — has_locality — so the rollout can grow one field at a time.
    fields: list[str] | None = None


@router.post("/field-flags/recompute")
@limiter.limit("6/minute")
async def field_flags_recompute(
    request: Request,
    body: FieldFlagsRecomputeRequest | None = None,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Recompute per-dataset content field-flags (e.g. has_locality) from the
    live column list and MERGE them into tracked_datasets.field_flags. Additive:
    keys outside the requested set are left untouched. Admin only."""
    from app.services import field_flags as ff
    fields = tuple((body.fields if body and body.fields else ff.DEFAULT_FIELDS))
    try:
        stats = await ff.recompute(db, fields=fields)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    logger.info("field-flags recompute by %s: %s", user.email, stats)
    return stats


@router.post("/odata/import-file")
@limiter.limit("12/minute")
async def odata_import_file(
    request: Request,
    file: UploadFile = File(...),
    resource_id: str = Form(...),
    format: str = Form(""),
    dataset_name: str = Form(""),
    title: str = Form(""),
    organization: str = Form(""),
    source_url: str = Form(""),
    file_url: str = Form(""),
    user: User = Depends(get_admin_user),
):
    """Import a מידע לעם file the ADMIN's BROWSER already downloaded.

    odata's file downloads sit behind Cloudflare and 403 our datacenter IP, but
    the browser can fetch them (CORS is open). The bytes arrive as an upload; we
    parse (CSV/XLS/XLSX/ICAL) and load into ``odata.<table>``.

    Parsing + loading runs as a BACKGROUND JOB and this returns a job id at
    once: a half-million-row spreadsheet takes minutes, well past the gateway's
    request timeout. Poll /odata/import-jobs/{id} for the outcome."""
    import os
    import tempfile
    from app.services import odata_import

    rid = (resource_id or "").strip()
    if not rid:
        raise HTTPException(status_code=400, detail="resource_id is required")
    # odata publishes some resources with a BLANK format — the file name and the
    # download URL still carry the extension.
    fmt = odata_import.infer_format(format, file.filename, file_url)
    if fmt not in odata_import.SUPPORTED_FILE_FORMATS:
        raise HTTPException(
            status_code=422,
            detail=f"פורמט לא נתמך: {format or '—'}. נתמכים: CSV, XLS, XLSX, ICS/ICAL.")
    suffix = ".ics" if fmt in ("ICS", "ICAL", "ICA") else (
        ".xlsx" if fmt in ("XLS", "XLSX") else ".csv")
    fd, tmp = tempfile.mkstemp(suffix=suffix, prefix="odata-upload-")
    os.close(fd)
    try:
        with open(tmp, "wb") as fh:
            while True:
                chunk = await file.read(1024 * 1024)
                if not chunk:
                    break
                fh.write(chunk)
    except Exception as e:  # noqa: BLE001
        try:
            os.remove(tmp)
        except OSError:
            pass
        logger.exception("odata import-file upload failed for %s", rid)
        raise HTTPException(status_code=500, detail=f"קליטת הקובץ נכשלה: {e}")
    # From here the JOB owns the temp file and its cleanup.
    job = odata_import.start_upload_job(
        resource_id=rid, fmt=fmt, dataset_name=(dataset_name or None),
        title=(title or None), organization=(organization or None),
        source_url=(source_url or None), file_url=(file_url or None),
        tmp_path=tmp, filename=file.filename,
    )
    logger.info("odata import-file by %s: %s queued as job %s (%s)",
                user.email, rid, job["id"], fmt)
    return job


# ── Big files: uploaded in chunks, through us ────────────────────────────────
#
# /odata/import-file carries the file as one request body, and over.org.il is
# behind Cloudflare, whose body ceiling is ~100MB. גזטיר נכסים is a 413MB CSV:
# the POST is rejected at the edge before FastAPI sees it, so the upload fails
# with nothing to report and the button appears to do nothing.
#
# The obvious fix — presigned PUTs from the browser straight to R2 — needs a
# CORS policy on the bucket allowing PUT from this origin, which is infra we
# cannot set from the application and which fails as an opaque "Failed to
# fetch". So the file is sliced in the browser and each slice is POSTed HERE:
# same origin, no CORS at any point, and every request is comfortably under the
# edge limit. The slices are appended to one temp file and parsed as usual.
#
# The bytes do traverse the dyno, but they are streamed to disk a megabyte at a
# time and never held in memory.

_STAGE_PREFIX = "odata-stage-"
_STAGE_ID_RE = re.compile(r"^[0-9a-f]{32}$")


def _stage_path(upload_id: str) -> str:
    """Temp path for a staged upload.

    The id is server-generated and validated as 32 hex characters, so it cannot
    escape the temp directory — the filename IS the state, which avoids a
    registry that would have to survive a dyno recycle to be worth anything.
    """
    import os
    import tempfile
    if not _STAGE_ID_RE.match(upload_id or ""):
        raise HTTPException(status_code=400, detail="bad upload id")
    return os.path.join(tempfile.gettempdir(), f"{_STAGE_PREFIX}{upload_id}")


@router.post("/odata/upload/begin")
@limiter.limit("30/minute")
async def odata_upload_begin(
    request: Request,
    user: User = Depends(get_admin_user),
):
    """Open a staged upload; returns the id every chunk must carry."""
    import uuid as _uuid
    upload_id = _uuid.uuid4().hex
    open(_stage_path(upload_id), "wb").close()
    logger.info("odata staged upload opened by %s: %s", user.email, upload_id)
    return {"upload_id": upload_id, "chunk_size": 32 * 1024 * 1024}


@router.post("/odata/upload/chunk")
@limiter.limit("600/minute")
async def odata_upload_chunk(
    request: Request,
    upload_id: str = Form(...),
    chunk: UploadFile = File(...),
    user: User = Depends(get_admin_user),
):
    """Append one slice. Chunks must arrive in order; the browser sends them so."""
    import os
    path = _stage_path(upload_id)
    if not os.path.exists(path):
        raise HTTPException(status_code=404,
                            detail="ההעלאה לא נפתחה או פגה — התחל מחדש")
    written = 0
    with open(path, "ab") as fh:
        while True:
            buf = await chunk.read(1024 * 1024)
            if not buf:
                break
            fh.write(buf)
            written += len(buf)
    return {"received": written, "total": os.path.getsize(path)}


@router.post("/odata/import-staged")
@limiter.limit("12/minute")
async def odata_import_staged(
    request: Request,
    upload_id: str = Form(...),
    resource_id: str = Form(...),
    filename: str = Form(""),
    format: str = Form(""),
    dataset_name: str = Form(""),
    title: str = Form(""),
    organization: str = Form(""),
    source_url: str = Form(""),
    file_url: str = Form(""),
    user: User = Depends(get_admin_user),
):
    """Parse and load a fully-uploaded staged file. Returns a job id at once."""
    import os
    from app.services import odata_import

    path = _stage_path(upload_id)
    if not os.path.exists(path) or os.path.getsize(path) == 0:
        raise HTTPException(status_code=404, detail="לא נמצאו בייטים להעלאה זו")
    rid = (resource_id or "").strip()
    if not rid:
        raise HTTPException(status_code=400, detail="resource_id is required")
    name = filename or "upload.csv"
    fmt = odata_import.infer_format(format, name, file_url)
    if fmt not in odata_import.SUPPORTED_FILE_FORMATS:
        os.remove(path)
        raise HTTPException(
            status_code=422,
            detail=f"פורמט לא נתמך: {format or '—'}. נתמכים: CSV, XLS, XLSX, ICS/ICAL.")
    # The loader picks its parser from the file's SUFFIX, and a staged file has
    # none — rename before handing it over rather than teaching the loader about
    # this path.
    suffix = ".ics" if fmt in ("ICS", "ICAL", "ICA") else (
        ".xlsx" if fmt in ("XLS", "XLSX") else ".csv")
    final = path + suffix
    os.replace(path, final)
    job = odata_import.start_upload_job(
        resource_id=rid, fmt=fmt, dataset_name=(dataset_name or None),
        title=(title or None), organization=(organization or None),
        source_url=(source_url or None), file_url=(file_url or None),
        tmp_path=final, filename=name,
    )
    logger.info("odata import-staged by %s: %s queued as job %s (%s, %d bytes)",
                user.email, rid, job["id"], fmt, os.path.getsize(final))
    return job


@router.get("/odata/import-jobs/{job_id}")
@limiter.limit("240/minute")
async def odata_import_job(
    request: Request,
    job_id: str,
    user: User = Depends(get_admin_user),
):
    """Status of a background odata import: running / done / error, rows so far."""
    from app.services import odata_import
    job = odata_import.job_status(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="job not found")
    return job




# ── Table profiler (dataset profiling + enrichment) ───────────────────────────
class ProfilerRunRequest(BaseModel):
    scope: str = "pilot"          # "pilot" | "all" | "table" | "geo"
    n: int = 20                   # pilot size
    schema_name: str | None = None  # for scope="table"
    table_name: str | None = None
    enrich: bool = True           # run the LLM layer after the SQL profile
    force: bool = False           # re-profile even if the signature is unchanged


async def _run_profiler_bg(scope: str, n: int, enrich: bool, force: bool):
    """Background profiler run (pilot or whole-catalog) — own DB session, since
    BackgroundTasks runs after the request's session is closed."""
    from app.database import async_session
    from app.services import table_profiler
    async with async_session() as db:
        try:
            if scope == "all":
                res = await table_profiler.run_all(db, enrich=enrich, force=force)
            elif scope == "geo":
                # Tables with a settlement / authority / stat-area column, forced:
                # what the geographic entity rules change. n=0 means all of them.
                res = await table_profiler.reprofile_geo(db, enrich=enrich, limit=n or None)
            else:
                res = await table_profiler.run_pilot(db, n=n, enrich=enrich, force=force)
            logger.info("profiler %s done: %s profiled, %s enriched, %s errors",
                        scope, len(res["profiled"]), res["enriched"], len(res["errors"]))
        except Exception:  # noqa: BLE001
            logger.exception("profiler %s crashed", scope)


@router.post("/profiler/run")
@limiter.limit("6/minute")
async def profiler_run(
    request: Request,
    body: ProfilerRunRequest,
    background_tasks: BackgroundTasks,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Run the table profiler.

    ``scope="pilot"`` (default) profiles ~n tables spanning every source type in
    the background (the full pass + LLM enrichment can exceed the HTTP timeout)
    and returns 'started'. ``scope="table"`` profiles ONE table synchronously and
    returns its profile inline (handy for iterating on a single table).
    ``scope="geo"`` force-re-profiles, in the background, every profiled table
    with a settlement / authority / stat-area column (``n`` caps how many; 0 =
    all) — the re-run after the geographic entity rules change."""
    from app.services import append_store as _as
    from app.services import table_profiler
    if not _as.is_configured():
        raise HTTPException(status_code=409, detail="The SQL archive database is not configured")

    if body.scope == "table":
        if not body.schema_name or not body.table_name:
            raise HTTPException(status_code=422, detail="schema_name and table_name required for scope=table")
        try:
            await table_profiler.ensure_profile_table()
            localities = await table_profiler._load_locality_names(db)
            prof = await table_profiler.profile_table(
                body.schema_name, body.table_name, locality_names=localities)
            enrichment = {}
            if body.enrich and table_profiler.llm_available():
                sample = await _as.sample_rows(body.table_name, schema=body.schema_name, limit=5)
                enrichment = await table_profiler.enrich_profile(
                    body.schema_name, body.table_name, db, sample_rows=sample.get("rows"))
            return {"profile": prof, "enrichment": enrichment}
        except ValueError as e:
            raise HTTPException(status_code=422, detail=str(e))
        except Exception as e:  # noqa: BLE001
            logger.exception("profile_table failed for %s.%s", body.schema_name, body.table_name)
            raise HTTPException(status_code=500, detail=f"profiling failed: {e}")

    scope = body.scope if body.scope in ("all", "geo") else "pilot"
    background_tasks.add_task(_run_profiler_bg, scope, body.n, body.enrich, body.force)
    logger.info("profiler %s (n=%s enrich=%s force=%s) started by %s",
                scope, body.n, body.enrich, body.force, user.email)
    return {"status": "started", "scope": scope, "n": body.n,
            "message": f"Profiling ({scope}) in the background; poll GET /api/admin/profiler/coverage."}


@router.get("/profiler/coverage")
@limiter.limit("60/minute")
async def profiler_coverage(
    request: Request,
    user: User = Depends(get_admin_user),
):
    from app.services import table_profiler
    return await table_profiler.coverage()


@router.get("/profiler/profile")
@limiter.limit("60/minute")
async def profiler_get(
    request: Request,
    schema_name: str,
    table_name: str,
    user: User = Depends(get_admin_user),
):
    from app.services import table_profiler
    prof = await table_profiler.get_profile(schema_name, table_name)
    if not prof:
        raise HTTPException(status_code=404, detail="no profile for that table yet")
    return prof


# ── Settlement index (יישוב reference — official names + inflections) ──────────
@router.post("/settlements/load")
@limiter.limit("6/minute")
async def settlements_load(
    request: Request,
    rebuild: bool = True,
    user: User = Depends(get_admin_user),
):
    """(Re)build the settlement index from the committed CBS seed
    (data/settlements_2024.json): loads public.over_settlements and regenerates
    public.over_settlement_aliases (official names + Hebrew-prefix/geresh/spacing
    inflections + English/transliteration)."""
    from app.services import append_store as _as
    from app.services import settlement_index
    if not _as.is_configured():
        raise HTTPException(status_code=409, detail="Append DB is not configured")
    try:
        res = await settlement_index.load(rebuild=rebuild)
    except FileNotFoundError:
        raise HTTPException(status_code=500, detail="settlements seed file missing")
    except Exception as e:  # noqa: BLE001
        logger.exception("settlement index load failed")
        raise HTTPException(status_code=500, detail=f"load failed: {e}")
    logger.info("settlement index loaded by %s: %s", user.email, res)
    return {"status": "ok", **res}


@router.post("/nadlan/geocode/enqueue")
@limiter.limit("6/minute")
async def nadlan_geocode_enqueue(
    request: Request,
    size: int = 10000,
    force: bool = False,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Queue ONE geocoding batch (creates the tracked dataset on first call).

    One at a time by design — the queue is shared, and a thousand queued
    geocoding rows would bury every other job's visibility even though
    PRIORITY_GEOCODE keeps them from being claimed first. Until this dataset
    exists the worker's govmap_geocode scraper is inert.

    Refused while GovMap has recently refused us (see ``last_refusal`` on
    /nadlan/geocode/state); ``force=true`` clears that and queues anyway, for
    when there is reason to believe the block has lifted."""
    from app.services import append_store as _as
    from app.services import geocode_queue
    if not _as.is_configured():
        raise HTTPException(status_code=409, detail="Append DB is not configured")
    await geocode_queue.ensure_tables()
    res = await geocode_queue.enqueue_next_batch(db, size=max(1, min(int(size), 50000)),
                                                 force=force)
    logger.info("geocode enqueue by %s: %s", user.email, res)
    return res


@router.post("/nadlan/geocode/reset-misses")
@limiter.limit("6/minute")
async def nadlan_geocode_reset_misses(
    request: Request,
    only_burned: bool = False,
    since: str | None = None,
    user: User = Depends(get_admin_user),
):
    """Return soft-blocked addresses to the work list (hits are never touched).

    ``since`` (ISO date/time, e.g. ``2026-09-18``) limits it to misses last
    recorded at or after then — one refusal episode rather than every miss."""
    from app.services import geocode_queue
    since_dt = None
    if since:
        try:
            since_dt = datetime.fromisoformat(since.replace("Z", "+00:00"))
        except ValueError:
            raise HTTPException(status_code=400, detail="since must be an ISO date")
        if since_dt.tzinfo is None:
            since_dt = since_dt.replace(tzinfo=timezone.utc)
    res = await geocode_queue.reset_misses(only_burned=only_burned, since=since_dt)
    logger.warning("geocode reset-misses by %s: %s", user.email, res)
    return res


@router.post("/nadlan/geocode/merge")
@limiter.limit("6/minute")
async def nadlan_geocode_merge(request: Request, user: User = Depends(get_admin_user)):
    """Fold geocoded points into over_re_addresses (never overwriting one)."""
    from app.services import geocode_queue
    return await geocode_queue.merge_into_addresses()


@router.get("/nadlan/municipal/report")
@limiter.limit("6/minute")
async def nadlan_municipal_report(
    request: Request,
    user: User = Depends(get_admin_user),
):
    """What the seven municipal address layers would contribute, without doing it.

    Per layer: rows, how many key successfully, how many addresses OVER has no
    row for, and how many existing rows with no point this would fill.
    """
    from app.services import address_municipal
    return {"layers": await address_municipal.layer_report()}


@router.post("/nadlan/municipal/merge")
@limiter.limit("2/minute")
async def nadlan_municipal_merge(
    request: Request,
    dry_run: bool = False,
    user: User = Depends(get_admin_user),
):
    """Fold the municipal layers into over_re_addresses.

    Never overwrites an existing point, and stamps every point it does set with
    the layer that produced it (``municipal_<layer id>``), so a third source
    cannot quietly dissolve the register/GovMap accuracy distinction that
    ``point_source`` exists to keep.
    """
    from app.services import address_municipal
    res = await address_municipal.merge(dry_run=dry_run)
    logger.warning("municipal address merge by %s (dry_run=%s): "
                   "filled=%s inserted=%s skipped=%s",
                   user.email, dry_run, res.get("filled"), res.get("inserted"),
                   res.get("skipped"))
    return res


@router.post("/nadlan/govmap-parcels/merge")
@limiter.limit("2/minute")
async def nadlan_govmap_parcels_merge(
    request: Request,
    dry_run: bool = False,
    user: User = Depends(get_admin_user),
):
    """Fold GovMap's swept parcel addresses into over_re_addresses.

    The source that ENUMERATES rather than geocodes: 58% of what it brings is
    addresses with no row here at all, and each arrives with its parcel
    attached. Its coordinate is a parcel centroid, not a doorway, so it fills
    only an empty point and stamps it ``govmap_parcel`` — deliberately distinct
    from the geocoder's ``govmap``, which is a different order of precision.
    """
    from app.services import address_govmap_parcels
    res = await address_govmap_parcels.merge(dry_run=dry_run)
    logger.warning("govmap parcel address merge by %s (dry_run=%s): %s",
                   user.email, dry_run, res)
    return res


@router.get("/nadlan/govmap-parcels/state")
@limiter.limit("30/minute")
async def nadlan_govmap_parcels_state(
    request: Request,
    user: User = Depends(get_admin_user),
):
    """What the sweep has delivered so far, and what a merge would do with it."""
    from app.services import address_govmap_parcels
    return {"ingested": await address_govmap_parcels.stats(),
            "would_merge": await address_govmap_parcels.report()}


@router.get("/nadlan/dataset/state")
@limiter.limit("30/minute")
async def nadlan_dataset_state(
    request: Request,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """What a snapshot would do right now, without doing it.

    Returns the live counts, the counts the last published version carried, and
    ``blocked`` — the gate's refusal in Hebrew, or null when a snapshot would
    publish. The panel can show the reason instead of offering a button that
    silently does nothing.
    """
    from app.services import address_dataset
    from app.models.version_index import VersionIndex
    from sqlalchemy import select as _select

    counts = await address_dataset.current_counts()
    ds = (await db.execute(
        _select(TrackedDataset).where(
            TrackedDataset.ckan_name == address_dataset.DATASET_SLUG)
    )).scalar_one_or_none()
    latest = None
    if ds is not None:
        latest = (await db.execute(
            _select(VersionIndex)
            .where(VersionIndex.tracked_dataset_id == ds.id)
            .order_by(VersionIndex.version_number.desc()).limit(1)
        )).scalar_one_or_none()
    previous = address_dataset._previous_counts(latest)
    return {
        "dataset_id": str(ds.id) if ds else None,
        "slug": address_dataset.DATASET_SLUG,
        "latest_version": latest.version_number if latest else None,
        "counts": counts,
        "previous_counts": previous or None,
        "blocked": address_dataset.gate(counts, previous),
        "refusal_streak": ((ds.scraper_config or {}).get("refusal_streak")
                           if ds else None),
        "import_warning": ds.import_warning if ds else None,
    }


@router.post("/nadlan/dataset/snapshot")
@limiter.limit("6/minute")
async def nadlan_dataset_snapshot(
    request: Request,
    force: bool = False,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Publish a version of the address spine now, or say why it was withheld.

    ``force=true`` bypasses the count gate — for the case where the corpus
    legitimately shrank and a human has looked at it. It is logged with the
    admin's address precisely because it overrides the guard.
    """
    from app.services import address_dataset
    res = await address_dataset.snapshot(db, force=force)
    await db.commit()
    if force:
        logger.warning("address dataset snapshot FORCED by %s: %s",
                       user.email, res.get("published"))
    else:
        logger.info("address dataset snapshot by %s: %s", user.email, res)
    return res


@router.post("/nadlan/gazetteer/snapshot")
@limiter.limit("6/minute")
async def nadlan_gazetteer_snapshot(
    request: Request,
    background: BackgroundTasks,
    force: bool = False,
    user: User = Depends(get_admin_user),
):
    """Build the extended address gazetteer now, in the background: the export
    takes minutes, longer than a request may. ``force`` skips the shrink gate.
    The result is the dataset's next version, or its import warning."""
    from app.services import address_extended

    async def run() -> None:
        try:
            res = await address_extended.snapshot(force=force)
            logger.info("address gazetteer snapshot by %s (force=%s): %s",
                        user.email, force, res)
        except Exception:  # noqa: BLE001 — nobody is waiting for this one
            logger.exception("address gazetteer snapshot failed")

    background.add_task(run)
    return {"started": True}


@router.post("/building-models/snapshot")
@limiter.limit("6/minute")
async def building_models_snapshot(
    request: Request,
    force: bool = False,
    user: User = Depends(get_admin_user),
):
    """Publish the building models dataset now, if it changed. ``force`` skips the gate."""
    from app.services import building_model_dataset
    res = await building_model_dataset.snapshot(force=force)
    logger.info("building models snapshot by %s (force=%s): %s", user.email, force, res)
    return res


@router.get("/nadlan/geocode/state")
@limiter.limit("30/minute")
async def nadlan_geocode_state(
    request: Request,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    from app.services import geocode_queue
    try:
        st = await geocode_queue.stats()
    except Exception as e:  # noqa: BLE001 — table may not exist before first use
        return {"ready": False, "note": str(e)}
    task = await geocode_queue.pending_task(db)
    from app.services import govmap_refusal
    return {"ready": True, **st,
            # {at, status, source} of the latest time GovMap refused us, or
            # None. In-process: a restart forgets it (see govmap_refusal).
            "last_refusal": govmap_refusal.last_refusal(),
            "refusal_active": govmap_refusal.active(),
            "in_flight": ({"id": str(task.id), "status": task.status,
                           "phase": task.phase, "progress": task.progress}
                          if task is not None else None)}


async def _run_nadlan_bg(stages: list[str] | None):
    from app.services import nadlan_index
    try:
        res = await nadlan_index.build(stages)
        logger.info("nadlan index build finished: %s", res)
    except Exception:  # noqa: BLE001 — a background task must not kill the worker
        logger.exception("nadlan index build failed")


@router.post("/nadlan/build")
@limiter.limit("6/minute")
async def nadlan_build(
    request: Request,
    background_tasks: BackgroundTasks,
    stages: str | None = None,
    user: User = Depends(get_admin_user),
):
    """(Re)build the נדל"ן לעם crosswalk.

    ``stages`` is a comma-separated subset of
    ``source_indexes,parcels,gazetteer,postal_localities,streets,addresses,zip5,pip``;
    omit it for the default set, which skips the two expensive opt-ins —
    ``source_indexes`` (a one-off that never needs repeating) and ``pip``, the
    384k point-in-polygon pass that is the only stage with material Neon compute
    cost. A full run far exceeds the HTTP timeout, so it goes to the background
    and progress is polled from GET /api/admin/nadlan/state."""
    from app.services import append_store as _as
    from app.services import nadlan_index
    if not _as.is_configured():
        raise HTTPException(status_code=409, detail="Append DB is not configured")
    wanted = [s.strip() for s in stages.split(",") if s.strip()] if stages else None
    if wanted:
        unknown = [s for s in wanted if s not in nadlan_index.STAGES]
        if unknown:
            raise HTTPException(
                status_code=422,
                detail=f"unknown stage(s): {', '.join(unknown)}; "
                       f"valid: {', '.join(nadlan_index.STAGES)}")
    background_tasks.add_task(_run_nadlan_bg, wanted)
    logger.info("nadlan build (stages=%s) started by %s", wanted or "default", user.email)
    return {"status": "started", "stages": wanted or "default",
            "message": "Building in the background; poll GET /api/admin/nadlan/state."}


_govmap_abroad_running = False


async def _run_govmap_abroad_bg(rebuild_boundary: bool, force: bool, limit: int | None):
    global _govmap_abroad_running
    from app.database import async_session
    from app.services import govmap_abroad
    try:
        async with async_session() as db:
            res = await govmap_abroad.run(db, limit=limit, force=force,
                                          rebuild_boundary=rebuild_boundary)
        logger.info("govmap_abroad admin run: %s",
                    {k: v for k, v in res.items() if k != "failed"})
    except Exception:  # noqa: BLE001
        logger.exception("govmap_abroad admin run failed")
    finally:
        _govmap_abroad_running = False


@router.post("/govmap-abroad/run")
@limiter.limit("6/minute")
async def govmap_abroad_run(
    request: Request,
    background_tasks: BackgroundTasks,
    rebuild_boundary: bool = False,
    force: bool = False,
    limit: int | None = None,
    user: User = Depends(get_admin_user),
):
    """Build Israel's outline (over_israel_boundary) and check every mirrored
    GovMap layer for features outside it (``app/services/govmap_abroad.py``).

    ``rebuild_boundary`` rebuilds the outline from GovMap layer 119 first, which
    also re-checks every layer. ``force`` re-checks layers whose version did not
    change. ``limit`` caps how many layers this run checks.
    Progress: GET /api/admin/govmap-abroad/state."""
    global _govmap_abroad_running
    from app.services import append_store as _as
    if not _as.is_configured():
        raise HTTPException(status_code=409, detail="Append DB is not configured")
    if _govmap_abroad_running:
        raise HTTPException(status_code=409, detail="a run is already in progress")
    if limit is not None and limit < 1:
        raise HTTPException(status_code=422, detail="limit must be positive")
    _govmap_abroad_running = True
    background_tasks.add_task(_run_govmap_abroad_bg, rebuild_boundary, force, limit)
    logger.info("govmap_abroad run started by %s (rebuild=%s force=%s limit=%s)",
                user.email, rebuild_boundary, force, limit)
    return {"status": "started", "rebuild_boundary": rebuild_boundary,
            "force": force, "limit": limit}


@router.get("/govmap-abroad/state")
@limiter.limit("30/minute")
async def govmap_abroad_state(request: Request, user: User = Depends(get_admin_user)):
    """The outline's regions and the layers with the most features abroad."""
    from app.services import govmap_abroad
    out = await govmap_abroad.status()
    out["running"] = _govmap_abroad_running
    return out


async def _run_geo_names_bg(force: bool, limit: int | None, tables: list[str] | None,
                            max_seconds: float | None = None):
    from app.database import async_session
    from app.services import geo_names
    try:
        async with async_session() as db:
            res = await geo_names.run(db, force=force, limit=limit, tables=tables,
                                      max_seconds=max_seconds)
        logger.info("geo_names admin run: %s", {k: v for k, v in res.items() if k != "failed"})
    except Exception:  # noqa: BLE001
        logger.exception("geo_names admin run failed")


@router.post("/geo-names/build")
@limiter.limit("6/minute")
async def geo_names_build(
    request: Request,
    background_tasks: BackgroundTasks,
    force: bool = False,
    limit: int | None = None,
    tables: str | None = None,
    max_minutes: int | None = None,
    user: User = Depends(get_admin_user),
):
    """(Re)build the name index behind /api/tables/geo/search
    (``app/services/geo_names.py``). Incremental: only layers whose version
    changed since their last build. ``force`` rebuilds every layer (or the
    ``tables`` given, comma-separated); ``limit`` caps how many layers this run
    builds and ``max_minutes`` how long it keeps starting new ones. Always
    paced (rests between layers, yields to tile serving). Runs in the
    background; progress: GET /api/admin/geo-names/state."""
    from app.services import append_store as _as
    from app.services import geo_names
    if not _as.is_configured():
        raise HTTPException(status_code=409, detail="Append DB is not configured")
    if geo_names._state["running"]:
        raise HTTPException(status_code=409, detail="a run is already in progress")
    if limit is not None and limit < 1:
        raise HTTPException(status_code=422, detail="limit must be positive")
    if max_minutes is not None and max_minutes < 1:
        raise HTTPException(status_code=422, detail="max_minutes must be positive")
    wanted = [t.strip() for t in tables.split(",") if t.strip()] if tables else None
    secs = max_minutes * 60 if max_minutes else None
    background_tasks.add_task(_run_geo_names_bg, force, limit, wanted, secs)
    logger.info("geo_names build started by %s (force=%s limit=%s tables=%s max_minutes=%s)",
                user.email, force, limit, wanted, max_minutes)
    return {"status": "started", "force": force, "limit": limit, "tables": wanted,
            "max_minutes": max_minutes}


@router.get("/geo-names/state")
@limiter.limit("30/minute")
async def geo_names_state(request: Request, user: User = Depends(get_admin_user)):
    """Layers indexed, entries, table and index sizes, the latest run."""
    from app.services import geo_names
    return await geo_names.status()


@router.get("/nadlan/state")
@limiter.limit("30/minute")
async def nadlan_state(request: Request, user: User = Depends(get_admin_user)):
    """Per-stage watermark, row counts, duration and status."""
    from app.services import append_store as _as
    from app.services import nadlan_index, nadlan_query
    if not _as.is_configured():
        raise HTTPException(status_code=409, detail="Append DB is not configured")
    try:
        state = await nadlan_index.get_state()
    except Exception as e:  # noqa: BLE001 — tables may not exist before the first build
        return {"stages": [], "ready": False, "note": str(e)}
    stats = await nadlan_query.stats() if await nadlan_query.is_ready() else {}
    return {"stages": state, "ready": bool(stats), "stats": stats}


async def _run_layer_links_bg(dataset_ids: list[str], force: bool):
    from app.services import nadlan_layer_links, nadlan_layers
    for ds in dataset_ids:
        res = await nadlan_layer_links.build(
            ds, radius_m=nadlan_layers.radius_for_dataset(ds), force=force)
        logger.info("layer links build: %s", res)
        if res.get("status") not in ("ok", "current"):
            break   # stop on the first failure: the next layer is larger


@router.post("/nadlan/layer-links/build")
@limiter.limit("6/minute")
async def nadlan_layer_links_build(
    request: Request,
    background_tasks: BackgroundTasks,
    dataset_id: str,
    force: bool = False,
    user: User = Depends(get_admin_user),
):
    """Compute the parcel crosswalk for GovMap layers too large for the idx
    mirror (``app/services/nadlan_layer_links.py``).

    ``dataset_id`` is one dataset id or several, comma-separated; they run one
    after the other, in the order given, and the run stops at the first
    failure. Only datasets that belong to a נדל"ן לעם cube are accepted — the
    cube is what says whether the layer is matched by containment or by radius.
    ``force`` rebuilds a layer whose crosswalk is already at its latest version.
    Progress: GET /api/admin/nadlan/layer-links/state."""
    from app.services import append_store as _as
    from app.services import nadlan_layer_links, nadlan_layers
    if not _as.is_configured():
        raise HTTPException(status_code=409, detail="Append DB is not configured")
    if nadlan_layer_links.is_building():
        raise HTTPException(status_code=409, detail="a layer crosswalk is already building")
    known = {d for c in nadlan_layers.registry() for d in c["datasets"]}
    wanted = [d.strip() for d in dataset_id.split(",") if d.strip()]
    for d in wanted:
        parse_uuid(d, "dataset_id")
    unknown = [d for d in wanted if d not in known]
    if unknown or not wanted:
        raise HTTPException(status_code=422,
                            detail=f"not a cube dataset: {', '.join(unknown) or '(none)'}")
    background_tasks.add_task(_run_layer_links_bg, wanted, force)
    logger.info("layer links build %s started by %s", wanted, user.email)
    return {"status": "started", "datasets": wanted,
            "message": "Building in the background; poll GET /api/admin/nadlan/layer-links/state."}


@router.get("/nadlan/layer-links/state")
@limiter.limit("30/minute")
async def nadlan_layer_links_state(request: Request, user: User = Depends(get_admin_user)):
    """Per-layer crosswalk state: generation, version, counts, timing, and the
    size the crosswalk table takes on disk."""
    from app.services import append_store as _as
    from app.services import nadlan_layer_links
    if not _as.is_configured():
        raise HTTPException(status_code=409, detail="Append DB is not configured")
    state = await nadlan_layer_links.get_state()
    sizes = {}
    try:
        pool = await _as.get_pool()
        async with pool.acquire() as conn:
            for t in (nadlan_layer_links.FEATURES_TABLE,):
                sizes[t] = await conn.fetchval(
                    "SELECT pg_total_relation_size(to_regclass($1))", f"public.{t}")
    except Exception:  # noqa: BLE001 — tables not created yet
        pass
    return {"building": nadlan_layer_links.is_building(), "layers": state,
            "table_bytes": sizes}


async def _run_registers_bg(only_missing: bool) -> None:
    from app.services import nadlan_registers
    try:
        res = await nadlan_registers.build(only_missing=only_missing)
        logger.info("registers build (admin) done: %s", res)
    except Exception:  # noqa: BLE001
        logger.exception("registers build (admin) crashed")


@router.post("/nadlan/registers/build")
@limiter.limit("5/minute")
async def nadlan_registers_build(
    request: Request,
    background_tasks: BackgroundTasks,
    only_missing: bool = False,
    user: User = Depends(get_admin_user),
):
    """Re-link every גוש/חלקה register to the parcels it names
    (``app.services.nadlan_registers``). Runs nightly after the field-flags
    recompute; this runs it now. ``only_missing`` links just the tables not
    linked yet. Progress: GET /api/admin/nadlan/registers/state."""
    from app.services import append_store as _as
    from app.services import nadlan_registers
    if not _as.is_configured():
        raise HTTPException(status_code=409, detail="Append DB is not configured")
    if nadlan_registers.is_building():
        raise HTTPException(status_code=409, detail="the registers are already building")
    background_tasks.add_task(_run_registers_bg, only_missing)
    logger.info("registers build started by %s (only_missing=%s)", user.email, only_missing)
    return {"status": "started",
            "message": "Building in the background; poll GET /api/admin/nadlan/registers/state."}


@router.get("/nadlan/registers/state")
@limiter.limit("30/minute")
async def nadlan_registers_state(request: Request, user: User = Depends(get_admin_user)):
    """Per source table: which columns were read as גוש/חלקה, rows linked,
    status (ok / too_large / no_columns / failed)."""
    from app.services import append_store as _as
    from app.services import nadlan_registers
    if not _as.is_configured():
        raise HTTPException(status_code=409, detail="Append DB is not configured")
    try:
        tables = await nadlan_registers.state()
    except Exception:  # noqa: BLE001 — not built yet
        tables = []
    return {"building": nadlan_registers.is_building(), "tables": tables}


async def _run_harvest_bg(phase: str, per_col_cap: int):
    from app.services import settlement_harvest
    try:
        if phase == "scan":
            res = await settlement_harvest.harvest_scan(per_col_cap=per_col_cap)
        elif phase == "llm":
            res = await settlement_harvest.harvest_llm_pass()
        elif phase == "provenance":
            res = await settlement_harvest.harvest_provenance(per_col_cap=per_col_cap)
        else:
            res = await settlement_harvest.harvest(per_col_cap=per_col_cap)
        logger.info("settlement harvest (%s) done: %s", phase, res)
    except Exception:  # noqa: BLE001
        logger.exception("settlement harvest (%s) crashed", phase)


@router.post("/column-aliases/refresh")
@limiter.limit("3/minute")
async def column_aliases_refresh(
    request: Request,
    limit: int = 200,
    force: bool = False,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_admin_user),
):
    """Ingest the Hebrew field dictionaries of GovMap layers into
    public.over_column_aliases, so /data can label machine-named columns.

    Reads the documentation bundle already archived on each layer's LATEST
    version — no call to GovMap. Version-gated: a layer already ingested at its
    current version is skipped unless ``force``. The scheduler runs the same
    thing in small chunks; this is the button for doing it now."""
    from app.services import append_store as _as
    from app.services import column_aliases
    if not _as.is_configured():
        raise HTTPException(status_code=409, detail="Append DB is not configured")
    try:
        res = await column_aliases.refresh(db, limit=limit, force=force)
    except Exception as e:  # noqa: BLE001
        logger.exception("column alias refresh failed")
        raise HTTPException(status_code=500, detail=f"refresh failed: {e}")
    logger.info("column aliases refreshed by %s: %s", user.email, res)
    return {"status": "ok", **res}


@router.get("/column-aliases/stats")
@limiter.limit("30/minute")
async def column_aliases_stats(request: Request, user: User = Depends(get_admin_user)):
    """Coverage of the column-caption index: how many tables and columns carry a
    Hebrew alias, and how many layers have been read."""
    from app.services import column_aliases
    return await column_aliases.stats()


@router.post("/settlements/harvest")
@limiter.limit("3/minute")
async def settlements_harvest(
    request: Request,
    background_tasks: BackgroundTasks,
    phase: str = "full",          # "scan" (SQL only) | "llm" (map pending) | "full"
    per_col_cap: int = 3000,
    user: User = Depends(get_admin_user),
):
    """Scan every profiler-flagged locality/authority column across all datasets,
    resolve real values through the index, and collect the misses in
    over_settlement_unresolved (status='pending'); the LLM pass then maps what it
    can (status='llm_mapped', writing new aliases) and leaves the rest
    'unresolved' for review. ``phase=scan`` runs the fast SQL pass only (visible
    incrementally); ``phase=llm`` maps the pending rows; ``full`` does both.
    Background (a 558-table scan can exceed the HTTP timeout)."""
    from app.services import append_store as _as
    if not _as.is_configured():
        raise HTTPException(status_code=409, detail="Append DB is not configured")
    phase = phase if phase in ("scan", "llm", "provenance", "full") else "full"
    background_tasks.add_task(_run_harvest_bg, phase, per_col_cap)
    logger.info("settlement harvest (%s) started by %s", phase, user.email)
    return {"status": "started", "phase": phase,
            "message": "Harvest running in the background; watch over_settlement_unresolved."}


# ---------------------------------------------------------------------------
# Memory diagnostics
#
# Added while chasing a leak that killed this 512MB dyno ~19 times a day: the
# RSS floor climbed from ~190MB at boot to ~500MB over a few hours and never
# came back down. Two explanations were argued convincingly from the code and
# both turned out to be wrong, so this exists to answer the question with a
# measurement from the running process instead of another reading of the
# source.
#
# Everything here is opt-in and admin-only. The type histogram is cheap enough
# to call on a live dyno; tracemalloc is NOT (it allocates per tracked block,
# which on an instance already near its ceiling can be the thing that pushes
# it over), so it starts only when explicitly asked and can be stopped again.
# ---------------------------------------------------------------------------

_mem_baseline: dict = {"at": None, "rss_kb": None, "types": None, "snapshot": None}


def _rss_kb() -> int | None:
    """Resident set size in KB, straight from /proc — no psutil dependency.

    Returns None off Linux (local dev on Windows/macOS), where the caller
    just reports the object counts without an RSS figure.
    """
    try:
        with open("/proc/self/status") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
    except Exception:
        pass
    return None


def _type_histogram(top: int = 40) -> list[dict]:
    """Live object count per type, biggest first.

    A leak shows up here as a type whose count keeps climbing between two
    calls — which is what distinguishes an actual leak (objects retained)
    from a high-water mark the allocator simply never returned to the OS
    (RSS stays up, counts do not).
    """
    import gc
    from collections import Counter

    counts: Counter = Counter()
    for obj in gc.get_objects():
        try:
            counts[type(obj).__qualname__] += 1
        except Exception:
            continue
    return [{"type": t, "count": c} for t, c in counts.most_common(top)]


@router.get("/memory")
@limiter.limit("10/minute")
async def memory_state(
    request: Request,
    top: int = 40,
    user: User = Depends(get_admin_user),
):
    """Cheap, always-safe snapshot of what this process is holding.

    Safe to hit on production at any time: it walks the GC's object list and
    counts types, which costs CPU for a moment but allocates almost nothing.
    """
    import gc
    import tracemalloc

    gc.collect()  # so counts reflect retained objects, not collectable garbage
    from app.database import engine
    from app.services import heap

    pool = getattr(engine, "pool", None)
    rss = _rss_kb()
    # The comparison that settles "leak or fragmentation": live Python bytes
    # against resident bytes. When RSS climbs and traced_kb doesn't, nothing
    # is being retained — the pages are just not going back to the OS.
    traced_kb = tracemalloc.get_traced_memory()[0] // 1024 if tracemalloc.is_tracing() else None
    return {
        "rss_kb": rss,
        "traced_kb": traced_kb,
        "untraced_kb": (rss - traced_kb) if rss is not None and traced_kb is not None else None,
        "gc_counts": gc.get_count(),
        "gc_stats": gc.get_stats(),
        "tracked_objects": len(gc.get_objects()),
        "asyncio_tasks": len(asyncio.all_tasks()),
        "db_pool": pool.status() if pool is not None and hasattr(pool, "status") else None,
        "types": _type_histogram(top),
        "tracemalloc_on": tracemalloc.is_tracing(),
        "malloc_trim_available": heap.unavailable_reason() is None,
        "malloc_trim_unavailable_reason": heap.unavailable_reason(),
        "baseline_at": _mem_baseline["at"],
    }


@router.post("/memory/trim")
@limiter.limit("10/minute")
async def memory_trim(
    request: Request,
    user: User = Depends(get_admin_user),
):
    """Trim the heap now and report what it bought.

    The scheduler does this every 5 minutes; this is the manual version, and
    the quickest way to demonstrate the mechanism on a live process — call it
    while RSS sits high and watch the number drop in one step. A large
    ``freed_kb`` is itself the proof that the memory was free all along and
    merely un-returned.
    """
    from app.services import heap

    before = _rss_kb()
    result = heap.trim()
    after = _rss_kb()
    return {
        "trimmed": result,
        "unavailable_reason": heap.unavailable_reason(),
        "rss_kb_before": before,
        "rss_kb_after": after,
        "freed_kb": (before - after) if before is not None and after is not None else None,
    }


@router.post("/memory/baseline")
@limiter.limit("6/minute")
async def memory_baseline(
    request: Request,
    tracemalloc_on: bool = False,
    nframes: int = 1,
    user: User = Depends(get_admin_user),
):
    """Mark 'here is normal' so a later call can report what grew since.

    Pass ``tracemalloc_on=1`` to also start tracemalloc and take an allocation
    snapshot — that gives file:line attribution in /memory/growth, at the cost
    of real overhead on a dyno that is already tight. Leave it off first: the
    type histogram alone usually says whether anything is being retained at
    all, and that answer decides whether the expensive tool is worth running.
    """
    import gc
    import tracemalloc

    gc.collect()
    if tracemalloc_on and not tracemalloc.is_tracing():
        tracemalloc.start(max(1, min(nframes, 10)))
    _mem_baseline["at"] = datetime.now(timezone.utc).isoformat()
    _mem_baseline["rss_kb"] = _rss_kb()
    _mem_baseline["types"] = {d["type"]: d["count"] for d in _type_histogram(400)}
    _mem_baseline["snapshot"] = tracemalloc.take_snapshot() if tracemalloc.is_tracing() else None
    logger.info("memory baseline taken by %s (tracemalloc=%s)", user.email, tracemalloc.is_tracing())
    return {
        "baseline_at": _mem_baseline["at"],
        "rss_kb": _mem_baseline["rss_kb"],
        "tracemalloc_on": tracemalloc.is_tracing(),
    }


@router.get("/memory/growth")
@limiter.limit("10/minute")
async def memory_growth(
    request: Request,
    limit: int = 25,
    user: User = Depends(get_admin_user),
):
    """What grew since the baseline — the actual leak-hunting call.

    ``types`` ranks object types by how many more of them exist now than at
    the baseline; a genuine leak puts a steadily climbing type at the top.
    ``allocations`` is present only if the baseline was taken with
    tracemalloc on, and attributes the growth in bytes to file:line.
    """
    import gc
    import tracemalloc

    if not _mem_baseline["at"]:
        raise HTTPException(status_code=409, detail="No baseline yet — POST /api/admin/memory/baseline first")

    gc.collect()
    now_types = {d["type"]: d["count"] for d in _type_histogram(400)}
    base_types = _mem_baseline["types"] or {}
    deltas = [
        {"type": t, "now": c, "was": base_types.get(t, 0), "delta": c - base_types.get(t, 0)}
        for t, c in now_types.items()
    ]
    deltas.sort(key=lambda d: d["delta"], reverse=True)

    allocations = None
    if _mem_baseline["snapshot"] is not None and tracemalloc.is_tracing():
        current = tracemalloc.take_snapshot()
        allocations = [
            {"where": str(s.traceback), "size_diff_kb": s.size_diff // 1024,
             "count_diff": s.count_diff}
            for s in current.compare_to(_mem_baseline["snapshot"], "lineno")[:limit]
        ]

    rss_now = _rss_kb()
    return {
        "baseline_at": _mem_baseline["at"],
        "rss_kb_was": _mem_baseline["rss_kb"],
        "rss_kb_now": rss_now,
        "rss_kb_delta": (rss_now - _mem_baseline["rss_kb"])
        if rss_now is not None and _mem_baseline["rss_kb"] is not None else None,
        "types": deltas[:limit],
        "allocations": allocations,
    }


@router.post("/memory/tracemalloc/stop")
@limiter.limit("6/minute")
async def memory_tracemalloc_stop(
    request: Request,
    user: User = Depends(get_admin_user),
):
    """Turn tracemalloc back off and drop the stored snapshot.

    Worth calling as soon as the question is answered — the tracking overhead
    is exactly the kind of steady overhead we are here to hunt.
    """
    import tracemalloc

    was = tracemalloc.is_tracing()
    if was:
        tracemalloc.stop()
    _mem_baseline["snapshot"] = None
    logger.info("tracemalloc stopped by %s (was_tracing=%s)", user.email, was)
    return {"was_tracing": was, "tracemalloc_on": tracemalloc.is_tracing()}
