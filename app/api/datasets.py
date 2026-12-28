import logging
import time

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Request, Response, status
from pydantic import BaseModel, TypeAdapter, field_validator
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.utils import parse_uuid, require_http_url, sanitize_ckan_name, scraper_url_slug
from app.auth.dependencies import get_admin_user, get_current_user, is_admin
from app.database import get_db, release_connection
from app.models.organization import Organization
from app.models.tracked_dataset import TrackedDataset
from app.models.user import User
from app.rate_limit import limiter
from app.services.ckan_client import ckan_client
from app.services.dataset_lookup import find_datasets_for_url
from app.services.odata_client import odata_client
from app.services import archive_state, ckan_coverage, source_registry
from app.services.storage_client import is_parquet_only
from app.services.swr_cache import SWRCache
from app.config import settings

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/datasets", tags=["datasets"])


class TrackRequest(BaseModel):
    ckan_id: str | None = None
    source_type: str = "ckan"  # "ckan" | "scraper" | "govmap"
    source_url: str | None = None
    title: str | None = None
    scraper_config: dict | None = None
    # Both null → fall back to DEFAULT_POLL_INTERVAL, or to the cadence the
    # source's manifest declares when a registered source recognises the URL.
    poll_interval: int | None = None
    preferred_interval: int | None = None
    resource_id: str | None = None
    # Subset of source resources to mirror. Required (>=1) for new CKAN
    # datasets — see _validate_resource_ids. Ignored for scrapers.
    resource_ids: list[str] | None = None
    storage_mode: str = "full_snapshot"  # "full_snapshot" | "append_only"
    append_key: str | None = None  # column name when storage_mode="append_only"
    # Bounds the append seen-set to a sliding window of N versions (opt-in).
    # Needed for high-churn live boards (e.g. flights, polled every 15 min)
    # where an unbounded seen-set would grow without limit. Leave null for
    # slow-cadence append datasets (e.g. the vehicle registry).
    seen_window_versions: int | None = None

    _check_source_url = field_validator("source_url")(require_http_url)


class UpdateRequest(BaseModel):
    poll_interval: int | None = None
    is_active: bool | None = None
    # Unpublish (true) or publish again (false): status 'active' <-> 'hidden'.
    # See app/services/dataset_visibility.py.
    hidden: bool | None = None
    title: str | None = None
    organization_id: str | None = None  # "" or null to clear; UUID to assign
    storage_mode: str | None = None  # "full_snapshot" | "append_only"
    append_key: str | None = None  # only meaningful when storage_mode="append_only"
    # Sliding-window bound for the append seen-set; <=0 or null clears it.
    seen_window_versions: int | None = None
    # Content-diff mode for a heavy append_only registry: dedup by full-row hash
    # (capture changes to existing rows, not just new keys) via a COPY-staged
    # set-based diff. First poll migrates the table. null = leave unchanged.
    capture_changes: bool | None = None
    # "full" (scrape→download→upload to ODATA→version) | "local_only"
    # (scrape→download to the worker machine, skip ODATA upload + version).
    upload_mode: str | None = None
    # Per-dataset storage destination: "odata" | "r2" | "local". Supersedes
    # upload_mode when given ("local" maps to upload_mode=local_only).
    storage_target: str | None = None
    # History window (docs/history-phase2-plan.md): closed rows older than this
    # many days are deleted from SQL once their Parquet part on R2 is verified.
    # null removes it (export only, nothing deleted); absent leaves it. >= 30.
    history_window_days: int | None = None
    # Whether the scraper downloads the actual document files (PDF/Word/…) and
    # archives them as a ZIP, vs catalog-only (index CSV only). Stored in
    # scraper_config; honored by mevaker/idf/health engines.
    download_files: bool | None = None
    # Treat this dataset's tabular resources as PARTITIONS of one NEON table
    # rather than separate grains, overriding the per-resource split (see
    # worker.neon_per_resource). Stored in scraper_config. Setting it changes
    # only where the NEXT push writes; the rows already loaded stay in the
    # per-resource tables until a reseed
    # (POST /api/admin/datasets/{id}/seed-neon?apply=true&reset=true) replays
    # them into the merged one.
    neon_single_table: bool | None = None
    # Columns a later version may FILL IN where an earlier one left them empty
    # (the deals register's settlement_code). A reseed collapses the twins this
    # makes (append_store.collapse_fill_twins). Stored in scraper_config; an
    # empty list removes it.
    fill_twin_columns: list[str] | None = None
    # New: replace the tracked-resources set. Empty list ([]) is rejected
    # so an admin can't accidentally orphan a CKAN dataset; pass null to
    # leave unchanged.
    resource_ids: list[str] | None = None
    # Acknowledge the new_resources_at_source alert without adding any.
    dismiss_new_resources: bool | None = None
    # Force the next poll to redo the snapshot: nulls last_modified (so the
    # unchanged-metadata_modified check is bypassed → forced_repoll path) and
    # clears last_error. Used to re-run a dataset whose last poll failed for a
    # now-fixed reason (e.g. an IAP-blocked attachment) without changing the
    # tracked-resource set or deleting version history.
    force_repoll: bool | None = None
    # Re-point the dataset at a different source page. The reason this exists:
    # GovMap renumbers layer ids, and its own failure message tells the admin to
    # "update the dataset's lay= id" — an instruction the API had no way to
    # carry out. Re-pointing keeps the dataset and its whole version history;
    # only where the next scrape looks changes.
    source_url: str | None = None
    _check_source_url = field_validator("source_url")(require_http_url)
    # Admin escape hatch: merge arbitrary keys into scraper_config for
    # per-dataset engine tuning that has no dedicated field yet (e.g.
    # idf_recursion_root for a hub whose children sit under a sibling path).
    # Keys with a null value are removed. Shallow merge; other keys untouched.
    scraper_config_merge: dict | None = None


async def _apply_source_url(ds: TrackedDataset, raw: str, db) -> str:
    """Validate a re-point and return the URL to store.

    Refuses to leave the dataset pointing at nothing (empty), and refuses a
    GovMap URL with no parseable ``lay=`` — that would silently turn every
    future scrape into "No 'lay' param in URL". CKAN datasets are addressed by
    package name, not by a stored URL, so re-pointing them here is meaningless
    and is rejected rather than quietly ignored.
    """
    url = (raw or "").strip()
    if not url:
        raise HTTPException(status_code=400, detail="source_url cannot be empty")
    if ds.source_type == "ckan":
        raise HTTPException(
            status_code=400,
            detail="A CKAN dataset is addressed by its package name, not by source_url",
        )
    if ds.source_type == "govmap":
        from app.api.govmap import parse_govmap_url
        if not parse_govmap_url(url):
            raise HTTPException(
                status_code=400,
                detail="Invalid govmap.gov.il layer URL (missing lay=<id>)",
            )
    # Re-pointing at a layer some OTHER dataset already tracks would recreate
    # exactly the duplicates migration 046 had to merge. Identity match, not
    # string equality — for GovMap that means the layer id, however the URL
    # around it is written.
    existing = await find_datasets_for_url(db, url, strict=True)
    clash = [d for d in existing if str(d["id"]) != str(ds.id)]
    if clash:
        raise HTTPException(
            status_code=400,
            detail=f"That source is already tracked by: {clash[0]['title']}",
        )
    return url


def _validate_storage_mode(mode: str) -> str:
    if mode not in ("full_snapshot", "append_only"):
        raise HTTPException(status_code=400, detail="storage_mode must be 'full_snapshot' or 'append_only'")
    return mode


def _validate_upload_mode(mode: str) -> str:
    if mode not in ("full", "local_only"):
        raise HTTPException(status_code=400, detail="upload_mode must be 'full' or 'local_only'")
    return mode


# The unified per-dataset storage plan the admin picks. It folds two
# orthogonal backend axes into ONE selector:
#   • file destination — where snapshot files (CSV/PDF/ZIP) land:
#       local (worker keeps them) | odata (CKAN mirror) | r2 (object store)
#   • NEON archive — whether tabular rows are ALSO streamed to the NEON
#       append DB (queryable Postgres). NEON-only ("neon") writes rows and
#       stores NO file snapshot; the "+neon" combos do both.
# Encoded in scraper_config as: upload_mode (local), storage_backend
# (odata/r2/neon), and archive_neon (bool, for the r2+neon / odata+neon combos).
VALID_STORAGE_TARGETS = (
    "local",       # files on the worker machine, nothing on OVER
    "odata",       # files → ODATA CKAN mirror (legacy)
    "r2",          # files → Cloudflare R2 object store
    "neon",        # tabular rows → NEON only, no file snapshot
    "r2+neon",     # files → R2  AND  rows → NEON
    "odata+neon",  # files → ODATA AND rows → NEON (legacy combo)
)


def storage_target_of(scraper_config: dict | None) -> str:
    """Derive the unified storage plan from a dataset's scraper_config:
    one of VALID_STORAGE_TARGETS. Falls back to the global STORAGE_BACKEND
    default for the file destination when no per-dataset choice is pinned."""
    sc = scraper_config or {}
    if sc.get("upload_mode") == "local_only":
        return "local"
    backend = sc.get("storage_backend") or settings.storage_backend
    if backend == "neon":
        return "neon"
    if sc.get("archive_neon") and not is_parquet_only(sc):
        return f"{backend}+neon"
    return backend


def apply_history_window(scraper_config: dict | None, days: int | None) -> dict | None:
    """Write (or with None remove) ``history_window_days``; 400 under 30 days.
    Pure, so the rule is testable without a request."""
    from app.services.history_export import validate_window

    try:
        days = validate_window(days)
    except (TypeError, ValueError) as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    sc = dict(scraper_config or {})
    if days is None:
        sc.pop("history_window_days", None)
    else:
        sc["history_window_days"] = days
    return sc or None


def history_window_of(scraper_config: dict | None) -> int | None:
    """The window the export job will actually apply: a value that is not a
    whole number >= 30 (only reachable through scraper_config_merge) reads as
    none, exactly as history_export.window_days_of treats it."""
    from types import SimpleNamespace

    from app.services.history_export import window_days_of

    return window_days_of(SimpleNamespace(scraper_config=scraper_config))


def apply_storage_target(scraper_config: dict | None, target: str) -> dict | None:
    """Return an updated scraper_config for the chosen unified storage plan.

    Keeps the worker-facing ``upload_mode`` contract intact (only ever
    'local_only' or absent — the worker reads it to decide local vs upload),
    pins the file destination in ``storage_backend`` (odata/r2/neon, read by
    the OVER server), and sets ``archive_neon`` for the dual-write combos.
    """
    if target not in VALID_STORAGE_TARGETS:
        raise HTTPException(
            status_code=400,
            detail=f"storage_target must be one of {VALID_STORAGE_TARGETS}",
        )
    sc = dict(scraper_config or {})
    # Reset all three storage keys, then set the ones this plan needs.
    sc.pop("upload_mode", None)
    sc.pop("archive_neon", None)
    sc.pop("storage_backend", None)
    if target == "local":
        sc["upload_mode"] = "local_only"
    elif target == "neon":
        sc["storage_backend"] = "neon"
    elif target.endswith("+neon"):
        sc["storage_backend"] = target.split("+", 1)[0]  # "r2" | "odata"
        sc["archive_neon"] = True
    else:  # "odata" | "r2"
        sc["storage_backend"] = target
    return sc or None


# Scraper ``kind`` markers whose engine emits row-level tabular data (not
# PDF/ZIP files or a catalog index) — these are NEON-eligible even though
# they're ``source_type == "scraper"``. registries.health.gov.il (one flat
# row per entity), municipal-data.org, and gov.il/apps/servicescompass (one
# row per government service) all give SQL-queryable tables; the rows are
# loaded at push time from the in-memory push payload (see
# app/api/worker.py push_version) rather than the CKAN datastore stream.
# Without this, approval downgrades the storage plan to r2 and drops the
# archive_neon opt-in (see admin.approve_request), so the SQL console never
# appears for the dataset.
TABULAR_SCRAPER_KINDS = {"registries", "munidata", "servicescompass", "emun"}

# gov.il's three catch-all page types. Unlike every other hardcoded parser,
# which is keyed to a host of its own, these match ANY page on www.gov.il — so
# they claim a URL first and would leave a manifest source written for one
# specific gov.il page permanently unreachable. A registered source is allowed
# to take a URL from these three, and only these three; the specific hardcoded
# sources (idf, health, knesset, …) stay unshadowable.
GENERIC_GOVIL_PAGE_TYPES = {
    "content_page", "dynamic_collector", "traditional_collector",
}


def dataset_is_neon_eligible(ds) -> bool:
    """Whether the NEON (tabular-rows) archive is meaningful for this dataset.

    NEON stores queryable tabular rows. CKAN/data.gov.il datastore sources
    always produce them; most scraper/govmap sources archive files
    (PDF/ZIP) or a catalog index, not row-level data, so NEON is offered
    for CKAN datasets only. The exception is scrapers whose ``kind`` is in
    ``TABULAR_SCRAPER_KINDS`` (e.g. registries.health.gov.il) — those emit
    tabular rows and get their NEON table populated from the push payload.
    """
    if is_parquet_only(getattr(ds, "scraper_config", None)):
        return False
    if (getattr(ds, "source_type", None) or "ckan") == "ckan":
        return True
    kind = (getattr(ds, "scraper_config", None) or {}).get("kind")
    # Worker-declared sources say so in their manifest (neon_eligible) rather
    # than being listed here. Reads the warm cache — no DB hit, since this runs
    # inside response serialization for every dataset in a list.
    return kind in TABULAR_SCRAPER_KINDS or kind in source_registry.neon_kinds()


def default_storage_target(
    source_type: str | None,
    scraper_config: dict | None,
    neon_eligible: bool,
) -> str:
    """The storage plan a dataset gets when nobody picks one.

    This is the ONE rule. It had been written out three times — the request
    creation path, the approve handler, and the pending list that shows the
    admin what approve is about to do — and the third copy was never updated
    when the other two started defaulting data.gov.il to the dual write. So the
    approval card said "R2 — סנפשוט מלא" for a request that would in fact be
    approved as R2+NEON. Worse than a wrong caption: the select is only sent
    when the admin CHANGES it, so an admin who opened the dropdown and picked
    the plan it already displayed turned a correct default into an explicit
    "r2" the backend then honoured, and the rows never reached the SQL console.

    Three copies of a rule is how that happens, so callers share this one.
    """
    sc = scraper_config or {}
    if (source_type or "ckan") in ("scraper", "govmap"):
        # Files (PDF/ZIP/catalog index) unless the source's own config branch
        # opted into the dual write at creation — e.g. registries.health.gov.il
        # sets archive_neon. Approval must not silently drop that half.
        if sc.get("archive_neon") and neon_eligible:
            return "r2+neon"
        return "r2"
    derived = storage_target_of(scraper_config)
    # data.gov.il is TABULAR — the reason to track it is that the rows become
    # queryable on /data. A plan derived from the global file backend gives
    # archived files and nothing in SQL, so the bare file plan is upgraded to
    # the dual write. Resources with no datastore behind them (XLS/PDF) simply
    # keep the file half; the poll job gates the NEON path on datastore_active.
    # An explicit local/odata/neon plan is a real choice and is left alone.
    if neon_eligible and derived == "r2":
        return "r2+neon"
    return derived


# Cadence used when neither the client nor a source manifest specifies one.
DEFAULT_POLL_INTERVAL = 604800  # weekly


def _invalid_scraper_url_detail() -> str:
    """The 400 message listing what OVER can track.

    Registered (worker-declared) sources are appended at runtime so a source
    added without an OVER deploy still shows up in the error a user sees.
    """
    detail = (
        "Invalid scraper URL — must be a gov.il collector, "
        "idf.il page, practitioners.health.gov.il registry, "
        "registries.health.gov.il registry, "
        "avodata.labor.gov.il scope, mevaker.gov.il reports, "
        "geo.mot.gov.il (חצב) portal, apps.education.gov.il "
        "חוזרי מנכ\"ל portal, jda.gov.il (הרשות לפיתוח "
        "ירושלים), jeden.co.il (חברת עדן) tenders portal, "
        "knesset.gov.il committee (KNS_Committee ODATA), "
        "municipal-data.org (מצב השלטון המקומי) metric, "
        "or gov.il/apps/servicescompass (מצפן השירותים הממשלתיים)"
    )
    registered = source_registry.registry_source_names()
    if registered:
        detail += ". Also registered: " + ", ".join(registered)
    return detail


def _apply_neon_opt_in(manifest, sc: dict) -> dict:
    """Turn on the dual R2+SQL write for a dataset of a ``neon_eligible``
    manifest, in place. The one rule for every creation path (admin, request,
    companion, per-file).

    A manifest speaks for the whole source; one of its url_patterns may say its
    datasets are ``parquet_only``, and those never get a row table."""
    if is_parquet_only(sc):
        sc.pop("archive_neon", None)
    elif getattr(manifest, "neon_eligible", False):
        sc.setdefault("archive_neon", True)
    return sc


def _apply_registry_match(match, sc: dict) -> dict:
    """Merge a manifest's scraper_config under the caller-supplied one.

    Caller keys win: an admin tuning a single dataset (via scraper_config on
    the request) must not be overwritten by the manifest default.

    A manifest that declares ``neon_eligible`` also gets ``archive_neon`` — the
    dual R2+NEON write — turned on here, which is what every hardcoded tabular
    kind (registries, munidata, emun, servicescompass) does in its own branch
    above. Without it a manifest source declared itself SQL-queryable and then
    silently wasn't: approve_request defaults a scraper dataset to plain R2
    unless its config already carries the opt-in, so the rows were archived as
    files and never reached the SQL console, and nothing in the approval flow
    said so. (The same trap the hardcoded kinds hit — see the note on
    TABULAR_SCRAPER_KINDS.) An admin choosing a plan on approve still wins.
    """
    merged = dict(match.scraper_config)
    merged.update(sc)
    return _apply_neon_opt_in(match.manifest, merged)


# A page's file list, not a file system: bounded, and each entry a plain path.
MAX_SELECTED_FILES = 1000
MAX_SELECTED_FILE_LENGTH = 500


def _apply_file_selection(match, sc: dict, selected: list[str] | None) -> dict:
    """Write the picker's choice into ``scraper_config["files"]``.

    Only for a source whose manifest declares ``file_picker`` — otherwise the
    key is dropped rather than stored, because a config key no engine reads is
    a promise the dataset does not keep. Ignored when empty: every engine here
    treats "no selection" as "whatever the page itself lists", which is the
    right default and not the same as "nothing".
    """
    if not selected or not getattr(match.manifest, "file_picker", False):
        return sc
    cleaned: list[str] = []
    seen: set[str] = set()
    for raw in selected[:MAX_SELECTED_FILES]:
        if not isinstance(raw, str):
            continue
        path = raw.strip()[:MAX_SELECTED_FILE_LENGTH]
        if path and path not in seen:
            seen.add(path)
            cleaned.append(path)
    if cleaned:
        sc["files"] = cleaned
    return sc


def _normalize_resource_ids(ids: list[str] | None) -> list[str] | None:
    """De-dupe + strip, reject obviously-bad inputs. None passes through
    so callers can distinguish "no change" from "track all"."""
    if ids is None:
        return None
    cleaned: list[str] = []
    seen: set[str] = set()
    for rid in ids:
        if not isinstance(rid, str):
            raise HTTPException(status_code=400, detail="resource_ids must be a list of strings")
        s = rid.strip()
        if s and s not in seen:
            cleaned.append(s)
            seen.add(s)
    return cleaned


class TagBrief(BaseModel):
    id: str
    name: str

    model_config = {"from_attributes": True}


class ArchiveState(BaseModel):
    """What the dataset's archive actually holds, derived from its LATEST
    version's ``resource_mappings`` — see app/services/archive_state.py.

    The storage PLAN (``storage_target``) says what was configured; this says what
    is there. They disagree far more often than the UI ever showed: a >50k-row
    CKAN dataset not opted into NEON keeps a plan of "r2" while archiving only a
    metadata stub.

    ``fidelity`` is null when the endpoint didn't load the latest version (the
    unpaginated public catalog deliberately doesn't — pulling 1,090 mappings,
    some carrying thousands of row hashes in ``_appendonly_seen``, is exactly the
    payload that OOM-killed the 512MB dyno before). Null renders as nothing;
    ``"none"`` is the measured claim that nothing is archived.
    """
    fidelity: str | None = None      # full | rows | files | sample | none | tiered
    file_store: str = "none"         # r2 | odata | mixed | none  (ACTUAL)
    row_store: str = "none"          # neon | none
    sample_of: int | None = None     # source row count behind a stub
    mismatch: list[str] = []         # plan-vs-reality flags (admin surface)


async def latest_mappings_for(db: AsyncSession, ds_ids: list) -> dict:
    """``{dataset_id: resource_mappings}`` for the highest-numbered version of
    each dataset in ``ds_ids``.

    Joins on ``max(version_number)`` rather than using ``DISTINCT ON`` so the
    query also runs on the SQLite DBs the unit tests build. Callers must keep
    ``ds_ids`` bounded (a page, or one dataset) — mappings are unbounded JSONB.
    """
    if not ds_ids:
        return {}
    from sqlalchemy import and_, func
    from app.models.version_index import VersionIndex

    newest = (
        select(
            VersionIndex.tracked_dataset_id.label("did"),
            func.max(VersionIndex.version_number).label("vn"),
        )
        .where(VersionIndex.tracked_dataset_id.in_(ds_ids))
        .group_by(VersionIndex.tracked_dataset_id)
        .subquery()
    )
    rows = (await db.execute(
        select(VersionIndex.tracked_dataset_id, VersionIndex.resource_mappings)
        .join(
            newest,
            and_(
                VersionIndex.tracked_dataset_id == newest.c.did,
                VersionIndex.version_number == newest.c.vn,
            ),
        )
    )).all()
    return {did: mappings for did, mappings in rows}


def archive_state_for(ds, mappings: dict | None, *, has_versions: bool,
                      has_deleted_parts: bool = False) -> ArchiveState:
    """Derive one dataset's ArchiveState. ``mappings`` is its latest version's
    (None when it has no versions); ``has_deleted_parts`` whether part of its
    history now lives only in R2 (history_export.datasets_with_deleted_parts)."""
    from app.services.history_export import history_tier_of
    from app.services.storage_client import dataset_archives_neon, dataset_stores_files

    return ArchiveState(**archive_state.describe(
        mappings,
        has_versions=has_versions,
        plan=storage_target_of(ds.scraper_config),
        archives_neon=dataset_archives_neon(ds),
        stores_files=dataset_stores_files(ds),
        has_deleted_parts=has_deleted_parts,
        cold=history_tier_of(ds) == "cold",
    ))


class DatasetResponse(BaseModel):
    id: str
    ckan_id: str
    ckan_name: str
    title: str
    organization: str | None
    organization_id: str | None = None
    organization_title: str | None = None
    odata_dataset_id: str | None
    poll_interval: int
    is_active: bool
    status: str = "active"
    last_polled_at: str | None
    last_modified: str | None
    version_count: int = 0
    # WHO asked for the tracking. Personal data: populated only when the
    # serializer is called with ``with_requester=True``, which only the
    # admin-gated list does. The public catalog (GET /api/datasets) is loaded
    # by the home page for every anonymous visitor and must never carry it
    # (reported 2026-10-04: 75 datasets exposed name + email in devtools).
    requester_name: str | None = None
    requester_email: str | None = None
    resource_id: str | None = None
    resource_name: str | None = None
    requester_notes: str = ""
    source_url: str = ""
    source_type: str = "ckan"
    storage_mode: str = "full_snapshot"
    append_key: str | None = None
    upload_mode: str = "full"  # "full" | "local_only"
    # Unified storage plan: local | odata | r2 | neon | r2+neon | odata+neon
    storage_target: str = "odata"
    # Days a closed row stays in SQL before its verified Parquet copy on R2 is
    # the only one (history_export). None = export only, nothing deleted.
    history_window_days: int | None = None
    # "cold" when the dataset was moved whole to Parquet on R2 (phase 4).
    history_tier: str = "hot"
    # Whether the NEON (tabular-rows) options are meaningful for this source
    # (CKAN only). The admin UI greys NEON out when false.
    neon_eligible: bool = True
    # DIFF mode (append_only only): dedup by full-row hash so CHANGES to existing
    # rows are captured, via a COPY-staged set diff + a one-time table migration.
    # Heavy — reserved for rare cases (e.g. the vehicle registry). Default off.
    capture_changes: bool = False
    # What the archive ACTUALLY holds (vs. what storage_target was set to).
    # Populated only where the latest version is loaded — see ArchiveState. Left
    # null (not an empty object) elsewhere so the unpaginated public catalog,
    # already ~1MB over 1,090 rows, doesn't carry 1,090 useless placeholders.
    archive: ArchiveState | None = None
    last_error: str | None = None
    last_error_at: str | None = None
    # Set when the publisher has REMOVED the source this dataset tracks (see
    # TrackedDataset.source_gone_at). The archive stays fully readable — this
    # only tells the reader that no further versions are coming, and that what
    # is here may be the last public copy.
    source_gone_at: str | None = None
    # Reader-facing reason to distrust the LATEST version's contents (see
    # TrackedDataset.import_warning). A perfect row count is not proof of a
    # faithful import — a contour layer can come back complete and flattened
    # to points. Null when there is no known problem.
    import_warning: str | None = None
    import_warning_at: str | None = None
    resource_ids: list[str] | None = None
    new_resources_at_source: list[dict] | None = None
    tags: list[TagBrief] = []
    # Content field-flags metadata (e.g. {"has_locality": true}); see
    # app/services/field_flags.py. Empty until the recompute job has run.
    field_flags: dict = {}

    model_config = {"from_attributes": True}


def _build_source_url(ds: TrackedDataset) -> str:
    """Compute the source URL for a tracked dataset."""
    if ds.source_type in ("scraper", "govmap", "cbs") and ds.source_url:
        return ds.source_url
    org = ds.organization or ""
    name = ds.ckan_name or ""
    base = f"https://data.gov.il/he/datasets/{org}/{name}"
    if ds.resource_id:
        base = f"{base}/{ds.resource_id}"
    return base


def build_dataset_response(
    ds, requester, org, version_count: int,
    *, latest_mappings: dict | None = None, with_archive: bool = False,
    with_requester: bool = False, has_deleted_parts: bool = False,
) -> DatasetResponse:
    """Serialize one tracked dataset row for the list endpoints.

    Shared by the public catalog (``GET /api/datasets``) and the paginated
    admin list (``GET /api/admin/datasets``) so the two can never drift —
    the admin cards read fields (storage plan, neon eligibility, new
    resources) that only exist here.

    ``with_archive`` opts into the plan-vs-reality derivation, which needs the
    dataset's latest ``resource_mappings``. The paginated admin list passes it;
    the unpaginated public catalog does not (see ArchiveState on why).

    ``with_requester`` opts into the requester's name and email. Only the
    admin list may pass it — the public catalog is anonymous, and whoever
    opens it in devtools must not learn who asked for each dataset.
    """
    archive = (
        archive_state_for(ds, latest_mappings, has_versions=version_count > 0,
                          has_deleted_parts=has_deleted_parts)
        if with_archive else None
    )
    return DatasetResponse(
        archive=archive,
        id=str(ds.id),
        ckan_id=ds.ckan_id,
        ckan_name=ds.ckan_name,
        title=ds.title,
        organization=ds.organization,
        organization_id=str(ds.organization_id) if ds.organization_id else None,
        organization_title=org.title if org else None,
        odata_dataset_id=ds.odata_dataset_id,
        poll_interval=ds.poll_interval,
        is_active=ds.is_active,
        status=ds.status,
        last_polled_at=ds.last_polled_at.isoformat() if ds.last_polled_at else None,
        last_modified=ds.last_modified,
        requester_name=(
            requester.display_name if (with_requester and requester) else None
        ),
        requester_email=(
            requester.email if (with_requester and requester) else None
        ),
        resource_id=ds.resource_id,
        resource_name=None,  # resource name is already in the title
        source_url=_build_source_url(ds),
        source_type=ds.source_type or "ckan",
        storage_mode=ds.storage_mode or "full_snapshot",
        append_key=(ds.scraper_config or {}).get("append_key"),
        upload_mode=(ds.scraper_config or {}).get("upload_mode", "full"),
        storage_target=storage_target_of(ds.scraper_config),
        history_window_days=history_window_of(ds.scraper_config),
        history_tier="cold" if (ds.scraper_config or {}).get("history_tier") == "cold" else "hot",
        neon_eligible=dataset_is_neon_eligible(ds),
        capture_changes=bool((ds.scraper_config or {}).get("capture_changes")),
        last_error=ds.last_error,
        last_error_at=ds.last_error_at.isoformat() if ds.last_error_at else None,
        source_gone_at=ds.source_gone_at.isoformat() if ds.source_gone_at else None,
        import_warning=ds.import_warning,
        import_warning_at=ds.import_warning_at.isoformat() if ds.import_warning_at else None,
        resource_ids=ds.resource_ids,
        new_resources_at_source=ds.new_resources_at_source,
        version_count=version_count,
        tags=[TagBrief(id=str(t.id), name=t.name) for t in ds.tags],
        field_flags=ds.field_flags or {},
    )


async def _build_public_catalog(db: AsyncSession) -> bytes:
    """The public catalog, serialized once — see list_tracked."""
    from app.models.version_index import VersionIndex
    from sqlalchemy import func
    from sqlalchemy.orm import selectinload

    # The requester (users row behind created_by) is deliberately NOT joined:
    # this response is anonymous and the serializer is told so below, so the
    # user's name and email never reach the wire from here. The admin list
    # (app/api/admin.py) is the one place that joins and opts in.
    result = await db.execute(
        select(TrackedDataset, Organization)
        .options(selectinload(TrackedDataset.tags))
        .outerjoin(Organization, TrackedDataset.organization_id == Organization.id)
        .where(
            TrackedDataset.status.in_(["active", "pending"]),
            # ~2,900 auto-generated one-per-Knesset-committee-meeting rows
            # (app/api/knesset.py _parse_knesset_url) dwarf the rest of the
            # catalog (a few thousand vs a few hundred). They're bulk-managed
            # (their own poll schedule, no individual admin card), not part
            # of the browsable/manageable catalog this endpoint serves — and
            # returning all of them here (HomePage catalog, AdminPage, this
            # response's join+serialize cost) was a major contributor to the
            # 512MB-dyno OOM crashes on every admin page load.
            TrackedDataset.ckan_name.notlike("knesset-committee-single-%"),
        )
        .order_by(TrackedDataset.created_at.desc())
    )
    rows = result.unique().all()

    # Get version counts for all datasets in one query
    count_result = await db.execute(
        select(VersionIndex.tracked_dataset_id, func.count(VersionIndex.id))
        .group_by(VersionIndex.tracked_dataset_id)
    )
    version_counts = dict(count_result.all())
    # Build response — no external API calls here (performance critical)
    return _PUBLIC_CATALOG_ADAPTER.dump_json([
        build_dataset_response(ds, None, org, version_counts.get(ds.id, 0))
        for ds, org in rows
    ])


_PUBLIC_CATALOG_ADAPTER = TypeAdapter(list[DatasetResponse])
# The query behind this list was the most expensive statement on the database
# (~1.2s a call, thousands of calls a day), and the list is the same for every
# caller. Served from memory; stale-while-revalidate past a minute (see
# app/services/swr_cache.py), so a newly approved dataset shows within ~1 min.
public_catalog_cache = SWRCache("public_catalog", _build_public_catalog, ttl_seconds=60.0)


@router.get("", response_model=list[DatasetResponse])
# Anonymous, and once heavy: a 3-way join + selectinload(tags) + a catalog-wide
# VersionIndex count, with no pagination — the very cost that contributed to the
# 512MB-dyno OOMs noted above. Now cached, but 30/minute still stops a single
# client from replaying a 2MB response in a loop.
@limiter.limit("30/minute")
async def list_tracked(
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    """Public endpoint — lists all active/pending tracked datasets."""
    body = await public_catalog_cache.get(db)
    # Already validated and serialized against DatasetResponse when built.
    return Response(content=body, media_type="application/json")


# What only an admin may set when creating a dataset; see track_dataset.
_ADMIN_ONLY_TRACK_FIELDS = ("scraper_config", "storage_mode", "append_key",
                            "seen_window_versions")


def _without_admin_only_fields(body: "TrackRequest", user: User) -> "TrackRequest":
    """``body`` as sent for an admin; with the admin-only fields at their
    defaults for anyone else."""
    if is_admin(user):
        return body
    return body.model_copy(update={
        f: TrackRequest.model_fields[f].default for f in _ADMIN_ONLY_TRACK_FIELDS})


@router.post("", response_model=DatasetResponse, status_code=status.HTTP_201_CREATED)
async def track_dataset(
    body: TrackRequest,
    background_tasks: BackgroundTasks,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    requested_interval = (
        body.preferred_interval if body.preferred_interval is not None else body.poll_interval
    )
    interval = max(requested_interval or DEFAULT_POLL_INTERVAL, settings.min_poll_interval)

    # Signing in is an attribution gate any Google account passes, not trust.
    # A non-admin's request is created pending, and approval carried its
    # config through as sent — so a free-form scraper_config (the dict the
    # worker acts on) and the storage knobs are the admin's to set, exactly as
    # the anonymous /requests endpoint refuses them. The site's own forms
    # never send these fields.
    body = _without_admin_only_fields(body, user)

    storage_mode = _validate_storage_mode(body.storage_mode)

    # Determine status based on admin privilege
    dataset_status = "active" if is_admin(user) else "pending"

    # ---- Scraper-type dataset ----
    if body.source_type == "scraper":
        if not body.source_url:
            raise HTTPException(status_code=400, detail="source_url is required for scraper datasets")
        if not body.title:
            raise HTTPException(status_code=400, detail="title is required for scraper datasets")

        # Parse the URL — try gov.il first, then idf.il, then
        # practitioners.health.gov.il, then avodata.labor.gov.il.
        # The validators don't overlap (different hosts) so order is
        # cosmetic, but gov.il is by far the common case.
        from app.api.govil import _parse_govil_url
        from app.api.idf import _parse_idf_url
        from app.api.health import _parse_health_url
        from app.api.registries import _parse_registries_url
        from app.api.avodata import _parse_avodata_url
        from app.api.munidata import _parse_munidata_url
        from app.api.emun import _parse_emun_url
        from app.api.mevaker import _parse_mevaker_url
        from app.api.hatzav import _parse_hatzav_url
        from app.api.mankal import _parse_mankal_url
        from app.api.jda import _parse_jda_url
        from app.api.eden import _parse_eden_url
        from app.api.knesset import _parse_knesset_url
        from app.api.servicescompass import _parse_servicescompass_url
        page_type, collector_name = _parse_govil_url(body.source_url)
        origin = "gov.il"
        slug_prefix = "govil-scraper"
        mirror_prefix = "gov-versions-scraper"
        if not collector_name:
            page_type, collector_name = _parse_idf_url(body.source_url)
            if collector_name:
                origin = "idf.il"
                slug_prefix = "idf-scraper"
                mirror_prefix = "gov-versions-idf"
        if not collector_name:
            page_type, collector_name = _parse_health_url(body.source_url)
            if collector_name:
                origin = "practitioners.health.gov.il"
                slug_prefix = "health-scraper"
                mirror_prefix = "gov-versions-health"
        if not collector_name:
            page_type, collector_name = _parse_registries_url(body.source_url)
            if collector_name:
                origin = "registries.health.gov.il"
                slug_prefix = "registries-scraper"
                mirror_prefix = "gov-versions-registries"
        if not collector_name:
            page_type, collector_name = _parse_avodata_url(body.source_url)
            if collector_name:
                origin = "avodata.labor.gov.il"
                slug_prefix = "avodata-scraper"
                mirror_prefix = "gov-versions-avodata"
        if not collector_name:
            page_type, collector_name = _parse_munidata_url(body.source_url)
            if collector_name:
                origin = "municipal-data.org"
                slug_prefix = "munidata-scraper"
                mirror_prefix = "gov-versions-munidata"
        if not collector_name:
            page_type, collector_name = _parse_emun_url(body.source_url)
            if collector_name:
                origin = "govextra.gov.il"
                slug_prefix = "emun-scraper"
                mirror_prefix = "gov-versions-emun"
        if not collector_name:
            page_type, collector_name = _parse_mevaker_url(body.source_url)
            if collector_name:
                origin = "mevaker.gov.il"
                slug_prefix = "mevaker-scraper"
                mirror_prefix = "gov-versions-mevaker"
        if not collector_name:
            page_type, collector_name = _parse_hatzav_url(body.source_url)
            if collector_name:
                origin = "geo.mot.gov.il"
                slug_prefix = "hatzav-scraper"
                mirror_prefix = "gov-versions-hatzav"
        if not collector_name:
            page_type, collector_name = _parse_mankal_url(body.source_url)
            if collector_name:
                origin = "apps.education.gov.il"
                slug_prefix = "mankal-scraper"
                mirror_prefix = "gov-versions-mankal"
        if not collector_name:
            page_type, collector_name = _parse_jda_url(body.source_url)
            if collector_name:
                origin = "jda.gov.il"
                slug_prefix = "jda-scraper"
                mirror_prefix = "gov-versions-jda"
        if not collector_name:
            page_type, collector_name = _parse_eden_url(body.source_url)
            if collector_name:
                origin = "jeden.co.il"
                slug_prefix = "eden-scraper"
                mirror_prefix = "gov-versions-eden"
        if not collector_name:
            page_type, collector_name = _parse_knesset_url(body.source_url)
            if collector_name:
                origin = "knesset.gov.il"
                slug_prefix = "knesset-scraper"
                mirror_prefix = "gov-versions-knesset"
        if not collector_name:
            page_type, collector_name = _parse_servicescompass_url(body.source_url)
            if collector_name:
                origin = "www.gov.il"
                slug_prefix = "servicescompass-scraper"
                mirror_prefix = "gov-versions-servicescompass"
        # Declarative sources the worker registered (app/services/source_registry).
        # Deliberately LAST: a manifest regex can never capture a URL one of the
        # hardcoded parsers above already claims, however broadly it's written.
        # The one exception is gov.il's own catch-alls (see
        # GENERIC_GOVIL_PAGE_TYPES) — those match every page on the site by
        # construction, so a source written for ONE of those pages has to be
        # able to claim it, or it could never be written at all.
        registry_match = None
        if not collector_name or page_type in GENERIC_GOVIL_PAGE_TYPES:
            registry_match = await source_registry.classify_url(db, body.source_url)
            if registry_match:
                page_type = registry_match.page_type
                collector_name = registry_match.collector_name
                origin = registry_match.manifest.resolved_origin
                slug_prefix = registry_match.manifest.slug_prefix
                mirror_prefix = registry_match.manifest.mirror_prefix
                if requested_interval is None:
                    # The matched PATTERN's cadence when it declares one: a
                    # source's corpora can differ enormously in cost (a whole
                    # channel history is ~680 page reads, its newest-messages
                    # feed is one), and one source-wide default has to be
                    # wrong for one of them.
                    interval = max(
                        registry_match.poll_interval,
                        settings.min_poll_interval,
                    )
        if not collector_name:
            raise HTTPException(status_code=400, detail=_invalid_scraper_url_detail())

        # Build a unique slug that includes a hash of the full source URL,
        # so two URLs with the same collector path (e.g. /collectors/policies
        # with different officeId query params) don't collide on the same mirror.
        unique_slug = scraper_url_slug(collector_name, body.source_url)
        ckan_id = f"{slug_prefix}-{unique_slug}"
        ckan_name = unique_slug

        # Duplicate check by source-URL IDENTITY, not string equality, so a
        # trailing slash / "www." / reordered params can't slip a second copy
        # of an already-tracked page past it.
        existing = await find_datasets_for_url(db, body.source_url, strict=True)
        if existing:
            raise HTTPException(
                status_code=400,
                detail=f"Dataset already tracked: {existing[0]['title']}",
            )

        mirror_name = f"{mirror_prefix}-{unique_slug}"

        # Create mirror on odata.org.il for active datasets
        odata_dataset_id = None
        if dataset_status == "active" and settings.odata_api_key:
            try:
                mirror = await odata_client.create_dataset(
                    name=mirror_name,
                    title=f"[Versions] {body.title}",
                    owner_org=settings.odata_owner_org,
                    notes=odata_client.NOTES_SCRAPER,
                    extras=[
                        {"key": "source_type", "value": "scraper"},
                        {"key": "source_url", "value": body.source_url},
                        {"key": "auto_managed", "value": "true"},
                    ],
                )
                odata_dataset_id = mirror["id"]
            except Exception as e1:
                logger.warning("Mirror create failed: %s", e1)
                try:
                    mirror = await odata_client.package_show(mirror_name)
                    odata_dataset_id = mirror["id"]
                except Exception as e2:
                    logger.error("Mirror find also failed: %s", e2)

        # Start empty (NOT {"download_files": False}) so each per-type branch's
        # `setdefault("download_files", True)` can actually take effect — the
        # old default pre-seeded False, which silently neutered the True
        # defaults for mevaker/idf/health (they scraped catalog-only, no docs).
        # Types with no branch fall back to download_files=False at poll time
        # (worker.py: `ds.scraper_config or {"download_files": False}`).
        sc = dict(body.scraper_config or {})
        if body.append_key:
            sc["append_key"] = body.append_key
        # Raw collector API URLs are collected locally (see poll_job /
        # services.datacollector_client) — the external scraper only
        # understands SPA URLs and was returning HTML for these. The
        # ``kind`` marker tells the poller to take the local path.
        if page_type == "data_collector_api":
            sc["kind"] = "datacollector_api"
        elif page_type and page_type.startswith("idf_"):
            # IDF pages are scraped by the external worker via a
            # Playwright-backed module (govscraper.scrapers.idf). The
            # worker dispatches on scraper_config.kind, so this marker
            # is what makes it pick the right scraper.
            # The page_type startswith check (rather than == "idf_unit")
            # absorbs older values like "idf_prosecution" from any cached
            # parse and keeps the branch alive if we re-split into
            # per-section types later.
            # max_depth / max_docs are section-aware: Orders portal
            # has ~60 category pages each containing many orders, so
            # it needs deeper recursion + a much higher document cap
            # than the flat Prosecution layout.
            from app.api.idf import get_idf_limits
            depth, docs = get_idf_limits(page_type)
            sc["kind"] = "idf"
            sc.setdefault("download_files", True)
            sc.setdefault("max_depth", depth)
            sc.setdefault("max_docs", docs)
        elif page_type and page_type.startswith("health_"):
            # practitioners.health.gov.il is a SPA backed by REST
            # endpoints behind a WAF — scraped by the external worker
            # via Playwright (govscraper.scrapers.health). Per-registry
            # limits live in app.api.health.get_health_limits;
            # registry_id is duplicated into config so the worker
            # doesn't have to re-parse the URL.
            from app.api.health import get_health_limits
            depth, docs = get_health_limits(page_type)
            registry_id = page_type.split(":", 1)[1] if ":" in page_type else ""
            sc["kind"] = "health_practitioners"
            sc.setdefault("download_files", True)
            sc.setdefault("max_depth", depth)
            sc.setdefault("max_docs", docs)
            if registry_id:
                sc.setdefault("registry_id", registry_id)
        elif page_type and page_type.startswith("registries_"):
            # registries.health.gov.il — a module-federation SPA whose
            # per-registry data lives on an open same-origin JSON API,
            # scraped by the external worker (govscraper.scrapers.registries)
            # with plain httpx. One dataset per registry, one flat row per
            # entity. archive_neon=True makes each dataset a dual R2+NEON
            # write so the tabular rows are SQL-queryable (see
            # app/api/worker.py push_version + app/services/append_store).
            from app.api.registries import get_registries_limits
            depth, docs = get_registries_limits(page_type)
            sc["kind"] = "registries"
            sc.setdefault("download_files", False)
            sc.setdefault("max_depth", depth)
            sc.setdefault("max_docs", docs)
            sc.setdefault("archive_neon", True)
        elif page_type and page_type.startswith("avodata_"):
            # avodata.labor.gov.il index page — fully server-rendered
            # HTML, scraped via plain httpx + bs4 (no Playwright, no
            # scope filtering). The corpus (occupations | education)
            # is stamped so the worker walks the right sitemap family.
            from app.api.avodata import get_avodata_limits, corpus_of_page_type
            depth, docs = get_avodata_limits(page_type)
            sc["kind"] = "avodata"
            sc.setdefault("corpus", corpus_of_page_type(page_type))
            sc.setdefault("download_files", False)
            sc.setdefault("max_depth", depth)
            sc.setdefault("max_docs", docs)
        elif page_type and page_type.startswith("munidata_"):
            # municipal-data.org ("מצב השלטון המקומי", משרד הפנים) — a static
            # Azure dashboard whose data lives in open, content-hash-versioned
            # per-screen JSON files. One dataset per metric, scraped by the
            # external worker (govscraper.scrapers.munidata) with plain httpx
            # (no browser, no files). The (screen, metric) is stamped so the
            # worker doesn't have to re-parse the URL.
            from app.api.munidata import get_munidata_limits, target_of_page_type
            depth, docs = get_munidata_limits(page_type)
            screen_id, metric_id = target_of_page_type(page_type)
            sc["kind"] = "munidata"
            sc.setdefault("download_files", False)
            sc.setdefault("max_depth", depth)
            sc.setdefault("max_docs", docs)
            # One flat per-authority table per metric — archive_neon=True makes
            # each dataset a dual R2+NEON write so the rows are SQL-queryable and
            # exposed row-level via the append/data API (like registries).
            sc.setdefault("archive_neon", True)
            if screen_id:
                sc.setdefault("screen_id", screen_id)
            if metric_id:
                sc.setdefault("metric_id", metric_id)
        elif page_type and page_type.startswith("emun_"):
            # govextra.gov.il/pmo/emun ("מערכת אמו״ן", משרד ראש הממשלה) — the
            # public dashboard for follow-up on government-decision
            # implementation. The mini-site is one embedded Looker Studio
            # report over BigQuery; the external worker
            # (govscraper.scrapers.emun) reads the published report config and
            # pulls every data component over Looker's embed RPCs with plain
            # httpx (no browser, no files). One dataset for the whole
            # dashboard. archive_neon=True mirrors the tidy per-cell table into
            # NEON so the dashboard's numbers are SQL-queryable and diffable
            # month over month (like munidata / registries).
            from app.api.emun import get_emun_limits
            depth, docs = get_emun_limits(page_type)
            sc["kind"] = "emun"
            sc.setdefault("download_files", False)
            sc.setdefault("max_depth", depth)
            sc.setdefault("max_docs", docs)
            sc.setdefault("archive_neon", True)
        elif page_type and page_type.startswith("servicescompass_"):
            # gov.il/apps/servicescompass ("מצפן השירותים הממשלתיים", מערך
            # הדיגיטל הלאומי) — the whole weekly services table AND the
            # finished Excel export are baked into one page. The external
            # worker (govscraper.scrapers.servicescompass) warms GovILSession
            # (Cloudflare), attaches the embedded .xlsx unchanged (→ R2) and
            # parses its sheet into rows. archive_neon=True mirrors those rows
            # into NEON so the weekly snapshot is SQL-queryable and diffable.
            from app.api.servicescompass import get_servicescompass_limits
            depth, docs = get_servicescompass_limits(page_type)
            sc["kind"] = "servicescompass"
            sc.setdefault("download_files", True)
            sc.setdefault("max_depth", depth)
            sc.setdefault("max_docs", docs)
            sc.setdefault("archive_neon", True)
        elif page_type and page_type.startswith("mevaker_"):
            # mevaker.gov.il — State Comptroller reports from the
            # SharePoint Digital Library's anonymous JSON REST service.
            # Plain httpx + bs4; one row per audit task with PDF + Word
            # downloaded.
            from app.api.mevaker import get_mevaker_limits, type_hebrew_of
            depth, docs = get_mevaker_limits(page_type)
            sc["kind"] = "mevaker"
            sc.setdefault("download_files", True)
            ptype = type_hebrew_of(page_type)
            if ptype:
                sc.setdefault("publication_type", ptype)
            sc.setdefault("max_depth", depth)
            sc.setdefault("max_docs", docs)
        elif page_type and page_type.startswith("hatzav_"):
            # geo.mot.gov.il (חצב) — CATALOG-ONLY. The layer catalog ships
            # as static JS, scraped via plain httpx (no Playwright). One row
            # per layer, with each layer's data.gov.il download URLs as
            # columns. We do NOT mirror the files: data.gov.il bot-blocks
            # automated/bulk downloads (Google IAP), so the headless worker
            # can't fetch them — that's the in-browser GovScraper extension's
            # job. download_files=False; the worker also forces it off.
            from app.api.hatzav import get_hatzav_limits
            depth, docs = get_hatzav_limits(page_type)
            sc["kind"] = "hatzav"
            sc.setdefault("download_files", False)
            sc.setdefault("max_depth", depth)
            sc.setdefault("max_docs", docs)
        elif page_type and page_type.startswith("mankal_"):
            # apps.education.gov.il/Mankal (חוזרי מנכ"ל) — whole-corpus,
            # server-rendered ASP.NET HTML scraped via plain httpx + bs4.
            # The worker walks the three ?siduri= sequences (Horaa/Hodaa/
            # Chozer). Attached PDFs/Word live on meyda.education.gov.il
            # (plain IIS, no WAF) so files ARE mirrored.
            from app.api.mankal import get_mankal_limits, corpus_of_page_type
            depth, docs = get_mankal_limits(page_type)
            sc["kind"] = "mankal"
            sc.setdefault("corpus", corpus_of_page_type(page_type))
            sc.setdefault("download_files", True)
            sc.setdefault("max_depth", depth)
            sc.setdefault("max_docs", docs)
            # 20-year archive → some source links have rotted (~2% dead in a
            # sample, likely higher in old items). Tolerate scattered dead
            # links so link-rot never blocks the whole collection from
            # publishing (the completeness gate default is 10%).
            sc.setdefault("max_missing_fraction", 0.25)
        elif page_type and page_type.startswith("jda_"):
            # jda.gov.il (הרשות לפיתוח ירושלים) — three static, non-paginated
            # WordPress archive pages (מכרזים / הודעות לפי תקנות חובת
            # המכרזים / החלטות ועדת המכרזים), each its own corpus. Plain
            # httpx + bs4, no WAF. Attached PDFs live on a CloudFront CDN
            # host and ARE mirrored.
            from app.api.jda import get_jda_limits, corpus_of_page_type
            depth, docs = get_jda_limits(page_type)
            sc["kind"] = "jda"
            sc.setdefault("corpus", corpus_of_page_type(page_type))
            sc.setdefault("download_files", True)
            sc.setdefault("max_depth", depth)
            sc.setdefault("max_docs", docs)
            # Incremental archive mode: the worker walks the full page each
            # poll but downloads/stores only genuinely-new documents (keyed on
            # a checkpoint of known file URLs) and writes no version when
            # nothing changed — so twice-daily polling stays cheap. Routed on
            # the worker via archive_type == "jda".
            sc.setdefault("archive", True)
            sc.setdefault("archive_type", "jda")
        elif page_type and page_type.startswith("eden_"):
            # jeden.co.il (חברת עדן) — two procurement tabs (מכרזים / החלטות
            # ועדת מכרזים) share one custom-theme page, selected by the URL's
            # ?category= marker. Plain httpx + bs4, no WAF; files on
            # jeden.co.il mirrored. Same incremental-archive path as jda.
            from app.api.eden import get_eden_limits, corpus_of_page_type
            depth, docs = get_eden_limits(page_type)
            sc["kind"] = "eden"
            sc.setdefault("corpus", corpus_of_page_type(page_type))
            sc.setdefault("download_files", True)
            sc.setdefault("max_depth", depth)
            sc.setdefault("max_docs", docs)
            sc.setdefault("archive", True)
            sc.setdefault("archive_type", "eden")
        elif page_type == "knesset_mmm":
            # main.knesset.gov.il MMM (מרכז המחקר והמידע) research documents —
            # whole-corpus dataset. SharePoint search behind a Radware challenge;
            # the worker does a Playwright cookie warmup then httpx-paginates and
            # mirrors each PDF (fs.knesset.gov.il, open host).
            from app.api.knesset import get_knesset_limits, mmm_max_docs_override
            depth, docs = get_knesset_limits(page_type)
            sc["kind"] = "knesset_mmm"
            sc.setdefault("download_files", True)
            sc.setdefault("max_depth", depth)
            # An optional ?max_docs=N on the source URL caps the run — used to
            # register a bounded smoke before the full ~6,500-doc backfill.
            sc.setdefault("max_docs", mmm_max_docs_override(body.source_url) or docs)
        elif page_type and page_type.startswith("knesset_"):
            # knesset.gov.il committee protocols — the open ODATA-v4 feed
            # (KNS_Committee → KNS_CommitteeSession → protocol docs). Plain
            # httpx + manual $skip paging in the worker; one row per protocol
            # document, each protocol file (.doc/.pdf on fs.knesset.gov.il,
            # plain host) mirrored. Each committee (grouped by CategoryID, or a
            # single committee Id) is its own dataset; the scope is carried in
            # config so the worker needn't re-parse the URL.
            from app.api.knesset import get_knesset_limits, scope_of_page_type
            depth, docs = get_knesset_limits(page_type)
            sc["kind"] = "knesset"
            sc.setdefault("download_files", True)
            sc.setdefault("max_depth", depth)
            sc.setdefault("max_docs", docs)
            scope = scope_of_page_type(page_type)
            if scope:
                sc.setdefault("committee_scope", scope[0])   # "category" | "single"
                sc.setdefault("committee_scope_id", scope[1])
        elif page_type == "content_page":
            # gov.il /he/pages/{name} — a guide page whose substance IS its
            # attachments (grants-grants chapterIndex=5 is 21 balance-grant
            # spreadsheets + 23 explanatory PDFs, and nothing else). With no
            # branch here the config stayed empty and the worker fell back to
            # download_files=False, so we tracked the list of documents and
            # archived none of them. The lists are small — tens of files, not
            # thousands — so there is no cap to set.
            sc.setdefault("download_files", True)
        elif registry_match:
            # A worker-declared source: its whole config (including the ``kind``
            # the worker dispatches on) comes from the manifest, so there is no
            # branch to add here when a new source ships.
            sc = _apply_registry_match(registry_match, sc)

        ds = TrackedDataset(
            ckan_id=ckan_id,
            ckan_name=ckan_name,
            title=body.title,
            organization=origin,
            source_type="scraper",
            source_url=body.source_url,
            scraper_config=sc,
            storage_mode=storage_mode,
            odata_dataset_id=odata_dataset_id,
            poll_interval=interval,
            status=dataset_status,
            created_by=user.id,
            last_modified=None,
        )
        if registry_match:
            await apply_registry_labels(db, ds, registry_match)
        db.add(ds)
        await db.commit()
        await db.refresh(ds)

        if dataset_status == "active":
            from app.worker.poll_job import poll_dataset
            background_tasks.add_task(poll_dataset, str(ds.id))

        # An admin tracking a URL whose pattern declares companions gets them
        # too, the way an anonymous request does — and, since an admin opened
        # them, in the same status as the dataset itself rather than queued
        # for an approval nobody else would give.
        if registry_match and getattr(registry_match, "companion_urls", None):
            opened = await _create_companion_requests(
                db, registry_match, status=dataset_status, created_by=user.id)
            if dataset_status == "active":
                from app.worker.poll_job import poll_dataset
                for c in opened:
                    background_tasks.add_task(poll_dataset, c["id"])

        return DatasetResponse(
            id=str(ds.id),
            ckan_id=ds.ckan_id,
            ckan_name=ds.ckan_name,
            title=ds.title,
            organization=ds.organization,
            odata_dataset_id=ds.odata_dataset_id,
            poll_interval=ds.poll_interval,
            is_active=ds.is_active,
            status=ds.status,
            last_polled_at=None,
            last_modified=ds.last_modified,
            source_url=ds.source_url or "",
            source_type=ds.source_type,
            storage_mode=ds.storage_mode or "full_snapshot",
            append_key=(ds.scraper_config or {}).get("append_key"),
            upload_mode=(ds.scraper_config or {}).get("upload_mode", "full"),
        storage_target=storage_target_of(ds.scraper_config),
        history_window_days=history_window_of(ds.scraper_config),
        history_tier="cold" if (ds.scraper_config or {}).get("history_tier") == "cold" else "hot",
        neon_eligible=dataset_is_neon_eligible(ds),
        capture_changes=bool((ds.scraper_config or {}).get("capture_changes")),
            last_error=ds.last_error,
            resource_ids=ds.resource_ids,
            new_resources_at_source=ds.new_resources_at_source,
        )

    # ---- GovMap layer (single URL — bulk is exposed only on the
    # public /requests endpoint to keep the admin path simple) ----
    if body.source_type == "govmap":
        if not body.source_url:
            raise HTTPException(status_code=400, detail="source_url is required for govmap datasets")

        from app.api.govmap import (
            govmap_dataset_origin, parse_govmap_url, build_govmap_title,
            site_layer_defaults, warm_site_titles,
        )
        parsed = parse_govmap_url(body.source_url)
        if not parsed:
            raise HTTPException(status_code=400, detail="Invalid govmap.gov.il layer URL (missing lay=<id>)")

        # Identity match, NOT string equality — same rule as the bulk-add path
        # below and the scraper path above. The map writes the viewport into
        # the URL and a copied link can carry several layers ("?c=...&lay=
        # 228014,228013,228012&z=6"), so comparing strings lets a second copy
        # of an already-tracked layer straight through. That is what created
        # the duplicates migration 035 cleaned up, and this branch — the admin
        # single-add — is where it kept happening afterwards (migration 046).
        existing = await find_datasets_for_url(db, body.source_url, strict=True)
        if existing:
            raise HTTPException(
                status_code=400,
                detail=f"Dataset already tracked: {existing[0]['title']}",
            )

        layer_id = parsed.layer_id
        unique_slug = scraper_url_slug(f"govmap-{layer_id}", body.source_url)
        # An Atlas layer is its own source (see govmap_dataset_origin).
        id_prefix, organization = govmap_dataset_origin(parsed)
        ckan_id = f"{id_prefix}{unique_slug}"
        ckan_name = unique_slug
        # A GovMap sub-site layer (solar potential, Atlas) has its own title
        # and cadence.
        await warm_site_titles([body.source_url])
        site_title, site_interval = site_layer_defaults(body.source_url)
        title = body.title or site_title or build_govmap_title(layer_id)
        if site_interval:
            interval = site_interval

        mirror_name = f"gov-versions-govmap-{unique_slug}"
        odata_dataset_id = None
        if dataset_status == "active" and settings.odata_api_key:
            try:
                mirror = await odata_client.create_dataset(
                    name=mirror_name,
                    title=f"[Versions] {title}",
                    owner_org=settings.odata_owner_org,
                    extras=[
                        {"key": "source_type", "value": "govmap"},
                        {"key": "source_url", "value": body.source_url},
                        {"key": "govmap_layer_id", "value": layer_id},
                        {"key": "auto_managed", "value": "true"},
                    ],
                )
                odata_dataset_id = mirror["id"]
            except Exception as e1:
                logger.warning("Mirror create failed: %s", e1)
                try:
                    mirror = await odata_client.package_show(mirror_name)
                    odata_dataset_id = mirror["id"]
                except Exception as e2:
                    logger.error("Mirror find also failed: %s", e2)

        sc: dict = dict(body.scraper_config or {})
        sc.update({
            "kind": "govmap",
            "layer_id": layer_id,
            "download_files": False,
        })
        if parsed.center_itm:
            sc["center_itm"] = parsed.center_itm

        ds = TrackedDataset(
            ckan_id=ckan_id,
            ckan_name=ckan_name,
            title=title,
            organization=organization,
            source_type="govmap",
            source_url=body.source_url,
            scraper_config=sc,
            storage_mode=storage_mode,
            odata_dataset_id=odata_dataset_id,
            poll_interval=interval,
            status=dataset_status,
            created_by=user.id,
            last_modified=None,
        )
        db.add(ds)
        await db.commit()
        await db.refresh(ds)

        if dataset_status == "active":
            from app.worker.poll_job import poll_dataset
            background_tasks.add_task(poll_dataset, str(ds.id))

        return DatasetResponse(
            id=str(ds.id),
            ckan_id=ds.ckan_id,
            ckan_name=ds.ckan_name,
            title=ds.title,
            organization=ds.organization,
            odata_dataset_id=ds.odata_dataset_id,
            poll_interval=ds.poll_interval,
            is_active=ds.is_active,
            status=ds.status,
            last_polled_at=None,
            last_modified=ds.last_modified,
            source_url=ds.source_url or "",
            source_type=ds.source_type,
            storage_mode=ds.storage_mode or "full_snapshot",
            append_key=None,
            storage_target=storage_target_of(ds.scraper_config),
        history_window_days=history_window_of(ds.scraper_config),
        history_tier="cold" if (ds.scraper_config or {}).get("history_tier") == "cold" else "hot",
            neon_eligible=dataset_is_neon_eligible(ds),
            capture_changes=bool((ds.scraper_config or {}).get("capture_changes")),
            last_error=ds.last_error,
            resource_ids=ds.resource_ids,
            new_resources_at_source=ds.new_resources_at_source,
        )

    # ---- CKAN-type dataset (original flow) ----
    if not body.ckan_id:
        raise HTTPException(status_code=400, detail="ckan_id is required for CKAN datasets")

    resource_ids = _normalize_resource_ids(body.resource_ids)
    # Require explicit resource selection for every NEW CKAN dataset.
    # Existing rows with resource_ids=None are grandfathered as "track all";
    # this only applies at creation time. Single-resource tracking via the
    # legacy `resource_id` field continues to work and is implicitly
    # promoted to a 1-element resource_ids below.
    if not resource_ids and not body.resource_id:
        raise HTTPException(
            status_code=400,
            detail="resource_ids must contain at least one resource id",
        )

    # Check for duplicate (ckan_id + resource_id combination)
    dup_query = select(TrackedDataset).where(TrackedDataset.ckan_id == body.ckan_id)
    if body.resource_id:
        dup_query = dup_query.where(TrackedDataset.resource_id == body.resource_id)
    else:
        dup_query = dup_query.where(TrackedDataset.resource_id.is_(None))
    existing = await db.execute(dup_query)
    if existing.scalar_one_or_none():
        raise HTTPException(status_code=400, detail="Dataset already tracked")

    try:
        pkg = await ckan_client.package_show(body.ckan_id)
    except Exception:
        logger.exception("Failed to fetch dataset %s from data.gov.il", body.ckan_id)
        raise HTTPException(status_code=404, detail="Dataset not found on data.gov.il")

    # Validate every requested resource_id actually lives on the source.
    if resource_ids:
        source_ids = {r["id"] for r in pkg.get("resources", [])}
        bad = [rid for rid in resource_ids if rid not in source_ids]
        if bad:
            raise HTTPException(
                status_code=400,
                detail=f"resource_ids not found on source: {bad}",
            )
    elif body.resource_id:
        # Promote legacy single-resource into resource_ids so polls go
        # through the multi-resource path uniformly.
        resource_ids = [body.resource_id]

    org_name = pkg.get("organization", {}).get("name", "") if pkg.get("organization") else ""

    # Link to local Organization row if it exists (best-effort)
    org_id = None
    if org_name:
        org_row = (await db.execute(
            select(Organization).where(Organization.name == org_name)
        )).scalar_one_or_none()
        if org_row:
            org_id = org_row.id

    # Resolve resource name if tracking a specific resource
    resource_name = None
    if body.resource_id:
        for r in pkg.get("resources", []):
            if r["id"] == body.resource_id:
                resource_name = r.get("name") or r.get("description") or body.resource_id
                break
        if not resource_name:
            raise HTTPException(status_code=404, detail="Resource not found in dataset")

    # Build title: append resource name if tracking a specific resource
    dataset_title = pkg.get("title", pkg["name"])
    if resource_name:
        dataset_title = f"{dataset_title} — {resource_name}"

    mirror_name = f"gov-versions-{sanitize_ckan_name(pkg['name'])}"
    if body.resource_id:
        mirror_name = f"{mirror_name}-{body.resource_id[:8]}"

    # Create mirror dataset on odata.org.il only for active (admin-approved) datasets
    odata_dataset_id = None
    if dataset_status == "active" and settings.odata_api_key:
        try:
            mirror = await odata_client.create_dataset(
                name=mirror_name,
                title=f"[Versions] {dataset_title}",
                owner_org=settings.odata_owner_org,
                extras=[
                    {"key": "source_ckan_id", "value": body.ckan_id},
                    {"key": "source_url", "value": f"{settings.data_gov_il_url}/dataset/{pkg['name']}"},
                    {"key": "auto_managed", "value": "true"},
                ],
            )
            odata_dataset_id = mirror["id"]
        except Exception as e1:
            logger.warning("Mirror create failed: %s", e1)
            try:
                mirror = await odata_client.package_show(mirror_name)
                odata_dataset_id = mirror["id"]
            except Exception as e2:
                logger.error("Mirror find also failed: %s", e2)
    elif dataset_status == "pending":
        logger.info("Dataset %s pending admin approval — skipping odata mirror", body.ckan_id)
    else:
        logger.info("ODATA_API_KEY not set — tracking without odata.org.il mirror")

    ckan_scraper_config = None
    if body.append_key or (body.seen_window_versions and body.seen_window_versions > 0):
        ckan_scraper_config = {}
        if body.append_key:
            ckan_scraper_config["append_key"] = body.append_key
        if body.seen_window_versions and body.seen_window_versions > 0:
            ckan_scraper_config["seen_window_versions"] = body.seen_window_versions

    # data.gov.il is tabular: default a new CKAN dataset to the dual write so
    # its rows reach the NEON append DB and the SQL console, not just its files.
    # Shares default_storage_target with approve and the pending list, so the
    # plan a requester's dataset gets is the plan the admin was shown.
    ckan_scraper_config = apply_storage_target(
        ckan_scraper_config,
        default_storage_target("ckan", ckan_scraper_config, True),
    )

    ds = TrackedDataset(
        ckan_id=body.ckan_id,
        ckan_name=pkg["name"],
        resource_id=body.resource_id,
        resource_ids=resource_ids,
        title=dataset_title,
        organization=org_name,
        organization_id=org_id,
        odata_dataset_id=odata_dataset_id,
        poll_interval=interval,
        status=dataset_status,
        storage_mode=storage_mode,
        scraper_config=ckan_scraper_config,
        created_by=user.id,
        last_modified=None,  # None so first poll always creates version 1
    )
    db.add(ds)
    await db.commit()
    await db.refresh(ds)

    # Auto-trigger first poll for admin-approved datasets
    if dataset_status == "active":
        from app.worker.poll_job import poll_dataset
        background_tasks.add_task(poll_dataset, str(ds.id))

    return DatasetResponse(
        id=str(ds.id),
        ckan_id=ds.ckan_id,
        ckan_name=ds.ckan_name,
        title=ds.title,
        organization=ds.organization,
        odata_dataset_id=ds.odata_dataset_id,
        poll_interval=ds.poll_interval,
        is_active=ds.is_active,
        status=ds.status,
        last_polled_at=None,
        last_modified=ds.last_modified,
        resource_id=ds.resource_id,
        resource_name=resource_name,
        source_type=ds.source_type,
        storage_mode=ds.storage_mode or "full_snapshot",
        append_key=(ds.scraper_config or {}).get("append_key"),
        upload_mode=(ds.scraper_config or {}).get("upload_mode", "full"),
        storage_target=storage_target_of(ds.scraper_config),
        history_window_days=history_window_of(ds.scraper_config),
        history_tier="cold" if (ds.scraper_config or {}).get("history_tier") == "cold" else "hot",
        neon_eligible=dataset_is_neon_eligible(ds),
        capture_changes=bool((ds.scraper_config or {}).get("capture_changes")),
        last_error=ds.last_error,
        resource_ids=ds.resource_ids,
        new_resources_at_source=ds.new_resources_at_source,
    )


@router.patch("/{dataset_id}", response_model=DatasetResponse)
async def update_tracked(
    dataset_id: str,
    body: UpdateRequest,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    from sqlalchemy.orm import selectinload

    uid = parse_uuid(dataset_id, "dataset_id")
    query = (
        select(TrackedDataset)
        .options(selectinload(TrackedDataset.tags))
        .where(TrackedDataset.id == uid)
    )
    result = await db.execute(query)
    ds = result.scalar_one_or_none()
    if not ds:
        raise HTTPException(status_code=404, detail="Dataset not found")

    if body.source_url is not None:
        ds.source_url = await _apply_source_url(ds, body.source_url, db)
        # The layer id is what the scraper resolves from the URL, and what
        # OVER's identity resolver keys on — they must not drift apart.
        if ds.source_type == "govmap":
            from app.api.govmap import parse_govmap_url
            parsed = parse_govmap_url(ds.source_url)
            if parsed:
                cfg = dict(ds.scraper_config or {})
                cfg["layer_id"] = parsed.layer_id
                ds.scraper_config = cfg
        # A re-point is only meaningful if the next poll actually runs: clear
        # the guards that would short-circuit it on unchanged metadata.
        ds.last_modified = None
        ds.last_error = None

    interval_changed = False
    if body.poll_interval is not None:
        new_interval = max(body.poll_interval, settings.min_poll_interval)
        interval_changed = new_interval != ds.poll_interval
        ds.poll_interval = new_interval
    reactivated = False
    if body.is_active is not None:
        reactivated = bool(body.is_active) and not ds.is_active
        ds.is_active = body.is_active
    if body.hidden is not None:
        from app.services.dataset_visibility import HIDDEN_STATUS
        # Only between these two: a pending or rejected request, or a merged
        # duplicate, has its own way back into the catalog.
        if ds.status not in ("active", HIDDEN_STATUS):
            raise HTTPException(
                status_code=409,
                detail="אפשר להסתיר או לפרסם רק מאגר שכבר אושר",
            )
        # Rows in the append DB are readable from the public SQL console
        # whatever the status says, so hiding such a dataset would only look
        # like hiding it.
        from app.services import storage_client as storage
        if body.hidden and storage.dataset_archives_neon(ds):
            raise HTTPException(
                status_code=409,
                detail="השורות של המאגר זמינות בקונסולת ה-SQL הציבורית, "
                       "ולכן הסתרה לא תסגור אותו",
            )
        ds.status = HIDDEN_STATUS if body.hidden else "active"
    if body.storage_mode is not None:
        ds.storage_mode = _validate_storage_mode(body.storage_mode)
    if body.resource_ids is not None:
        new_ids = _normalize_resource_ids(body.resource_ids)
        if not new_ids:
            raise HTTPException(
                status_code=400,
                detail="resource_ids must contain at least one resource id",
            )
        old_ids = list(ds.resource_ids or [])
        if sorted(new_ids) != sorted(old_ids):
            # Force the next poll to redo the snapshot rather than skip on
            # the unchanged metadata_modified check. Without this, resizing
            # a resource set never produces a new version (a stale empty
            # or wrong-set version 1 persists forever) — and the admin's
            # mental model is "I changed what's tracked, the mirror should
            # reflect that on the next run."
            ds.last_modified = None
            ds.last_error = None
        ds.resource_ids = new_ids
        # Setting an explicit subset clears the new-resources alert: the
        # admin has just made an active choice about what to track, and
        # any leftover entries here either got included (no longer "new")
        # or were intentionally skipped.
        ds.new_resources_at_source = None
    if body.dismiss_new_resources:
        ds.new_resources_at_source = None
    if body.force_repoll:
        # See UpdateRequest.force_repoll: re-run the snapshot on next poll.
        ds.last_modified = None
        ds.last_error = None
    if body.scraper_config_merge is not None:
        # Admin escape hatch (see UpdateRequest): shallow-merge into
        # scraper_config; a null value drops the key.
        sc = dict(ds.scraper_config or {})
        for k, v in body.scraper_config_merge.items():
            if v is None:
                sc.pop(k, None)
            else:
                sc[k] = v
        ds.scraper_config = sc or None
    if body.append_key is not None:
        sc = dict(ds.scraper_config or {})
        if body.append_key.strip():
            sc["append_key"] = body.append_key.strip()
        else:
            sc.pop("append_key", None)
        ds.scraper_config = sc or None
    if body.seen_window_versions is not None:
        sc = dict(ds.scraper_config or {})
        if body.seen_window_versions > 0:
            sc["seen_window_versions"] = body.seen_window_versions
        else:
            sc.pop("seen_window_versions", None)
        ds.scraper_config = sc or None
    if body.capture_changes is not None:
        sc = dict(ds.scraper_config or {})
        if body.capture_changes:
            sc["capture_changes"] = True
        else:
            sc.pop("capture_changes", None)
        ds.scraper_config = sc or None
    if body.upload_mode is not None:
        # Stored in scraper_config (no migration) — flows straight to the worker
        # via the /poll response, which returns ds.scraper_config verbatim.
        mode = _validate_upload_mode(body.upload_mode)
        sc = dict(ds.scraper_config or {})
        if mode == "local_only":
            sc["upload_mode"] = "local_only"
        else:
            sc.pop("upload_mode", None)  # "full" is the default — keep config clean
        ds.scraper_config = sc or None

    if body.storage_target is not None:
        # Unified storage plan (local/odata/r2/neon/r2+neon/odata+neon).
        # Applied after upload_mode so it wins if both are sent. Stored in
        # scraper_config (no migration). NEON plans require a tabular (CKAN)
        # source — reject them on a file/catalog source so the admin can't
        # pick an archive that would never write a row.
        if "neon" in body.storage_target and not dataset_is_neon_eligible(ds):
            raise HTTPException(
                status_code=400,
                detail=(
                    "SQL row tables are only available for CKAN (data.gov.il) "
                    "datasets with tabular rows; this source archives files/"
                    "catalog data. Choose 'local', 'r2' or 'odata'."
                ),
            )
        ds.scraper_config = apply_storage_target(ds.scraper_config, body.storage_target)

    if "history_window_days" in body.model_fields_set:
        # Explicit null removes the window; an absent field leaves it alone.
        ds.scraper_config = apply_history_window(ds.scraper_config, body.history_window_days)

    if body.download_files is not None:
        sc = dict(ds.scraper_config or {})
        sc["download_files"] = body.download_files
        ds.scraper_config = sc or None

    if body.fill_twin_columns is not None:
        sc = dict(ds.scraper_config or {})
        cols = [c.strip() for c in body.fill_twin_columns if c and c.strip()]
        if cols:
            sc["fill_twin_columns"] = cols
        else:
            sc.pop("fill_twin_columns", None)
        ds.scraper_config = sc or None

    if body.neon_single_table is not None:
        sc = dict(ds.scraper_config or {})
        sc["neon_single_table"] = body.neon_single_table
        ds.scraper_config = sc or None
        # The catalog lists a dataset's tables from its latest version's
        # mappings, and those do not move until the next push — but the cache
        # in front of it would otherwise keep serving the old shape for the
        # full TTL after a reseed rewrites them.
        from app.services.data_catalog import invalidate_catalog_cache
        invalidate_catalog_cache()

    if body.organization_id is not None:
        if body.organization_id == "":
            ds.organization_id = None
        else:
            org_uid = parse_uuid(body.organization_id, "organization_id")
            org_row = (await db.execute(
                select(Organization).where(Organization.id == org_uid)
            )).scalar_one_or_none()
            if not org_row:
                raise HTTPException(status_code=404, detail="Organization not found")
            ds.organization_id = org_row.id
            # Also update the legacy display string so it stays in sync
            ds.organization = org_row.name

    title_changed = False
    if body.title is not None and body.title.strip() and body.title.strip() != ds.title:
        ds.title = body.title.strip()
        title_changed = True

    await db.commit()
    await db.refresh(ds)

    # Re-register the poll job so a new cadence takes effect NOW. The
    # scheduler holds an APScheduler job per dataset, created at startup and
    # on approve; nothing here used to touch it, so a cadence change only
    # became real at the next deploy (init_scheduler re-reads every dataset).
    # That is invisible and points the wrong way: slowing a heavy dataset down
    # is exactly the case where you need it to stop hammering immediately.
    # add_poll_job replaces an existing job and re-anchors to last_polled_at,
    # so the next fire is "last poll + new interval", not "now + interval".
    #
    # Re-activation needs the same. init_scheduler only registers datasets that
    # are is_active at boot, so a paused dataset has NO job; flipping it back on
    # used to leave it unpolled until some later restart happened to re-read it.
    # (137 Knesset-23/24 committee datasets sat paused from 2026-07-11; the
    # re-activation path must make them poll at once — overdue ⇒ next tick.)
    if (interval_changed or reactivated) and ds.status == "active" and ds.is_active:
        try:
            from app.worker.scheduler import schedule_dataset
            schedule_dataset(ds)   # same job, plus the gone-source cadence
        except Exception as e:
            # A scheduler that refused the job is not a reason to fail the
            # edit — the interval is already committed, and the next restart
            # picks it up the way it always did.
            logger.warning("add_poll_job(%s) after interval change failed: %s", ds.id, e)

    # Propagate title change to odata mirror (best-effort, don't fail the request)
    if title_changed and ds.odata_dataset_id:
        try:
            await odata_client.package_patch(
                ds.odata_dataset_id,
                title=f"[Versions] {ds.title}",
            )
            logger.info("Updated odata mirror title for %s", ds.id)
        except Exception as e:
            logger.warning("Failed to update odata mirror title: %s", e)

    org_title = None
    if ds.organization_id:
        org_row = (await db.execute(
            select(Organization).where(Organization.id == ds.organization_id)
        )).scalar_one_or_none()
        if org_row:
            org_title = org_row.title

    return DatasetResponse(
        id=str(ds.id),
        ckan_id=ds.ckan_id,
        ckan_name=ds.ckan_name,
        title=ds.title,
        organization=ds.organization,
        organization_id=str(ds.organization_id) if ds.organization_id else None,
        organization_title=org_title,
        odata_dataset_id=ds.odata_dataset_id,
        poll_interval=ds.poll_interval,
        is_active=ds.is_active,
        status=ds.status,
        last_polled_at=ds.last_polled_at.isoformat() if ds.last_polled_at else None,
        last_modified=ds.last_modified,
        resource_id=ds.resource_id,
        source_url=_build_source_url(ds),
        source_type=ds.source_type or "ckan",
        storage_mode=ds.storage_mode or "full_snapshot",
        append_key=(ds.scraper_config or {}).get("append_key"),
        upload_mode=(ds.scraper_config or {}).get("upload_mode", "full"),
        storage_target=storage_target_of(ds.scraper_config),
        history_window_days=history_window_of(ds.scraper_config),
        history_tier="cold" if (ds.scraper_config or {}).get("history_tier") == "cold" else "hot",
        neon_eligible=dataset_is_neon_eligible(ds),
        capture_changes=bool((ds.scraper_config or {}).get("capture_changes")),
        last_error=ds.last_error,
        last_error_at=ds.last_error_at.isoformat() if ds.last_error_at else None,
        source_gone_at=ds.source_gone_at.isoformat() if ds.source_gone_at else None,
        import_warning=ds.import_warning,
        import_warning_at=ds.import_warning_at.isoformat() if ds.import_warning_at else None,
        resource_ids=ds.resource_ids,
        new_resources_at_source=ds.new_resources_at_source,
        tags=[TagBrief(id=str(t.id), name=t.name) for t in ds.tags],
        field_flags=ds.field_flags or {},
    )


@router.delete("/{dataset_id}", status_code=status.HTTP_204_NO_CONTENT)
async def untrack_dataset(
    dataset_id: str,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Remove a tracked dataset AND its ODATA mirror package.

    Order:
      1. Call package_delete (+ dataset_purge) on ODATA if we have a mirror.
         Best-effort — ODATA errors are logged but don't block the local row
         deletion; that way a user can always clean up broken state by
         deleting on this side even if ODATA is down.
      2. Remove scrape jobs from the APScheduler so no stale poll runs.
      3. Delete the TrackedDataset row (cascades to VersionIndex via FK).
    """
    uid = parse_uuid(dataset_id, "dataset_id")
    query = select(TrackedDataset).where(TrackedDataset.id == uid)
    result = await db.execute(query)
    ds = result.scalar_one_or_none()
    if not ds:
        raise HTTPException(status_code=404, detail="Dataset not found")

    if ds.odata_dataset_id:
        try:
            await odata_client.package_delete(ds.odata_dataset_id, purge=True)
            logger.info("Deleted ODATA package %s for tracked dataset %s",
                        ds.odata_dataset_id, uid)
        except Exception as e:
            logger.warning(
                "ODATA package_delete failed for %s (tracked %s): %s — "
                "continuing with local delete anyway",
                ds.odata_dataset_id, uid, e,
            )

    # Remove any running poll job so we don't keep polling a deleted dataset
    try:
        from app.worker.scheduler import remove_poll_job
        remove_poll_job(str(uid))
    except Exception as e:
        logger.warning("remove_poll_job(%s) failed: %s", uid, e)

    await db.delete(ds)
    await db.commit()
    logger.info("Tracked dataset %s deleted by %s", uid, user.email)


@router.post("/{dataset_id}/poll")
async def trigger_poll(
    dataset_id: str,
    background_tasks: BackgroundTasks,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    uid = parse_uuid(dataset_id, "dataset_id")
    query = select(TrackedDataset).where(TrackedDataset.id == uid)
    result = await db.execute(query)
    ds = result.scalar_one_or_none()
    if not ds:
        raise HTTPException(status_code=404, detail="Dataset not found")
    # poll_dataset silently skips inactive datasets (its is_active guard), so
    # without this check the admin gets "Poll triggered" and then... nothing —
    # no version, no last_polled_at, no error. Surface the real state instead.
    if not ds.is_active:
        raise HTTPException(
            status_code=409,
            detail="המאגר מושהה (is_active=false) — הפעל אותו מחדש לפני דגימה",
        )

    from app.models.scrape_task import PRIORITY_MANUAL
    from app.worker.poll_job import poll_dataset

    # Manual "retry" from the admin → force a real re-poll (bypass the
    # unchanged-metadata short-circuits) so a stuck dataset actually re-runs.
    # Top priority band: a human clicked and is watching, so this must not
    # queue behind a bulk backfill (and PROMOTES the dataset's task if the
    # backfill already queued one for it — see _create_scrape_task).
    background_tasks.add_task(
        poll_dataset, str(ds.id), force=True, priority=PRIORITY_MANUAL
    )
    return {"message": "Poll triggered", "dataset_id": str(ds.id)}


class SampleRequest(BaseModel):
    """One targeted re-sampling run. See app/services/sampling_runs.py."""
    mode: str = "all"          # all | new | status | item
    status: str | None = None  # required for mode="status"
    item: str | None = None    # required for mode="item" (e.g. a מספר תיק)
    # Take the item list from ANOTHER dataset of the same source instead of
    # discovering it. Two corpora of one source share their items: Jerusalem's
    # documents index must read building FILES, and the register already holds
    # all ~100k of their numbers — so this turns a 31-hour run into a 16-hour
    # one by skipping a re-discovery of a list that is already stored. With
    # ``status``, the filter applies to the SOURCE dataset, which is the only
    # one where the status lives.
    targets_from_dataset: str | None = None
    # A named tracking group the source declares (mode="group") — "the
    # publication clocks", "everything that moved in the past year". The
    # selector lives in the manifest; this only names which one.
    group: str | None = None


@router.get("/{dataset_id}/sampling")
async def sampling_options(
    dataset_id: str,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """What targeted sampling this dataset supports, and what to target.

    Drives the admin panel's four buttons: the modes the source declares, the
    statuses its items are currently at (with an item count each, so choosing a
    status shows how much work it is), and how far each key series has got."""
    from app.services import sampling_runs

    uid = parse_uuid(dataset_id, "dataset_id")
    ds = (await db.execute(
        select(TrackedDataset).where(TrackedDataset.id == uid)
    )).scalar_one_or_none()
    if not ds:
        raise HTTPException(status_code=404, detail="Dataset not found")
    return await sampling_runs.options(ds, db)


@router.post("/{dataset_id}/sample")
async def trigger_sample(
    dataset_id: str,
    body: SampleRequest,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Queue ONE targeted run of this dataset — the whole register, only what's
    new, only the items at a status, or a single item.

    Unlike ``/poll`` this does not go through poll_job: the run's parameters are
    the point, and they belong on the task (migration 047), where the worker
    reads them merged over the dataset's config. Priority is the manual band —
    a human clicked and is waiting.

    At most one active task per dataset (uq_scrape_tasks_active_per_dataset), so
    a PENDING task is RE-AIMED rather than duplicated: the admin's explicit
    target supersedes whatever a routine poll queued. A RUNNING one is refused —
    re-aiming a scrape already in flight would silently mislabel its version.
    """
    from app.services import sampling_runs

    uid = parse_uuid(dataset_id, "dataset_id")
    ds = (await db.execute(
        select(TrackedDataset).where(TrackedDataset.id == uid)
    )).scalar_one_or_none()
    if not ds:
        raise HTTPException(status_code=404, detail="Dataset not found")
    if not ds.is_active:
        raise HTTPException(
            status_code=409,
            detail="המאגר מושהה (is_active=false) — הפעל אותו מחדש לפני דגימה",
        )
    try:
        task, summary, params = await sampling_runs.queue_run(
            ds, db, mode=body.mode, status=body.status, item=body.item,
            targets_from=body.targets_from_dataset, group=body.group,
            actor=user.email)
    except sampling_runs.SamplingBusy as e:
        raise HTTPException(status_code=409, detail=str(e))
    except sampling_runs.SamplingError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return {
        "message": "Sampling run queued",
        "dataset_id": str(ds.id),
        "task_id": str(task.id),
        "mode": params["run_mode"],
        "summary": summary,
        "params": params,
    }


# ---------------------------------------------------------------------------
# Public endpoints (no auth required)
# ---------------------------------------------------------------------------

@router.get("/pending-count")
@limiter.limit("120/minute")
async def pending_count(request: Request, db: AsyncSession = Depends(get_db)):
    """Public, lightweight count of pending tracking requests. Powers the
    subtle "you have requests waiting" dot next to the site title — visible to
    everyone so the admin spots a backlog the moment they land on the site,
    without logging in. Exposes only a number (no titles / requesters).

    Every open tab polls this, so it was the busiest route on the site (~330
    requests a minute on 2026-09-27) and each one took a pool connection. The
    number is served from memory for ``_PENDING_COUNT_TTL`` seconds: a dot that
    appears a minute late costs nothing; a pool slot per page view did. The
    session is created lazily, so a cache hit never touches the pool."""
    now = time.monotonic()
    if _pending_count_cache and now - _pending_count_cache[0] < _PENDING_COUNT_TTL:
        return {"count": _pending_count_cache[1]}
    from sqlalchemy import func
    total = int((await db.execute(
        select(func.count()).select_from(TrackedDataset).where(
            TrackedDataset.status == "pending"
        )
    )).scalar() or 0)
    _pending_count_cache[:] = [now, total]
    return {"count": total}


_PENDING_COUNT_TTL = 60.0
# [monotonic_ts, count]; empty until the first read. A list so the route can
# refill it in place without a `global`.
_pending_count_cache: list = []


@router.get("/ckan-coverage/{ckan_id}")
@limiter.limit("60/minute")
async def ckan_package_coverage(
    ckan_id: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    """What of a data.gov.il collection this site already archives.

    Public on purpose. The picker in the request form used to submit blind:
    the duplicate check ran server-side AFTER the submit, so a reader ticked
    files that were already here and got "already tracked" back as an error.
    Anyone looking at a collection should be able to see, before choosing,
    which of its files are archived, which are queued, and which are still
    open — and a collection already tracked here should offer its remaining
    files rather than dead-ending at a versions page.

    Reads the source live (the resource list is the source's, not ours) and
    the claim state from the same rule the split submit applies.
    """
    try:
        pkg = await ckan_client.package_show(ckan_id)
    except Exception:
        raise HTTPException(status_code=404, detail="Dataset not found")

    resources = pkg.get("resources", [])
    rows = await ckan_coverage.holders(db, pkg.get("id") or ckan_id)
    # The slug and the uuid are both legitimate ckan_ids to have been stored;
    # a dataset requested under one must not read as absent under the other.
    alt = pkg.get("name") if (pkg.get("id") or ckan_id) != pkg.get("name") else None
    if alt:
        seen = {d.id for d in rows}
        rows += [d for d in await ckan_coverage.holders(db, alt) if d.id not in seen]

    entries = ckan_coverage.describe(resources, rows)
    return {
        "ckan_id": pkg.get("id") or ckan_id,
        "ckan_name": pkg.get("name"),
        "title": pkg.get("title") or pkg.get("name"),
        "total": len(entries),
        "collected": sum(1 for e in entries if e["state"] == "collected"),
        "pending": sum(1 for e in entries if e["state"] == "pending"),
        "free": sum(1 for e in entries if e["selectable"]),
        "resources": entries,
    }


class TrackingRequest(BaseModel):
    ckan_id: str | None = None
    source_type: str = "ckan"  # "ckan" | "scraper" | "govmap"
    source_url: str | None = None
    # GovMap supports bulk submission: one request creates one TrackedDataset
    # per URL. Other source_types ignore this field and use source_url.
    source_urls: list[str] | None = None
    title: str | None = None
    resource_id: str | None = None
    resource_ids: list[str] | None = None
    # CKAN only: give every picked resource its OWN TrackedDataset (own poll
    # cadence, own versions page, own NEON table) instead of one dataset that
    # mirrors them all together.
    split_resources: bool = False
    # Registered sources with a file picker (manifest.file_picker + a previewer
    # in app/api/sources.PREVIEWERS): the server-relative paths ticked in the
    # form, stored as scraper_config["files"]. Deliberately NOT a free-form
    # scraper_config — this endpoint is anonymous, and one narrow list of
    # strings is a very different thing to accept from the public than an
    # arbitrary config dict the worker will act on. Empty/absent means "what
    # the page itself lists", which is each engine's own default.
    selected_files: list[str] | None = None
    # Give every ticked file its OWN dataset — own version history, own SQL
    # table — instead of one dataset holding them all as resources. The twin of
    # ``split_resources`` for CKAN packages, and wanted for the same reason: a
    # CBS publication page is a folder of up to 110 unrelated tables, and
    # "אוכלוסייה ביישובים 2024" is a thing someone tracks, not resource #37 of
    # a page. Each entry of selected_files must then be an absolute URL the
    # registry can classify on its own.
    split_files: bool = False

    _check_urls = field_validator("source_url", "source_urls", "selected_files")(
        require_http_url)
    # url → the label the picker showed for that file. The registry can only
    # title a file from its URL, and a filename ("2003.xls", "t7.xls") is not
    # what the site calls the table — so without this the pending queue renders
    # fifty cards that can only be told apart by reading their URLs. Optional
    # and keyed by URL rather than positional, so a mismatch degrades to the
    # manifest title instead of mislabelling a dataset.
    file_titles: dict[str, str] | None = None
    # Null → the manifest's cadence for a registered source, else weekly.
    preferred_interval: int | None = None
    requester_notes: str = ""
    # No requester identity is accepted here, on purpose. This endpoint is
    # anonymous and a tracking request needs no name or contact to be acted
    # on; the forms used to offer a "requester_name" / "requester_contact"
    # pair that the server never read, and after the 2026-10-04 report that
    # the catalog was serving requester details to every visitor, the right
    # amount of personal data to collect from a request is none.


async def apply_registry_labels(db: AsyncSession, ds, match) -> None:
    """File a just-created dataset under the organization and tags its
    manifest pattern names (UrlPattern.tags / .organization).

    Only ever called before the dataset's first commit, so it labels a new
    dataset and never overrides an admin's later choice. Names that do not
    exist are logged and skipped — never created.
    """
    from app.models.organization import Organization
    from app.models.tag import Tag

    org_name = getattr(match, "organization", None)
    if org_name:
        org = (await db.execute(
            select(Organization).where(Organization.name == org_name)
        )).scalar_one_or_none()
        if org is None:
            logger.warning("Manifest organization %r does not exist — not filed", org_name)
        else:
            ds.organization_id = org.id
            ds.organization = org.name

    names = [t for t in (getattr(match, "tags", None) or []) if t]
    if names:
        found = list((await db.execute(
            select(Tag).where(Tag.name.in_(names))
        )).scalars().all())
        missing = set(names) - {t.name for t in found}
        if missing:
            logger.warning("Manifest tags do not exist — skipped: %s", ", ".join(sorted(missing)))
        if found:
            ds.tags = found


async def _create_companion_requests(db: AsyncSession, match, *,
                                     status: str = "pending",
                                     created_by=None) -> list[dict]:
    """Open the datasets a matched pattern declares as belonging with it.

    A source can hold one corpus that is honestly two datasets — a Telegram
    channel is its whole history AND the five-minute feed of what it just
    posted, which differ in cadence, in cost and in what a reader wants from
    them. Without this, tracking a channel means pasting it twice, in two
    spellings, one of which the user has to know exists.

    Each companion URL is classified by the registry exactly like a pasted one,
    so its page_type, config, title and cadence come from its own pattern with
    nothing special-cased here. Companions of a companion are NOT followed:
    ``match_manifests`` fills ``companion_urls`` for whatever it matched, and
    this never recurses, so two patterns naming each other cannot loop.

    Never fatal. The dataset the user actually asked for is already committed
    by the time this runs, and a companion that can't be opened — already
    tracked, or a template that renders to something unrecognised — is
    reported, not raised.
    """
    from app.services.activity_log import log_event

    created: list[dict] = []
    for url in getattr(match, "companion_urls", None) or []:
        try:
            companion = await source_registry.classify_url(db, url)
            if companion is None:
                logger.warning("Companion URL %s matches no pattern — skipped", url)
                continue
            if await find_datasets_for_url(db, url, strict=True):
                continue  # already tracked; nothing to open
            sc = dict(companion.scraper_config)
            sc.setdefault("download_files", False)
            _apply_neon_opt_in(companion.manifest, sc)
            slug = scraper_url_slug(companion.collector_name, url)
            ds = TrackedDataset(
                ckan_id=f"{companion.manifest.slug_prefix}-{slug}",
                ckan_name=slug,
                title=companion.title,
                organization=companion.manifest.resolved_origin,
                source_type="scraper",
                source_url=url,
                scraper_config=sc,
                poll_interval=max(
                    companion.poll_interval, settings.min_poll_interval,
                ),
                status=status,
                created_by=created_by,
                last_modified=None,
            )
            await apply_registry_labels(db, ds, companion)
            db.add(ds)
            await db.commit()
            await log_event(
                event="requested", dataset=ds, status="info",
                actor="request" if status == "pending" else "admin",
                message=("נפתח יחד עם המאגר המשויך (ממתין לאישור)" if status == "pending"
                         else "נפתח יחד עם המאגר המשויך"),
            )
            created.append({"id": str(ds.id), "url": url, "title": companion.title,
                            "poll_interval": ds.poll_interval})
        except Exception:  # noqa: BLE001
            logger.warning("Could not open companion %s", url, exc_info=True)
            await db.rollback()
    return created


MAX_FILE_TITLE_LENGTH = 300


def _file_title(titles: dict[str, str] | None, url: str, match) -> str:
    """The picker's label for a file, else the manifest's URL-derived one."""
    label = (titles or {}).get(url, "")
    if isinstance(label, str) and label.strip():
        return label.strip()[:MAX_FILE_TITLE_LENGTH]
    return match.title


async def _reopen_rejected(
    db: AsyncSession, dataset_id, title: str, interval: int,
) -> str | None:
    """Put a rejected dataset back in the approval queue. Returns its title.

    The title and cadence are refreshed from THIS request, because the reason a
    batch gets rejected and re-requested is usually that the first attempt named
    them badly — carrying the old name forward would re-create the situation
    that got them rejected.
    """
    from app.api.utils import parse_uuid
    from app.services.activity_log import log_event

    # find_datasets_for_url reports ids as strings; the column is a UUID.
    row = (await db.execute(
        select(TrackedDataset).where(
            TrackedDataset.id == parse_uuid(str(dataset_id), "dataset_id"))
    )).scalar_one_or_none()
    if row is None or row.status != "rejected":
        return None
    row.status = "pending"
    if title:
        row.title = title
    row.poll_interval = max(interval, settings.min_poll_interval)
    await db.commit()
    await log_event(event="requested", dataset=row, status="info", actor="request",
                    message="הבקשה נפתחה מחדש לאחר דחייה (ממתינה לאישור)")
    return row.title


async def _create_file_requests(
    db: AsyncSession, urls: list[str], interval: int,
    titles: dict[str, str] | None = None,
) -> dict:
    """One pending dataset per picked file URL.

    Each URL is classified by the registry exactly like a pasted one, so it
    picks up its own page_type, config, title and cadence with nothing
    special-cased here — the same route ``_create_companion_requests`` takes.
    A file the registry does not recognise, or one already tracked, is reported
    rather than raised: with fifty files ticked, one bad entry must not throw
    away the other forty-nine.
    """
    from app.services.activity_log import log_event

    if not urls:
        raise HTTPException(
            status_code=400, detail="Pick at least one file to track separately.",
        )
    results: list[dict] = []
    created = 0
    for url in urls[:MAX_SELECTED_FILES]:
        url = (url or "").strip()
        if not url.startswith("http"):
            results.append({"url": url, "status": "invalid",
                            "error": "not an absolute URL"})
            continue
        try:
            match = await source_registry.classify_url(db, url)
            if match is None:
                results.append({"url": url, "status": "invalid",
                                "error": "no source recognises this file"})
                continue
            existing = await find_datasets_for_url(db, url, strict=True)
            # A REJECTED dataset must not block the file forever. Rejecting a
            # batch is how someone says "not these" — often, as here, because
            # 27 identically-titled cards looked like junk — and it left every
            # one of those files permanently un-addable, answering each new
            # request with "already tracked" about a row nothing will ever
            # scrape. Re-requesting re-opens that row rather than creating a
            # second one for the same URL, which would be a real duplicate.
            revivable = [d for d in existing if d.get("status") == "rejected"]
            blocking = [d for d in existing if d.get("status") != "rejected"]
            if blocking:
                results.append({"url": url, "status": "duplicate",
                                "dataset_id": str(blocking[0]["id"]),
                                "dataset_title": blocking[0]["title"]})
                continue
            if revivable:
                revived = await _reopen_rejected(
                    db, revivable[0]["id"], _file_title(titles, url, match),
                    interval,
                )
                if revived:
                    created += 1
                    results.append({"url": url, "status": "pending",
                                    "name": revived, "reopened": True})
                    continue
            sc = dict(match.scraper_config)
            sc.setdefault("download_files", True)
            _apply_neon_opt_in(match.manifest, sc)
            slug = scraper_url_slug(match.collector_name, url)
            # The picker's label for this file beats the manifest's, which can
            # only be built from the URL. Both are provisional: push_version
            # replaces the title with the source's own on the first scrape.
            title = _file_title(titles, url, match)
            ds = TrackedDataset(
                ckan_id=f"{match.manifest.slug_prefix}-{slug}",
                ckan_name=slug,
                title=title,
                organization=match.manifest.resolved_origin,
                source_type="scraper",
                source_url=url,
                scraper_config=sc,
                poll_interval=max(interval, settings.min_poll_interval),
                status="pending",
                created_by=None,
                last_modified=None,
            )
            db.add(ds)
            await db.commit()
            await log_event(event="requested", dataset=ds, status="info",
                            actor="request",
                            message="התקבלה בקשת גירוד לקובץ (ממתינה לאישור)")
            created += 1
            results.append({"url": url, "status": "pending", "name": title})
        except Exception:  # noqa: BLE001
            logger.warning("Could not open per-file request %s", url, exc_info=True)
            await db.rollback()
            results.append({"url": url, "status": "invalid", "error": "failed"})
    # "Every file was already tracked" is NOT a failure — it is the answer to
    # the question, and it is the normal outcome of re-submitting a page whose
    # files are sitting in the approval queue. Raising 400 here painted a red
    # error over a correct result and read as "the picker is broken"; the
    # per-file results say what actually happened, and the form reports it.
    # A submit where nothing was even RECOGNISED is a different thing and still
    # fails loudly.
    if not created and not any(r["status"] == "duplicate" for r in results):
        raise HTTPException(
            status_code=400,
            detail="None of the picked files is one this site knows how to track.",
        )
    return {"message": "Request submitted", "status": "pending",
            "created": created, "results": results}


@router.post("/requests", status_code=status.HTTP_201_CREATED)
# 10/hour used to bite real users: a rejected submit (duplicate, bad resource)
# costs quota just like an accepted one, so a few false starts locked someone
# out of requesting for an hour.
@limiter.limit("30/hour")
async def submit_tracking_request(
    request: Request,
    body: TrackingRequest,
    db: AsyncSession = Depends(get_db),
):
    """Anonymous endpoint -- anyone can request tracking without login."""

    interval = max(
        body.preferred_interval or DEFAULT_POLL_INTERVAL, settings.min_poll_interval
    )

    # ---- Scraper-type request ----
    if body.source_type == "scraper":
        if not body.source_url:
            raise HTTPException(status_code=400, detail="source_url is required for scraper datasets")
        if not body.title:
            raise HTTPException(status_code=400, detail="title is required for scraper datasets")

        # Try gov.il first, then idf.il, then practitioners.health.gov.il,
        # then avodata.labor.gov.il. Mirrors the admin POST /datasets
        # branch — keep the two in sync.
        from app.api.govil import _parse_govil_url
        from app.api.idf import _parse_idf_url
        from app.api.health import _parse_health_url
        from app.api.registries import _parse_registries_url
        from app.api.avodata import _parse_avodata_url
        from app.api.munidata import _parse_munidata_url
        from app.api.emun import _parse_emun_url
        from app.api.mevaker import _parse_mevaker_url
        from app.api.hatzav import _parse_hatzav_url
        from app.api.mankal import _parse_mankal_url
        from app.api.jda import _parse_jda_url
        from app.api.eden import _parse_eden_url
        from app.api.knesset import _parse_knesset_url
        from app.api.servicescompass import _parse_servicescompass_url
        page_type, collector_name = _parse_govil_url(body.source_url)
        origin = "gov.il"
        slug_prefix = "govil-scraper"
        if not collector_name:
            page_type, collector_name = _parse_idf_url(body.source_url)
            if collector_name:
                origin = "idf.il"
                slug_prefix = "idf-scraper"
        if not collector_name:
            page_type, collector_name = _parse_health_url(body.source_url)
            if collector_name:
                origin = "practitioners.health.gov.il"
                slug_prefix = "health-scraper"
        if not collector_name:
            page_type, collector_name = _parse_registries_url(body.source_url)
            if collector_name:
                origin = "registries.health.gov.il"
                slug_prefix = "registries-scraper"
        if not collector_name:
            page_type, collector_name = _parse_avodata_url(body.source_url)
            if collector_name:
                origin = "avodata.labor.gov.il"
                slug_prefix = "avodata-scraper"
        if not collector_name:
            page_type, collector_name = _parse_munidata_url(body.source_url)
            if collector_name:
                origin = "municipal-data.org"
                slug_prefix = "munidata-scraper"
        if not collector_name:
            page_type, collector_name = _parse_emun_url(body.source_url)
            if collector_name:
                origin = "govextra.gov.il"
                slug_prefix = "emun-scraper"
        if not collector_name:
            page_type, collector_name = _parse_mevaker_url(body.source_url)
            if collector_name:
                origin = "mevaker.gov.il"
                slug_prefix = "mevaker-scraper"
        if not collector_name:
            page_type, collector_name = _parse_hatzav_url(body.source_url)
            if collector_name:
                origin = "geo.mot.gov.il"
                slug_prefix = "hatzav-scraper"
        if not collector_name:
            page_type, collector_name = _parse_mankal_url(body.source_url)
            if collector_name:
                origin = "apps.education.gov.il"
                slug_prefix = "mankal-scraper"
        if not collector_name:
            page_type, collector_name = _parse_jda_url(body.source_url)
            if collector_name:
                origin = "jda.gov.il"
                slug_prefix = "jda-scraper"
        if not collector_name:
            page_type, collector_name = _parse_eden_url(body.source_url)
            if collector_name:
                origin = "jeden.co.il"
                slug_prefix = "eden-scraper"
        if not collector_name:
            page_type, collector_name = _parse_knesset_url(body.source_url)
            if collector_name:
                origin = "knesset.gov.il"
                slug_prefix = "knesset-scraper"
        if not collector_name:
            page_type, collector_name = _parse_servicescompass_url(body.source_url)
            if collector_name:
                origin = "www.gov.il"
                slug_prefix = "servicescompass-scraper"
        # Worker-declared sources — last, so a manifest can never shadow one of
        # the hardcoded parsers above, except gov.il's catch-alls. Mirror of
        # the admin-POST branch.
        registry_match = None
        if not collector_name or page_type in GENERIC_GOVIL_PAGE_TYPES:
            registry_match = await source_registry.classify_url(db, body.source_url)
            if registry_match:
                page_type = registry_match.page_type
                collector_name = registry_match.collector_name
                origin = registry_match.manifest.resolved_origin
                slug_prefix = registry_match.manifest.slug_prefix
                if body.preferred_interval is None:
                    # Pattern cadence over source default — see the twin of
                    # this branch in the tracking path above.
                    interval = max(
                        registry_match.poll_interval,
                        settings.min_poll_interval,
                    )
        if not collector_name:
            raise HTTPException(status_code=400, detail=_invalid_scraper_url_detail())

        # One dataset per ticked file, instead of one dataset holding them all.
        # Runs BEFORE the duplicate check on the pasted URL: the page itself is
        # not being tracked in this mode, so whether the page is already tracked
        # says nothing about the files.
        if body.split_files and registry_match and registry_match.manifest.file_picker:
            return await _create_file_requests(
                db, body.selected_files or [], interval, body.file_titles or {},
            )

        # Duplicate check by source-URL identity — see the admin path above.
        # A REJECTED dataset does not block: rejecting is how an admin says
        # "not this one", not "nobody may ever ask for this again", and a row
        # nothing will ever scrape should not answer a new request with
        # "already tracked".
        #
        # It does not create a second row either. The public lookup no longer
        # shows a rejected dataset (see find_datasets_for_url), so the reader
        # sees the request card for it and asks again; that request re-opens
        # the rejected row in place — a new row for the same URL would be a
        # real duplicate, two datasets fighting over one corpus.
        found = await find_datasets_for_url(db, body.source_url, strict=True)
        existing = [d for d in found if d.get("status") != "rejected"]
        revivable = [d for d in found if d.get("status") == "rejected"]
        if not existing and revivable:
            revived = await _reopen_rejected(
                db, revivable[0]["id"], (body.title or "").strip(), interval,
            )
            if revived:
                companions = await _create_companion_requests(db, registry_match)
                out = {"message": "Request submitted", "status": "pending",
                       "reopened": True}
                if companions:
                    out["companions"] = companions
                return out
        if existing:
            # Name the dataset, as the admin path does. "Already tracked" alone
            # is indistinguishable from a bug when the URL the requester pasted
            # is not the one the dataset is stored under — which is the normal
            # case now that a manifest source recognises every spelling of its
            # corpus, not just the stored one.
            raise HTTPException(
                status_code=400,
                detail=f"Already tracked or requested: {existing[0]['title']}",
            )

        unique_slug = scraper_url_slug(collector_name, body.source_url)
        sc: dict = {"download_files": False}
        if page_type == "data_collector_api":
            sc["kind"] = "datacollector_api"
        elif page_type and page_type.startswith("idf_"):
            # Mirror of the admin-POST branch — keep in sync. Same
            # forward-compat reason for the startswith check.
            # Section-aware limits — see get_idf_limits for the table.
            from app.api.idf import get_idf_limits
            depth, docs = get_idf_limits(page_type)
            sc["kind"] = "idf"
            sc["download_files"] = True
            sc["max_depth"] = depth
            sc["max_docs"] = docs
        elif page_type and page_type.startswith("health_"):
            # Mirror of the admin-POST branch — keep in sync.
            from app.api.health import get_health_limits
            depth, docs = get_health_limits(page_type)
            registry_id = page_type.split(":", 1)[1] if ":" in page_type else ""
            sc["kind"] = "health_practitioners"
            sc["download_files"] = True
            sc["max_depth"] = depth
            sc["max_docs"] = docs
            if registry_id:
                sc["registry_id"] = registry_id
        elif page_type and page_type.startswith("registries_"):
            # Mirror of the admin-POST branch — keep in sync. archive_neon
            # makes each registry a dual R2+NEON write (SQL-queryable rows).
            from app.api.registries import get_registries_limits
            depth, docs = get_registries_limits(page_type)
            sc["kind"] = "registries"
            sc["download_files"] = False
            sc["max_depth"] = depth
            sc["max_docs"] = docs
            sc["archive_neon"] = True
        elif page_type and page_type.startswith("avodata_"):
            # Mirror of the admin-POST branch — keep in sync.
            from app.api.avodata import get_avodata_limits, corpus_of_page_type
            depth, docs = get_avodata_limits(page_type)
            sc["kind"] = "avodata"
            sc["corpus"] = corpus_of_page_type(page_type)
            sc["download_files"] = False
            sc["max_depth"] = depth
            sc["max_docs"] = docs
        elif page_type and page_type.startswith("munidata_"):
            # Mirror of the admin-POST branch — keep in sync.
            from app.api.munidata import get_munidata_limits, target_of_page_type
            depth, docs = get_munidata_limits(page_type)
            screen_id, metric_id = target_of_page_type(page_type)
            sc["kind"] = "munidata"
            sc["download_files"] = False
            sc["max_depth"] = depth
            sc["max_docs"] = docs
            sc["archive_neon"] = True
            if screen_id:
                sc["screen_id"] = screen_id
            if metric_id:
                sc["metric_id"] = metric_id
        elif page_type and page_type.startswith("emun_"):
            # Mirror of the admin-POST branch — keep in sync.
            from app.api.emun import get_emun_limits
            depth, docs = get_emun_limits(page_type)
            sc["kind"] = "emun"
            sc["download_files"] = False
            sc["max_depth"] = depth
            sc["max_docs"] = docs
            sc["archive_neon"] = True
        elif page_type and page_type.startswith("servicescompass_"):
            # Mirror of the admin-POST branch — keep in sync.
            from app.api.servicescompass import get_servicescompass_limits
            depth, docs = get_servicescompass_limits(page_type)
            sc["kind"] = "servicescompass"
            sc["download_files"] = True
            sc["max_depth"] = depth
            sc["max_docs"] = docs
            sc["archive_neon"] = True
        elif page_type and page_type.startswith("mevaker_"):
            # Mirror of the admin-POST branch — keep in sync.
            from app.api.mevaker import get_mevaker_limits, type_hebrew_of
            depth, docs = get_mevaker_limits(page_type)
            sc["kind"] = "mevaker"
            sc["download_files"] = True
            ptype = type_hebrew_of(page_type)
            if ptype:
                sc["publication_type"] = ptype
            sc["max_depth"] = depth
            sc["max_docs"] = docs
        elif page_type and page_type.startswith("hatzav_"):
            # Mirror of the admin-POST branch — keep in sync. Catalog-only:
            # data.gov.il bot-blocks bulk downloads, so no file mirroring.
            from app.api.hatzav import get_hatzav_limits
            depth, docs = get_hatzav_limits(page_type)
            sc["kind"] = "hatzav"
            sc["download_files"] = False
            sc["max_depth"] = depth
            sc["max_docs"] = docs
        elif page_type and page_type.startswith("mankal_"):
            # Mirror of the admin-POST branch — keep in sync. Files on
            # meyda.education.gov.il ARE mirrored (plain IIS, no WAF).
            from app.api.mankal import get_mankal_limits, corpus_of_page_type
            depth, docs = get_mankal_limits(page_type)
            sc["kind"] = "mankal"
            sc["corpus"] = corpus_of_page_type(page_type)
            sc["download_files"] = True
            sc["max_depth"] = depth
            sc["max_docs"] = docs
            # Tolerate the source's scattered dead links (link-rot in a
            # 20-year archive) so the collection still publishes. Mirror of
            # the admin-POST branch.
            sc["max_missing_fraction"] = 0.25
        elif page_type and page_type.startswith("jda_"):
            # Mirror of the admin-POST branch — keep in sync.
            from app.api.jda import get_jda_limits, corpus_of_page_type
            depth, docs = get_jda_limits(page_type)
            sc["kind"] = "jda"
            sc["corpus"] = corpus_of_page_type(page_type)
            sc["download_files"] = True
            sc["max_depth"] = depth
            sc["max_docs"] = docs
            # Incremental archive mode — mirror of the admin-POST branch.
            sc["archive"] = True
            sc["archive_type"] = "jda"
        elif page_type and page_type.startswith("eden_"):
            # Mirror of the admin-POST branch — keep in sync.
            from app.api.eden import get_eden_limits, corpus_of_page_type
            depth, docs = get_eden_limits(page_type)
            sc["kind"] = "eden"
            sc["corpus"] = corpus_of_page_type(page_type)
            sc["download_files"] = True
            sc["max_depth"] = depth
            sc["max_docs"] = docs
            sc["archive"] = True
            sc["archive_type"] = "eden"
        elif page_type == "knesset_mmm":
            # Mirror of the admin-POST branch — keep in sync. MMM whole-corpus.
            from app.api.knesset import get_knesset_limits, mmm_max_docs_override
            depth, docs = get_knesset_limits(page_type)
            sc["kind"] = "knesset_mmm"
            sc["download_files"] = True
            sc["max_depth"] = depth
            # Optional ?max_docs=N cap on the URL for a bounded smoke run.
            sc["max_docs"] = mmm_max_docs_override(body.source_url) or docs
        elif page_type and page_type.startswith("knesset_"):
            # Mirror of the admin-POST branch — keep in sync. knesset.gov.il
            # committee protocols from the open ODATA-v4 feed; each committee
            # its own dataset, protocol files on fs.knesset.gov.il mirrored.
            from app.api.knesset import get_knesset_limits, scope_of_page_type
            depth, docs = get_knesset_limits(page_type)
            sc["kind"] = "knesset"
            sc["download_files"] = True
            sc["max_depth"] = depth
            sc["max_docs"] = docs
            scope = scope_of_page_type(page_type)
            if scope:
                sc["committee_scope"] = scope[0]
                sc["committee_scope_id"] = scope[1]
        elif registry_match:
            # Worker-declared source — the manifest supplies the whole config,
            # including the ``kind`` the worker dispatches on. Unlike the admin
            # flow, ``sc`` here is a hardcoded starting default rather than
            # caller input, so the manifest wins outright.
            sc = dict(registry_match.scraper_config)
            sc.setdefault("download_files", False)
            # Same NEON opt-in the admin path applies — see
            # _apply_registry_match for why a manifest that calls itself
            # neon_eligible must carry it into the config, and what silently
            # broke when it didn't.
            _apply_neon_opt_in(registry_match.manifest, sc)
            sc = _apply_file_selection(registry_match, sc, body.selected_files)
        ds = TrackedDataset(
            ckan_id=f"{slug_prefix}-{unique_slug}",
            ckan_name=unique_slug,
            title=body.title,
            organization=origin,
            source_type="scraper",
            source_url=body.source_url,
            scraper_config=sc,
            poll_interval=interval,
            status="pending",
            created_by=None,
            last_modified=None,
        )
        if registry_match:
            await apply_registry_labels(db, ds, registry_match)
        db.add(ds)
        await db.commit()
        from app.services.activity_log import log_event
        await log_event(event="requested", dataset=ds, status="info", actor="request",
                        message="התקבלה בקשת גירוד (ממתינה לאישור)")

        companions = await _create_companion_requests(db, registry_match)
        if companions:
            return {
                "message": "Request submitted", "status": "pending",
                "companions": companions,
            }
        return {"message": "Request submitted", "status": "pending"}

    # ---- GovMap-type request (bulk: one TrackedDataset per URL) ----
    if body.source_type == "govmap":
        from app.api.govmap import (
            govmap_dataset_origin, parse_govmap_url, build_govmap_title,
            site_layer_defaults, warm_site_titles,
        )

        urls = list(body.source_urls or [])
        if body.source_url and body.source_url not in urls:
            urls.insert(0, body.source_url)
        urls = [u.strip() for u in urls if u and u.strip()]
        if not urls:
            raise HTTPException(
                status_code=400,
                detail="At least one source_url is required for govmap datasets",
            )

        # Atlas captions come from the app's menu; read it once for the batch.
        await warm_site_titles(urls)
        results: list[dict] = []
        any_created = False
        created_govmap: list = []
        for url in urls:
            parsed = parse_govmap_url(url)
            if not parsed:
                results.append({
                    "url": url,
                    "status": "invalid",
                    "error": "Invalid govmap.gov.il URL (missing lay=<id>)",
                })
                continue

            # Identity match, NOT string equality: the map writes the current
            # viewport into the URL, so a copied "?c=...&lay=11" is the same
            # layer as the stored "?lay=11". Comparing strings is what created
            # ~20 duplicate layers before migration 035.
            # A rejected layer re-opens in place rather than blocking or being
            # created twice — same rule as the scraper path above.
            found = await find_datasets_for_url(db, url, strict=True)
            dup = [d for d in found if d.get("status") != "rejected"]
            revivable = [d for d in found if d.get("status") == "rejected"]
            if not dup and revivable:
                site_title, site_interval = site_layer_defaults(url)
                revived = await _reopen_rejected(
                    db, revivable[0]["id"],
                    site_title or (body.title or "").strip(),
                    site_interval or interval,
                )
                if revived:
                    any_created = True
                    results.append({"url": url, "status": "pending",
                                    "layer_id": parsed.layer_id,
                                    "reopened": True})
                    continue
            if dup:
                results.append({
                    "url": url,
                    "status": "duplicate",
                    "layer_id": parsed.layer_id,
                    "dataset_id": dup[0]["id"],
                    "dataset_title": dup[0]["title"],
                })
                continue

            layer_id = parsed.layer_id
            unique_slug = scraper_url_slug(f"govmap-{layer_id}", url)
            sc: dict = {
                "kind": "govmap",
                "layer_id": layer_id,
                "download_files": False,
            }
            if parsed.center_itm:
                sc["center_itm"] = parsed.center_itm
            # A GovMap sub-site layer (solar potential) has its own title and
            # cadence. The form's title is one string for every URL in the
            # bulk request, so a sub-site layer keeps its own caption.
            site_title, site_interval = site_layer_defaults(url)
            if site_title:
                title = site_title
            elif body.title and body.title.strip():
                title = body.title.strip()
            else:
                title = build_govmap_title(layer_id)

            # An Atlas layer is its own source (see govmap_dataset_origin).
            id_prefix, organization = govmap_dataset_origin(parsed)
            ds = TrackedDataset(
                ckan_id=f"{id_prefix}{unique_slug}",
                ckan_name=unique_slug,
                title=title,
                organization=organization,
                source_type="govmap",
                source_url=url,
                scraper_config=sc,
                poll_interval=site_interval or interval,
                status="pending",
                created_by=None,
                last_modified=None,
            )
            db.add(ds)
            any_created = True
            created_govmap.append(ds)
            results.append({
                "url": url,
                "status": "pending",
                "layer_id": layer_id,
            })

        if any_created:
            await db.commit()
            from app.services.activity_log import log_event
            for created in created_govmap:
                await log_event(event="requested", dataset=created, status="info",
                                actor="request",
                                message="התקבלה בקשת גירוד (govmap, ממתינה לאישור)")

        return {
            "message": "Request submitted" if any_created else "No new layers added",
            "status": "pending" if any_created else "noop",
            "results": results,
        }

    # ---- CKAN-type request (original flow) ----
    if not body.ckan_id:
        raise HTTPException(status_code=400, detail="ckan_id is required for CKAN datasets")

    # Resource selection: every new CKAN request must pin at least one
    # resource. Single-resource (resource_id) is auto-promoted to a
    # 1-element resource_ids so downstream code only handles one shape.
    resource_ids = _normalize_resource_ids(body.resource_ids)
    if not resource_ids and not body.resource_id:
        raise HTTPException(
            status_code=400,
            detail="resource_ids must contain at least one resource id",
        )
    if not resource_ids and body.resource_id:
        resource_ids = [body.resource_id]

    # Every dataset already pinned to this CKAN package — the dedup basis for
    # both modes below.
    #
    # Only "active" and "pending" rows hold a resource. A REJECTED row is
    # neither tracking nor a queued request: the admin turned that request down,
    # and admin.reject_dataset keeps the row (with its ckan_id and resource_ids)
    # as history. Counting it as taken made one rejection an invisible tombstone
    # that blocked the whole package forever — it shows up in no list, so the
    # requester just kept being told the files were "already tracked" by
    # something they could never find. Asking again is allowed; the admin can
    # reject again.
    existing_rows = await ckan_coverage.holders(db, body.ckan_id)

    # ---- split mode: one independent dataset per picked resource ----
    # A CKAN package is a folder, not a table: its CSVs are usually unrelated
    # tables published on their own rhythms. One dataset per resource gives
    # each its own poll interval, its own versions page and its own NEON table
    # (a single tracked resource is what the SQL/append path wants anyway).
    if body.split_resources:
        # data.gov.il can take tens of seconds; nothing is pending yet, so give
        # the pooled connection back for the wait (it reopens on next use).
        await release_connection(db)
        try:
            pkg = await ckan_client.package_show(body.ckan_id)
        except Exception:
            raise HTTPException(status_code=404, detail="Dataset not found")

        by_id = {r["id"]: r for r in pkg.get("resources", [])}
        bad = [rid for rid in resource_ids if rid not in by_id]
        if bad:
            raise HTTPException(
                status_code=400,
                detail=f"resource_ids not found on source: {bad}",
            )

        # What each existing dataset pins, and which of them the public
        # coverage view calls "collected". Shared with GET /ckan-coverage so
        # the picker can never offer a file this submit would refuse.
        all_source_ids = set(by_id)
        wanted = set(resource_ids)

        # A PENDING combined request is not tracking — it's an earlier request
        # for the very same files, at coarser granularity. Splitting the same
        # selection must not be blocked by it, or the first "select all" submit
        # locks the package forever: it takes every resource, and every later
        # per-file request reads back as a duplicate. So supersede it — drop the
        # pending combined row and let the per-file rows replace it.
        #
        # Only when its files are a SUBSET of this selection, so superseding
        # never silently drops a file the requester didn't ask for. A pending
        # row that already pins exactly one resource is left alone: that's the
        # duplicate case, and re-submitting a file must not fan out into a
        # second pending request for it.
        superseded = [
            d for d in existing_rows
            if ckan_coverage.is_combined_request(
                d, ckan_coverage.pinned_ids(d, all_source_ids)
            )
            and ckan_coverage.pinned_ids(d, all_source_ids) <= wanted
        ]
        # rid → the dataset already holding it, so a "duplicate" result can say
        # WHERE the file went instead of leaving the requester at a dead end.
        taken = ckan_coverage.claims(
            existing_rows, all_source_ids, skip=superseded,
        )

        org_name = pkg.get("organization", {}).get("name", "") if pkg.get("organization") else ""
        org_id = None
        if org_name:
            org_row = (await db.execute(
                select(Organization).where(Organization.name == org_name)
            )).scalar_one_or_none()
            if org_row:
                org_id = org_row.id
        base_title = pkg.get("title", pkg["name"])

        results: list[dict] = []
        created_rows: list[TrackedDataset] = []
        for rid in resource_ids:
            res = by_id[rid]
            res_name = res.get("name") or rid
            holder = taken.get(rid)
            if holder is not None:
                results.append({
                    "resource_id": rid,
                    "name": res_name,
                    "status": "duplicate",
                    "dataset_id": str(holder.id),
                    "dataset_title": holder.title,
                    "dataset_status": holder.status,
                })
                continue
            ds = TrackedDataset(
                ckan_id=body.ckan_id,
                ckan_name=pkg["name"],
                resource_id=rid,
                resource_ids=[rid],
                title=f"{base_title} — {res_name}",
                organization=org_name,
                organization_id=org_id,
                poll_interval=interval,
                status="pending",
                created_by=None,
                last_modified=None,
            )
            db.add(ds)
            created_rows.append(ds)
            results.append({"resource_id": rid, "name": res_name, "status": "pending"})

        if created_rows:
            # Drop the pending combined requests only once their files are
            # actually re-covered one-per-dataset. A pending row is safe to
            # delete outright: the ODATA mirror and the poll job are both
            # created at approval, so there is nothing to clean up but the row
            # (every FK into tracked_datasets is CASCADE or SET NULL).
            dropped = [{"id": str(d.id), "title": d.title} for d in superseded]
            # A statement-level DELETE, not session.delete(): the ORM cascade
            # would lazy-load `versions` mid-request, which under asyncio raises
            # MissingGreenlet. The FKs cascade in the DB anyway.
            from sqlalchemy import delete as sql_delete
            await db.execute(
                sql_delete(TrackedDataset)
                .where(TrackedDataset.id.in_([d.id for d in superseded]))
                .execution_options(synchronize_session=False)
            )
            await db.commit()
            from app.services.activity_log import log_event
            for created in created_rows:
                await log_event(event="requested", dataset=created, status="info",
                                actor="request",
                                message="התקבלה בקשת גירוד (קובץ בודד, ממתינה לאישור)")
            for d in dropped:
                logger.info(
                    "split request superseded pending combined request %s (%s)",
                    d["id"], d["title"],
                )
        else:
            dropped = []

        return {
            "message": "Request submitted" if created_rows else "No new files added",
            "status": "pending" if created_rows else "noop",
            "created": len(created_rows),
            "superseded": len(dropped),
            "results": results,
        }

    # ---- combined mode: one dataset mirroring the picked resources ----
    # Check not already tracked
    clash = [
        d for d in existing_rows
        if not body.resource_id or d.resource_id == body.resource_id
    ]
    if clash:
        raise HTTPException(status_code=400, detail="Already tracked or requested")

    # Fetch dataset info from data.gov.il
    try:
        pkg = await ckan_client.package_show(body.ckan_id)
    except Exception:
        raise HTTPException(status_code=404, detail="Dataset not found")

    source_ids = {r["id"] for r in pkg.get("resources", [])}
    bad = [rid for rid in resource_ids if rid not in source_ids]
    if bad:
        raise HTTPException(
            status_code=400,
            detail=f"resource_ids not found on source: {bad}",
        )

    # Find resource name if resource_id provided
    resource_name = ""
    if body.resource_id:
        for r in pkg.get("resources", []):
            if r["id"] == body.resource_id:
                resource_name = r.get("name", "")
                break

    org_name = pkg.get("organization", {}).get("name", "") if pkg.get("organization") else ""
    title = pkg.get("title", pkg["name"])
    if resource_name:
        title = f"{title} — {resource_name}"

    # Link to local Organization row if it exists (best-effort)
    org_id = None
    if org_name:
        org_row = (await db.execute(
            select(Organization).where(Organization.name == org_name)
        )).scalar_one_or_none()
        if org_row:
            org_id = org_row.id

    ds = TrackedDataset(
        ckan_id=body.ckan_id,
        ckan_name=pkg["name"],
        resource_id=body.resource_id,
        resource_ids=resource_ids,
        title=title,
        organization=org_name,
        organization_id=org_id,
        poll_interval=interval,
        status="pending",
        created_by=None,
        last_modified=None,
    )
    db.add(ds)
    await db.commit()

    from app.services.activity_log import log_event
    await log_event(event="requested", dataset=ds, status="info", actor="request",
                    message="התקבלה בקשת גירוד (ממתינה לאישור)")

    return {"message": "Request submitted", "status": "pending"}


@router.get("/public/{dataset_id}")
@limiter.limit("60/minute")
async def get_tracked_public(
    dataset_id: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    """Public endpoint -- get a single active tracked dataset."""
    from sqlalchemy.orm import selectinload

    uid = parse_uuid(dataset_id, "dataset_id")
    # Outerjoin Organization so the dataset page can render a clickable
    # link to the owning organization (mirrors the list endpoint above).
    result = await db.execute(
        select(TrackedDataset, Organization)
        .options(selectinload(TrackedDataset.tags))
        .outerjoin(Organization, TrackedDataset.organization_id == Organization.id)
        .where(
            TrackedDataset.id == uid,
            TrackedDataset.status == "active",
        )
    )
    row = result.unique().one_or_none()
    if not row:
        raise HTTPException(status_code=404, detail="Dataset not found")
    ds, org = row
    # One dataset, so loading its latest version's mappings is cheap — and this
    # is the endpoint the dataset page reads, where "what is actually archived
    # here" is the question a visitor has.
    latest = await latest_mappings_for(db, [ds.id])
    from app.services.history_export import datasets_with_deleted_parts
    tiered = await datasets_with_deleted_parts(db, [ds.id])
    return DatasetResponse(
        archive=archive_state_for(
            ds, latest.get(ds.id), has_versions=ds.id in latest,
            has_deleted_parts=str(ds.id) in tiered,
        ),
        id=str(ds.id),
        ckan_id=ds.ckan_id,
        ckan_name=ds.ckan_name,
        title=ds.title,
        organization=ds.organization,
        organization_id=str(ds.organization_id) if ds.organization_id else None,
        organization_title=org.title if org else None,
        odata_dataset_id=ds.odata_dataset_id,
        poll_interval=ds.poll_interval,
        is_active=ds.is_active,
        status=ds.status,
        last_polled_at=ds.last_polled_at.isoformat() if ds.last_polled_at else None,
        last_modified=ds.last_modified,
        resource_id=ds.resource_id,
        source_url=_build_source_url(ds),
        source_type=ds.source_type or "ckan",
        storage_mode=ds.storage_mode or "full_snapshot",
        append_key=(ds.scraper_config or {}).get("append_key"),
        upload_mode=(ds.scraper_config or {}).get("upload_mode", "full"),
        storage_target=storage_target_of(ds.scraper_config),
        history_window_days=history_window_of(ds.scraper_config),
        history_tier="cold" if (ds.scraper_config or {}).get("history_tier") == "cold" else "hot",
        neon_eligible=dataset_is_neon_eligible(ds),
        capture_changes=bool((ds.scraper_config or {}).get("capture_changes")),
        last_error=ds.last_error,
        last_error_at=ds.last_error_at.isoformat() if ds.last_error_at else None,
        source_gone_at=ds.source_gone_at.isoformat() if ds.source_gone_at else None,
        import_warning=ds.import_warning,
        import_warning_at=ds.import_warning_at.isoformat() if ds.import_warning_at else None,
        resource_ids=ds.resource_ids,
        new_resources_at_source=ds.new_resources_at_source,
        tags=[TagBrief(id=str(t.id), name=t.name) for t in ds.tags],
        field_flags=ds.field_flags or {},
    )


@router.get("/public/{dataset_id}/id-card")
@limiter.limit("60/minute")
async def get_dataset_id_card(
    dataset_id: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    """The dataset's "ID card": per table, the summary, tags and column
    descriptions a LANGUAGE MODEL wrote from a sample of the rows.

    Machine-generated, not the publisher's text. ``generated_by_llm`` is in the
    payload so no consumer can miss it, and the dataset page labels the card
    as AI output. ``cards`` is empty when nothing has been enriched yet."""
    from app.services import table_profiler

    uid = parse_uuid(dataset_id, "dataset_id")
    ds = (await db.execute(
        select(TrackedDataset).where(
            TrackedDataset.id == uid,
            TrackedDataset.status == "active",
        )
    )).scalar_one_or_none()
    if ds is None:
        raise HTTPException(status_code=404, detail="Dataset not found")
    try:
        cards = await table_profiler.dataset_id_cards(db, ds)
    except Exception:  # noqa: BLE001 — the append DB being away costs the card, not the page
        logger.warning("id-card: lookup failed for %s", uid, exc_info=True)
        cards = []
    return {"generated_by_llm": True, "cards": cards}
