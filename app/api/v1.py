"""Public read-only API v1.

Stable, documented surface for external consumers (separate from the
internal endpoints used by the SPA, which can change without notice).
See `docs/API.md` for the human-readable reference.
"""

import logging
import re
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request
from pydantic import BaseModel
from sqlalchemy import distinct, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.api.utils import MAX_API_OFFSET, parse_uuid
from app.config import settings
from app.database import get_db
from app.models.organization import Organization
from app.models.tag import Tag, dataset_tags
from app.models.tracked_dataset import TrackedDataset
from app.sql_literal import json_text
from app.models.version_index import VersionIndex
from app.rate_limit import limiter
from app.services import dataset_facets
from app.services import storage_client as storage
from app.services.archive_state import ROW_ARCHIVE_KEYS
from app.services.dataset_visibility import require_visible, require_visible_version

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1", tags=["public-v1"])


# ---------------------------------------------------------------------------
# Response models
# ---------------------------------------------------------------------------


class TagBrief(BaseModel):
    id: str
    name: str
    url: str  # /api/v1/tags/{id}


class OrganizationBrief(BaseModel):
    id: str
    name: str  # CKAN slug
    title: str
    url: str  # /api/v1/organizations/{id}


class DatasetSummary(BaseModel):
    id: str
    title: str
    # The source's own identifiers. For CKAN (data.gov.il) datasets, `ckan_id`
    # is the data.gov.il dataset id and `ckan_name` is its slug — exactly what
    # appears in data.gov.il/dataset/<ckan_id-or-name>/... URLs. Use them to map
    # a data.gov.il dataset back to its OVER record (see the ?ckan_id= filter on
    # /api/v1/datasets). For scraper/govmap sources these are OVER's internal ids.
    ckan_id: str
    ckan_name: str
    # The data.gov.il dataset UUID (the <id> in data.gov.il/dataset/<id>/...),
    # captured on poll for CKAN sources. Lets a catalog's UUID resolve to OVER.
    ckan_dataset_uuid: str | None = None
    source_type: str  # "ckan" | "scraper"
    source_url: str  # data.gov.il page or gov.il scraper URL
    odata_dataset_id: str | None
    odata_url: str | None  # mirror dataset on odata.org.il
    organization: OrganizationBrief | None
    tags: list[TagBrief]
    poll_interval: int
    last_polled_at: str | None
    last_modified: str | None
    status: str
    storage_mode: str  # "full_snapshot" | "append_only"
    last_error: str | None  # last poll error if any
    # ISO timestamp of when the PUBLISHER was confirmed to have removed this
    # source (null = present). The archive stays fully available; this says no
    # further versions are coming, and that what is here may be the last public
    # copy. Set only on a certain verdict — see TrackedDataset.source_gone_at.
    source_gone_at: str | None = None
    # Reader-facing reason to distrust the LATEST version's contents; null when
    # none. A complete row count does not prove a faithful import.
    import_warning: str | None = None
    import_warning_at: str | None = None
    resource_ids: list[str] | None  # subset of source resources, null=all
    new_resources_at_source: list[dict] | None  # source resources not yet picked
    version_count: int
    versions_url: str  # /api/v1/datasets/{id}/versions
    # Search facets (see the has_field / file_format filters on
    # /api/v1/datasets): the kinds of fields the dataset's table holds, named as
    # in app/services/dataset_facets.CONTENT_FIELDS, and the format codes of the
    # files its versions hold.
    content_fields: list[str] = []
    file_formats: list[str] = []


class VersionResource(BaseModel):
    name: str  # original resource key (or "_zip", "_geojson", ...)
    # Where the bytes live: "odata" (legacy CKAN mirror) or "r2" (object
    # store). New versions land in R2; older ones stay on ODATA. Either way
    # `download_url` is the link to use.
    storage: str = "odata"
    download_url: str  # direct download (ODATA download endpoint or R2 public URL)
    # ODATA-specific — null for R2-stored resources (R2 has no CKAN
    # resource id / resource page).
    odata_resource_id: str | None = None
    odata_resource_url: str | None = None
    # Declared resource format, from the mapping key an entry was built from
    # ("GeoJSON", "GPKG", "GeoParquet", "ZIP"); None for source-named resources,
    # whose format the source itself declares in change_summary. Lets the
    # frontend route govmap layers to the in-page map without HEADing the URL.
    format: str | None = None


class VersionDetail(BaseModel):
    id: str
    version_number: int
    detected_at: str
    metadata_modified: str | None
    change_summary: dict | None
    odata_metadata_resource_id: str | None
    odata_metadata_url: str | None  # snapshot of CKAN metadata at this version
    resources: list[VersionResource]


class TagWithCount(BaseModel):
    id: str
    name: str
    description: str | None = None
    dataset_count: int
    url: str


class TagDetailResponse(TagWithCount):
    datasets: list[DatasetSummary]


class OrganizationWithCount(BaseModel):
    id: str
    name: str
    title: str
    description: str | None = None
    dataset_count: int
    parent_id: str | None
    url: str


class DatasetListResponse(BaseModel):
    total: int
    limit: int
    offset: int
    items: list[DatasetSummary]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _build_request_url(request: Request, path: str) -> str:
    """Absolute URL for a path under the same host as the current request."""
    return str(request.url.replace(path=path, query=""))


def _source_url(ds: TrackedDataset) -> str:
    """Where this dataset actually comes from.

    Only CKAN datasets live on data.gov.il, and only they lack a source_url —
    their link is rebuilt from organization + package name. Every other source
    stores the real page it tracks, and returning it is the whole point of the
    field. Testing for ``== "scraper"`` meant govmap (897 datasets) and cbs got
    a data.gov.il URL synthesized from their internal slug — a link to a
    data.gov.il dataset that does not exist, in place of the govmap.gov.il
    layer they are actually cut from. data.gov.il answers 200 for any path, so
    the fabrication did not even fail loudly.
    """
    if ds.source_type != "ckan" and ds.source_url:
        return ds.source_url
    org = ds.organization or ""
    name = ds.ckan_name or ""
    base = f"{settings.data_gov_il_url}/he/datasets/{org}/{name}"
    if ds.resource_id:
        base = f"{base}/{ds.resource_id}"
    return base


def _odata_dataset_url(ds: TrackedDataset) -> str | None:
    if not ds.odata_dataset_id:
        return None
    return f"{settings.odata_url}/dataset/{ds.odata_dataset_id}"


def _odata_resource_url(ds: TrackedDataset, resource_id: str) -> str:
    return f"{settings.odata_url}/dataset/{ds.odata_dataset_id}/resource/{resource_id}"


def _odata_resource_download_url(ds: TrackedDataset, resource_id: str) -> str:
    return (
        f"{settings.odata_url}/dataset/{ds.odata_dataset_id}"
        f"/resource/{resource_id}/download"
    )


def _tag_brief(t: Tag, request: Request) -> TagBrief:
    return TagBrief(
        id=str(t.id),
        name=t.name,
        url=_build_request_url(request, f"/api/v1/tags/{t.id}"),
    )


def _org_brief(org: Organization | None, request: Request) -> OrganizationBrief | None:
    if org is None:
        return None
    return OrganizationBrief(
        id=str(org.id),
        name=org.name,
        title=org.title,
        url=_build_request_url(request, f"/api/v1/organizations/{org.id}"),
    )


def _dataset_summary(
    ds: TrackedDataset,
    org: Organization | None,
    version_count: int,
    request: Request,
) -> DatasetSummary:
    return DatasetSummary(
        id=str(ds.id),
        title=ds.title,
        ckan_id=ds.ckan_id or "",
        ckan_name=ds.ckan_name or "",
        ckan_dataset_uuid=(ds.scraper_config or {}).get("ckan_dataset_uuid"),
        source_type=ds.source_type or "ckan",
        source_url=_source_url(ds),
        odata_dataset_id=ds.odata_dataset_id,
        odata_url=_odata_dataset_url(ds),
        organization=_org_brief(org, request),
        tags=[_tag_brief(t, request) for t in (ds.tags or [])],
        poll_interval=ds.poll_interval,
        last_polled_at=ds.last_polled_at.isoformat() if ds.last_polled_at else None,
        last_modified=ds.last_modified,
        status=ds.status,
        storage_mode=ds.storage_mode or "full_snapshot",
        last_error=ds.last_error,
        source_gone_at=ds.source_gone_at.isoformat() if ds.source_gone_at else None,
        import_warning=ds.import_warning,
        import_warning_at=ds.import_warning_at.isoformat() if ds.import_warning_at else None,
        resource_ids=ds.resource_ids,
        new_resources_at_source=ds.new_resources_at_source,
        version_count=version_count,
        versions_url=_build_request_url(
            request, f"/api/v1/datasets/{ds.id}/versions"
        ),
        content_fields=dataset_facets.content_fields_of(ds.field_flags),
        file_formats=dataset_facets.ordered_formats(ds.file_formats),
    )


# Format stamped on each element of a list-valued mapping key. Declared rather
# than sniffed: nothing here is derivable from an R2 key or an ODATA UUID, and a
# consumer that has to HEAD every URL to learn a file's type is not being served
# an API. Unknown keys simply carry no format.
_KEY_FORMATS = {
    "_geojson": "GeoJSON",
    "_gpkg": "GPKG",
    "_parquet": "GeoParquet",
    "_symbology": "ZIP",   # SLD symbology + field dictionary
    "_zip_parts": "ZIP",
    "_zip": "ZIP",
}


def _extract_version_resources(
    ds: TrackedDataset, mappings: dict | None
) -> list[VersionResource]:
    """Turn a VersionIndex.resource_mappings dict into a clean list.

    `resource_mappings` mixes three kinds of entry:
      - named resources (key is the source resource name, value is the
        odata resource_id string),
      - bookkeeping keys (``_hashes``, ``_resource_ids``) — skipped,
      - underscore keys holding a *list* of resource ids uploaded by the
        govmap/attachment pipelines (``_geojson``, ``_gpkg``, ``_parquet``,
        ``_symbology``, ``_zip_parts`` — see ``app/api/worker.py``'s
        push-version handler). Each element becomes its own VersionResource
        so an API consumer sees every file the version actually holds, with
        ``format`` stamped from the key (which also lets the frontend route
        GeoJSON to the in-page map without probing every download URL).

    List-valued keys used to fall through the string-only check below, so
    everything except ``_geojson`` — a layer's GeoPackage, its GeoParquet, its
    symbology bundle, multipart attachment ZIPs — was archived, downloadable on
    the site, and invisible to every API consumer.
    """
    if not mappings:
        return []
    out: list[VersionResource] = []
    seen: set[str] = set()

    def _make(name: str, value: str, fmt: str | None = None) -> VersionResource:
        # R2-stored resource ("r2:<key>"): the download link is the object
        # store's public URL; there is no ODATA resource id/page.
        if storage.is_storage_value(value):
            return VersionResource(
                name=name,
                storage="r2",
                download_url=storage.storage_client.public_url(value),
                odata_resource_id=None,
                odata_resource_url=None,
                format=fmt,
            )
        return VersionResource(
            name=name,
            storage="odata",
            download_url=_odata_resource_download_url(ds, value),
            odata_resource_id=value,
            odata_resource_url=_odata_resource_url(ds, value),
            format=fmt,
        )

    def _is_resource(v: object) -> bool:
        # A real resource value is either an r2: marker or a long
        # ODATA resource_id (UUID-ish, len>=30) — not a bookkeeping hash.
        return isinstance(v, str) and (storage.is_storage_value(v) or len(v) >= 30)

    for key, value in mappings.items():
        if key in ("_hashes", "_resource_ids", "_appendonly_seen",
                   "_names", "_filedates", "_probes"):
            continue
        # NEON table names are not downloadable resources (see
        # archive_state.ROW_ARCHIVE_KEYS) — a 44-char table name would otherwise
        # clear the "len >= 30 ⇒ resource id" bar below and be published with a
        # download URL that resolves to nothing.
        if key in ROW_ARCHIVE_KEYS:
            continue
        # The aggregate keys are list-valued; emit one entry per id.
        if isinstance(value, list):
            for idx, rid in enumerate(value):
                if not _is_resource(rid) or rid in seen:
                    continue
                seen.add(rid)
                # When the list has one entry the canonical key name is
                # friendlier; on a multi-layer scrape or a multipart ZIP we
                # suffix with the index so each entry has a unique key the
                # frontend can react-key on.
                name = key if len(value) == 1 else f"{key}_{idx}"
                out.append(_make(name, rid, fmt=_KEY_FORMATS.get(key)))
            continue
        if _is_resource(value):
            if value in seen:
                continue
            seen.add(value)
            out.append(_make(key, value, fmt=_KEY_FORMATS.get(key)))
    return out


def _version_detail(ds: TrackedDataset, v: VersionIndex) -> VersionDetail:
    """Build the public VersionDetail payload for one version. Shared by the
    list, latest, and by-number endpoints so they stay identical in shape."""
    return VersionDetail(
        id=str(v.id),
        version_number=v.version_number,
        detected_at=v.detected_at.isoformat(),
        metadata_modified=v.metadata_modified,
        change_summary=v.change_summary,
        odata_metadata_resource_id=v.odata_metadata_resource_id,
        odata_metadata_url=(
            _odata_resource_url(ds, v.odata_metadata_resource_id)
            if v.odata_metadata_resource_id and ds.odata_dataset_id
            else None
        ),
        resources=_extract_version_resources(ds, v.resource_mappings),
    )


# ---------------------------------------------------------------------------
# Datasets
# ---------------------------------------------------------------------------


@router.get("/datasets", response_model=DatasetListResponse)
@limiter.limit("30/minute")  # heavy: count + join + selectinload(tags) + version-count subquery
async def list_datasets(
    request: Request,
    organization_id: str | None = Query(
        None, description="Filter by organization UUID"
    ),
    tag_id: list[str] | None = Query(
        None,
        description=(
            "Filter by tag UUID. May be repeated; multiple values are "
            "AND-combined (returns only datasets that have ALL given tags)."
        ),
    ),
    tag: list[str] | None = Query(
        None,
        description=(
            "Filter by tag NAME (case-insensitive). May be repeated and is "
            "AND-combined just like tag_id. Unknown names return zero rows."
        ),
    ),
    status: str = Query(
        "active",
        description="active | pending | all (default: active)",
        pattern="^(active|pending|all)$",
    ),
    ckan_id: str | None = Query(
        None,
        description=(
            "Bridge filter: find the OVER dataset(s) tracking a specific "
            "data.gov.il dataset. Matches the slug (ckan_name), the data.gov.il "
            "dataset UUID, OR a tracked resource UUID — pass any identifier you "
            "have from a data.gov.il URL. Combine with status=all for pending."
        ),
    ),
    has_field: list[str] | None = Query(
        None,
        description=(
            "Content-field filter: datasets whose table holds a field of this "
            "kind — locality (יישוב), authority (רשות מקומית), stat_area (אזור "
            "סטטיסטי), ministry (משרד "
            "ממשלתי), date (תאריך), geometry (מידע מרחבי), parcel (גוש/חלקה), address (כתובת). "
            "Classified from column names, as on the /data console. May be "
            "repeated or comma-separated; values AND-combine."
        ),
    ),
    file_format: list[str] | None = Query(
        None,
        description=(
            "File-format filter: datasets whose versions hold a file of this "
            "type — csv, xlsx (incl. xls), json, geojson, shp, gpkg, parquet, "
            "kml, pdf, docx, xml, txt, zip. May be repeated or comma-separated; "
            "values OR-combine."
        ),
    ),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0, le=MAX_API_OFFSET),
    db: AsyncSession = Depends(get_db),
):
    """List datasets, optionally filtered by organization, tags, content
    fields and file formats.

    Multiple `tag_id` (or `tag`) parameters AND together: passing
    `?tag=enforcement&tag=guidelines` returns only datasets tagged with
    BOTH (not either-or). So do `has_field` values
    (`?has_field=locality&has_field=date`); `file_format` values OR together
    (`?file_format=csv,xlsx`). An unknown field or format is a 400.
    """
    try:
        fields = dataset_facets.parse_content_fields(has_field)
        formats = dataset_facets.parse_file_formats(file_format)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    # Resolve tag names → ids and merge with explicit tag_ids
    resolved_tag_ids: list = []
    if tag_id:
        for t_id in tag_id:
            resolved_tag_ids.append(parse_uuid(t_id, "tag_id"))
    if tag:
        names_lower = [n.strip().lower() for n in tag if n.strip()]
        if names_lower:
            tag_rows = (
                await db.execute(
                    select(Tag.id, Tag.name).where(
                        func.lower(Tag.name).in_(names_lower)
                    )
                )
            ).all()
            found_lower = {n.lower() for _, n in tag_rows}
            missing = [n for n in names_lower if n not in found_lower]
            if missing:
                # An unknown tag name in an AND-filter is a no-op match by
                # design; return an empty result rather than an error so
                # callers can experiment safely.
                return DatasetListResponse(
                    total=0, limit=limit, offset=offset, items=[]
                )
            for tid, _ in tag_rows:
                resolved_tag_ids.append(tid)

    # Dedupe (a tag named twice or once-by-id-once-by-name shouldn't double-count)
    resolved_tag_ids = list({t for t in resolved_tag_ids})

    base = (
        select(TrackedDataset, Organization)
        .options(selectinload(TrackedDataset.tags))
        .outerjoin(Organization, TrackedDataset.organization_id == Organization.id)
    )

    if status == "active":
        base = base.where(TrackedDataset.status == "active")
    elif status == "pending":
        base = base.where(TrackedDataset.status == "pending")
    # "all" → no status filter

    if organization_id:
        oid = parse_uuid(organization_id, "organization_id")
        base = base.where(TrackedDataset.organization_id == oid)

    if ckan_id:
        v = ckan_id.strip()
        # Match the OVER ckan_id/slug, the captured data.gov.il dataset UUID, OR
        # a tracked data.gov.il resource UUID — so any identifier a consumer has
        # from a data.gov.il URL (slug, dataset UUID, or resource UUID) resolves.
        base = base.where(or_(
            TrackedDataset.ckan_id == v,
            TrackedDataset.ckan_name == v,
            json_text(TrackedDataset.scraper_config, "ckan_dataset_uuid") == v,
            TrackedDataset.resource_ids.contains([v]),
        ))

    if resolved_tag_ids:
        n = len(resolved_tag_ids)
        subq = (
            select(dataset_tags.c.dataset_id)
            .where(dataset_tags.c.tag_id.in_(resolved_tag_ids))
            .group_by(dataset_tags.c.dataset_id)
            .having(func.count(distinct(dataset_tags.c.tag_id)) == n)
        )
        base = base.where(TrackedDataset.id.in_(subq))

    base = dataset_facets.apply_filters(base, fields, formats, db.get_bind().dialect.name)

    # Total before pagination — same filters, just count distinct datasets
    count_query = base.with_only_columns(func.count(distinct(TrackedDataset.id)))
    total = (await db.execute(count_query)).scalar() or 0

    base = base.order_by(TrackedDataset.created_at.desc()).limit(limit).offset(offset)
    rows = (await db.execute(base)).unique().all()

    if rows:
        ds_ids = [r[0].id for r in rows]
        version_counts = dict(
            (
                await db.execute(
                    select(
                        VersionIndex.tracked_dataset_id,
                        func.count(VersionIndex.id),
                    )
                    .where(VersionIndex.tracked_dataset_id.in_(ds_ids))
                    .group_by(VersionIndex.tracked_dataset_id)
                )
            ).all()
        )
    else:
        version_counts = {}

    items = [
        _dataset_summary(ds, org, version_counts.get(ds.id, 0), request)
        for ds, org in rows
    ]
    return DatasetListResponse(total=total, limit=limit, offset=offset, items=items)


@router.get("/datasets/{dataset_id}", response_model=DatasetSummary)
@limiter.limit("60/minute")
async def get_dataset(
    dataset_id: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    uid = parse_uuid(dataset_id, "dataset_id")
    row = (
        await db.execute(
            select(TrackedDataset, Organization)
            .options(selectinload(TrackedDataset.tags))
            .outerjoin(
                Organization, TrackedDataset.organization_id == Organization.id
            )
            .where(TrackedDataset.id == uid)
        )
    ).unique().one_or_none()
    if not row:
        raise HTTPException(status_code=404, detail="Dataset not found")
    ds, org = row
    require_visible(ds)
    version_count = (
        await db.execute(
            select(func.count(VersionIndex.id)).where(
                VersionIndex.tracked_dataset_id == ds.id
            )
        )
    ).scalar() or 0
    return _dataset_summary(ds, org, version_count, request)


class ScrapeStatus(BaseModel):
    """What a dataset's collection is doing right now."""
    dataset_id: str
    running: bool
    phase: str | None = None
    message: str | None = None
    percentage: int | None = None
    started_at: str | None = None
    updated_at: str | None = None
    elapsed_seconds: int | None = None
    # Seconds since the worker last reported. It heartbeats every 30s, so a
    # value climbing past a few minutes means the run is in trouble — which is
    # the one thing this endpoint exists to make visible without credentials.
    seconds_since_heartbeat: int | None = None
    # Set when nothing is running: how the last attempt ended.
    last_outcome: str | None = None
    last_finished_at: str | None = None


# The worker stamps its commit onto every progress message ("… [3f9c1d2]").
# That is an internal build identifier and it is stripped here — the public
# answer is what the collection is doing, not which commit is doing it.
_WORKER_STAMP = re.compile(r"\s*\[[0-9a-f]{7,40}(?:/[a-z]+)?\]\s*$")


@router.get("/datasets/{dataset_id}/status", response_model=ScrapeStatus)
@limiter.limit("60/minute")
async def get_scrape_status(
    dataset_id: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    """Live progress of this dataset's collection — public and credential-free.

    A long collection publishes nothing until it finishes: the Jerusalem
    building-licensing register runs for ~50 hours and produces its single
    version at the very end. Until this existed the only way to tell a healthy
    run from a dead one was an admin token, which expires every couple of hours
    — so the question "is it still working?" was unanswerable exactly when it
    mattered most, on the runs that take days.

    Deliberately narrow: phase, message, how long it has been going, and how
    long since the worker last reported. No worker identity, no IP, no build
    stamp — none of that is anyone's business but the operator's, and none of it
    answers the question.
    """
    from app.models.scrape_task import ScrapeTask

    ds = await _get_dataset_or_404(dataset_id, db)
    now = datetime.now(timezone.utc)

    task = (await db.execute(
        select(ScrapeTask)
        .where(ScrapeTask.tracked_dataset_id == ds.id,
               ScrapeTask.status.in_(["running", "pending"]))
        .order_by(ScrapeTask.created_at.desc())
        .limit(1)
    )).scalar_one_or_none()

    if task is not None:
        message = _WORKER_STAMP.sub("", task.message or "").strip() or None
        return ScrapeStatus(
            dataset_id=str(ds.id),
            running=True,
            phase=task.phase,
            message=message,
            percentage=task.progress,
            started_at=task.created_at.isoformat() if task.created_at else None,
            updated_at=task.updated_at.isoformat() if task.updated_at else None,
            elapsed_seconds=(int((now - task.created_at).total_seconds())
                             if task.created_at else None),
            seconds_since_heartbeat=(int((now - task.updated_at).total_seconds())
                                     if task.updated_at else None),
        )

    last = (await db.execute(
        select(ScrapeTask)
        .where(ScrapeTask.tracked_dataset_id == ds.id)
        .order_by(ScrapeTask.created_at.desc())
        .limit(1)
    )).scalar_one_or_none()
    return ScrapeStatus(
        dataset_id=str(ds.id),
        running=False,
        last_outcome=last.status if last else None,
        last_finished_at=(last.completed_at.isoformat()
                          if last and last.completed_at else None),
    )


async def _get_dataset_or_404(dataset_id: str, db: AsyncSession) -> TrackedDataset:
    uid = parse_uuid(dataset_id, "dataset_id")
    ds = (
        await db.execute(select(TrackedDataset).where(TrackedDataset.id == uid))
    ).scalar_one_or_none()
    if not ds:
        raise HTTPException(status_code=404, detail="Dataset not found")
    # One gate for /status and the three version routes that share this helper.
    return require_visible(ds)


@router.get(
    "/datasets/{dataset_id}/versions",
    response_model=list[VersionDetail],
    summary="List all versions of a dataset (newest first)",
)
@limiter.limit("60/minute")
async def list_dataset_versions(
    dataset_id: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    """Full version history of a dataset, ordered newest-first. Each entry
    carries its `version_number`, `detected_at`, change summary, and the list
    of downloadable `resources` (with a `download_url` per file)."""
    ds = await _get_dataset_or_404(dataset_id, db)
    rows = (
        await db.execute(
            select(VersionIndex)
            .where(VersionIndex.tracked_dataset_id == ds.id)
            .order_by(VersionIndex.version_number.desc())
        )
    ).scalars().all()
    return [_version_detail(ds, v) for v in rows]


@router.get(
    "/datasets/{dataset_id}/versions/latest",
    response_model=VersionDetail,
    summary="Get the most recent version of a dataset",
)
@limiter.limit("60/minute")
async def get_latest_version(
    dataset_id: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    """The newest version of a dataset (highest `version_number`). Returns
    404 if the dataset has no versions yet. Declared before the
    `{version_number}` route so the literal "latest" never collides with it."""
    ds = await _get_dataset_or_404(dataset_id, db)
    v = (
        await db.execute(
            select(VersionIndex)
            .where(VersionIndex.tracked_dataset_id == ds.id)
            .order_by(VersionIndex.version_number.desc())
            .limit(1)
        )
    ).scalar_one_or_none()
    if not v:
        raise HTTPException(status_code=404, detail="No versions for this dataset yet")
    return _version_detail(ds, v)


@router.get(
    "/datasets/{dataset_id}/versions/{version_number}",
    response_model=VersionDetail,
    summary="Get a specific version of a dataset by its number",
)
@limiter.limit("60/minute")
async def get_version_by_number(
    dataset_id: str,
    request: Request,
    version_number: int = Path(..., ge=1, description="1-based version number"),
    db: AsyncSession = Depends(get_db),
):
    """A single version addressed by its `version_number` (1-based, as shown
    in the versions list). Returns 404 if that version doesn't exist."""
    ds = await _get_dataset_or_404(dataset_id, db)
    v = (
        await db.execute(
            select(VersionIndex).where(
                VersionIndex.tracked_dataset_id == ds.id,
                VersionIndex.version_number == version_number,
            )
        )
    ).scalar_one_or_none()
    if not v:
        raise HTTPException(
            status_code=404,
            detail=f"Version {version_number} not found for this dataset",
        )
    return _version_detail(ds, v)


# ---------------------------------------------------------------------------
# Tags
# ---------------------------------------------------------------------------


@router.get("/tags", response_model=list[TagWithCount])
@limiter.limit("60/minute")
async def list_tags(request: Request, db: AsyncSession = Depends(get_db)):
    """Every tag with the count of active+pending datasets carrying it."""
    count_subq = (
        select(
            dataset_tags.c.tag_id.label("tag_id"),
            func.count(dataset_tags.c.dataset_id).label("cnt"),
        )
        .join(TrackedDataset, TrackedDataset.id == dataset_tags.c.dataset_id)
        .where(TrackedDataset.status.in_(["active", "pending"]))
        .group_by(dataset_tags.c.tag_id)
        .subquery()
    )
    rows = (
        await db.execute(
            select(Tag, count_subq.c.cnt)
            .outerjoin(count_subq, Tag.id == count_subq.c.tag_id)
            .order_by(Tag.name.asc())
        )
    ).all()
    return [
        TagWithCount(
            id=str(t.id),
            name=t.name,
            description=t.description,
            dataset_count=cnt or 0,
            url=_build_request_url(request, f"/api/v1/tags/{t.id}"),
        )
        for t, cnt in rows
    ]


@router.get("/tags/{tag_id}", response_model=TagDetailResponse)
@limiter.limit("30/minute")  # heavy: tag join + per-dataset version-count subquery
async def get_tag(
    tag_id: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    uid = parse_uuid(tag_id, "tag_id")
    tag = (
        await db.execute(select(Tag).where(Tag.id == uid))
    ).scalar_one_or_none()
    if not tag:
        raise HTTPException(status_code=404, detail="Tag not found")

    rows = (
        await db.execute(
            select(TrackedDataset, Organization)
            .options(selectinload(TrackedDataset.tags))
            .join(dataset_tags, dataset_tags.c.dataset_id == TrackedDataset.id)
            .outerjoin(
                Organization, TrackedDataset.organization_id == Organization.id
            )
            .where(dataset_tags.c.tag_id == uid)
            .where(TrackedDataset.status.in_(["active", "pending"]))
            .order_by(TrackedDataset.created_at.desc())
        )
    ).unique().all()

    if rows:
        ds_ids = [ds.id for ds, _ in rows]
        version_counts = dict(
            (
                await db.execute(
                    select(
                        VersionIndex.tracked_dataset_id,
                        func.count(VersionIndex.id),
                    )
                    .where(VersionIndex.tracked_dataset_id.in_(ds_ids))
                    .group_by(VersionIndex.tracked_dataset_id)
                )
            ).all()
        )
    else:
        version_counts = {}

    datasets = [
        _dataset_summary(ds, org, version_counts.get(ds.id, 0), request)
        for ds, org in rows
    ]

    return TagDetailResponse(
        id=str(tag.id),
        name=tag.name,
        description=tag.description,
        dataset_count=len(datasets),
        url=_build_request_url(request, f"/api/v1/tags/{tag.id}"),
        datasets=datasets,
    )


# ---------------------------------------------------------------------------
# Organizations
# ---------------------------------------------------------------------------


@router.get("/organizations", response_model=list[OrganizationWithCount])
@limiter.limit("60/minute")
async def list_organizations(request: Request, db: AsyncSession = Depends(get_db)):
    count_subq = (
        select(
            TrackedDataset.organization_id,
            func.count(TrackedDataset.id).label("cnt"),
        )
        .where(TrackedDataset.status.in_(["active", "pending"]))
        .group_by(TrackedDataset.organization_id)
        .subquery()
    )
    rows = (
        await db.execute(
            select(Organization, count_subq.c.cnt)
            .outerjoin(count_subq, Organization.id == count_subq.c.organization_id)
            .order_by(Organization.title.asc())
        )
    ).all()
    return [
        OrganizationWithCount(
            id=str(o.id),
            name=o.name,
            title=o.title,
            description=o.description,
            dataset_count=cnt or 0,
            parent_id=str(o.parent_id) if o.parent_id else None,
            url=_build_request_url(request, f"/api/v1/organizations/{o.id}"),
        )
        for o, cnt in rows
    ]


@router.get("/organizations/{org_id}", response_model=OrganizationWithCount)
@limiter.limit("60/minute")
async def get_organization(
    org_id: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    uid = parse_uuid(org_id, "org_id")
    org = (
        await db.execute(select(Organization).where(Organization.id == uid))
    ).scalar_one_or_none()
    if not org:
        raise HTTPException(status_code=404, detail="Organization not found")
    count = (
        await db.execute(
            select(func.count(TrackedDataset.id))
            .where(TrackedDataset.organization_id == uid)
            .where(TrackedDataset.status.in_(["active", "pending"]))
        )
    ).scalar() or 0
    return OrganizationWithCount(
        id=str(org.id),
        name=org.name,
        title=org.title,
        description=org.description,
        dataset_count=count,
        parent_id=str(org.parent_id) if org.parent_id else None,
        url=_build_request_url(request, f"/api/v1/organizations/{org.id}"),
    )
