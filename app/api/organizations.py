"""Organizations API — public browse + admin sync from data.gov.il."""

import logging
import re

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.utils import parse_uuid
from app.auth.dependencies import get_admin_user
from app.database import get_db
from app.models.organization import Organization
from app.models.tracked_dataset import TrackedDataset
from app.models.user import User
from app.models.version_index import VersionIndex
from app.rate_limit import limiter
from app.services.ckan_client import ckan_client

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/organizations", tags=["organizations"])


class OrganizationResponse(BaseModel):
    id: str
    name: str
    title: str
    description: str | None = None
    image_url: str | None = None
    data_gov_il_id: str | None = None
    gov_il_url_name: str | None = None
    gov_il_logo_url: str | None = None
    external_website: str | None = None
    parent_id: str | None = None
    parent_title: str | None = None
    children_count: int = 0
    dataset_count: int = 0


class TagBrief(BaseModel):
    id: str
    name: str

    model_config = {"from_attributes": True}


class DatasetMini(BaseModel):
    id: str
    title: str
    ckan_name: str
    # Same reason as TagDatasetMini: the client derives the source chip from
    # the never-changing ckan_id prefix. The org slug alone can't distinguish
    # two scraper sources that belong to the same ministry.
    ckan_id: str | None = None
    source_type: str
    version_count: int
    last_polled_at: str | None
    last_modified: str | None = None
    tags: list[TagBrief] = []


class OrganizationChild(BaseModel):
    id: str
    name: str
    title: str
    gov_il_logo_url: str | None = None
    dataset_count: int = 0


class OrganizationParent(BaseModel):
    id: str
    name: str
    title: str


class OrganizationDetailResponse(BaseModel):
    id: str
    name: str
    title: str
    description: str | None = None
    image_url: str | None = None
    data_gov_il_id: str | None = None
    # Slug to use for a data.gov.il URL; falls back to the legacy
    # `organization` string on CKAN-type datasets when the org row
    # wasn't synced from data.gov.il directly.
    data_gov_il_slug: str | None = None
    gov_il_url_name: str | None = None
    gov_il_logo_url: str | None = None
    external_website: str | None = None
    dataset_count: int
    parent: OrganizationParent | None = None
    children: list[OrganizationChild] = []
    datasets: list[DatasetMini]


@router.get("", response_model=list[OrganizationResponse])
@limiter.limit("60/minute")
async def list_organizations(
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    """Public — list all organizations with their active/pending dataset counts."""
    # Count only active/pending datasets per org (skip rejected)
    count_subq = (
        select(
            TrackedDataset.organization_id,
            func.count(TrackedDataset.id).label("cnt"),
        )
        .where(TrackedDataset.status.in_(["active", "pending"]))
        .group_by(TrackedDataset.organization_id)
        .subquery()
    )
    # Children count per parent
    children_subq = (
        select(
            Organization.parent_id,
            func.count(Organization.id).label("cnt"),
        )
        .where(Organization.parent_id.is_not(None))
        .group_by(Organization.parent_id)
        .subquery()
    )
    result = await db.execute(
        select(Organization, count_subq.c.cnt, children_subq.c.cnt)
        .outerjoin(count_subq, Organization.id == count_subq.c.organization_id)
        .outerjoin(children_subq, Organization.id == children_subq.c.parent_id)
        .order_by(Organization.title.asc())
    )
    rows = result.all()
    parent_titles = {o.id: o.title for o, _, _ in rows}
    return [
        OrganizationResponse(
            id=str(org.id),
            name=org.name,
            title=org.title,
            description=org.description,
            image_url=org.image_url,
            data_gov_il_id=org.data_gov_il_id,
            gov_il_url_name=org.gov_il_url_name,
            gov_il_logo_url=org.gov_il_logo_url,
            external_website=org.external_website,
            parent_id=str(org.parent_id) if org.parent_id else None,
            parent_title=parent_titles.get(org.parent_id) if org.parent_id else None,
            children_count=child_cnt or 0,
            dataset_count=ds_cnt or 0,
        )
        for org, ds_cnt, child_cnt in rows
    ]


@router.get("/{org_id}", response_model=OrganizationDetailResponse)
@limiter.limit("60/minute")
async def get_organization(
    org_id: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    """Public — organization details with its datasets.

    Accepts either a UUID or the CKAN slug (name).
    """
    # Try UUID first, fall back to slug
    org = None
    try:
        uid = parse_uuid(org_id, "org_id")
        result = await db.execute(select(Organization).where(Organization.id == uid))
        org = result.scalar_one_or_none()
    except HTTPException:
        pass
    if not org:
        result = await db.execute(select(Organization).where(Organization.name == org_id))
        org = result.scalar_one_or_none()
    if not org:
        raise HTTPException(status_code=404, detail="Organization not found")

    from sqlalchemy.orm import selectinload

    ds_result = await db.execute(
        select(TrackedDataset)
        .options(selectinload(TrackedDataset.tags))
        .where(TrackedDataset.organization_id == org.id)
        .where(TrackedDataset.status.in_(["active", "pending"]))
        .order_by(TrackedDataset.created_at.desc())
    )
    datasets = ds_result.unique().scalars().all()

    # Derive a usable data.gov.il slug even if the row wasn't matched
    # during /sync (common when sync order was gov.il first):
    #   1) explicit id from data.gov.il sync → use org.name
    #   2) inferred from any tracked CKAN dataset's `organization` field
    data_gov_il_slug: str | None = None
    if org.data_gov_il_id:
        data_gov_il_slug = org.name
    else:
        for ds in datasets:
            if (ds.source_type or "ckan") == "ckan" and ds.organization:
                data_gov_il_slug = ds.organization
                break

    # Parent
    parent_obj = None
    if org.parent_id:
        parent_row = (await db.execute(
            select(Organization).where(Organization.id == org.parent_id)
        )).scalar_one_or_none()
        if parent_row:
            parent_obj = OrganizationParent(
                id=str(parent_row.id),
                name=parent_row.name,
                title=parent_row.title,
            )

    # Children (one level deep) with their own dataset counts
    children_result = await db.execute(
        select(Organization, func.count(TrackedDataset.id))
        .outerjoin(
            TrackedDataset,
            (TrackedDataset.organization_id == Organization.id) &
            (TrackedDataset.status.in_(["active", "pending"])),
        )
        .where(Organization.parent_id == org.id)
        .group_by(Organization.id)
        .order_by(Organization.title.asc())
    )
    children = [
        OrganizationChild(
            id=str(c.id),
            name=c.name,
            title=c.title,
            gov_il_logo_url=c.gov_il_logo_url,
            dataset_count=cnt or 0,
        )
        for c, cnt in children_result.all()
    ]

    count_result = await db.execute(
        select(VersionIndex.tracked_dataset_id, func.count(VersionIndex.id))
        .group_by(VersionIndex.tracked_dataset_id)
    )
    version_counts = dict(count_result.all())

    return OrganizationDetailResponse(
        id=str(org.id),
        name=org.name,
        title=org.title,
        description=org.description,
        image_url=org.image_url,
        data_gov_il_id=org.data_gov_il_id,
        data_gov_il_slug=data_gov_il_slug,
        gov_il_url_name=org.gov_il_url_name,
        gov_il_logo_url=org.gov_il_logo_url,
        external_website=org.external_website,
        dataset_count=len(datasets),
        parent=parent_obj,
        children=children,
        datasets=[
            DatasetMini(
                id=str(ds.id),
                title=ds.title,
                ckan_name=ds.ckan_name,
                ckan_id=ds.ckan_id,
                source_type=ds.source_type or "ckan",
                version_count=version_counts.get(ds.id, 0),
                last_polled_at=ds.last_polled_at.isoformat() if ds.last_polled_at else None,
                last_modified=ds.last_modified,
                tags=[TagBrief(id=str(t.id), name=t.name) for t in ds.tags],
            )
            for ds in datasets
        ],
    )


# ---------------------------------------------------------------------------
# Admin endpoints
# ---------------------------------------------------------------------------

admin_router = APIRouter(prefix="/api/admin/organizations", tags=["admin-organizations"])


class UpdateOrgRequest(BaseModel):
    parent_id: str | None = None  # "" or null to clear; UUID to assign


_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{1,99}$")


class CreateOrgRequest(BaseModel):
    name: str                       # slug, e.g. "jerusalem-municipality"
    title: str                      # e.g. "עיריית ירושלים"
    description: str | None = None
    external_website: str | None = None
    parent_id: str | None = None


@admin_router.post("", response_model=OrganizationResponse, status_code=201)
@limiter.limit("20/minute")
async def create_organization(
    request: Request,
    body: CreateOrgRequest,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Admin create — for a publisher neither data.gov.il nor gov.il lists.

    Organizations normally arrive by sync (``/sync``, ``/sync-gov-il``), which
    covers ministries and the municipalities that publish on data.gov.il. A
    source tracked from a publisher's own site (a municipality's GIS server,
    say) has no row to be filed under; this is the one way to add it.

    The slug is the same unique ``name`` a CKAN sync keys on, so if data.gov.il
    later lists the same slug the sync updates this row rather than doubling
    it. A title that already exists (normalised like the gov.il sync matches)
    is refused, so the same publisher is not created twice under two slugs.
    """
    name = (body.name or "").strip().lower()
    title = (body.title or "").strip()
    if not _SLUG_RE.match(name):
        raise HTTPException(
            status_code=400,
            detail="name must be a slug: lowercase latin letters, digits, - or _",
        )
    if not title:
        raise HTTPException(status_code=400, detail="title is required")

    rows = (await db.execute(select(Organization))).scalars().all()
    if any(_normalize_slug(o.name) == _normalize_slug(name) for o in rows):
        raise HTTPException(status_code=409, detail=f"Organization {name!r} already exists")
    if any(_normalize_title(o.title) == _normalize_title(title) for o in rows if o.title):
        raise HTTPException(status_code=409, detail=f"Organization titled {title!r} already exists")

    parent_title = None
    parent_uid = None
    if body.parent_id:
        parent_uid = parse_uuid(body.parent_id, "parent_id")
        parent = next((o for o in rows if o.id == parent_uid), None)
        if not parent:
            raise HTTPException(status_code=404, detail="Parent organization not found")
        parent_title = parent.title

    org = Organization(
        name=name,
        title=title,
        description=(body.description or "").strip() or None,
        external_website=(body.external_website or "").strip() or None,
        parent_id=parent_uid,
    )
    db.add(org)
    await db.commit()
    await db.refresh(org)
    logger.info("organization created by %s: %s (%s)", user.email, name, title)

    return OrganizationResponse(
        id=str(org.id),
        name=org.name,
        title=org.title,
        description=org.description,
        external_website=org.external_website,
        parent_id=str(org.parent_id) if org.parent_id else None,
        parent_title=parent_title,
    )


@admin_router.patch("/{org_id}", response_model=OrganizationResponse)
@limiter.limit("60/minute")
async def update_organization(
    request: Request,
    org_id: str,
    body: UpdateOrgRequest,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Admin edit — currently only parent_id, used to manually build the
    org hierarchy for cases gov.il's unitsList doesn't cover.
    """
    uid = parse_uuid(org_id, "org_id")
    org = (await db.execute(
        select(Organization).where(Organization.id == uid)
    )).scalar_one_or_none()
    if not org:
        raise HTTPException(status_code=404, detail="Organization not found")

    if body.parent_id is not None:
        if body.parent_id == "":
            org.parent_id = None
        else:
            pid = parse_uuid(body.parent_id, "parent_id")
            if pid == org.id:
                raise HTTPException(status_code=400, detail="Organization cannot be its own parent")
            parent_row = (await db.execute(
                select(Organization).where(Organization.id == pid)
            )).scalar_one_or_none()
            if not parent_row:
                raise HTTPException(status_code=404, detail="Parent organization not found")
            # Guard against simple cycles: don't allow setting parent to
            # a descendant of this org.
            descendants: set = set()
            stack = [org.id]
            while stack:
                cur = stack.pop()
                for c in (await db.execute(
                    select(Organization.id).where(Organization.parent_id == cur)
                )).scalars().all():
                    if c in descendants:
                        continue
                    descendants.add(c)
                    stack.append(c)
            if pid in descendants:
                raise HTTPException(status_code=400, detail="Parent cannot be a descendant of this organization")
            org.parent_id = pid

    await db.commit()
    await db.refresh(org)

    parent_title = None
    if org.parent_id:
        p = (await db.execute(
            select(Organization).where(Organization.id == org.parent_id)
        )).scalar_one_or_none()
        if p:
            parent_title = p.title

    child_cnt = (await db.execute(
        select(func.count(Organization.id)).where(Organization.parent_id == org.id)
    )).scalar() or 0
    ds_cnt = (await db.execute(
        select(func.count(TrackedDataset.id))
        .where(TrackedDataset.organization_id == org.id)
        .where(TrackedDataset.status.in_(["active", "pending"]))
    )).scalar() or 0

    return OrganizationResponse(
        id=str(org.id),
        name=org.name,
        title=org.title,
        description=org.description,
        image_url=org.image_url,
        data_gov_il_id=org.data_gov_il_id,
        gov_il_url_name=org.gov_il_url_name,
        gov_il_logo_url=org.gov_il_logo_url,
        external_website=org.external_website,
        parent_id=str(org.parent_id) if org.parent_id else None,
        parent_title=parent_title,
        children_count=child_cnt,
        dataset_count=ds_cnt,
    )


class SyncResponse(BaseModel):
    created: int
    updated: int
    total: int
    linked_datasets: int


class SyncGovIlResponse(BaseModel):
    created: int
    matched: int
    total: int
    children_created: int = 0
    children_matched: int = 0


class GovIlUnitPayload(BaseModel):
    """A sub-unit under a parent office (from gov.il unitsList)."""
    url_name: str  # raw urlName from gov.il — may be a full URL or a slug
    title: str


class GovIlOfficePayload(BaseModel):
    url_name: str
    title: str
    logo_url: str | None = None
    external_website: str | None = None
    org_type: int | None = None
    offices: list[str] = []  # gov.il internal office UUIDs
    units: list[GovIlUnitPayload] = []


class SyncGovIlRequest(BaseModel):
    """Browser-side fetched payload.

    gov.il sits behind a Cloudflare challenge that blocks Render's cloud
    IPs but accepts residential browsers. The admin's browser fetches
    the list and POSTs it here for server-side merging.
    """
    offices: list[GovIlOfficePayload]


@admin_router.post("/sync", response_model=SyncResponse)
@limiter.limit("5/minute")
async def sync_organizations(
    request: Request,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Pull organization list from data.gov.il and upsert into our DB.
    Also back-fills organization_id on tracked_datasets by matching
    the legacy `organization` string field to Organization.name.
    """
    try:
        orgs = await ckan_client.organization_list(all_fields=True)
    except Exception as e:
        logger.exception("Failed to fetch organizations from data.gov.il")
        raise HTTPException(status_code=502, detail="data.gov.il fetch failed") from e

    if not isinstance(orgs, list):
        raise HTTPException(status_code=502, detail="Unexpected response from data.gov.il")

    created = 0
    updated = 0
    for o in orgs:
        name = o.get("name")
        if not name:
            continue
        title = o.get("title") or name
        description = o.get("description") or None
        image_url = o.get("image_display_url") or o.get("image_url") or None
        data_gov_il_id = o.get("id") or None

        existing = await db.execute(select(Organization).where(Organization.name == name))
        org = existing.scalar_one_or_none()
        if org:
            org.title = title
            org.description = description
            org.image_url = image_url
            org.data_gov_il_id = data_gov_il_id
            updated += 1
        else:
            db.add(Organization(
                name=name,
                title=title,
                description=description,
                image_url=image_url,
                data_gov_il_id=data_gov_il_id,
            ))
            created += 1
    await db.commit()

    # Back-fill organization_id on tracked_datasets by matching legacy string
    all_orgs_result = await db.execute(select(Organization))
    name_to_id = {o.name: o.id for o in all_orgs_result.scalars().all()}

    unlinked = await db.execute(
        select(TrackedDataset).where(
            TrackedDataset.organization_id.is_(None),
            TrackedDataset.organization.is_not(None),
        )
    )
    linked = 0
    for ds in unlinked.scalars().all():
        oid = name_to_id.get(ds.organization or "")
        if oid:
            ds.organization_id = oid
            linked += 1
    await db.commit()

    return SyncResponse(
        created=created,
        updated=updated,
        total=created + updated,
        linked_datasets=linked,
    )


def _normalize_title(s: str) -> str:
    """Normalize for fuzzy matching — collapse whitespace, strip quotes/punct."""
    if not s:
        return ""
    return (
        s.strip()
        .replace("״", "")
        .replace('"', "")
        .replace("׳", "")
        .replace("'", "")
        .replace("-", " ")
        .replace("  ", " ")
        .lower()
    )


def _normalize_slug(s: str) -> str:
    if not s:
        return ""
    return s.strip().lower().replace("_", "-")


@admin_router.post("/sync-gov-il", response_model=SyncGovIlResponse)
@limiter.limit("5/minute")
async def sync_organizations_gov_il(
    request: Request,
    body: SyncGovIlRequest,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Merge gov.il ministry/office list into Organization table.

    Accepts the list from the admin's browser (gov.il blocks cloud IPs).
    Matches each entry to an existing Organization row by:
      1. exact normalized title match, then
      2. normalized slug match (_ <-> -, case-insensitive).
    If no match: creates a new Organization. If match found: updates
    gov.il-specific fields on the existing row.
    """
    offices = body.offices
    if not offices:
        raise HTTPException(status_code=400, detail="No offices provided")

    all_rows = (await db.execute(select(Organization))).scalars().all()
    by_title = {_normalize_title(o.title): o for o in all_rows if o.title}
    by_slug = {_normalize_slug(o.name): o for o in all_rows if o.name}

    created = 0
    matched = 0
    for o in offices:
        existing = (
            by_title.get(_normalize_title(o.title))
            or by_slug.get(_normalize_slug(o.url_name))
        )
        if existing:
            existing.gov_il_url_name = o.url_name
            existing.gov_il_logo_url = o.logo_url
            existing.external_website = o.external_website
            existing.org_type = o.org_type
            existing.gov_il_office_ids = o.offices or None
            matched += 1
        else:
            # New row. Use gov.il urlName as the unique slug (fall back to
            # a disambiguated form if a collision exists, though we already
            # checked above).
            slug = o.url_name
            if slug in by_slug:
                slug = f"gov-il-{slug}"
            new_org = Organization(
                name=slug,
                title=o.title,
                gov_il_url_name=o.url_name,
                gov_il_logo_url=o.logo_url,
                external_website=o.external_website,
                org_type=o.org_type,
                gov_il_office_ids=o.offices or None,
            )
            db.add(new_org)
            by_slug[slug] = new_org
            by_title[_normalize_title(o.title)] = new_org
            created += 1

    # Flush parents so new ones get IDs we can reference for children.
    await db.flush()

    # --- Pass 2: process sub-units (unitsList) under each parent ---
    # Match or create each child, setting parent_id to the office above.
    # Match logic: normalized title first, then normalized slug.
    children_created = 0
    children_matched = 0

    def _extract_unit_slug(raw: str) -> str:
        """Turn a unit urlName (possibly a full URL) into a gov.il path slug."""
        import re
        from urllib.parse import urlparse

        s = (raw or "").strip()
        if not s:
            return ""
        if s.startswith("http"):
            try:
                path = urlparse(s).path or ""
            except Exception:
                path = s
            # /he/departments/<rest> or /he/Departments/<rest>
            m = re.match(r"^/[a-z]{2}/departments?/(.+)$", path, re.IGNORECASE)
            if m:
                s = m.group(1)
            else:
                s = path.lstrip("/")
        return s.rstrip("/").removesuffix("/govil-landing-page")

    # Refresh indexes with newly-created parents
    all_rows = (await db.execute(select(Organization))).scalars().all()
    by_title = {_normalize_title(o.title): o for o in all_rows if o.title}
    by_slug = {_normalize_slug(o.name): o for o in all_rows if o.name}
    by_gov_slug = {
        _normalize_slug(o.gov_il_url_name): o
        for o in all_rows if o.gov_il_url_name
    }

    for parent_payload in offices:
        parent_row = (
            by_title.get(_normalize_title(parent_payload.title))
            or by_slug.get(_normalize_slug(parent_payload.url_name))
        )
        if not parent_row:
            continue
        for unit in parent_payload.units:
            if not (unit.title and unit.url_name):
                continue
            slug = _extract_unit_slug(unit.url_name)
            norm_title = _normalize_title(unit.title)
            norm_slug = _normalize_slug(slug)

            existing = (
                by_title.get(norm_title)
                or by_gov_slug.get(norm_slug)
                or by_slug.get(norm_slug)
            )
            if existing:
                # Always update parent_id + gov.il url so we have a good
                # link even when the child existed from data.gov.il sync.
                existing.parent_id = parent_row.id
                if not existing.gov_il_url_name:
                    existing.gov_il_url_name = slug
                children_matched += 1
            else:
                # New child — pick a unique `name` slug.
                base_slug = slug or f"gov-il-unit-{len(by_slug)}"
                name = base_slug
                if name in by_slug:
                    name = f"gov-il-{base_slug}"
                if name in by_slug:
                    name = f"gov-il-{base_slug}-{children_created + 1}"
                new_child = Organization(
                    name=name,
                    title=unit.title,
                    gov_il_url_name=slug,
                    parent_id=parent_row.id,
                )
                db.add(new_child)
                by_slug[name] = new_child
                by_title[norm_title] = new_child
                if slug:
                    by_gov_slug[_normalize_slug(slug)] = new_child
                children_created += 1

    await db.commit()
    return SyncGovIlResponse(
        created=created,
        matched=matched,
        total=created + matched,
        children_created=children_created,
        children_matched=children_matched,
    )


class LinkScrapersResponse(BaseModel):
    linked_by_office_id: int
    linked_by_path: int
    unlinked: int
    total_scraper_datasets: int


@admin_router.post("/link-scrapers", response_model=LinkScrapersResponse)
@limiter.limit("5/minute")
async def link_scraper_datasets_to_organizations(
    request: Request,
    user: User = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """Back-fill organization_id on scraper-type tracked_datasets.

    Strategy (first match wins):
      1. URL has ?officeId=<uuid> → match against gov_il_office_ids.
      2. URL path starts with /he/departments/<slug>/ → match Organization
         by gov_il_url_name (case-insensitive, _ and - normalized).

    Requires /sync-gov-il to have been run first so gov_il_office_ids
    and gov_il_url_name are populated.
    """
    import re
    from urllib.parse import parse_qs, urlparse

    orgs = (await db.execute(select(Organization))).scalars().all()

    # Build lookup indexes
    by_office_id: dict[str, Organization] = {}
    for o in orgs:
        for uid in (o.gov_il_office_ids or []):
            if uid:
                by_office_id[uid.lower()] = o

    by_slug: dict[str, Organization] = {}
    for o in orgs:
        if o.gov_il_url_name:
            by_slug[_normalize_slug(o.gov_il_url_name)] = o

    dept_path_re = re.compile(r"^/he/departments/([^/?#]+)", re.IGNORECASE)

    scrapers = (await db.execute(
        select(TrackedDataset).where(TrackedDataset.source_type == "scraper")
    )).scalars().all()

    by_office = 0
    by_path = 0
    unlinked = 0
    for ds in scrapers:
        url = ds.source_url or ""
        matched: Organization | None = None
        try:
            parsed = urlparse(url)
        except Exception:
            parsed = None

        # Strategy 1: ?officeId=<uuid>
        if parsed:
            qs = parse_qs(parsed.query)
            office_id = (qs.get("officeId") or qs.get("officeid") or [None])[0]
            if office_id:
                matched = by_office_id.get(office_id.lower())
                if matched:
                    by_office += 1

        # Strategy 2: /he/departments/<slug>/...
        if not matched and parsed:
            m = dept_path_re.match(parsed.path or "")
            if m:
                slug = m.group(1)
                # Skip the "dynamiccollectors" path — it's not a dept slug
                if slug.lower() not in ("dynamiccollectors", "dynamiccollector"):
                    candidate = by_slug.get(_normalize_slug(slug))
                    if candidate:
                        matched = candidate
                        by_path += 1

        if matched:
            ds.organization_id = matched.id
            # Keep the legacy string in sync for display consistency
            ds.organization = matched.name
        else:
            unlinked += 1

    await db.commit()
    return LinkScrapersResponse(
        linked_by_office_id=by_office,
        linked_by_path=by_path,
        unlinked=unlinked,
        total_scraper_datasets=len(scrapers),
    )
