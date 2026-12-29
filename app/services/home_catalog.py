"""The home page's tracked-dataset list, one page at a time.

The home page used to download the whole public catalog (GET /api/datasets:
~1,850 rows, 2.3MB of JSON) just to show 24 cards and three hero numbers. On
anything slower than a fast desktop line that held the list and the top of the
hero on "—" / "טוען..." for many seconds.

This module keeps a slim copy of that catalog in process memory — only the
fields a home card renders, plus each dataset pre-analysed for the Hebrew-aware
search (app/services/hebrew_search.py) — and answers each request with one page
of it, already ordered (pinned datasets first, the Knesset committees folded
into one tile) or, while searching, filtered and ranked by relevance. The hero's datasets / versions / organizations totals come with it,
computed over the same rows the old client-side reduce summed.

Freshness: the catalog changes when a dataset is approved or deleted and when a
poll writes a version, never per request. It sits in an SWRCache with a TTL of
a minute: past the TTL the stale copy is still served while one background task
rebuilds it, so no visitor waits on the build except on a cold process. Only
the columns a card needs are loaded — the full rows carry large JSONB columns
(scraper_config, resource_probes, …) that made this the slowest query on the
site; field_flags and file_formats, the search facets, are a few keys each.
The pinned list is NOT cached — it is one tiny row, read per request, so an
admin's pin shows on their very next load.
"""
from __future__ import annotations

import json
import logging

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import load_only, selectinload

from app.models.organization import Organization
from app.models.page_content import PageContent
from app.models.tracked_dataset import TrackedDataset
from app.models.version_index import VersionIndex
from app.services import dataset_facets, hebrew_search
from app.services.swr_cache import SWRCache

logger = logging.getLogger(__name__)

PAGE_SIZE = 24
# Keep in sync with HomePage.tsx: the hundreds of per-committee datasets carry
# this tag and are shown as ONE tile linking to /knesset when not searching.
KNESSET_COMMITTEE_TAG = "ועדות כנסת"
FEATURED_KEY = "featured_datasets"


def _doc(card: dict, file_names) -> hebrew_search.Doc:
    """The searchable fields of one dataset, analysed once per catalog build.

    The identifiers / URL field keeps every dataset the old substring search
    found (searching a ckan name or a pasted domain still works)."""
    return hebrew_search.Doc.build(
        title=card["title"],
        tags=[t["name"] for t in card["tags"]],
        org=[card["organization_title"], card["organization"]],
        files=[n for n in (file_names or []) if isinstance(n, str)],
        ids=[card["ckan_id"], card["ckan_name"], card["source_url"]],
    )


async def _build(db: AsyncSession) -> dict:
    # Same row set as the public catalog (app/api/datasets.py list_tracked), so
    # the hero totals do not change meaning.
    from app.api.datasets import _build_source_url

    result = await db.execute(
        select(TrackedDataset, Organization)
        .options(
            # What a card renders, and what _build_source_url reads.
            load_only(
                TrackedDataset.id, TrackedDataset.ckan_id, TrackedDataset.ckan_name,
                TrackedDataset.title, TrackedDataset.organization,
                TrackedDataset.organization_id, TrackedDataset.odata_dataset_id,
                TrackedDataset.poll_interval, TrackedDataset.source_type,
                TrackedDataset.source_url, TrackedDataset.resource_id,
                # The search facets: a handful of booleans and format codes.
                TrackedDataset.field_flags, TrackedDataset.file_formats,
                # The search: what the dataset's files are called.
                TrackedDataset.file_names,
            ),
            load_only(Organization.id, Organization.title),
            selectinload(TrackedDataset.tags),
        )
        .outerjoin(Organization, TrackedDataset.organization_id == Organization.id)
        .where(
            TrackedDataset.status.in_(["active", "pending"]),
            TrackedDataset.ckan_name.notlike("knesset-committee-single-%"),
        )
        .order_by(TrackedDataset.created_at.desc())
    )
    rows = result.unique().all()
    count_result = await db.execute(
        select(VersionIndex.tracked_dataset_id, func.count(VersionIndex.id))
        .group_by(VersionIndex.tracked_dataset_id)
    )
    version_counts = dict(count_result.all())

    cards: list[dict] = []
    vocabulary = hebrew_search.Vocabulary()
    orgs: set[str] = set()
    versions = 0
    for ds, org in rows:
        tags = [{"id": str(t.id), "name": t.name} for t in ds.tags]
        card = {
            "id": str(ds.id),
            "ckan_id": ds.ckan_id,
            "ckan_name": ds.ckan_name,
            "title": ds.title,
            "organization": ds.organization,
            "organization_id": str(ds.organization_id) if ds.organization_id else None,
            "organization_title": org.title if org else None,
            "odata_dataset_id": ds.odata_dataset_id,
            "poll_interval": ds.poll_interval,
            "version_count": version_counts.get(ds.id, 0),
            "resource_name": None,
            "source_type": ds.source_type or "ckan",
            "source_url": _build_source_url(ds),
            "tags": tags,
            "content_fields": dataset_facets.content_fields_of(ds.field_flags),
            "file_formats": dataset_facets.ordered_formats(ds.file_formats),
        }
        versions += card["version_count"]
        org_key = card["organization_id"] or ds.organization
        if org_key:
            orgs.add(org_key)
        doc = _doc(card, ds.file_names)
        for f in doc.fields.values():
            vocabulary.add(f.words)
        cards.append({
            "card": card,
            "doc": doc,
            "files": list(ds.file_names or []),
            "committee": any(t["name"] == KNESSET_COMMITTEE_TAG for t in tags),
        })
    return {
        "entries": cards,
        "vocabulary": vocabulary,
        "stats": {"datasets": len(cards), "versions": versions, "organizations": len(orgs)},
    }


cache = SWRCache("home_catalog", _build, ttl_seconds=60.0)


async def get_catalog(db: AsyncSession) -> dict:
    """The cached slim catalog (see SWRCache for the freshness rules)."""
    return await cache.get(db)


async def featured_ids(db: AsyncSession) -> list[str]:
    """Admin-pinned dataset ids, in pin order (see app/api/page_content.py)."""
    try:
        value = (await db.execute(
            select(PageContent.value).where(
                PageContent.page == "home",
                PageContent.lang == "he",
                PageContent.key == FEATURED_KEY,
            )
        )).scalar_one_or_none()
        ids = json.loads(value or "[]")
    except Exception:  # noqa: BLE001 — an unreadable pin list just means no pins
        logger.warning("home_catalog: featured list unreadable", exc_info=True)
        return []
    return [i for i in ids if isinstance(i, str)] if isinstance(ids, list) else []


def _facet_counts(base: list[dict], fields: list[str], formats: list[str]) -> dict:
    """How many datasets each facet would leave, given the rest of the filter.

    A content field ANDs onto the current selection, so its count is over the
    rows the whole filter leaves; formats OR among themselves, so a format's
    count is over the rows the content fields alone leave."""
    by_fields = [c for c in base if dataset_facets.matches(
        c["content_fields"], c["file_formats"], fields, [])]
    shown = [c for c in by_fields if dataset_facets.matches(
        c["content_fields"], c["file_formats"], [], formats)]
    return {
        "content_fields": {
            name: sum(1 for c in shown if name in c["content_fields"])
            for name in dataset_facets.CONTENT_FIELDS
        },
        "file_formats": {
            code: sum(1 for c in by_fields if code in c["file_formats"])
            for code in dataset_facets.FILE_FORMATS
        },
    }


def search(catalog: dict, q: str) -> list[tuple[dict, hebrew_search.Score]]:
    """The catalog entries matching ``q``, most relevant first.

    Relevance is hebrew_search.score (exact title ≫ title words > tags /
    organisation > file names > typos — see that module). Ties go to the
    dataset with more versions, then to the newer one (catalog order)."""
    queries = [hebrew_search.Query.parse(s, catalog.get("vocabulary"))
               for s in hebrew_search.spellings(q)]
    if not queries[0].words:
        return []
    hits = []
    for order, e in enumerate(catalog["entries"]):
        sc = max((hebrew_search.score(x, e["doc"]) for x in queries), key=lambda s: s.total)
        if sc.total > 0:
            hits.append((-sc.total, -e["card"]["version_count"], order, e, sc))
    hits.sort(key=lambda h: h[:3])
    return [(h[3], h[4]) for h in hits]


def _matched_files(entry: dict, q: str, limit: int = 3) -> list[str]:
    """The dataset's file names that some query word matches, for the card."""
    words = hebrew_search.tokens(q)
    out = []
    for name in entry["files"]:
        f = hebrew_search.Field.of(name)
        if any(hebrew_search.match_level(w, {}, f) >= hebrew_search.PARTIAL for w in words):
            out.append(name)
            if len(out) >= limit:
                break
    return out


def page_of(catalog: dict, featured: list[str], q: str, page: int,
            fields: list[str] | None = None, formats: list[str] | None = None) -> dict:
    """One page of the home list, ordered and sliced exactly as the page shows it.

    Searching with words: every query word must match the dataset somewhere
    (Hebrew-aware: plural / singular, attached prefixes, partial words, typos —
    see hebrew_search), and the list is ordered by relevance, not by pin or
    date; every chosen content field must be present and at least one chosen
    format; the committees surface individually. Filtering by facets alone keeps
    the catalog order. Not searching: pinned datasets lead in pin order, and the
    committees fold into one tile that takes the first slot of page 1 — a slot,
    so every page still holds PAGE_SIZE tiles.
    """
    entries = catalog["entries"]
    searching_words = bool(hebrew_search.tokens(q))
    fields, formats = list(fields or []), list(formats or [])
    if searching_words:
        ranked = search(catalog, q)
        base = [e["card"] for e, _ in ranked]
        files_hit = {e["card"]["id"]: e for e, sc in ranked if "files" in sc.fields}
    else:
        base = [e["card"] for e in entries]
        files_hit = {}
    facets = _facet_counts(base, fields, formats)
    committee = None
    if searching_words or fields or formats:
        shown = [c for c in base if dataset_facets.matches(
            c["content_fields"], c["file_formats"], fields, formats)]
    else:
        rest = [e["card"] for e in entries if not e["committee"]]
        folded = [e["card"] for e in entries if e["committee"]]
        if folded:
            committee = {
                "count": len(folded),
                "versions": sum(c["version_count"] for c in folded),
            }
        if featured:
            by_id = {c["id"]: c for c in rest}
            head = [by_id[i] for i in featured if i in by_id]
            pinned = {c["id"] for c in head}
            rest = head + [c for c in rest if c["id"] not in pinned]
        shown = rest

    offset = 1 if committee else 0
    tiles = len(shown) + offset
    page_count = max(1, -(-tiles // PAGE_SIZE))
    page = min(max(1, page), page_count)
    slot = (page - 1) * PAGE_SIZE
    items = shown[max(0, slot - offset):max(0, slot + PAGE_SIZE - offset)]
    if files_hit:
        # Say which file matched when that is why the dataset is here — the
        # card itself shows no file names. A copy: the cached card is shared.
        items = [
            {**c, "matched_files": _matched_files(files_hit[c["id"]], q)}
            if c["id"] in files_hit else c
            for c in items
        ]
    return {
        "items": items,
        "facets": facets,
        "total": len(shown),
        "page": page,
        "page_size": PAGE_SIZE,
        "committee": committee,
        "stats": catalog["stats"],
    }
