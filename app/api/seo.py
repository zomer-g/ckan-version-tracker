"""robots.txt and sitemap.xml.

Neither existed. Both paths fell through the SPA catch-all and answered 200
with the app shell — so a crawler asking for /robots.txt got HTML, and there
was nothing anywhere that named the ~1,250 dataset pages. Combined with a
client-rendered body, that left the deep pages with no discovery path at all:
not linked in any server-rendered HTML, and not listed in a sitemap.

The sitemap is generated from the database rather than kept as a file, because
the catalogue changes on every poll and a stale sitemap is worse than none.
It is cached for an hour: crawlers re-fetch it often, and it costs a full scan
of the tracked table.

Sitemaps cap at 50,000 URLs / 50 MB uncompressed. The catalogue is nowhere near
that today, so this emits a single sitemap; ``_URL_CAP`` keeps it honest if the
corpus ever grows past it, rather than silently emitting an invalid file.
"""
from __future__ import annotations

import asyncio
import html
import logging
import time
from datetime import datetime, timezone

from fastapi import APIRouter, Response
from sqlalchemy import func, select

from app.services.seo import MIN_TAG_DATASETS, SITE_URL

logger = logging.getLogger(__name__)

router = APIRouter(tags=["seo"])

_TTL_SECONDS = 3600.0
_URL_CAP = 45_000

_sitemap_cache: tuple[float, str] | None = None
_lock = asyncio.Lock()

# Static routes worth indexing, with the weight they deserve relative to each
# other. Admin, login and feedback are deliberately absent.
_STATIC_ROUTES: list[tuple[str, str, str]] = [
    ("/", "daily", "1.0"),
    ("/data", "daily", "0.9"),
    ("/knesset", "daily", "0.8"),
    ("/projects/questions", "weekly", "0.8"),
    ("/organizations", "weekly", "0.7"),
    ("/tags", "weekly", "0.7"),
    ("/sources", "weekly", "0.7"),
    ("/about", "monthly", "0.6"),
    ("/projects/1933", "monthly", "0.6"),
    ("/projects/1933/decision", "monthly", "0.6"),
    ("/projects/1933/request", "monthly", "0.6"),
    ("/projects/abroad", "weekly", "0.6"),
    ("/api", "monthly", "0.6"),
    ("/data/explore", "weekly", "0.6"),
    ("/data/guide", "monthly", "0.5"),
    ("/data/normalize", "monthly", "0.5"),
    ("/cbs", "weekly", "0.6"),
    ("/lookup", "monthly", "0.4"),
    ("/projects/ocal", "weekly", "0.6"),
    ("/projects/ocoi", "weekly", "0.6"),
    ("/projects/nadlan", "weekly", "0.6"),
    ("/projects/odata", "weekly", "0.6"),
    ("/projects/deals", "weekly", "0.6"),
    ("/projects/prices", "daily", "0.6"),
    ("/projects/crime", "weekly", "0.6"),
    ("/projects/crime/guide", "monthly", "0.5"),
    ("/projects/crime/enforcement", "monthly", "0.5"),
    ("/projects/aviation", "daily", "0.6"),
    ("/projects/engagements", "weekly", "0.6"),
    ("/projects/models", "weekly", "0.6"),
    ("/growth", "monthly", "0.5"),
    ("/security", "monthly", "0.4"),
    ("/knesset/guide", "monthly", "0.5"),
]


def _url(loc: str, lastmod: str | None, changefreq: str, priority: str) -> str:
    out = f"  <url>\n    <loc>{html.escape(SITE_URL + loc, quote=True)}</loc>\n"
    if lastmod:
        out += f"    <lastmod>{lastmod}</lastmod>\n"
    out += f"    <changefreq>{changefreq}</changefreq>\n"
    out += f"    <priority>{priority}</priority>\n  </url>\n"
    return out


def _crime_places() -> list[int]:
    from app.services.crime import police, police_query
    return [s["code"] for s in police_query.options()["settlements"]] if police.is_ready() else []


async def _build_sitemap() -> str:
    from app.database import async_session
    from app.models.organization import Organization
    from app.models.tag import Tag, dataset_tags
    from app.models.tracked_dataset import TrackedDataset

    body = "".join(_url(p, None, freq, pri) for p, freq, pri in _STATIC_ROUTES)
    count = len(_STATIC_ROUTES)
    try:
        for code in await asyncio.to_thread(_crime_places):
            body += _url(f"/projects/crime/place/{code}", None, "monthly", "0.4")
            count += 1
    except Exception:  # noqa: BLE001
        logger.warning("sitemap: crime places skipped", exc_info=True)

    try:
        async with async_session() as db:
            rows = (
                await db.execute(
                    select(
                        TrackedDataset.id,
                        TrackedDataset.last_polled_at,
                        TrackedDataset.updated_at,
                    )
                    .where(
                        TrackedDataset.status.in_(("active", "pending")),
                        # The ~2,900 one-per-meeting Knesset committee rows are
                        # bulk-managed and not browsable pages; /knesset is the
                        # page that represents them. Same exclusion the public
                        # catalogue endpoint applies.
                        TrackedDataset.ckan_name.notlike("knesset-committee-single-%"),
                    )
                    .order_by(TrackedDataset.created_at.desc())
                )
            ).all()

            for ds_id, polled, updated in rows:
                if count >= _URL_CAP:
                    break
                stamp = polled or updated
                lastmod = stamp.date().isoformat() if stamp else None
                body += _url(f"/versions/{ds_id}", lastmod, "weekly", "0.8")
                count += 1

            # Organizations and tags only when the page has something on it.
            # An organization with nothing tracked is empty, and a tag with one
            # or two datasets is a near-copy of the dataset page — 2,159 of the
            # 2,377 tags were exactly that, more than half the sitemap. Those
            # pages are served noindex,follow (app/services/seo.py) and so must
            # not be listed here: a sitemap URL that says noindex is a
            # contradiction Search Console reports as an error.
            n = func.count(TrackedDataset.id)
            public = (
                TrackedDataset.status.in_(("active", "pending")),
                TrackedDataset.ckan_name.notlike("knesset-committee-single-%"),
            )
            orgs = (
                await db.execute(
                    select(Organization.id, func.max(TrackedDataset.last_polled_at))
                    .join(TrackedDataset, TrackedDataset.organization_id == Organization.id)
                    .where(*public)
                    .group_by(Organization.id)
                )
            ).all()
            for org_id, polled in orgs:
                if count >= _URL_CAP:
                    break
                lastmod = polled.date().isoformat() if polled else None
                body += _url(f"/organizations/{org_id}", lastmod, "weekly", "0.6")
                count += 1

            tags = (
                await db.execute(
                    select(Tag.id, func.max(TrackedDataset.last_polled_at))
                    .join(dataset_tags, dataset_tags.c.tag_id == Tag.id)
                    .join(TrackedDataset, TrackedDataset.id == dataset_tags.c.dataset_id)
                    .where(*public)
                    .group_by(Tag.id)
                    .having(n >= MIN_TAG_DATASETS)
                )
            ).all()
            for tag_id, polled in tags:
                if count >= _URL_CAP:
                    break
                lastmod = polled.date().isoformat() if polled else None
                body += _url(f"/tags/{tag_id}", lastmod, "weekly", "0.5")
                count += 1
            # Source pages: every built-in and registered source with at least
            # one public dataset (empty ones are served noindex). Guarded on
            # its own: the registry living elsewhere must not cost the rest.
            try:
                from app.services import source_registry
                from app.services.seo import _BUILTIN_SOURCES, _source_dataset_filter
                manifests = await source_registry.load_enabled(db)
                for slug in [m.id for m in manifests] + list(_BUILTIN_SOURCES):
                    found = _source_dataset_filter(slug, manifests)
                    if not found or count >= _URL_CAP:
                        continue
                    has = (
                        await db.execute(
                            select(TrackedDataset.id).where(*public, *found[2]).limit(1)
                        )
                    ).first()
                    if has:
                        body += _url(f"/sources/{slug}", None, "weekly", "0.6")
                        count += 1
            except Exception:  # noqa: BLE001
                logger.warning("sitemap: source pages skipped", exc_info=True)
                await db.rollback()
            # Building models: last and guarded, like the source pages.
            try:
                from app.models.building_model import BuildingModel
                models = (
                    await db.execute(
                        select(BuildingModel.id, BuildingModel.updated_at)
                        .where(BuildingModel.status == "published").order_by(BuildingModel.id)
                    )
                ).all()
                for model_id, updated in models:
                    if count >= _URL_CAP:
                        break
                    body += _url(f"/projects/models/{model_id}",
                                 updated.date().isoformat() if updated else None, "monthly", "0.4")
                    count += 1
            except Exception:  # noqa: BLE001
                logger.warning("sitemap: building models skipped", exc_info=True)
                await db.rollback()
    except Exception:  # noqa: BLE001
        # A sitemap of the static routes still beats a 500: the crawler keeps a
        # valid document and the deep pages come back on the next build.
        logger.warning("sitemap: dynamic section failed, serving static only", exc_info=True)

    if count >= _URL_CAP:
        logger.warning("sitemap hit the %d URL cap — split into an index", _URL_CAP)

    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
        f"{body}</urlset>\n"
    )


@router.get("/sitemap.xml", include_in_schema=False)
async def sitemap() -> Response:
    global _sitemap_cache
    now = time.monotonic()
    if _sitemap_cache and now - _sitemap_cache[0] < _TTL_SECONDS:
        xml = _sitemap_cache[1]
    else:
        async with _lock:
            if _sitemap_cache and time.monotonic() - _sitemap_cache[0] < _TTL_SECONDS:
                xml = _sitemap_cache[1]
            else:
                xml = await _build_sitemap()
                _sitemap_cache = (time.monotonic(), xml)
    return Response(
        content=xml,
        media_type="application/xml",
        headers={"Cache-Control": "public, max-age=3600"},
    )


_LLMS_TXT = f"""# גרסאות לעם (OVER) — over.org.il

> Version archive of Israeli government open data: every tracked dataset, every
> version, as files plus a read-only SQL mirror. Public, no key, no terms beyond
> citing the source.

## Read this first: whole datasets are files, not API pages

If the user wants a whole dataset, or most of it, DO NOT page through
`/api/append/{{id}}/rows` or `/datastore_search`. That is slow, it runs into
rate limits, and it loads the server. Every version is already a complete file
in the object store, one GET away:

1. Find the dataset: the search box on {SITE_URL}, MCP `search_datasets`
   (free text), or `GET {SITE_URL}/api/v1/datasets?tag=<name>`
2. Latest version: `GET {SITE_URL}/api/v1/datasets/{{id}}/versions/latest`, then
   download `resources[].download_url` (CSV / GeoJSON / GPKG / Parquet).
3. Only the rows in force now, as one CSV:
   `GET {SITE_URL}/api/append/{{id}}/download.csv?current=true`

Every row answer (`/rows`, `/datastore_search`, MCP `query_dataset_rows`)
carries a `bulk_download` block with these links and a `Link` header. Offer the
user the file; give them the dataset page `{SITE_URL}/versions/{{id}}` as the
source.

Use the row API for lookups: a few rows, a filter, a search, `as_of` history.
Use SQL (`{SITE_URL}/data`, `POST /api/tables/sql`) for joins and aggregates.

When downloading from the object store with Python's urllib, send a
User-Agent: its default agent is refused with 403.

## Limits, and how to get more

- No sign-in, no key: 20 calls a minute, 150 an hour, 400 a day per address,
  across all of `/api`. That is the pace of a person with an assistant.
- MCP servers need a sign-in: 120 messages a minute per user.
- Over a limit: 429 with `Retry-After`. Wait; do not retry in a loop.
- Do not crawl pages or `/data?q=` links to collect data. SQL runs only for a
  signed-in user, so an anonymous load of such a link returns no rows.
- Need volume? Download the file (above) or ask for a personal API key:
  {SITE_URL}/api#limits

## Docs

- [API page]({SITE_URL}/api): endpoints, MCP servers, rate limits
- [OpenAPI]({SITE_URL}/docs)
- [API reference (markdown)](https://github.com/zomer-g/ckan-version-tracker/blob/master/docs/API.md)
- [SQL console]({SITE_URL}/data)
- MCP: `{SITE_URL}/mcp` (datasets), `{SITE_URL}/data/mcp` (SQL)
"""


@router.get("/llms.txt", include_in_schema=False)
async def llms_txt() -> Response:
    """The agent entry point (llmstxt.org). Mostly here to say one thing: a
    whole dataset is a file to download, not an API to page through."""
    return Response(
        content=_LLMS_TXT,
        media_type="text/plain; charset=utf-8",
        headers={"Cache-Control": "public, max-age=3600"},
    )


@router.get("/robots.txt", include_in_schema=False)
async def robots() -> Response:
    # /api/ is deliberately NOT disallowed. It used to be, to keep crawlers off
    # the JSON — but every page's content is fetched from /api/ by the SPA, and
    # Googlebot's renderer honours robots.txt for those sub-requests too. So the
    # rendered page Google indexed was the empty shell (or an error state) on
    # every route. The JSON is kept out of the index by the
    # `X-Robots-Tag: noindex` header main.py puts on /api/ responses instead —
    # noindex stops indexing without stopping the fetch, which is what the
    # renderer needs.
    body = (
        "User-agent: *\n"
        "Allow: /\n"
        "Disallow: /admin\n"
        "Disallow: /direct/\n"
        "Disallow: /cbs/feedback\n"
        # A deep link carrying someone's SQL: one URL per parcel, no content of
        # its own for a visitor who is not signed in.
        "Disallow: /data?q=\n"
        "\n"
        f"Sitemap: {SITE_URL}/sitemap.xml\n"
    )
    return Response(
        content=body,
        media_type="text/plain; charset=utf-8",
        headers={"Cache-Control": "public, max-age=86400"},
    )
