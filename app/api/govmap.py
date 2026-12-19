"""GovMap layer URL parsing and validation.

Parses URLs from https://www.govmap.gov.il/ that point to a single layer
(via the ``lay`` query parameter). The actual scraping is done by the
external GOV SCRAPER worker — this module only validates the URL shape
on the request side and provides a typed parser for storing the layer
metadata on TrackedDataset.scraper_config.

A link can also point at a layer GROUP (``?g=397``): a published bundle of
layers that GovMap draws as one (``govmap:group_397``). A group is not a
dataset — it has no features of its own — so validation expands it to its
member layers from the catalog's ``userGroups`` and the request is made for
those.

A link can also point at a GovMap "sites" sub-site (``/sites/energy/index.html
?map=solar_panels``): a themed map GovMap hosts for a ministry, whose layers
are NOT in the public catalog and are served only with the sub-site's embed
key. Like a group, the page expands to its layers (``GOVMAP_SITES``). Each
layer is stored as the sub-site page plus ``&lay=<id>``, which is what tells
the worker to fetch that site's key (GOVSCRAPER govmap/embed_auth.py). See
docs/govmap-solar-source.md.

A link can also point at אטלס ישראל (https://www.atlas.gov.il/), an app on its
own host that embeds GovMap with its own key. 290 of its ~293 layers are not in
the public catalog. The bare site expands to every layer its menu lists, read
live from the app's own menu (it grows, and hand-listing 293 layers would go
stale); each is stored as the app's own layer link,
``https://www.atlas.gov.il/?lay=<id>``. See docs/atlas-source.md.
"""

import asyncio
import logging
import re
import time

import httpx
from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db

from app.rate_limit import limiter

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/govmap", tags=["govmap"])

GOVMAP_HOST_RE = re.compile(r"^https?://(www\.)?govmap\.gov\.il/?\?", re.IGNORECASE)
LAY_RE = re.compile(r"[?&]lay(?:er|ers)?=(\d+)", re.IGNORECASE)
GROUP_RE = re.compile(r"[?&]g=(\d+)", re.IGNORECASE)
CENTER_RE = re.compile(r"[?&]c=([-\d.]+),([-\d.]+)", re.IGNORECASE)
SITE_RE = re.compile(
    r"^https?://(?:www\.)?govmap\.gov\.il/sites/([A-Za-z0-9_-]+)/[^?#]*\?", re.IGNORECASE)
MAP_RE = re.compile(r"[?&]map=([A-Za-z0-9_-]+)", re.IGNORECASE)
ATLAS_HOST_RE = re.compile(r"^https?://(?:www\.)?atlas\.gov\.il(?:/|\?|$)", re.IGNORECASE)

MONTHLY = 30 * 24 * 3600

# GovMap sub-sites, keyed by (site, map). Hand-listed rather than read from the
# sub-site's bundle: validation must stay fast and work when GovMap is down,
# and a new sub-site is rare enough to be a reviewed one-line change. Layer
# captions are the ones the sub-site's keyed catalog gives (2026-10-16).
GOVMAP_SITES: dict[tuple[str, str], dict] = {
    ("energy", "solar_panels"): {
        "title": "פוטנציאל ייצור אנרגיה סולארית בשטחים בנויים",
        "url": "https://www.govmap.gov.il/sites/energy/index.html?map=solar_panels",
        # A full snapshot of both layers every month (user request, 2026-10-16).
        "poll_interval": MONTHLY,
        "layers": [
            ("225678", "מבנים בשטחים בנויים"),
            ("225680", "פוטנציאל הצללה סולארית"),
        ],
    },
}

# אטלס ישראל. Its layers come from the app's menu (``lay`` = GovMap layer id)
# plus the layer-info file, which names one layer the menu does not.
ATLAS = ("atlas", "")
ATLAS_TITLE = "אטלס ישראל"
ATLAS_SITE_URL = "https://www.atlas.gov.il/"
ATLAS_MENU_URL = "https://www.atlas.gov.il/backend-assets/he/menus/main.json"
ATLAS_INFO_URL = "https://www.atlas.gov.il/backend-assets/he/layers.json"
# A full snapshot every month, like the other keyed site: the atlas is
# reference data that changes slowly.
ATLAS_POLL_INTERVAL = MONTHLY
_ATLAS_TTL_S = 3600
_atlas_cache: tuple[float, list[dict]] | None = None
_atlas_lock = asyncio.Lock()


# Atlas layers are GovMap layers (source_type "govmap", the GovMap pipeline),
# but they are their own SOURCE: the ckan_id carries the "atlas-scraper-"
# prefix that source_load.source_key reads, so Atlas has its own chip, its own
# row on /sources and its own worker cap, apart from GovMap's.
ATLAS_SOURCE_KEY = "atlas"
ATLAS_ORGANIZATION = "atlas.gov.il"


def govmap_dataset_origin(parsed: "ParsedGovmap") -> tuple[str, str]:
    """``(ckan_id prefix, organization)`` for a new GovMap-layer dataset."""
    if parsed.site == "atlas":
        return f"{ATLAS_SOURCE_KEY}-scraper-", ATLAS_ORGANIZATION
    return "govmap-", "govmap.gov.il"


def build_atlas_layer_url(layer_id: str) -> str:
    """The app's own link to a layer: Atlas opens with it switched on."""
    return f"{ATLAS_SITE_URL}?lay={layer_id}"


def atlas_layers_from(menu, info) -> list[dict]:
    """Every layer the Atlas menu (and its layer-info file) names, in menu
    order, each id once. The caption carries the menu group, because Atlas
    reuses a name under different headings ("מגרשים" in four local plans)."""
    items = menu if isinstance(menu, list) else []
    by_uuid = {m.get("uuid"): m for m in items if isinstance(m, dict)}
    layers: list[dict] = []
    seen: set[str] = set()

    def add(layer_id: str, caption: str) -> None:
        if layer_id in seen:
            return
        seen.add(layer_id)
        layers.append({"layer_id": layer_id, "caption": caption,
                       "url": build_atlas_layer_url(layer_id)})

    for m in items:
        if not isinstance(m, dict):
            continue
        layer_id = str(m.get("lay") or "").strip()
        if not layer_id.isdigit():
            continue  # a heading, or a non-GovMap layer the app draws itself
        title = " ".join(str(m.get("title") or "").split()) or f"שכבה {layer_id}"
        parent = " ".join(str((by_uuid.get(m.get("parent")) or {}).get("title") or "").split())
        add(layer_id, f"{title} — {parent}" if parent and parent != title else title)
    for e in info if isinstance(info, list) else []:
        layer_id = str((e or {}).get("field_layer_id") or "").strip()
        if layer_id.isdigit():
            add(layer_id, " ".join(str(e.get("title") or "").split()) or f"שכבה {layer_id}")
    return layers


async def fetch_atlas_layers() -> list[dict]:
    """Atlas's layers, read from the app (cached for an hour; failures are
    never cached)."""
    global _atlas_cache
    now = time.monotonic()
    if _atlas_cache and now - _atlas_cache[0] < _ATLAS_TTL_S:
        return _atlas_cache[1]
    # Single-flight: when the cache expires, concurrent requests wait for one
    # fetch instead of each going to GovMap.
    async with _atlas_lock:
        if _atlas_cache and time.monotonic() - _atlas_cache[0] < _ATLAS_TTL_S:
            return _atlas_cache[1]
        return await _load_atlas_layers(now)


async def _load_atlas_layers(now: float) -> list[dict]:
    global _atlas_cache
    headers = {"User-Agent": "Mozilla/5.0 (compatible; over.org.il)",
               "Accept": "application/json"}
    async with httpx.AsyncClient(timeout=30, follow_redirects=True) as client:
        r = await client.get(ATLAS_MENU_URL, headers=headers)
        r.raise_for_status()
        menu = r.json()
        try:
            r = await client.get(ATLAS_INFO_URL, headers=headers)
            r.raise_for_status()
            info = r.json()
        except Exception:  # noqa: BLE001 — the menu alone names all but one
            logger.warning("atlas: layer-info file unavailable", exc_info=True)
            info = []
    layers = atlas_layers_from(menu, info)
    if not layers:
        raise ValueError("Atlas menu lists no layers")
    _atlas_cache = (now, layers)
    return layers


async def warm_site_titles(urls) -> None:
    """Make the Atlas captions available to :func:`site_layer_defaults` (which
    is synchronous) before datasets are created from Atlas links. Best effort:
    a cold cache only costs the caption, not the dataset."""
    if any(ATLAS_HOST_RE.match((u or "").strip()) for u in urls or []):
        try:
            await fetch_atlas_layers()
        except Exception:  # noqa: BLE001
            logger.warning("atlas: menu unavailable for titles", exc_info=True)


# The catalog is ~730 KB and a group's membership changes rarely, so one fetch
# serves every group lookup for a while. Failures are never cached.
_CATALOG_TTL_S = 3600
_catalog_cache: tuple[float, dict] | None = None
_catalog_lock = asyncio.Lock()


class ParsedGovmap(BaseModel):
    layer_id: str
    center_itm: dict | None = None  # {"x": float, "y": float}
    site: str | None = None         # "energy" for a sub-site layer link


def parse_govmap_url(url: str) -> ParsedGovmap | None:
    """Parse a GovMap layer URL.

    Returns None if it isn't a recognised GovMap URL with a numeric ``lay`` id.
    A sub-site link with ``lay=`` is a layer link too (``site`` is set).
    """
    s = (url or "").strip()
    site_m = SITE_RE.match(s)
    atlas = ATLAS_HOST_RE.match(s)
    if not GOVMAP_HOST_RE.match(s) and not site_m and not atlas:
        return None
    lay_match = LAY_RE.search(s)
    if not lay_match:
        return None

    center: dict | None = None
    cm = CENTER_RE.search(s)
    if cm:
        try:
            center = {"x": float(cm.group(1)), "y": float(cm.group(2))}
        except ValueError:
            center = None

    site = site_m.group(1).lower() if site_m else ("atlas" if atlas else None)
    return ParsedGovmap(layer_id=lay_match.group(1), center_itm=center, site=site)


def _site_key(url: str) -> tuple[str, str] | None:
    s = (url or "").strip()
    if ATLAS_HOST_RE.match(s):
        return ATLAS
    m = SITE_RE.match(s)
    if not m:
        return None
    mm = MAP_RE.search(s)
    return (m.group(1).lower(), mm.group(1).lower() if mm else "")


def parse_govmap_site(url: str) -> tuple[str, str] | None:
    """``(site, map)`` of a GovMap sub-site link that names no single layer."""
    s = (url or "").strip()
    if LAY_RE.search(s):
        return None
    return _site_key(s)


def site_layers(site_key: tuple[str, str]) -> tuple[str, list[dict]] | None:
    """``(title, layers)`` of a known sub-site map, each layer with the URL its
    dataset is stored under (the page plus ``&lay=<id>``)."""
    site = GOVMAP_SITES.get(site_key)
    if site is None:
        return None
    return site["title"], [
        {"layer_id": lid, "caption": caption, "url": f"{site['url']}&lay={lid}"}
        for lid, caption in site["layers"]
    ]


def site_layer_defaults(url: str) -> tuple[str | None, int | None]:
    """``(title, poll_interval)`` for a known sub-site LAYER link, else
    ``(None, None)``. The interval is the site's cadence (monthly for the solar
    site), applied whatever interval the request form asked for."""
    key = _site_key(url)
    if key == ATLAS:
        parsed = parse_govmap_url(url)
        if not parsed:
            return None, None
        layers = _atlas_cache[1] if _atlas_cache else []
        caption = next((l["caption"] for l in layers
                        if l["layer_id"] == parsed.layer_id), None)
        title = (f"{caption} ({ATLAS_TITLE})" if caption
                 else f"{ATLAS_TITLE} — שכבה {parsed.layer_id}")
        return title, ATLAS_POLL_INTERVAL
    site = GOVMAP_SITES.get(key) if key else None
    parsed = parse_govmap_url(url) if site else None
    if not parsed:
        return None, None
    caption = dict(site["layers"]).get(parsed.layer_id)
    title = f"{caption} ({site['title']})" if caption else site["title"]
    return title, site.get("poll_interval")


def parse_govmap_group_id(url: str) -> str | None:
    """The ``g=`` layer-group id of a GovMap link that names no single layer."""
    s = (url or "").strip()
    if not GOVMAP_HOST_RE.match(s) or LAY_RE.search(s):
        return None
    m = GROUP_RE.search(s)
    return m.group(1) if m else None


def build_govmap_title(layer_id: str) -> str:
    return f"GovMap layer {layer_id}"


def build_govmap_layer_url(layer_id: str) -> str:
    return f"https://www.govmap.gov.il/?lay={layer_id}"


def group_layers(catalog: dict, group_id: str) -> tuple[str, list[dict]] | None:
    """``(group name, member layers)`` for a group id, or None if the catalog
    has no such group. Members keep the group's display order; a node that is
    not a layer (or not in the catalog) still gets its id, so nothing the group
    holds is silently dropped."""
    groups = catalog.get("userGroups") if isinstance(catalog, dict) else None
    if not isinstance(groups, list):
        return None
    group = next((g for g in groups if str(g.get("id")) == str(group_id)), None)
    if group is None:
        return None
    by_id = {
        str(item.get("id")): item
        for item in (catalog.get("catalog") or [])
        if isinstance(item, dict)
    }
    nodes = sorted(
        (n for n in group.get("nodes") or [] if n.get("nodeType", "layer") == "layer"),
        key=lambda n: n.get("displayOrder", 0),
    )
    layers = []
    for node in nodes:
        layer_id = str(node.get("nodeId"))
        entry = by_id.get(layer_id) or {}
        caption = (
            entry.get("caption")
            or (node.get("layerIcon") or {}).get("layerName")
            or build_govmap_title(layer_id)
        )
        layers.append({
            "layer_id": layer_id,
            "caption": str(caption).strip(),
            "url": build_govmap_layer_url(layer_id),
        })
    return (group.get("groupName") or f"GovMap group {group_id}"), layers


async def _fetch_catalog() -> dict:
    global _catalog_cache
    now = time.monotonic()
    if _catalog_cache and now - _catalog_cache[0] < _CATALOG_TTL_S:
        return _catalog_cache[1]
    async with _catalog_lock:  # single-flight, as for the Atlas layers
        if _catalog_cache and time.monotonic() - _catalog_cache[0] < _CATALOG_TTL_S:
            return _catalog_cache[1]
        return await _load_catalog(now)


async def _load_catalog(now: float) -> dict:
    global _catalog_cache
    from app.services.govmap_coverage import CATALOG_URL, _catalog_headers

    async with httpx.AsyncClient(timeout=30, follow_redirects=True) as client:
        r = await client.get(CATALOG_URL, headers=_catalog_headers())
        r.raise_for_status()
        catalog = r.json()
    if not isinstance(catalog, dict) or "catalog" not in catalog:
        raise ValueError("GovMap catalog response has no catalog")
    _catalog_cache = (now, catalog)
    return catalog


class ValidateRequest(BaseModel):
    url: str


class GroupLayer(BaseModel):
    layer_id: str
    caption: str
    url: str


class ValidateResponse(BaseModel):
    valid: bool
    layer_id: str | None = None
    center_itm: dict | None = None
    url: str | None = None
    title: str | None = None
    error: str | None = None
    # Set for a layer-group link: the group, and the layers to request instead.
    group_id: str | None = None
    layers: list[GroupLayer] = []
    # Set for a GovMap sub-site link ("energy/solar_panels"); `layers` as above.
    site_id: str | None = None
    poll_interval: int | None = None


@router.post("/validate", response_model=ValidateResponse)
@limiter.limit("20/minute")
async def validate_govmap_url(request: Request, body: ValidateRequest):
    """Validate a govmap.gov.il layer URL and return a normalised parse."""
    parsed = parse_govmap_url(body.url)
    if not parsed:
        site_key = parse_govmap_site(body.url)
        if site_key == ATLAS:
            return await _validate_atlas(body.url.strip())
        if site_key:
            return _validate_site(body.url.strip(), site_key)
        group_id = parse_govmap_group_id(body.url)
        if group_id:
            return await _validate_group(body.url.strip(), group_id)
        return ValidateResponse(
            valid=False,
            error="URL must be of the form "
                  "https://www.govmap.gov.il/?...&lay=<numeric layer id>",
        )
    site_title, site_interval = site_layer_defaults(body.url)
    return ValidateResponse(
        valid=True,
        layer_id=parsed.layer_id,
        center_itm=parsed.center_itm,
        url=body.url.strip(),
        title=site_title or build_govmap_title(parsed.layer_id),
        poll_interval=site_interval,
    )


def _validate_site(url: str, site_key: tuple[str, str]) -> ValidateResponse:
    site_id = "/".join(p for p in site_key if p)
    found = site_layers(site_key)
    if found is None:
        known = ", ".join(s["url"] for s in GOVMAP_SITES.values())
        return ValidateResponse(
            valid=False, site_id=site_id,
            error=f"אתר המשנה {site_id} של GovMap אינו מוכר למערכת. "
                  f"אתרי משנה נתמכים: {known}",
        )
    title, layers = found
    return ValidateResponse(
        valid=True,
        url=url,
        title=title,
        site_id=site_id,
        layers=[GroupLayer(**layer) for layer in layers],
        poll_interval=GOVMAP_SITES[site_key].get("poll_interval"),
    )


async def _validate_atlas(url: str) -> ValidateResponse:
    try:
        layers = await fetch_atlas_layers()
    except Exception:  # noqa: BLE001 — a lookup, not a reason to 500
        logger.warning("atlas: menu fetch failed", exc_info=True)
        return ValidateResponse(
            valid=False, site_id="atlas",
            error="קישור לאטלס ישראל, ולא ניתן היה לקרוא כרגע את רשימת השכבות שלו. "
                  "נסו שוב בעוד כמה דקות, או העתיקו קישור לשכבה אחת (lay=).",
        )
    return ValidateResponse(
        valid=True,
        url=url,
        title=ATLAS_TITLE,
        site_id="atlas",
        layers=[GroupLayer(**layer) for layer in layers],
        poll_interval=ATLAS_POLL_INTERVAL,
    )


async def _validate_group(url: str, group_id: str) -> ValidateResponse:
    try:
        found = group_layers(await _fetch_catalog(), group_id)
    except Exception:  # noqa: BLE001 — a lookup, not a reason to 500
        logger.warning("govmap: catalog fetch failed for group %s", group_id, exc_info=True)
        return ValidateResponse(
            valid=False, group_id=group_id,
            error="קישור לקבוצת שכבות ב-GovMap, ולא ניתן היה לקרוא כרגע אילו שכבות יש בה. "
                  "פתחו את הקבוצה ב-GovMap והעתיקו קישור לשכבה עצמה (lay=).",
        )
    if found is None or not found[1]:
        return ValidateResponse(
            valid=False, group_id=group_id,
            error=f"קבוצת השכבות g={group_id} לא נמצאה בקטלוג של GovMap.",
        )
    name, layers = found
    return ValidateResponse(
        valid=True,
        url=url,
        title=name,
        group_id=group_id,
        layers=[GroupLayer(**layer) for layer in layers],
    )


@router.get("/removed-layers")
@limiter.limit("60/minute")
async def removed_layers(request: Request, layer_id: str | None = None,
                         db: AsyncSession = Depends(get_db)):
    """Layers that left GovMap's catalog and are still out, newest first.

    Each carries the layer OVER estimates carries it on (``successor_*``) and
    what the estimate rests on (``successor_basis``, see
    govmap_layer_index.estimate_successor). The estimate comes from names
    alone: the site shows it as one. ``dataset_id`` / ``successor_dataset_id``
    are the OVER datasets tracking either layer, where there is one."""
    from app.models.tracked_dataset import TrackedDataset
    from app.services import govmap_layer_index

    if layer_id is not None and not layer_id.isdigit():
        return {"layers": []}
    try:
        rows = await govmap_layer_index.removed_layers(layer_id)
    except Exception as e:  # noqa: BLE001 — the archive DB being down is not a 500
        logger.warning("removed-layers: index unreadable: %s", e)
        return {"layers": [], "error": "unavailable"}

    ids = {r["layer_id"] for r in rows} | {r["successor_id"] for r in rows if r["successor_id"]}
    tracked: dict[str, str] = {}
    if ids:
        lay = TrackedDataset.scraper_config["layer_id"].as_string()
        for did, lid in (await db.execute(
            select(TrackedDataset.id, lay)
            .where(TrackedDataset.source_type == "govmap", lay.in_(ids))
            .order_by(TrackedDataset.created_at)
        )).all():
            tracked.setdefault(str(lid), str(did))
    for r in rows:
        r["dataset_id"] = tracked.get(r["layer_id"])
        r["successor_dataset_id"] = tracked.get(r["successor_id"]) if r["successor_id"] else None
    return {"layers": rows}
