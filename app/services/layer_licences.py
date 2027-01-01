"""Layer licences: where every map layer came from and under which licence.

A site that embeds מפה לעם (``/embed``) may show only layers whose licence
allows third-party display, so every table in the layers catalogue
(``GET /api/tables/geo/layers``) and ``GET /api/tables/{table}/geo-info`` carry

* ``lic``       a short licence code (LICENCE_CODES)
* ``lic_url``   the source's terms or licence page
* ``credit``    the Hebrew credit line the source asks for (else the owner)
* ``owner``     the body that OWNS the data, not the site it was collected
                from: a Ministry of Agriculture layer read through GovMap is
                the Ministry's
* ``open_twin`` for a GovMap layer also published on data.gov.il, the open
                dataset (a pointer only; the GovMap layer itself stays
                source-only, below)

Official government sources record the source only (the user's decisions,
2026-12-08 for GovMap and Atlas, 2026-12-10 for every government source): any
host under ``gov.il`` (data.gov.il, GovMap, Atlas, the CBS, nadlan, ministries'
sites), and OVER's tables built from GovMap. ``lic`` and ``lic_url`` are null,
and ``owner`` / ``credit`` name the publisher (else the site). No terms, rights,
licence or "all rights reserved" wording is recorded for them; ``open_twin``
still points to an open copy. Stored as the internal code ``none`` (the column
is NOT NULL) and served as null. A local authority (``muni.il``) is not a
government source.

How a value is set, in order (``resolve``):

1. A manual override an admin set (``PUT /api/tables/{table}/licence``),
   field by field.
2. The ``licence`` block of the source's GOVSCRAPER manifest
   (source_registry.SourceLicence) — how a new scraper source states its
   licence at collection time, with no OVER change.
3. The rules for OVER's built-in sources (``auto_licence``): data.gov.il (the
   dataset's own ``license_id``, else the site licence), GovMap and Atlas
   (source only, see above), the CBS, nadlan, OVER's own derived tables.
   Every government source then becomes source-only (``auto_licence``), the
   manifest's block included.
4. ``unknown``. Better unknown than a guess.

Where the terms were read (2026-12-08):

* data.gov.il/he/terms-of-use — free use, commercial too, with credit and
  without implying state sponsorship; a licence attached to a dataset wins.
* cbs.gov.il "רישיון שימוש" v2.1 — the same open licence, with its own
  credit line.
* nadlan.gov.il/?view=termsofprivacy — explicit bans on
  scraping, downloading, screenshots and building databases → ``restricted``.
* gov.il terms (ministries' sites: Yeela, Mavat, ILA) — copyright reserved;
  publishing or "making available to the public" needs written consent.
* jerusalem.muni.il/he/city/info — the same, for the municipality.

Storage: ``public.over_layer_licences`` in the append DB, one row per table,
the computed (``auto``) values next to the admin's ``manual`` overrides. The
catalogue build resolves every geo table and writes the rows that changed, so a
new table has its row within minutes of appearing. The data.gov.il half (each
dataset's licence, organisation titles, open twins) comes from a digest of the
whole data.gov.il catalogue (~1,200 packages, two requests) refreshed daily by
catalog_watch and stored in ``over_layer_licence_meta``.

Never raises into a request: a licence is metadata of a layer, not the layer.
"""
from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from datetime import datetime, timezone
from typing import Any
from urllib.parse import unquote, urlparse

from app.services import append_store
from app.services.append_store import _qi

logger = logging.getLogger(__name__)

TABLE = "over_layer_licences"
META_TABLE = "over_layer_licence_meta"

LICENCE_CODES: dict[str, str] = {
    "gov-open": "רישיון השימוש של data.gov.il (או רישיון ממשלתי פתוח זהה, כמו של הלמ\"ס): "
                "שימוש חופשי, גם מסחרי, בציון המקור ובלי לרמוז על חסות המדינה",
    "cc-by": "Creative Commons ייחוס", "cc-by-sa": "Creative Commons ייחוס-שיתוף זהה",
    "cc-by-nc": "Creative Commons ייחוס-שימוש לא מסחרי", "cc0": "Creative Commons Zero",
    "odbl": "Open Database License", "odc-by": "Open Data Commons Attribution",
    "none": "מקור בלבד, בלי תנאים או זכויות (מקורות ממשלתיים רשמיים: GovMap, אטלס, "
            "data.gov.il, הלמ\"ס ואתרי gov.il). מוגש כ-null",
    "muni": "שכבה של רשות מקומית בלי רישיון מוצהר",
    "restricted": "תנאי האתר אוסרים במפורש הצגה מחדש, גירוד או \"תפירה מחודשת\"",
    "unknown": "לא נבדק",
}
# The codes a site embedding the map may show (third-party display allowed).
OPEN_CODES = frozenset({"gov-open", "cc-by", "cc-by-sa", "cc-by-nc", "cc0", "odbl", "odc-by"})
FIELDS = ("lic", "lic_url", "credit", "owner", "open_twin")

DGI_TERMS = "https://data.gov.il/he/terms-of-use"
CBS_TERMS = ("https://www.cbs.gov.il/he/CBSNewBrand/Pages/"
             "%D7%A8%D7%99%D7%A9%D7%99%D7%95%D7%9F-%D7%A9%D7%99%D7%9E%D7%95%D7%A9.aspx")
NADLAN_TERMS = "https://www.nadlan.gov.il/?view=termsofprivacy"
MAPI = "המרכז למיפוי ישראל"
GOVMAP = "GovMap"
# Internal code for a source-only layer; served as lic = null.
SOURCE_ONLY = "none"
CBS = "הלשכה המרכזית לסטטיסטיקה"

# data.gov.il license_id → code. The site licence covers a dataset with none
# attached ("", notspecified) and the generic "other" open ones.
_CKAN_CODES = {
    "": "gov-open", "notspecified": "gov-open", "other-open": "gov-open",
    "other-at": "gov-open", "cc-by": "cc-by", "cc-by-sa": "cc-by-sa",
    "cc-nc": "cc-by-nc", "cc-zero": "cc0", "odc-odbl": "odbl", "odc-by": "odc-by",
    "other-closed": "restricted",
}
_CC_URL = {"cc-by": "https://creativecommons.org/licenses/by/",
           "cc-by-sa": "https://creativecommons.org/licenses/by-sa/",
           "cc-by-nc": "https://creativecommons.org/licenses/by-nc/",
           "cc0": "https://creativecommons.org/publicdomain/zero/1.0/",
           "odbl": "https://opendatacommons.org/licenses/odbl/",
           "odc-by": "https://opendatacommons.org/licenses/by/"}

DGI_PACKAGE_URL = "https://data.gov.il/he/datasets/{org}/{name}"


def _blank() -> dict[str, Any]:
    return {"lic": "unknown", "lic_url": None, "credit": None, "owner": None,
            "open_twin": None, "basis": "none"}


# ── data.gov.il ─────────────────────────────────────────────────────────────
def ckan_licence(pkg: dict | None) -> tuple[str, str | None]:
    """(code, licence url) of a data.gov.il package digest entry. A version in
    the licence title or URL is kept (``cc-by-4.0``)."""
    if not pkg:
        return "gov-open", DGI_TERMS
    lid = (pkg.get("lic") or "").strip()
    code = _CKAN_CODES.get(lid)
    if code is None:
        return "unknown", pkg.get("lic_url") or DGI_TERMS
    if code == "gov-open":
        return code, DGI_TERMS
    if code == "restricted":
        return code, DGI_TERMS
    m = re.search(r"\b([1-4]\.0)\b", f"{pkg.get('lic_title') or ''} {pkg.get('lic_url') or ''}")
    url = pkg.get("lic_url") or _CC_URL.get(code)
    return (f"{code}-{m.group(1)}" if m and code.startswith("cc") else code), url


def dgi_package_of(url: str | None) -> tuple[str | None, str | None]:
    """(org, package name) from a data.gov.il dataset URL, else (None, None)."""
    if not url:
        return None, None
    u = urlparse(url)
    if not (u.hostname or "").endswith("data.gov.il"):
        return None, None
    parts = [unquote(p) for p in u.path.split("/") if p]
    if parts and parts[0] in ("he", "en", "ar"):
        parts = parts[1:]
    if not parts or parts[0] not in ("dataset", "datasets"):
        return None, None
    rest = parts[1:]
    if len(rest) >= 2 and parts[0] == "datasets":
        return rest[0], rest[1]
    return None, (rest[0] if rest else None)


def digest_from_packages(packages: list[dict]) -> dict:
    """What the rules need from data.gov.il's package_search results."""
    orgs: dict[str, str] = {}
    pk: dict[str, dict] = {}
    for p in packages:
        org = p.get("organization") or {}
        if org.get("name"):
            orgs[org["name"]] = (org.get("title") or org["name"]).strip()
        pk[p["name"]] = {
            "org": org.get("name"), "title": (p.get("title") or "").strip(),
            "lic": p.get("license_id") or "", "lic_title": p.get("license_title") or "",
            "lic_url": p.get("license_url") or "",
            "res": sorted({(r.get("name") or "").strip() for r in p.get("resources") or []
                           if (r.get("name") or "").strip()}),
        }
    return {"fetched_at": datetime.now(timezone.utc).isoformat(), "orgs": orgs, "packages": pk}


# ── matching a GovMap layer to its open twin ────────────────────────────────
_DROP = {"שכבת", "שכבה", "שכבות"}


def norm(s: str | None) -> str:
    """Title as compared: no parentheses, punctuation or "שכבת"."""
    s = re.sub(r"\([^)]*\)", " ", s or "")
    s = re.sub(r"[^\w\s]", " ", s.lower())
    return " ".join(w for w in s.split() if w not in _DROP)


def same_owner(a: str | None, b: str | None) -> bool:
    """Same body, allowing one name to extend the other ("משרד החקלאות" /
    "משרד החקלאות וביטחון המזון")."""
    x, y = norm(a), norm(b)
    if not x or not y:
        return False
    if x == y:
        return True
    short, long_ = sorted((x, y), key=len)
    return len(short) >= 6 and (long_.startswith(short + " ") or long_.endswith(" " + short))


def find_twin(titles: list[str], owner: str | None, digest: dict | None) -> tuple[str, dict] | None:
    """(package name, entry) of the data.gov.il dataset with the layer's title
    (as the package title or a resource name) and the same owner, else None.
    Both must hold: "מקלטים" alone matches every authority's shelters.

    Looked up in _twin_index (normalised title or resource name -> packages),
    built once per digest: scanning every package with regexes for each of
    ~1,400 GovMap layers held the event loop for seconds on every rebuild of
    the map-layer list."""
    if not digest or not owner:
        return None
    want = {norm(t) for t in titles if len(norm(t)) >= 4}
    if not want:
        return None
    by_title, org_names = _twin_index(digest)
    hits: dict[str, dict] = {}
    for w in want:
        for name, p in by_title.get(w, ()):
            if name not in hits and same_owner(org_names.get(p.get("org") or "", ""), owner):
                hits[name] = p
    if len(hits) != 1:      # none, or ambiguous: no twin rather than a guess
        return None
    return next(iter(hits.items()))


_twin_cache: dict = {"digest": None, "index": None}


def _twin_index(digest: dict) -> tuple[dict[str, list[tuple[str, dict]]], dict]:
    """({norm(title or resource name): [(package name, entry)]}, orgs) for one
    digest, cached until the digest object changes (load_digest replaces it)."""
    if _twin_cache["digest"] is digest:
        return _twin_cache["index"]
    by_title: dict[str, list[tuple[str, dict]]] = {}
    for name, p in (digest.get("packages") or {}).items():
        keys = {norm(p.get("title"))} | {norm(r) for r in p.get("res") or []}
        for k in keys:
            by_title.setdefault(k, []).append((name, p))
    index = (by_title, digest.get("orgs") or {})
    _twin_cache.update(digest=digest, index=index)
    return index


# ── the rules ───────────────────────────────────────────────────────────────
_LAY_RE = re.compile(r"[?&]lay=(\d+)")
_GOVMAP_TABLE_RE = re.compile(r"^govmap_(\d+)_")


def govmap_layer_id(rec: dict) -> str | None:
    m = _LAY_RE.search(rec.get("source_url") or "")
    if m:
        return m.group(1)
    m = _GOVMAP_TABLE_RE.match(rec.get("table") or "")
    return m.group(1) if m else None


def _host(url: str | None) -> str:
    return (urlparse(url or "").hostname or "").lower()


def is_gov_host(host: str) -> bool:
    """An official government site: ``gov.il`` and its subdomains."""
    return host == "gov.il" or host.endswith(".gov.il")


def auto_licence(rec: dict, *, manifest_licence: dict | None = None,
                 publisher: dict | None = None, digest: dict | None = None) -> dict:
    """The computed values for one catalogue record (steps 2-4 of resolve).
    A government source keeps its owner, credit and open twin, and drops any
    licence code or terms link: source only."""
    out = _auto_licence(rec, manifest_licence=manifest_licence,
                        publisher=publisher, digest=digest)
    if is_gov_host(_host(rec.get("source_url"))):
        out.update(lic=SOURCE_ONLY, lic_url=None)
        out["credit"] = out["credit"] or out["owner"]
    return out


def _auto_licence(rec: dict, *, manifest_licence: dict | None = None,
                  publisher: dict | None = None, digest: dict | None = None) -> dict:
    out = _blank()
    url = rec.get("source_url") or ""
    host = _host(url)
    stype = rec.get("source_type") or ""

    if manifest_licence and manifest_licence.get("lic"):
        out.update({k: manifest_licence.get(k) for k in FIELDS if manifest_licence.get(k)})
        out["credit"] = out["credit"] or out["owner"]
        out["basis"] = "manifest"
        return out

    org, pkg_name = dgi_package_of(url)
    if pkg_name:
        pkg = ((digest or {}).get("packages") or {}).get(pkg_name)
        code, lic_url = ckan_licence(pkg)
        owner = None
        if digest:
            owner = (digest.get("orgs") or {}).get((pkg or {}).get("org") or org or "")
        owner = owner or rec.get("organization_title") or None
        out.update(lic=code, lic_url=lic_url, owner=owner, credit=owner,
                   basis="data.gov.il" if pkg else "data.gov.il:site-licence")
        return out

    table = rec.get("table") or ""
    if stype == "osm":
        # OpenStreetMap (app/services/osm_layers.py): ODbL 1.0, credit the
        # contributors. Raw rows mixed with other data are share-alike.
        from app.services.osm_layers import LICENCE
        out.update(LICENCE, basis="osm")
        return out
    if stype == "over" or table.startswith("over_"):
        from app.services import bridge_elements, rail_tracks, road_plans, station_elements
        from app.services.crime import police_layers
        if table.startswith(("over_israel_boundary", "over_govmap_abroad")):
            # Built by OVER from GovMap layers (119 districts, Atlas 232711 borders;
            # the abroad features are every mirrored layer's).
            owner = ("משרד הפנים; " + MAPI) if table.startswith("over_israel_boundary") else None
            out.update(lic=SOURCE_ONLY, owner=owner, credit=owner or GOVMAP,
                       basis="over:from-govmap")
        elif table in ("over_settlements", "over_authorities"):
            # The CBS settlements / authorities files, loaded by OVER (an
            # analysis source: services/analysis_sources). A government
            # source: the source only.
            out.update(lic=SOURCE_ONLY, owner=CBS, credit=CBS, basis="over:from-cbs")
        elif table in police_layers.LAYERS:
            owner = police_layers.LAYERS[table]["owner"]
            out.update(lic=SOURCE_ONLY, owner=owner, credit=owner, basis="over:from-police")
        elif table in (road_plans.TABLE, bridge_elements.TABLE, rail_tracks.TABLE):
            out.update(lic=SOURCE_ONLY, owner=road_plans.OWNER, credit=road_plans.CREDIT if table == road_plans.TABLE else road_plans.MAVAT,
                       basis="over:from-plans")
        elif table == station_elements.TABLE:
            out.update(lic=SOURCE_ONLY, owner=station_elements.OWNER, credit=station_elements.CREDIT,
                       basis="over:from-plans")
        return out

    if stype == "govmap" or host.endswith(("govmap.gov.il", "atlas.gov.il")):
        owner = (publisher or {}).get("publisher") or None
        titles = [t for t in ((publisher or {}).get("caption"),
                              (rec.get("title") or "").split(" — ")[0]) if t]
        twin = find_twin(titles, owner, digest)
        # Source only: no licence code or terms link, even with a twin (the
        # twin is a pointer to the open copy, whose own licence is on its page).
        out.update(lic=SOURCE_ONLY, owner=owner, credit=owner or GOVMAP,
                   basis="govmap:open-twin" if twin else "govmap")
        if twin:
            name, p = twin
            out["open_twin"] = DGI_PACKAGE_URL.format(org=p.get("org") or "-", name=name)
        return out

    if host.endswith("cbs.gov.il"):
        out.update(lic="gov-open", lic_url=CBS_TERMS, owner=CBS, credit=CBS, basis="cbs")
        return out
    if host.endswith("nadlan.gov.il"):
        out.update(lic="restricted", lic_url=NADLAN_TERMS, owner=MAPI, credit=MAPI,
                   basis="nadlan")
        return out
    return out


def resolve(auto: dict, manual: dict | None) -> dict:
    """The served values: the admin's override, field by field, over auto."""
    out = {k: auto.get(k) for k in FIELDS}
    for k in FIELDS:
        if manual and k in manual:
            out[k] = manual[k] or None
    out["lic"] = out["lic"] or "unknown"
    if out["lic"] == SOURCE_ONLY:
        out["lic"] = None
    return out


def is_open(code: str | None) -> bool:
    """True for a code that allows third-party display (``cc-by-4.0`` too)."""
    return re.sub(r"-\d\.\d$", "", code or "") in OPEN_CODES


# ── storage ─────────────────────────────────────────────────────────────────
async def ensure_tables(conn) -> None:
    await conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS public.{_qi(TABLE)} (
            table_schema text NOT NULL,
            table_name   text NOT NULL,
            title        text,
            source_type  text,
            org          text,
            lic          text NOT NULL,
            lic_url      text,
            credit       text,
            owner        text,
            open_twin    text,
            basis        text,
            manual       jsonb,
            updated_at   timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (table_schema, table_name)
        )""")
    await conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS public.{_qi(META_TABLE)} (
            key        text PRIMARY KEY,
            value      jsonb NOT NULL,
            updated_at timestamptz NOT NULL DEFAULT now()
        )""")
    from app.services.index_mirror import _readonly_role
    role = _readonly_role()
    if role:
        await conn.execute(f"GRANT SELECT ON public.{_qi(TABLE)} TO {_qi(role)}")


_digest_cache: dict = {"t": 0.0, "v": None}
DIGEST_TTL = 600.0
_tasks: set = set()


async def load_digest(conn) -> dict | None:
    if _digest_cache["v"] is not None and time.monotonic() - _digest_cache["t"] < DIGEST_TTL:
        return _digest_cache["v"]
    raw = await conn.fetchval(f"SELECT value FROM public.{_qi(META_TABLE)} WHERE key = 'dgi'")
    v = json.loads(raw) if isinstance(raw, str) else raw
    _digest_cache.update(t=time.monotonic(), v=v)
    return v


async def fetch_dgi_packages() -> list[dict]:
    """Every data.gov.il package (package_search in pages of 1,000)."""
    from app.services.ckan_client import ckan_client
    out: list[dict] = []
    start = 0
    while True:
        res = await ckan_client._get("package_search", {"rows": 1000, "start": start})
        out += res.get("results") or []
        start += 1000
        if start >= int(res.get("count") or 0) or not res.get("results"):
            return out
        await asyncio.sleep(2)


async def refresh_digest() -> dict:
    """Re-read data.gov.il's catalogue into the stored digest. Daily from
    catalog_watch; an admin can run it by hand."""
    digest = digest_from_packages(await fetch_dgi_packages())
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        await ensure_tables(conn)
        await conn.execute(
            f"INSERT INTO public.{_qi(META_TABLE)} (key, value, updated_at) VALUES ('dgi', $1::jsonb, now()) "
            f"ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()",
            json.dumps(digest, ensure_ascii=False))
    _digest_cache.update(t=time.monotonic(), v=digest)
    return {"packages": len(digest["packages"]), "orgs": len(digest["orgs"]),
            "fetched_at": digest["fetched_at"]}


async def _publishers(conn, ids: list[str]) -> dict[str, dict]:
    if not ids:
        return {}
    try:
        rows = await conn.fetch(
            "SELECT layer_id, caption, publisher, publisher_type "
            "FROM public.over_govmap_layers WHERE layer_id = ANY($1::text[])", ids)
    except Exception:  # noqa: BLE001 — index not built yet
        logger.debug("layer_licences: over_govmap_layers unreadable", exc_info=True)
        return {}
    return {r["layer_id"]: dict(r) for r in rows}


def _manifest_licences() -> list[tuple[str, dict]]:
    """(ckan_id prefix, licence) for every registry source that declares one."""
    from app.services import source_registry
    out = []
    for m in source_registry.cached_manifests():
        lic = getattr(m, "licence", None)
        if lic is not None:
            out.append((m.ckan_id_prefix, lic.model_dump(exclude_none=True)))
    return out


async def resolve_all(recs: list[dict]) -> dict[str, dict]:
    """{table: served values} for every catalogue record; writes the rows
    whose computed values changed. On any failure, what could be computed
    without the database (manifest and URL rules)."""
    manifests = _manifest_licences()
    stored: dict[tuple[str, str], dict] = {}
    digest = None
    pubs: dict[str, dict] = {}
    db_ok = append_store.is_configured()
    if db_ok:
        try:
            pool = await append_store.get_pool()
            async with pool.acquire() as conn:
                await ensure_tables(conn)
                for r in await conn.fetch(f"SELECT * FROM public.{_qi(TABLE)}"):
                    stored[(r["table_schema"], r["table_name"])] = dict(r)
                digest = await load_digest(conn)
                ids = sorted({i for r in recs if (i := govmap_layer_id(r))
                              and ((r.get("source_type") == "govmap")
                                   or _host(r.get("source_url")).endswith(("govmap.gov.il", "atlas.gov.il")))})
                pubs = await _publishers(conn, ids)
        except Exception:  # noqa: BLE001
            logger.exception("layer_licences: load failed")
            db_ok = False

    out: dict[str, dict] = {}
    changed: list[tuple] = []
    for rec in recs:
        ml = next((lic for prefix, lic in manifests
                   if (rec.get("ckan_id") or "").startswith(prefix)), None)
        auto = auto_licence(rec, manifest_licence=ml,
                            publisher=pubs.get(govmap_layer_id(rec) or ""), digest=digest)
        key = (rec.get("schema") or "public", rec["table"])
        row = stored.get(key) or {}
        manual = row.get("manual")
        if isinstance(manual, str):
            manual = json.loads(manual)
        out[rec["table"]] = resolve(auto, manual)
        new = (rec.get("title"), rec.get("source_type"), rec.get("organization"),
               auto["lic"], auto["lic_url"], auto["credit"], auto["owner"],
               auto["open_twin"], auto["basis"])
        old = tuple(row.get(k) for k in ("title", "source_type", "org", "lic", "lic_url",
                                         "credit", "owner", "open_twin", "basis"))
        if new != old:
            changed.append((key[0], key[1], *new))
    if db_ok and changed:
        t = asyncio.create_task(_write(changed))
        _tasks.add(t)
        t.add_done_callback(_tasks.discard)
    if db_ok and digest is None and not any(not t.done() for t in _tasks if t.get_name() == "dgi"):
        t = asyncio.create_task(_first_digest(), name="dgi")
        _tasks.add(t)
        t.add_done_callback(_tasks.discard)
    return out


async def _write(rows: list[tuple]) -> None:
    try:
        pool = await append_store.get_pool()
        async with pool.acquire() as conn:
            await conn.executemany(
                f"""
                INSERT INTO public.{_qi(TABLE)} (table_schema, table_name, title, source_type, org,
                    lic, lic_url, credit, owner, open_twin, basis, updated_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, now())
                ON CONFLICT (table_schema, table_name) DO UPDATE SET
                    title = EXCLUDED.title, source_type = EXCLUDED.source_type, org = EXCLUDED.org,
                    lic = EXCLUDED.lic, lic_url = EXCLUDED.lic_url, credit = EXCLUDED.credit,
                    owner = EXCLUDED.owner, open_twin = EXCLUDED.open_twin,
                    basis = EXCLUDED.basis, updated_at = now()
                """, rows)
        logger.info("layer_licences: %d rows written", len(rows))
    except Exception:  # noqa: BLE001
        logger.exception("layer_licences: write failed")


async def _first_digest() -> None:
    """No digest yet (first run after deploy): fetch one, then let the next
    catalogue build use it."""
    try:
        await refresh_digest()
        from app.services import data_catalog
        data_catalog.invalidate_catalog_cache()
    except Exception:  # noqa: BLE001
        logger.exception("layer_licences: first data.gov.il digest failed")


async def set_manual(schema: str, table: str, manual: dict | None) -> None:
    """Store (or with None, clear) an admin's override for one table."""
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        await ensure_tables(conn)
        await conn.execute(
            f"""
            INSERT INTO public.{_qi(TABLE)} (table_schema, table_name, lic, manual, updated_at)
            VALUES ($1, $2, 'unknown', $3::jsonb, now())
            ON CONFLICT (table_schema, table_name) DO UPDATE
            SET manual = EXCLUDED.manual, updated_at = now()
            """, schema, table, json.dumps(manual, ensure_ascii=False) if manual else None)


# ── the report ──────────────────────────────────────────────────────────────
def report(layers: list[dict]) -> dict:
    """Counts by ``lic`` (null counted as ``none``), the unknown tables by
    organisation, and the GovMap layers that were found to have an open twin. ``layers`` are compact
    catalogue rows (with the licence fields)."""
    counts: dict[str, int] = {}
    unknown: dict[str, list] = {}
    twins = []
    for d in layers:
        # lic null = a source-only layer (GovMap), counted as "none".
        code = d.get("lic") or SOURCE_ONLY
        counts[code] = counts.get(code, 0) + 1
        if code == "unknown":
            unknown.setdefault(d.get("org") or "", []).append({"id": d["id"], "title": d["title"]})
        if d.get("open_twin"):
            twins.append({"id": d["id"], "title": d["title"], "owner": d.get("owner"),
                          "lic": d.get("lic"), "open_twin": d["open_twin"]})
    return {
        "total": len(layers),
        "open": sum(n for c, n in counts.items() if is_open(c)),
        "by_lic": dict(sorted(counts.items(), key=lambda kv: -kv[1])),
        "unknown_by_org": {k: v for k, v in sorted(unknown.items(), key=lambda kv: -len(kv[1]))},
        "open_twins": sorted(twins, key=lambda t: t["title"]),
        "codes": LICENCE_CODES,
        "digest_fetched_at": (_digest_cache["v"] or {}).get("fetched_at"),
    }
