"""Whole-site table catalog — the backend of the central /data SQL console.

Enumerates EVERY queryable table on over.org.il in one place:
  * every NEON dataset table in the append DB's ``public`` schema
    (``append_*`` — one per append_only dataset, or one per resource for
    multi-resource NEON datasets), plus
  * the 48 Knesset ODATA mirror tables in the ``knesset`` schema.

The /data page (frontend DataSqlPage) uses this to render a searchable,
source-grouped table browser + a per-table detail "cube" (sample rows, source
link, tags, raw-file download), and runs free SQL over both schemas at once
(search_path = public, knesset) through the least-privilege read-only role.

Nothing here writes: it reads the OVER app DB (tracked_datasets / version_index)
for metadata and the append DB (append_store helpers) for row estimates, columns
and samples. Row counts in the LIST are planner ESTIMATES (cheap); the DETAIL
cube computes the exact count for the single opened table.
"""
from __future__ import annotations

import asyncio
import logging
import time

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.models.tracked_dataset import TrackedDataset
from app.models.version_index import VersionIndex
from app.sql_literal import json_has
from app.services import append_store, bridge_elements, column_aliases, current_views, rail_tracks, road_plans, station_elements
from app.services.storage_client import dataset_archives_neon

logger = logging.getLogger(__name__)

# search_path handed to the read-only console so every schema resolves unqualified.
#
# `extensions` is last and is not a data schema — it holds PostGIS, installed
# there so its ~1,000 functions and spatial_ref_sys stay out of the catalog and
# the autocomplete. It has to be on the path anyway, or ST_AsText / ST_DWithin
# do not resolve and every spatial example in the help below is a syntax error.
# Last position means the three data schemas win any name collision.
# `postgis` follows it: xhostd is moving PostGIS there. Postgres skips a schema
# on the path that does not exist, so both layouts resolve.
CONSOLE_SEARCH_PATH = "public, knesset, idx, odata, ocal, extensions, postgis"

# ── catalog cache ────────────────────────────────────────────────────────────
# build_catalog() is called on EVERY /data page load *and* on every detail-cube
# open (table_detail re-derives the whole catalog just to look up one row). Each
# call costs one full scan of tracked_datasets + its tags, a DISTINCT ON over
# version_index that materialises every dataset's resource_mappings JSONB, and
# two catalog queries against the append DB.
#
# Measured against a rollout-scale corpus (~2,900 index tables): ~3 s of DB work
# and ~2.6 MB of JSONB pulled into memory PER REQUEST — on a 512 MB dyno with a
# documented OOM history. Nothing here changes between polls, so a short
# process-local TTL cache removes essentially all of it. One process, so a plain
# dict beats Redis; the lock keeps a cold cache from being rebuilt N times
# concurrently.
_CACHE_TTL_SECONDS = 300.0
_catalog_cache: list[dict] | None = None
_catalog_cache_at: float = 0.0
_catalog_lock = asyncio.Lock()
# Bumped by every invalidation. Caches derived from the catalog elsewhere (the
# map-layer list in app.api.geo_layers) compare it with the value they were
# built at and rebuild when it moved, so they follow invalidate_catalog_cache()
# without this module importing them.
_catalog_generation: int = 0


def catalog_generation() -> int:
    """How many times the catalog has been invalidated in this process."""
    return _catalog_generation


def invalidate_catalog_cache() -> None:
    """Drop the cached catalog so the next read rebuilds it.

    Call after anything that adds/removes/renames a queryable table (a sync that
    swapped a table in, a dataset activation/deletion). Cheap and idempotent —
    when in doubt, call it; the TTL is the backstop for whatever forgets to."""
    global _catalog_cache, _catalog_cache_at, _catalog_generation
    _catalog_cache = None
    _catalog_cache_at = 0.0
    _catalog_generation += 1


def _source_url(ds: TrackedDataset) -> str:
    """Source URL for a tracked dataset (mirrors app.api.datasets._build_source_url;
    inlined to avoid an api→service import cycle)."""
    if ds.source_type in ("scraper", "govmap", "cbs") and ds.source_url:
        return ds.source_url
    org = ds.organization or ""
    name = ds.ckan_name or ""
    base = f"https://data.gov.il/he/datasets/{org}/{name}"
    if ds.resource_id:
        base = f"{base}/{ds.resource_id}"
    return base


def _dataset_is_neon(ds: TrackedDataset) -> bool:
    """True if this dataset has queryable row tables: it accumulates rows in the
    NEON append DB, or its rows moved to the cold tier (append_tables.
    has_row_tables), which a files-only dataset can be."""
    from app.services.append_tables import has_row_tables
    return has_row_tables(ds)


def _has_table_mapping():
    """SQL predicate: this version names the SQL table(s) its rows went to."""
    # Keys inline (app/sql_literal.py): this exact predicate is the WHERE of
    # migration 084's partial index, which Postgres can use only when it sees
    # the keys as constants. Without it every version's resource_mappings was
    # detoasted to test the key (42 s a call, measured 2026-12-20).
    rm = VersionIndex.resource_mappings
    return or_(json_has(rm, "append_table"), json_has(rm, "_append_tables"))


async def _latest_mappings(db: AsyncSession, dataset_ids: list) -> dict:
    """{tracked_dataset_id: (version_id, resource_mappings)} for the newest
    version of each dataset THAT NAMES ITS SQL TABLES — one query via
    DISTINCT ON (…) ORDER BY version DESC. Datasets with no such version are
    absent from the map and fall back to the deterministic table name.

    Not simply the newest version: a dataset can get versions from two passes.
    אתרי בנייה פעילים (משרד העבודה) has a datastore poll that loads rows into
    SQL and writes ``_append_tables``, and a file pass a minute later that
    archives the PDF next to it and writes no table mapping at all. Reading
    the newest version meant reading the file pass's, falling back to a table
    name that does not exist, and dropping the dataset from /data. Same rule
    as append_tables.resolve_tables, which the /append API already used."""
    if not dataset_ids:
        return {}
    rows = (await db.execute(
        select(
            VersionIndex.tracked_dataset_id,
            VersionIndex.id,
            VersionIndex.resource_mappings,
        )
        .where(VersionIndex.tracked_dataset_id.in_(dataset_ids))
        .where(_has_table_mapping())
        .distinct(VersionIndex.tracked_dataset_id)
        .order_by(VersionIndex.tracked_dataset_id, VersionIndex.version_number.desc())
    )).all()
    return {r[0]: (r[1], r[2] or {}) for r in rows}


def _tables_of(ds: TrackedDataset, mappings: dict) -> list[dict]:
    """Resolve the physical NEON table(s) of one dataset from its latest version's
    resource_mappings. Returns [{table, resource_id, resource_name|None}].

    Delegates to append_store, which is also what app/api/append.py resolves
    through — the duplicate that used to live here is exactly how the public API
    ended up unable to see multi-resource tables at all."""
    return append_store.tables_from_mappings(ds, mappings)


def _current(tbl: str, columns: list[dict]) -> dict:
    """``current_table`` and the column list with the view's derived columns
    (app/services/current_views.py) when the table has a current view, else
    nothing. Derived columns are flagged ``derived``: they exist in the view
    only, not in the table that keeps every state."""
    if tbl not in current_views.known_views():
        return {}
    names = [c.get("name") for c in columns]
    extra = [{"name": name, "type": "text", "alias": caption, "derived": True}
             for name, _expr, caption in current_views.derived(names)]
    return {"current_table": current_views.view_ref(tbl),
            **({"columns": columns + extra} if extra else {})}


def _ds_record(ds: TrackedDataset, tbl: str, resource_name: str | None,
               version_id, est_rows: int | None, columns: list[dict]) -> dict:
    """One catalog row for a dataset table (public schema)."""
    title = ds.title or ds.ckan_name or tbl
    if resource_name:
        title = f"{title} — {resource_name}"
    return {
        "table": tbl,
        "schema": "public",
        "kind": "dataset",
        "title": title,
        "dataset_id": str(ds.id),
        "version_id": str(version_id) if version_id else None,
        "organization": ds.organization,
        "ckan_id": ds.ckan_id,
        "source_type": ds.source_type or "ckan",
        "source_url": _source_url(ds),
        "archive_url": f"/archive/{ds.id}",
        "versions_url": f"/versions/{ds.id}",
        "tags": [t.name for t in (ds.tags or [])],
        "field_flags": ds.field_flags or {},
        "columns": columns,
        "est_rows": est_rows,
        # The same rows as they stand now, without superseded states
        # (app/services/current_views.py). Absent when the view isn't built.
        **_current(tbl, columns),
    }


async def build_catalog(db: AsyncSession, *, use_cache: bool = True) -> list[dict]:
    """The unified, source-grouped table list for the /data browser.

    Served from a short-lived process-local cache (see _CACHE_TTL_SECONDS) since
    the underlying data only changes when a poll lands. Pass ``use_cache=False``
    to force a rebuild. Callers must treat the result as READ-ONLY — it is the
    cached list itself, not a copy."""
    global _catalog_cache, _catalog_cache_at
    if use_cache:
        cached, age = _catalog_cache, time.monotonic() - _catalog_cache_at
        if cached is not None and age < _CACHE_TTL_SECONDS:
            return cached
        async with _catalog_lock:
            # Another waiter may have rebuilt it while we queued for the lock.
            cached, age = _catalog_cache, time.monotonic() - _catalog_cache_at
            if cached is not None and age < _CACHE_TTL_SECONDS:
                return cached
            built = await _build_catalog_uncached(db)
            _catalog_cache, _catalog_cache_at = built, time.monotonic()
            return built
    return await _build_catalog_uncached(db)


async def _build_catalog_uncached(db: AsyncSession) -> list[dict]:
    """Dataset (public) tables first, then the Knesset schema tables. Row counts
    are planner estimates; a table with no physical rows yet (est is None) is
    still listed so a freshly-tracked dataset appears immediately."""
    # Whether the caller's session had a transaction open before our reads.
    # If not, the transaction below is ours, holding nothing of the caller's,
    # and it ends once the APP-database reads are done: everything after them
    # is on the archive, ocal, odata and knesset pools, which right after a
    # deploy can take many seconds, and an APP pool connection held idle for
    # all of it (the first cold build per process) is one requests lacked.
    ours = isinstance(db, AsyncSession) and not db.in_transaction()
    datasets = (await db.execute(
        select(TrackedDataset)
        .where(TrackedDataset.status.in_(["active", "pending"]))
        .options(selectinload(TrackedDataset.tags))
        .order_by(TrackedDataset.title)
    )).scalars().all()
    # The current.<table> views. Built in the background, so a table that
    # appeared since the last check gets its current_table on a later read.
    try:
        asyncio.get_running_loop().create_task(current_views.ensure_views_safely())
    except RuntimeError:
        pass
    neon_ds = [d for d in datasets if _dataset_is_neon(d)]
    mappings = await _latest_mappings(db, [d.id for d in neon_ds])
    if ours and not (db.new or db.dirty or db.deleted) and db.in_transaction():
        await db.commit()  # expire_on_commit=False: the datasets stay readable

    # One cheap round-trip each for estimates + columns across ALL append tables.
    est = await append_store.list_public_tables()
    cols_by_table = await append_store.public_table_columns()
    # Hebrew captions for machine-named columns (GovMap layers). One query,
    # cached; absent until the ingest has run, and never fatal when it is.
    alias_map = await column_aliases.load_map()

    out: list[dict] = []
    seen: set[str] = set()
    for ds in neon_ds:
        version_id, maps = mappings.get(ds.id, (None, {}))
        for t in _tables_of(ds, maps):
            tbl = t["table"]
            if tbl in seen:
                continue
            # Only surface tables that physically exist (have columns in the DB).
            columns = cols_by_table.get(tbl)
            if not columns:
                continue
            seen.add(tbl)
            columns = column_aliases.apply(columns, alias_map.get(("public", tbl)))
            out.append(_ds_record(ds, tbl, t["resource_name"], version_id,
                                   est.get(tbl), columns))

    out.extend(await _index_records(db, datasets))
    out.extend(await _odata_records())
    out.extend(await _ocal_records())
    out.extend(await _over_index_records())
    out.extend(await _osm_records())
    out.extend(await _knesset_records())
    return out


async def _osm_records() -> list[dict]:
    """Catalog rows for the OpenStreetMap theme tables (public.osm_*, kind
    'osm'), loaded weekly by app/services/osm_layers.py. Empty until the first
    load has run."""
    from app.services import osm_layers
    try:
        cols_by_table = await append_store.schema_table_columns("public")
        if not any(t in cols_by_table for t in osm_layers.TABLES):
            return []
        est = {t: n for (s, t), n in
               (await append_store.schema_row_estimates(["public"])).items()
               if t in osm_layers.TABLES}
        load = await osm_layers.latest_load()
    except Exception:  # noqa: BLE001 — never break the whole catalog
        logger.debug("data_catalog: osm records failed", exc_info=True)
        return []
    return osm_layers.catalog_records(cols_by_table, est, load)


# Human titles for OVER's own processed index tables (public.over_*). Any over_
# table not listed still surfaces under its own name.
_OVER_TITLES = {
    "over_datasets": "גרסאות לעם — אינדקס המאגרים באתר (מה יש בכל מאגר)",
    "over_govmap_layers": "גרסאות לעם — אינדקס שכבות GovMap (אודות כל שכבה)",
    "over_govmap_layer_changes": "גרסאות לעם — יומן שינויים באינדקס שכבות GovMap",
    "over_dataset_files": "גרסאות לעם — הקבצים בגרסה האחרונה של כל מאגר",
    "over_settlements": "גרסאות לעם — יישובים (קובץ הלמ״ס)",
    "over_settlement_aliases": "גרסאות לעם — הטיות שמות יישובים",
    "over_authorities": "גרסאות לעם — רשויות מקומיות (קובץ הלמ״ס)",
    "over_authority_aliases": "גרסאות לעם — הטיות שמות רשויות",
    "over_table_profiles": "גרסאות לעם — פרופילי טבלאות",
    "over_settlement_unresolved": "גרסאות לעם — ערכי יישוב שלא נפתרו (לאיסוף הטיות)",
    "over_settlement_found": "גרסאות לעם — הטיות שנמצאו בפועל + טבלת המקור",
    # נדל"ן לעם — the property-level crosswalk (app/services/nadlan_index.py).
    "over_re_parcels": "נדל\"ן לעם — חלקות (שדרת הזיהוי: גוש-תת גוש-חלקה + נקודה)",
    "over_re_parcel_gazetteer": "נדל\"ן לעם — גזטיר הנכסים מקובץ לרמת חלקה",
    "over_re_streets": "נדל\"ן לעם — רחובות (שם קנוני לכל יישוב)",
    "over_re_street_aliases": "נדל\"ן לעם — הטיות שמות רחובות",
    "over_re_street_unmatched": "נדל\"ן לעם — שמות רחוב מהגזטיר ללא מקבילה",
    "over_re_postal_localities": "נדל\"ן לעם — קוד יישוב של דואר ישראל מול סמל הלמ״ס",
    "over_re_addresses": "נדל\"ן לעם — כתובות מוצלבות (מיקוד + נקודה + חלקה)",
    "over_address_gazetteer": "נדל\"ן לעם — גזטיר כתובות מורחב (כתובת, גוש וחלקה, קואורדינטות ומיקוד)",
    "over_re_zip5": "נדל\"ן לעם — מיקוד (5 ספרות) לפי יישוב",
    "over_re_build_state": "נדל\"ן לעם — מצב בניית האינדקס",
    # The state's outline and what in GovMap lies outside it
    # (app/services/govmap_abroad.py).
    "over_israel_boundary": "גרסאות לעם — מפת ישראל (גבולות המדינה: ישראל, איו\"ש והמרחב הימי)",
    "over_israel_boundary_parts": "גרסאות לעם — מפת ישראל, מחולקת לחלקים קטנים (לבדיקות מרחביות מהירות)",
    "over_govmap_abroad": "גרסאות לעם — שכבות GovMap: כמה פריטים בישראל, באיו\"ש, בים ובחו\"ל",
    "over_govmap_abroad_features": "גרסאות לעם — פריטי GovMap שמחוץ לגבולות המדינה (אלמנטים בחו\"ל)",
    # דוחות התקשרויות (app/services/engagements.py).
    "over_engagements": "דוחות התקשרויות — כל שורות הדוחות הרבעוניים של משרדי הממשלה, בפורמט אחיד",
    "over_engagement_files": "דוחות התקשרויות — קבצי המקור ומיפוי הכותרות של כל קובץ",
    # Building models and their permit plans: views, alembic 088.
    "over_building_models": "מודלים של בניינים: כל המודלים התלת-ממדיים (מיקום, גוש וחלקה, קומות, גובה, שימוש, תוכנית ומתאר למפה)",
    "over_building_files": "מודלים של בניינים: תיקי בניין שהתוכניות שלהם שמורות כאן, גם בלי מודל",
    "over_building_plans": "מודלים של בניינים: קובצי התוכניות, עם קישור להורדה",
    "over_building_model_plans": "מודלים של בניינים: איזה מודל נבנה מאיזו תוכנית ומאיזה עמוד",
    "over_building_model_parcels": "מודלים של בניינים: על איזה גוש וחלקה עומד כל בניין",
    # Read from plans in mavat (app/services/road_plans.py).
    road_plans.TABLE: road_plans.TITLE,
    bridge_elements.TABLE: bridge_elements.TITLE,
    station_elements.TABLE: station_elements.TITLE,
    rail_tracks.TABLE: rail_tracks.TITLE,
    # OpenStreetMap layers (app/services/osm_layers.py).
    "over_osm_loads": "OpenStreetMap: יומן הטעינות השבועיות (תאריך הקובץ ומספר השורות בכל טבלה)",
}

#: `over_*` tables kept OUT of the public /data catalog.
#:
#: This is a curation decision, not a security one. `over_re_geocode` is the
#: GovMap geocoding ledger: a per-address work log (asked / found / missed /
#: wrong locality) that is only ~46% answered and exists to fill edge cases in
#: `over_re_addresses`. Published on its own it invites being read as "the
#: addresses GovMap knows", which it is not. The finished product — the point
#: itself — is already in `over_re_addresses`.
#:
#: Dropping a table here also 404s its /detail, /profile and DDL endpoints
#: (`table_detail` returns None → callers 404) and removes it from the Looker
#: connector, the /data MCP server, /api/stats and the NL-query semantic model.
#: It does NOT stop free-form SQL — that needs the REVOKE in
#: `geocode_queue.ensure_tables()`. Both are required; neither alone is enough.
#: `over_geo_names` / `over_geo_name_layers` are the search index behind
#: /api/tables/geo/search (app/services/geo_names.py): copies of names already
#: in the map layers themselves, not a dataset.
_OVER_HIDDEN = {"over_re_geocode", "over_geo_names", "over_geo_name_layers"}

#: Left out of the /data catalog, but NOT revoked from the console role
#: (scripts/xhostd_db_grants.py revokes _OVER_HIDDEN): the four tables behind
#: the parcelref_* map layers (app/services/parcelref.py), which the tiles read
#: through that role. Rollups of the register links, rebuilt nightly by RENAME;
#: the layers are what is published, not these tables. The two over_address_*
#: ones are lookups behind the over_address_gazetteer view, already joined there.
_OVER_UNLISTED = {"over_re_parcelref", "over_re_parcelref_gush", "over_re_parcelref_meta",
                  "over_re_ownership", "over_address_zip_areas", "over_address_twins"}


async def _over_index_records() -> list[dict]:
    """Catalog rows for OVER's own PROCESSED index tables (public.over_*).

    These are generated BY גרסאות לעם — the settlement/authority reference index
    (official names + inflections) and the table profiles — not an original
    public source. Badged as the "גרסאות לעם" processed source in /data, a series
    of index tables meant to be JOINed against the real datasets."""
    try:
        cols_by_table = await append_store.schema_table_columns("public")
        est = await append_store.list_public_tables()  # only counts append_*; over_* absent → None
    except Exception:  # noqa: BLE001 — never break the whole catalog
        logger.debug("data_catalog: over_ index columns failed", exc_info=True)
        return []
    # The price-transparency uniform tables: VIEWS that put every retail
    # chain's tables into one schema (app/services/prices_unified.py). Also
    # built BY גרסאות לעם, so they sit with its processed indexes.
    from app.services import address_extended, building_model_views, prices_unified, union_views
    from app.services.crime import police_layers
    # A dataset split into one table per resource, joined back into one view
    # with the split's dimension as a column (app/services/union_views.py).
    try:
        import asyncio
        asyncio.get_running_loop().create_task(union_views.ensure_views_safely())
    except RuntimeError:
        pass
    recs: list[dict] = []
    for table, columns in sorted(cols_by_table.items()):
        spec = prices_unified.VIEWS.get(table)
        union = union_views.spec_for_view(table)
        if union and columns:
            ds_id, uspec = union
            recs.append({
                "table": table,
                "schema": "public",
                "kind": "over",
                "title": uspec["title"],
                "description": uspec["description"],
                "dataset_id": ds_id,
                "version_id": None,
                "organization": None,
                "ckan_id": None,
                "source_type": "over",
                "source_url": f"https://www.over.org.il/versions/{ds_id}",
                "tags": [],
                "columns": column_aliases.apply(
                    columns, {uspec["label_column"]: uspec["label_caption"]}),
                "est_rows": None,
            })
            continue
        if not columns or not (table.startswith("over_") or spec):
            continue
        if table in _OVER_HIDDEN or table in _OVER_UNLISTED:
            continue
        # The police case layers name themselves (app/services/crime/police_layers.py).
        crime = police_layers.LAYERS.get(table)
        if crime:
            columns = column_aliases.apply(
                columns, police_layers.captions([c["name"] for c in columns]))
        if table == address_extended.VIEW:
            columns = column_aliases.apply(columns, address_extended.CAPTIONS)
        roads = {m.TABLE: m for m in (road_plans, bridge_elements, station_elements, rail_tracks)}.get(table)
        if roads:
            columns = column_aliases.apply(columns, roads.CAPTIONS)
        building = building_model_views.VIEWS.get(table)
        if building:
            columns = column_aliases.apply(columns, building[1])
        if spec:
            captions = {c[0]: c[2] for c in prices_unified.COMMON + spec["columns"]}
            columns = column_aliases.apply(columns, captions)
        recs.append({
            "table": table,
            "schema": "public",
            "kind": "over",
            "title": (f"שקיפות מחירים — {spec['title']} (טבלה אחידה)" if spec
                      else crime["title"] if crime else _OVER_TITLES.get(table, table)),
            "description": (crime["description"] if crime else roads.DESCRIPTION if roads else building[0] if building else spec["description"] + " כל הרשתות בסכמה אחת; ב-prices_market "
                            "סננו לפי item_code_bare / chain+store_id, לא סריקה מלאה."
                            if spec else "גרסאות לעם (over.org.il) — אינדקס מעובד"),
            "dataset_id": None,
            "version_id": None,
            "organization": None,
            "ckan_id": None,
            "source_type": "over",
            "source_url": ("https://www.over.org.il/projects/prices?tab=table" if spec
                           else "https://www.over.org.il/projects/crime" if crime
                           else roads.SOURCE_URL if roads
                           else building_model_views.SOURCE_URL if building else "https://www.over.org.il/data"),
            "tags": [],
            "columns": columns,
            "est_rows": est.get(table),
        })
    return recs


# Human titles for יומן לעם (ocal) tables. Any table not listed falls back to its
# own name, so tables the ocal app adds later still surface.
_OCAL_TITLES = {
    "diary_events": "יומן לעם — אירועי יומן",
    "diary_sources": "יומן לעם — מקורות יומן",
    "organizations": "יומן לעם — ארגונים",
    "people": "יומן לעם — אנשים",
    "event_entities": "יומן לעם — ישויות באירועים",
    "entity_cross_refs": "יומן לעם — הצלבות בין ישויות",
    "similar_events": "יומן לעם — אירועים דומים",
    "site_content": "יומן לעם — תוכן אתר",
    "mv_entity_counts": "יומן לעם — ספירת ישויות",
}


async def _ocal_records() -> list[dict]:
    """Catalog rows for the יומן לעם tables (schema ``ocal``, kind='ocal').

    The ``ocal`` schema is co-located IN the console (append) DB — the ocal app
    writes there directly, so this reads its live production tables (no copy).
    Processed data, badged "יומן לעם", grouped with the other non-official
    sources. Empty (and harmless) until the schema is populated."""
    try:
        cols_by_table = await append_store.schema_table_columns("ocal")
    except Exception:  # noqa: BLE001 — never let this break the whole catalog
        logger.debug("data_catalog: ocal schema columns failed", exc_info=True)
        return []
    recs: list[dict] = []
    for table, columns in sorted(cols_by_table.items()):
        # Skip bookkeeping / staging leftovers, never real data.
        if not columns or table.startswith("_") or table.endswith("__stg"):
            continue
        recs.append({
            "table": table,
            "schema": "ocal",
            "kind": "ocal",
            "title": _OCAL_TITLES.get(table, table),
            "description": "יומן לעם (ocal.org.il) — מידע מעובד",
            "dataset_id": None,
            "version_id": None,
            "organization": None,
            "ckan_id": None,
            "source_type": "ocal",
            "source_url": "https://ocal.org.il",
            "tags": [],
            "columns": columns,
            "est_rows": None,
        })
    return recs


async def _odata_records() -> list[dict]:
    """Catalog rows for admin-imported מידע לעם tables (schema ``odata``,
    kind='odata').

    These are PROCESSED data an admin chose to pull from odata.org.il into a
    real queryable table — one per imported resource. Badged as its own source
    ("מידע לעם") in the /data browser so it is never confused with an original
    public source."""
    from app.services import odata_import
    try:
        imports = await odata_import.list_imports()
    except Exception:  # noqa: BLE001 — never let this break the whole catalog
        logger.debug("data_catalog: odata list_imports failed", exc_info=True)
        return []
    if not imports:
        return []
    cols_by_table = await append_store.schema_table_columns(odata_import.SCHEMA)
    recs: list[dict] = []
    for m in imports:
        columns = cols_by_table.get(m["table"])
        if not columns:
            continue                      # table dropped out of band
        recs.append({
            "table": m["table"],
            "schema": odata_import.SCHEMA,
            "kind": "odata",
            "title": m.get("title") or m["table"],
            "description": m.get("organization") or "",
            "dataset_id": None,
            "version_id": None,
            "organization": m.get("organization"),
            "ckan_id": None,
            "source_type": "odata",
            "source_url": m.get("source_url") or "https://www.odata.org.il",
            "tags": [],
            "columns": columns,
            "est_rows": m.get("rows"),
            **_current(m["table"], columns),
        })
    return recs


async def _index_records(db: AsyncSession, datasets: list[TrackedDataset]) -> list[dict]:
    """Catalog rows for the ``idx`` schema — the mirrored index CSVs of
    scraper/govmap datasets (kind='index').

    These are the tables that let /data search INSIDE a collection: a GovMap
    layer's feature attributes, an FOI dataset's item + file index. One table per
    dataset. A table that is synced by append keeps every state it has seen,
    with ``_last_seen`` set on rows the latest version no longer has
    (index_mirror._append); ``current_table`` names the view of the rows in
    force now, and readers that count should read that."""
    from app.services import index_mirror
    try:
        mirrored = await index_mirror.list_tables()
    except Exception:  # noqa: BLE001 — never let this break the whole catalog
        logger.debug("data_catalog: idx list_tables failed", exc_info=True)
        return []
    if not mirrored:
        return []

    by_id = {str(d.id): d for d in datasets}
    cols_by_table = await append_store.schema_table_columns(index_mirror.SCHEMA)
    alias_map = await column_aliases.load_map()
    recs: list[dict] = []
    for m in mirrored:
        ds = by_id.get(m["dataset_id"])
        if ds is None:
            continue                      # dataset deleted/paused since the sync
        columns = cols_by_table.get(m["table"])
        if not columns:
            continue                      # table gone (dropped out of band)
        # The GovMap layers live here, and they are exactly the tables whose
        # column names are machine names — this is where the caption matters.
        columns = column_aliases.apply(
            columns, alias_map.get((index_mirror.SCHEMA, m["table"])))
        recs.append({
            "table": m["table"],
            "schema": index_mirror.SCHEMA,
            "kind": "index",
            "title": ds.title or ds.ckan_name or m["table"],
            "dataset_id": m["dataset_id"],
            "version_id": None,
            "organization": ds.organization,
            "ckan_id": ds.ckan_id,
            "source_type": ds.source_type or "scraper",
            "source_url": _source_url(ds),
            "archive_url": f"/archive/{ds.id}",
            "versions_url": f"/versions/{ds.id}",
            "tags": [t.name for t in (ds.tags or [])],
            "field_flags": ds.field_flags or {},
            "columns": columns,
            "est_rows": m.get("rows"),
            **_current(m["table"], columns),
        })
    return recs


async def _knesset_records() -> list[dict]:
    """Catalog rows for the Knesset schema tables (kind='knesset')."""
    from app.services import knesset_db
    if not knesset_db.is_configured():
        return []
    try:
        tables = await knesset_db.list_tables()
    except Exception:  # noqa: BLE001 — the mirror may not have initialised yet
        logger.debug("data_catalog: knesset list_tables failed", exc_info=True)
        return []
    recs: list[dict] = []
    for t in tables:
        recs.append({
            "table": t["table"],
            "schema": "knesset",
            "kind": "knesset",
            "title": t.get("entity_set") or t["table"],
            "description": t.get("description") or "",
            "group": t.get("group"),
            "source_type": "knesset",
            "source_url": "https://main.knesset.gov.il/activity/info/pages/databases.aspx",
            "page_url": "/knesset?tab=sql",
            "tags": [],
            "columns": t.get("columns") or [],
            "est_rows": t.get("total_rows"),
        })
    return recs


# ── copy-to-AI schema ────────────────────────────────────────────────────────

# Order the schemas are presented in: the curated tables first, then the
# auto-generated collection indexes (the long tail).
_SCHEMA_ORDER = ["public", "knesset", "idx"]
_SCHEMA_LABEL = {
    "public": "מאגרי נתונים (data.gov.il ומקורות נוספים)",
    "knesset": "מסד הנתונים של הכנסת",
    "idx": "אינדקסים של אוספים (שכבות GovMap, מסמכי חופש מידע ועוד)",
}


async def schema_text_all(db: AsyncSession, *, schema: str | None = None) -> str:
    """The whole queryable catalog as compact DDL — what the copy-to-AI button
    hands an assistant so it can write SQL over the site.

    ONE LINE per table rather than a multi-line CREATE TABLE block. The verbose
    form is nicer to read but this catalog is ~370 tables and ~3,800 columns
    today and grows with every mirrored collection; the compact form keeps the
    whole thing pasteable while staying valid DDL. Per-table detail is still
    available from the browser (``/schema.txt?table=…``).

    ``schema`` narrows the dump to one schema for anyone who only needs a slice.
    """
    catalog = await build_catalog(db)
    if schema:
        catalog = [r for r in catalog if r["schema"] == schema]

    lines = [
        "-- גרסאות לעם (over.org.il) — סכימת מסד הנתונים לכתיבת SQL",
        "-- קריאה בלבד: משפט SELECT / WITH יחיד.",
        "-- search_path = " + CONSOLE_SEARCH_PATH + " — אפשר לכתוב שם טבלה בלי",
        "-- שם הסכימה, אלא אם השם מופיע ביותר מסכימה אחת.",
        "-- שם עם אות גדולה, עברית או מילה שמורה חייב מרכאות כפולות — הוא מוצג",
        "-- למטה בדיוק בצורה שבה יש לכתוב אותו.",
        "-- טבלאות knesset: הכול באותיות קטנות (KNS_Bill ← kns_bill).",
        "-- הערה /* ... */ אחרי עמודה היא הכינוי בעברית של אותו שדה (שכבות ממ\"ג",
        "--   מפרסמות שמות מכונה) — בשאילתה כותבים תמיד את השם, לא את הכינוי.",
        "-- כל העמודות בסכימת idx הן text; המירו לפי הצורך (col::numeric, col::date).",
        "-- שכבות ממ\"ג: geometry_wkt היא טקסט. אם קיימת גם עמודת geom (טיפוס",
        "--   geometry, EPSG:4326) אפשר לשאול שאלות מרחביות:",
        "--   בחירת geom מחזירה WKT (המרה אוטומטית; ST_AsText(geom) עובד באותה מידה).",
        "--   geom && ST_MakeEnvelope(34.7,31.9,35.0,32.2,4326) לסינון לפי מלבן.",
        "--   ST_DWithin(geom::geography, ST_SetSRID(ST_MakePoint(34.78,32.08),4326)::geography, 500)",
        "--   למרחק במטרים (בלי ::geography המרחק יוצא במעלות וחסר משמעות).",
        "--   הוסיפו לפניו geom && ST_Expand(ST_SetSRID(ST_MakePoint(34.78,32.08),4326), 500/90000.0)",
        "--   כדי שהאינדקס המרחבי יעבוד; בלעדיו נסרקת כל הטבלה.",
        "-- היסטוריה: טבלת מאגר (append_…) שומרת כל מצב שהמקור היה בו. שורה שהוסרה",
        "--   מהמקור או שאחד מערכיה השתנה נשארת, עם last_seen (מתי נעלמה); שורה",
        "--   שבתוקף עכשיו היא עם last_seen ריק. לנתונים כפי שהם עכשיו, בלי היסטוריה:",
        "--   SELECT * FROM current.<שם הטבלה>  — אותו שם, בסכימה current.",
        append_store.CAST_NOTES,
    ]
    # The site's own resolvers, read live from the database. Without them a
    # reader joins two sources on a raw locality name — which returns rows, and
    # silently loses every row spelled differently on the two sides.
    fn = await append_store.helper_functions_note()
    if fn:
        lines.append(fn)
    by_schema: dict[str, list[dict]] = {}
    for rec in catalog:
        by_schema.setdefault(rec["schema"], []).append(rec)

    order = {s: i for i, s in enumerate(_SCHEMA_ORDER)}
    for sch in sorted(by_schema, key=lambda s: order.get(s, len(order))):
        recs = sorted(by_schema[sch], key=lambda r: r["table"])
        label = _SCHEMA_LABEL.get(sch, sch)
        lines.append("")
        lines.append(f"-- ═══ {sch} — {label} ({len(recs)} טבלאות) ═══")
        for rec in recs:
            # Derived columns exist in current.<table> only, not in the table.
            cols = [c for c in rec.get("columns") or [] if not c.get("derived")]
            if not cols:
                continue
            # A GovMap layer's columns are machine names; its Hebrew caption
            # rides along as a comment so an assistant reading this can tell
            # which column answers a question asked in Hebrew — while still
            # writing the only name the database answers to.
            body = ", ".join(
                f"{append_store._ident_ref(c['name'])} {c.get('type') or 'text'}"
                + (f" /* {c['alias']} */" if c.get("alias") else "")
                for c in cols
            )
            ref = f"{sch}.{append_store._ident_ref(rec['table'])}"
            title = (rec.get("title") or "").strip().replace("\n", " ")
            comment = f"  -- {title}" if title else ""
            lines.append(f"CREATE TABLE {ref} ({body});{comment}")
            if rec.get("current_table"):
                extra = [c["name"] for c in rec.get("columns") or [] if c.get("derived")]
                more = f" + {', '.join(extra)}" if extra else ""
                lines.append(f"--   השורות שבתוקף עכשיו: {rec['current_table']}{more}")
    return "\n".join(lines).rstrip() + "\n"


# ── Detail cube ──────────────────────────────────────────────────────────────

def _internal_key(k: str) -> bool:
    """resource_mappings keys that are bookkeeping, not user-facing file
    resources (see app/api/versions.py _extract_resource_ids)."""
    return k.startswith("_") or k in ("metadata",)


def _files_of(version_id, mappings: dict) -> list[dict]:
    """[{name, url}] direct raw-file download links for the latest version's
    named resources, via the existing /versions/{vid}/download/{key} route.
    Empty for NEON-only datasets (no file snapshot)."""
    if not version_id or not mappings:
        return []
    files: list[dict] = []
    for key, val in mappings.items():
        if _internal_key(key) or not val:
            continue
        files.append({
            "name": key,
            "url": f"/api/versions/{version_id}/download/{key}",
        })
    return files


async def table_detail(table: str, db: AsyncSession) -> dict | None:
    """Full detail for one table (the /data cube): metadata + sample rows + exact
    row count + raw-file links. Returns None if ``table`` is not a known catalog
    table (the security gate — callers 404 on None)."""
    catalog = await build_catalog(db)
    rec = next((r for r in catalog if r["table"] == table), None)
    if rec is None:
        return None

    schema = rec["schema"]
    sample = await append_store.sample_rows(table, schema=schema, limit=20)

    # Attach the stored profile (min/max, detected types, entities, summary) if
    # the profiler has run on this table — surfaced on the /data detail screen.
    from app.services import table_profiler
    try:
        profile = await table_profiler.get_profile(schema, table)
    except Exception:  # noqa: BLE001 — a missing profile table must not 500 the cube
        profile = None

    if rec["kind"] == "knesset":
        rec = {**rec, "row_count": rec.get("est_rows"), "files": [],
               "sample": sample, "csv_export": True, "profile": profile}
        return rec

    if rec["kind"] in ("index", "odata", "ocal", "over"):
        # Mirrored index CSV / imported odata table / ocal foreign table:
        # schema-qualified count and sample, no per-version file links (the raw
        # source lives elsewhere, reachable via source_url).
        try:
            count = await append_store.table_count(table, schema=schema)
        except Exception:  # noqa: BLE001
            count = rec.get("est_rows")
        return {**rec, "row_count": count, "files": [], "sample": sample,
                "csv_export": True, "profile": profile}

    # Dataset table — exact count + raw-file links from the latest version.
    try:
        count = await append_store.table_count(table)
    except Exception:  # noqa: BLE001
        count = rec.get("est_rows")
    version_id = rec.get("version_id")
    # Re-fetch this dataset's latest mappings for the raw-file links (one row).
    from uuid import UUID
    lm = await _latest_mappings(db, [UUID(rec["dataset_id"])])
    _, maps = next(iter(lm.values()), (None, {}))
    return {**rec, "row_count": count, "files": _files_of(version_id, maps),
            "sample": sample, "profile": profile,
            "csv_url": f"/api/append/{rec['dataset_id']}/download.csv"}
