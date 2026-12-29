"""נדל"ן לעם — the extended address gazetteer: a processed dataset of its own.

The Survey of Israel gazetteer (``odata.gaztir_41720377``) links a parcel to a
STREET and stops there: no house number, no postal code, no location. This
dataset keeps its column names and its codes and has one row per ADDRESS, so
several addresses on one parcel are several rows, each with its coordinates and
postal code where they are known.

It sits BESIDE ``over-re-addresses`` (app/services/address_dataset.py), which
publishes the spine as it is and which this module only reads.

* ``over_address_gazetteer`` is a VIEW over the spine: no second copy of 934k
  rows, and /data always answers from the live tables. Identifier columns are
  text, as the gazetteer publishes them, so the two join without a cast.
* Two small side tables hold what a view would otherwise recompute by scanning
  the spine on every query: the postal codes that hold for a whole locality or
  street, and the rows that look like an address listed twice.

What is NOT inferred
--------------------
A ZIP7 belongs to one doorway. Measured on 51,857 parcels with several
addresses, the ZIP7 was the same on 113 of them, so it is never copied from a
neighbour. It is filled only where the postal file gives ONE code for the whole
locality, and ``ZipLevel`` says so. The ``0000000`` the postal file writes for
"no single code here" is left empty.
"""
from __future__ import annotations

import asyncio
import csv
import hashlib
import logging
import os
import tempfile
import uuid as _uuid
from datetime import datetime, timezone

from sqlalchemy import select

from app.models.tracked_dataset import TrackedDataset
from app.models.version_index import VersionIndex
from app.services import address_dataset, append_store, gpkg_points
from app.services.nadlan_index import ADDRESSES_TABLE, POSTAL_LOCALITY_SRC, STREETS_TABLE

logger = logging.getLogger(__name__)

DATASET_SLUG = "over-address-gazetteer"
VIEW = "over_address_gazetteer"
ZIP_TABLE = "over_address_zip_areas"
TWIN_TABLE = "over_address_twins"
TITLE = ('נדל"ן לעם — גזטיר כתובות מורחב: כתובת, גוש וחלקה, קואורדינטות ומיקוד '
         '(מידע מעובד)')
ORGANIZATION = "גרסאות לעם"
_TIMEOUT = 900

#: (column, SQL, Hebrew caption). The gazetteer's own columns come first, under
#: its own names — ``SettlmentID`` is spelled the way it spells it.
#: Only expressions common to Postgres and DuckDB, so the tests can run it.
#: The row's OWN codes. The spine also writes a locality's code on its rows, but
#: takes the highest when the postal file lists several; that is re-derived from
#: ZIP_TABLE instead, which holds a locality only when it has a single code.
_ZIP7 = "CASE WHEN a.zip_level = 'address' THEN nullif(a.zip7, '0000000') END"
_ZIP5 = "CASE WHEN a.zip_level <> 'locality' THEN nullif(a.zip5, '00000') END"
COLUMN_SPECS: list[tuple[str, str, str]] = [
    ("GushNum", "split_part(a.parcel_key, '-', 1)", "גוש"),
    ("ParcelNum", "split_part(a.parcel_key, '-', 3)", "חלקה"),
    ("SettlmentID", "a.settlement_code::text", "סמל יישוב (למ\"ס)"),
    ("SettlementNameHeb", "a.settlement_name", "שם יישוב"),
    ("SettlementNameEng", "t.name_en", "שם יישוב באנגלית"),
    ("StreetCode", "s.gaztir_street_code", "קוד רחוב בגזטיר"),
    ("StreetNameHeb", "a.street_name", "שם רחוב"),
    ("StreetNameEng", "s.name_en", "שם רחוב באנגלית"),
    ("GushSuffix", "split_part(a.parcel_key, '-', 2)", "תת-גוש"),
    ("HouseNum", "a.house_num", "מספר בית"),
    ("HouseSuffix", "a.house_suffix", "אות או תוספת למספר הבית"),
    ("Entrance", "a.entrance", "כניסה"),
    ("Zip7", f"coalesce({_ZIP7}, zl.zip7)", "מיקוד, 7 ספרות"),
    ("Zip5", f"CASE WHEN ({_ZIP7}) IS NOT NULL THEN {_ZIP5} "
             f"ELSE coalesce({_ZIP5}, zl.zip5, zs.zip5) END", "מיקוד ישן, 5 ספרות"),
    ("ZipLevel", f"CASE WHEN ({_ZIP7}) IS NOT NULL THEN a.zip_level "
                 "WHEN zl.zip7 IS NOT NULL THEN 'locality' "
                 f"WHEN ({_ZIP5}) IS NOT NULL THEN a.zip_level "
                 "WHEN zs.zip5 IS NOT NULL THEN 'street' END",
     "על מה חל המיקוד: address = הכתובת, street = הרחוב (5 ספרות בלבד), locality = כל היישוב"),
    ("Neighbourhood", "a.neighbourhood", "שכונה"),
    ("ITM_X", "round(a.itm_x::numeric, 2)", "קואורדינטת X ברשת ישראל (EPSG:6991)"),
    ("ITM_Y", "round(a.itm_y::numeric, 2)", "קואורדינטת Y ברשת ישראל (EPSG:6991)"),
    ("Lat", "round(a.lat::numeric, 7)", "קו רוחב (WGS84)"),
    ("Lon", "round(a.lon::numeric, 7)", "קו אורך (WGS84)"),
    ("PointKind", "CASE WHEN a.point_source = 'govmap_parcel' THEN 'parcel' "
                  "WHEN a.point_source IS NOT NULL THEN 'address' END",
     "מה הנקודה מסמנת: address = הכתובת, parcel = מרכז החלקה"),
    ("PointSource", "a.point_source",
     "מקור הנקודה: address_register = רשימת הכתובות, govmap / govmap_address / "
     "govmap_parcel = GovMap, municipal_ = שכבת כתובות של רשות מקומית"),
    ("ParcelSource", "CASE WHEN a.parcel_key IS NULL THEN NULL "
                     "WHEN a.parcel_match = 'pip' THEN 'point_in_parcel' "
                     "ELSE a.parcel_match END",
     "איך נקבעה החלקה: point_in_parcel = הנקודה נופלת בחלקה, govmap_parcel = GovMap "
     "מציין את החלקה"),
    # GovMap's free-text search is the one point source measured to miss: 3% of
    # its answers were 5-50 m out, enough to land in the parcel next door.
    ("MatchConfidence", "CASE WHEN a.parcel_key IS NULL THEN NULL "
                        "WHEN a.parcel_match = 'pip' AND a.point_source = 'govmap' "
                        "THEN 'medium' ELSE 'high' END",
     "ודאות השיוך לחלקה: high, או medium כשהנקודה באה מחיפוש טקסט ב-GovMap"),
    ("PossibleDuplicateOf", "w.twin_key",
     "AddressKey של כתובת אחרת עם אותה חלקה ואותו מספר בית תחת שם רחוב אחר"),
    ("InPostal", "a.in_postal", "מופיעה בקובץ המיקוד"),
    ("InAddressList", "a.in_address_list", "מופיעה ברשימת הכתובות"),
    ("ParcelKey", "a.parcel_key", "מפתח חלקה: גוש-תת גוש-חלקה"),
    ("AddressKey", "a.address_key", "מפתח הכתובת"),
]
COLUMNS = [c for c, _, _ in COLUMN_SPECS]
CAPTIONS = {c: caption for c, _, caption in COLUMN_SPECS}

#: An address here has a street and a house number. The rest of the spine (a
#: street with no number, a number with no street) stays in over_re_addresses.
IS_ADDRESS = "a.street_name IS NOT NULL AND a.house_num > 0"


def _t(name: str) -> str:
    return f'public."{name}"'


def view_sql() -> str:
    cols = ",\n  ".join(f'{expr} AS "{name}"' for name, expr, _ in COLUMN_SPECS)
    return f"""SELECT
  {cols}
FROM {_t(ADDRESSES_TABLE)} a
LEFT JOIN {_t(STREETS_TABLE)} s ON s.street_key = a.street_key
LEFT JOIN {_t('over_settlements')} t ON t.code = a.settlement_code
LEFT JOIN {_t(ZIP_TABLE)} zl ON zl.kind = 'locality' AND zl.area_key = a.settlement_code::text
LEFT JOIN {_t(ZIP_TABLE)} zs ON zs.kind = 'street' AND zs.area_key = a.street_key
LEFT JOIN {_t(TWIN_TABLE)} w ON w.address_key = a.address_key
WHERE {IS_ADDRESS}"""


#: A locality qualifies only when the postal file gives it exactly one ZIP7;
#: read from the file itself, since the spine carries it only on rows that
#: existed when the postal stage ran (GovMap's addresses arrive after it).
#: ``Location Symbol`` is the CBS code, zero-padded in part of the rows.
LOCALITY_ZIPS_SQL = """
SELECT 'locality', ltrim(btrim("Location Symbol"), '0'),
       max(nullif(btrim("ZIP5"), '00000')), max(btrim("ZIP 7"))
FROM {src}
WHERE ltrim(btrim("Location Symbol"), '0') <> ''
  AND btrim("ZIP 7") <> '' AND btrim("ZIP 7") <> '0000000'
GROUP BY ltrim(btrim("Location Symbol"), '0')
HAVING count(DISTINCT btrim("ZIP 7")) = 1
"""

#: ZIP5 only: it is an area code, and only where the whole street shares one.
STREET_ZIPS_SQL = f"""
SELECT 'street', a.street_key, min(a.zip5), NULL
FROM {_t(ADDRESSES_TABLE)} a
WHERE a.street_key IS NOT NULL AND a.zip_level = 'address'
  AND a.zip5 IS NOT NULL AND a.zip5 <> '00000'
GROUP BY a.street_key
HAVING count(DISTINCT a.zip5) = 1
"""

#: The same house number on the same parcel, once from GovMap alone and once
#: from the registers under another street name. A spelling the street index did
#: not close, or a real corner building: marked, never dropped.
TWINS_SQL = f"""
SELECT a.address_key, min(o.address_key)
FROM {_t(ADDRESSES_TABLE)} a
JOIN {_t(ADDRESSES_TABLE)} o
  ON o.parcel_key = a.parcel_key AND o.house_num = a.house_num
 AND coalesce(o.house_suffix, '') = coalesce(a.house_suffix, '')
 AND o.street_key <> a.street_key
WHERE {IS_ADDRESS} AND NOT a.in_postal AND NOT a.in_address_list
  AND (o.in_postal OR o.in_address_list) AND o.street_name IS NOT NULL
GROUP BY a.address_key
"""

_DDL = [
    f"""CREATE TABLE IF NOT EXISTS {_t(ZIP_TABLE)} (
        kind text NOT NULL, area_key text NOT NULL, zip5 text, zip7 text,
        PRIMARY KEY (kind, area_key))""",
    f"""CREATE TABLE IF NOT EXISTS {_t(TWIN_TABLE)} (
        address_key text PRIMARY KEY, twin_key text NOT NULL)""",
]


def _lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


async def ensure_view(conn) -> None:
    """The side tables and the view. Rebuilt only when its SQL changed, so an
    ordinary run takes no lock on it."""
    from app.services.index_mirror import _readonly_role

    for stmt in _DDL:
        await conn.execute(stmt)
    sql = view_sql()
    sig = "sig=" + hashlib.sha256(sql.encode()).hexdigest()[:12]
    comment = await conn.fetchval(
        "SELECT obj_description(to_regclass($1), 'pg_class')", _t(VIEW))
    if sig in (comment or ""):
        return
    role = _readonly_role()
    async with conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock(hashtext($1))", VIEW)
        await conn.execute(f"DROP VIEW IF EXISTS {_t(VIEW)}")
        await conn.execute(f"CREATE VIEW {_t(VIEW)} AS\n{sql}")
        await conn.execute(f"COMMENT ON VIEW {_t(VIEW)} IS {_lit(TITLE + ' · ' + sig)}")
        for name, caption in CAPTIONS.items():
            await conn.execute(
                f'COMMENT ON COLUMN {_t(VIEW)}."{name}" IS {_lit(caption)}')
        if role:
            await conn.execute(f'GRANT SELECT ON {_t(VIEW)} TO "{role}"')


async def refresh_side_tables(conn) -> dict:
    """Recompute the postal areas and the twins from the spine as it is now.

    DELETE, not TRUNCATE: a reader of the view keeps the old rows until the
    commit instead of waiting on a lock."""
    src = '"{}"."{}"'.format(*POSTAL_LOCALITY_SRC)
    async with conn.transaction():
        await conn.execute(f"DELETE FROM {_t(ZIP_TABLE)}")
        for sql in (LOCALITY_ZIPS_SQL.format(src=src), STREET_ZIPS_SQL):
            await conn.execute(
                f"INSERT INTO {_t(ZIP_TABLE)} (kind, area_key, zip5, zip7) {sql}",
                timeout=_TIMEOUT)
        await conn.execute(f"DELETE FROM {_t(TWIN_TABLE)}")
        await conn.execute(
            f"INSERT INTO {_t(TWIN_TABLE)} (address_key, twin_key) {TWINS_SQL}",
            timeout=_TIMEOUT)
    await conn.execute(f"ANALYZE {_t(ZIP_TABLE)}")
    await conn.execute(f"ANALYZE {_t(TWIN_TABLE)}")
    row = await conn.fetchrow(
        f"SELECT (SELECT count(*) FROM {_t(ZIP_TABLE)} WHERE kind = 'locality') AS localities, "
        f"(SELECT count(*) FROM {_t(ZIP_TABLE)} WHERE kind = 'street') AS streets, "
        f"(SELECT count(*) FROM {_t(TWIN_TABLE)}) AS twins")
    return dict(row)


class Counter:
    """The coverage of a file, counted from the rows written into it — so the
    published numbers describe the file and not a query run beside it."""

    def __init__(self) -> None:
        self.counts = dict.fromkeys((
            "rows", "with_point", "parcel_points", "with_parcel", "medium",
            "zip7", "zip7_address", "zip7_locality", "zip5_only",
            "complete", "duplicates"), 0)
        self._i = {c: i for i, c in enumerate(COLUMNS)}

    def add(self, row) -> None:
        def get(name):
            return row[self._i[name]]
        c = self.counts
        point, parcel = get("Lat") is not None, get("ParcelKey") is not None
        zip7, level = get("Zip7"), get("ZipLevel")
        c["rows"] += 1
        c["with_point"] += point
        c["parcel_points"] += get("PointKind") == "parcel"
        c["with_parcel"] += parcel
        c["medium"] += get("MatchConfidence") == "medium"
        c["zip7"] += zip7 is not None
        c["zip7_address"] += zip7 is not None and level == "address"
        c["zip7_locality"] += zip7 is not None and level == "locality"
        c["zip5_only"] += zip7 is None and get("Zip5") is not None
        c["complete"] += point and parcel and zip7 is not None
        c["duplicates"] += get("PossibleDuplicateOf") is not None


async def export_csv(conn, path: str) -> tuple[dict, str]:
    """Stream the view to ``path`` (UTF-8 with BOM, for Excel). Returns the
    counts and the SHA-256 of the content."""
    counter = Counter()
    with open(path, "w", encoding="utf-8-sig", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(COLUMNS)
        async with conn.transaction():
            async for rec in conn.cursor(
                    f'SELECT * FROM {_t(VIEW)} ORDER BY "AddressKey"',
                    prefetch=2000, timeout=_TIMEOUT):
                row = tuple(rec)
                counter.add(row)
                writer.writerow(["" if v is None else v for v in row])
    return counter.counts, await asyncio.to_thread(_sha256, path)


def _sha256(path: str) -> str:
    with open(path, "rb") as fh:
        return hashlib.file_digest(fh, "sha256").hexdigest()


def write_gpkg(csv_path: str, gpkg_path: str) -> int:
    return gpkg_points.from_csv(
        csv_path, gpkg_path, layer="addresses", title=TITLE,
        description="מידע מעובד של גרסאות לעם. רק כתובות שיש להן קואורדינטות.",
        real=("ITM_X", "ITM_Y", "Lat", "Lon"), integer=("HouseNum",))


def note(c: dict) -> str:
    """The coverage in one Hebrew sentence, stored with every version."""
    return (
        f"{c['rows']:,} כתובות עם רחוב ומספר בית. ל-{c['with_parcel']:,} יש גוש וחלקה, "
        f"ל-{c['with_point']:,} יש קואורדינטות (מהן {c['parcel_points']:,} הן מרכז החלקה), "
        f"ול-{c['zip7']:,} יש מיקוד בן 7 ספרות ({c['zip7_locality']:,} מהם מיקוד אחד לכל "
        f"היישוב). ל-{c['zip5_only']:,} נוספות יש רק מיקוד בן 5 ספרות."
    )


async def ensure_dataset(db) -> TrackedDataset:
    ds = (await db.execute(
        select(TrackedDataset).where(TrackedDataset.ckan_name == DATASET_SLUG)
    )).scalar_one_or_none()
    if ds is not None:
        return ds
    ds = TrackedDataset(
        id=_uuid.uuid4(),
        ckan_id=DATASET_SLUG,
        ckan_name=DATASET_SLUG,
        title=TITLE,
        organization=ORGANIZATION,
        source_type="scraper",
        source_url=f"https://www.over.org.il/data?table={VIEW}",
        is_active=True,
        status="active",
        poll_interval=86400,
        storage_mode="full_snapshot",
        field_flags={"has_parcel": True, "has_address": True,
                     "has_locality": True, "has_geometry": True},
        # Built here, so the scrape-task loop must step aside
        # (TrackedDataset.is_externally_pushed).
        scraper_config={"kind": "over_internal", "storage_backend": "r2",
                        "push_mode": "external"},
    )
    db.add(ds)
    await db.flush()
    logger.info("address_extended: created dataset %s (%s)", DATASET_SLUG, ds.id)
    return ds


async def _latest(db, dataset_id) -> VersionIndex | None:
    return (await db.execute(
        select(VersionIndex)
        .where(VersionIndex.tracked_dataset_id == dataset_id)
        .order_by(VersionIndex.version_number.desc()).limit(1)
    )).scalar_one_or_none()


async def has_version() -> bool:
    from app.database import background_session
    async with background_session() as db:
        ds = (await db.execute(
            select(TrackedDataset).where(TrackedDataset.ckan_name == DATASET_SLUG)
        )).scalar_one_or_none()
        return ds is not None and await _latest(db, ds.id) is not None


_running = asyncio.Lock()


async def snapshot(*, force: bool = False) -> dict:
    """Publish a version if the content changed since the last one.

    The export takes minutes, so it holds no app-DB session: one short session
    before it and one after. ``force`` skips the shrink gate, not the "did it
    change" test."""
    if _running.locked():
        return {"published": False, "reason": "already running"}
    async with _running:
        return await _snapshot(force)


async def _snapshot(force: bool) -> dict:
    from app.database import background_session
    from app.services import storage_client as _storage
    from app.services.storage_client import storage_client as _r2

    if not _r2.is_configured():
        return {"published": False, "reason": "R2 is not configured"}
    pool = await append_store.get_pool()
    with tempfile.TemporaryDirectory(prefix="over_address_gazetteer_") as tmp:
        csv_path = os.path.join(tmp, "addresses.csv")
        gpkg_path = os.path.join(tmp, "addresses.gpkg")
        async with pool.acquire() as conn:
            await ensure_view(conn)
            side = await refresh_side_tables(conn)
            counts, sha = await export_csv(conn, csv_path)

        async with background_session() as db:
            ds = await ensure_dataset(db)
            latest = await _latest(db, ds.id)
            previous = dict((latest.change_summary or {}) if latest else {})
            next_version = latest.version_number + 1 if latest else 1
            ds_id = ds.id
            if previous.get("sha256") == sha:
                ds.last_polled_at = datetime.now(timezone.utc)
                ds.last_error = None
                await db.commit()
                return {"published": False, "reason": "unchanged", "counts": counts}
            # The spine passes through states that look finished and are not
            # (see address_dataset); the same gate reads the same two counts.
            why = None if force else address_dataset.gate(
                counts, previous.get("counts") or {})
            if why:
                res = await address_dataset._record_refusal(db, ds, why, counts)
                await db.commit()
                return res
            await db.commit()

        points = await asyncio.to_thread(write_gpkg, csv_path, gpkg_path)
        csv_key = _storage.build_key(str(ds_id), next_version, "address-gazetteer.csv")
        gpkg_key = _storage.build_key(str(ds_id), next_version, "address-gazetteer.gpkg")
        await _r2.upload_object(csv_key, file_path=csv_path,
                                content_type="text/csv; charset=utf-8")
        await _r2.upload_object(gpkg_key, file_path=gpkg_path,
                                content_type="application/geopackage+sqlite3")
        sizes = {"csv": os.path.getsize(csv_path), "gpkg": os.path.getsize(gpkg_path)}

    csv_id = f"{DATASET_SLUG}-csv"
    now = datetime.now(timezone.utc)
    date = address_dataset._he_date()
    async with background_session() as db:
        ds = await ensure_dataset(db)
        db.add(VersionIndex(
            id=_uuid.uuid4(),
            tracked_dataset_id=ds.id,
            version_number=next_version,
            metadata_modified=now.strftime("%Y-%m-%dT%H:%M:%SZ"),
            resource_mappings={
                csv_id: _storage.mark(csv_key),
                "_gpkg": [_storage.mark(gpkg_key)],
                "_names": {csv_id: f"גזטיר כתובות מורחב (CSV), {date}",
                           "_gpkg": f"גזטיר כתובות מורחב, כתובות עם קואורדינטות (GPKG), {date}"},
            },
            source="internal",
            change_summary={
                "type": "over_internal", "processed": True, "sha256": sha,
                "counts": counts, "total_rows": counts["rows"], "points": points,
                "bytes": sizes, "side_tables": side, "note": note(counts),
            },
        ))
        ds.last_polled_at = now
        ds.last_error = None
        ds.import_warning = None
        ds.import_warning_at = None
        ds.scraper_config = {k: v for k, v in (ds.scraper_config or {}).items()
                             if k not in ("refusal_streak", "last_refusal")}
        await db.commit()
    logger.info("address_extended: published v%d (%s)", next_version, counts)
    return {"published": True, "version": next_version, "counts": counts}
