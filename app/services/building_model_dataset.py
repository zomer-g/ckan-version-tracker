"""The building models as a processed dataset of their own, with versions and files.

``public.over_building_models`` (alembic 097) is the live table: a model is in it the moment it
is uploaded. This publishes the same rows as a dataset in the catalog, a CSV and a GeoPackage of
the outlines, as a new version whenever the content changed since the last one (looked at nightly).
Same shape as the address gazetteer (address_extended.py).

The files leave out ``model``, the whole model as JSON: ``geojson_url`` leads to it.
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

from sqlalchemy import select, text

from app.models.tracked_dataset import TrackedDataset
from app.models.version_index import VersionIndex
from app.services import address_dataset, building_model_views, gpkg_points

logger = logging.getLogger(__name__)

DATASET_SLUG = "over-building-models"
VIEW = "over_building_models"
TITLE = "מודלים תלת-ממדיים של בניינים: גובה, קומות, גוש וחלקה, תוכנית ומתאר (מידע מעובד)"
ORGANIZATION = "גרסאות לעם"
COLUMNS = [c for c in building_model_views.VIEWS[VIEW][1] if c != "model"]
#: Outlines and parcels are filled in the background after an upload. A file is not published
#: while more than this share of the outlines is still on its way.
MIN_OUTLINES = 0.98
#: Models are added and corrected; a tenth of them gone at once is a fault to look at.
MIN_ROWS = 0.9
_REAL = ("lng", "lat", "zero_above_sea_m", "height_m", "area_m2", "top_above_sea_m",
         "location_accuracy_m")
_INTEGER = ("floors", "parts", "parcels", "plans")


def _cell(v) -> str:
    if v is None:
        return ""
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (list, tuple)):
        return "; ".join(map(str, v))
    if isinstance(v, datetime):
        return v.isoformat(timespec="seconds")
    return str(v)


async def read_rows() -> list[tuple]:
    """The table without the models themselves: some 5 MB for 3,000 models."""
    from app.database import background_session
    cols = ", ".join(f'"{c}"' for c in COLUMNS)
    async with background_session() as db:
        return [tuple(r) for r in (await db.execute(
            text(f"SELECT {cols} FROM public.{VIEW} ORDER BY model_id"))).all()]


def write_csv(rows: list[tuple], path: str) -> tuple[dict, str]:
    """UTF-8 with BOM, for Excel. Returns the coverage and the SHA-256 of the file."""
    with open(path, "w", encoding="utf-8-sig", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(COLUMNS)
        writer.writerows([_cell(v) for v in row] for row in rows)
    at = {c: i for i, c in enumerate(COLUMNS)}

    def filled(name):
        return sum(1 for r in rows if r[at[name]] not in (None, ""))
    counts = {"rows": len(rows), "with_outline": filled("geometry_wkt"),
              "with_height": filled("height_m"), "with_parcel": filled("gush"),
              "with_plan": filled("plan_url"), "with_use": filled("use_names"),
              "zero_estimated": sum(1 for r in rows if r[at["zero_estimated"]]),
              "places": len({r[at["place_name"]] for r in rows} - {None})}
    with open(path, "rb") as fh:
        return counts, hashlib.file_digest(fh, "sha256").hexdigest()


def write_gpkg(csv_path: str, gpkg_path: str) -> int:
    return gpkg_points.from_csv(
        csv_path, gpkg_path, layer="building_models", title=TITLE, wkt="geometry_wkt",
        description="מידע מעובד של גרסאות לעם. מתארי הבניינים, לפי התוכניות.",
        real=_REAL, integer=_INTEGER)


def gate(counts: dict, previous: dict) -> str | None:
    """Why this version must not be published, or None."""
    rows = counts["rows"]
    if not rows:
        return "אין מודלים בטבלה"
    if counts["with_outline"] < rows * MIN_OUTLINES:
        return f"רק ל-{counts['with_outline']:,} מתוך {rows:,} מודלים כבר יש מתאר"
    if rows < (previous.get("rows") or 0) * MIN_ROWS:
        return f"בטבלה {rows:,} מודלים, לעומת {previous['rows']:,} בגרסה הקודמת"
    return None


def note(c: dict) -> str:
    """The coverage in one Hebrew sentence, stored with every version."""
    return (f"{c['rows']:,} מודלים של בניינים ב-{c['places']:,} יישובים. ל-{c['with_plan']:,} מצורף קובץ "
            f"התוכנית, ל-{c['with_parcel']:,} יש גוש וחלקה ול-{c['with_height']:,} יש גובה.")


async def ensure_dataset(db) -> TrackedDataset:
    ds = (await db.execute(
        select(TrackedDataset).where(TrackedDataset.ckan_name == DATASET_SLUG))).scalar_one_or_none()
    if ds is not None:
        return ds
    ds = TrackedDataset(
        id=_uuid.uuid4(), ckan_id=DATASET_SLUG, ckan_name=DATASET_SLUG, title=TITLE,
        organization=ORGANIZATION, source_type="scraper",
        source_url=f"https://www.over.org.il/data?table={VIEW}",
        is_active=True, status="active", poll_interval=86400, storage_mode="full_snapshot",
        field_flags={"has_parcel": True, "has_locality": True, "has_geometry": True},
        # Built here: the scrape-task loop steps aside (TrackedDataset.is_externally_pushed).
        scraper_config={"kind": "over_internal", "storage_backend": "r2", "push_mode": "external"})
    db.add(ds)
    await db.flush()
    logger.info("building models: created dataset %s (%s)", DATASET_SLUG, ds.id)
    return ds


async def _latest(db, dataset_id) -> VersionIndex | None:
    return (await db.execute(
        select(VersionIndex).where(VersionIndex.tracked_dataset_id == dataset_id)
        .order_by(VersionIndex.version_number.desc()).limit(1))).scalar_one_or_none()


async def has_version() -> bool:
    from app.database import background_session
    async with background_session() as db:
        ds = (await db.execute(
            select(TrackedDataset).where(TrackedDataset.ckan_name == DATASET_SLUG))).scalar_one_or_none()
        return ds is not None and await _latest(db, ds.id) is not None


_running = asyncio.Lock()


async def snapshot(*, force: bool = False) -> dict:
    """Publish a version if the content changed. ``force`` skips the gate, not that test."""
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
    rows = await read_rows()
    with tempfile.TemporaryDirectory(prefix="over_building_models_") as tmp:
        csv_path, gpkg_path = os.path.join(tmp, "models.csv"), os.path.join(tmp, "models.gpkg")
        counts, sha = await asyncio.to_thread(write_csv, rows, csv_path)
        del rows
        async with background_session() as db:
            ds = await ensure_dataset(db)
            latest = await _latest(db, ds.id)
            previous = dict((latest.change_summary or {}) if latest else {})
            version = latest.version_number + 1 if latest else 1
            ds_id = ds.id
            if previous.get("sha256") == sha:
                ds.last_polled_at = datetime.now(timezone.utc)
                ds.last_error = None
                await db.commit()
                return {"published": False, "reason": "unchanged", "counts": counts}
            why = None if force else gate(counts, previous.get("counts") or {})
            if why:
                res = await address_dataset._record_refusal(db, ds, why, counts)
                await db.commit()
                return res
            await db.commit()

        shapes = await asyncio.to_thread(write_gpkg, csv_path, gpkg_path)
        csv_key = _storage.build_key(str(ds_id), version, "building-models.csv")
        gpkg_key = _storage.build_key(str(ds_id), version, "building-models.gpkg")
        await _r2.upload_object(csv_key, file_path=csv_path, content_type="text/csv; charset=utf-8")
        await _r2.upload_object(gpkg_key, file_path=gpkg_path,
                                content_type="application/geopackage+sqlite3")
        sizes = {"csv": os.path.getsize(csv_path), "gpkg": os.path.getsize(gpkg_path)}

    csv_id, now, date = f"{DATASET_SLUG}-csv", datetime.now(timezone.utc), address_dataset._he_date()
    async with background_session() as db:
        ds = await ensure_dataset(db)
        db.add(VersionIndex(
            id=_uuid.uuid4(), tracked_dataset_id=ds.id, version_number=version,
            metadata_modified=now.strftime("%Y-%m-%dT%H:%M:%SZ"),
            resource_mappings={
                csv_id: _storage.mark(csv_key), "_gpkg": [_storage.mark(gpkg_key)],
                "_names": {csv_id: f"מודלים של בניינים (CSV), {date}",
                           "_gpkg": f"מתארי הבניינים לתוכנות מיפוי (GPKG), {date}"}},
            source="internal",
            change_summary={"type": "over_internal", "processed": True, "sha256": sha, "counts": counts,
                            "total_rows": counts["rows"], "shapes": shapes, "bytes": sizes,
                            "note": note(counts)}))
        ds.last_polled_at = now
        ds.last_error = ds.import_warning = ds.import_warning_at = None
        ds.scraper_config = {k: v for k, v in (ds.scraper_config or {}).items()
                             if k not in ("refusal_streak", "last_refusal")}
        await db.commit()
    logger.info("building models: published dataset v%d (%s)", version, counts)
    return {"published": True, "version": version, "counts": counts}
