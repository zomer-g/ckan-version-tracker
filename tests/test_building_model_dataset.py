"""The building models as a dataset with versions: its files, and when a version is published."""
import os

os.environ.setdefault("JWT_SECRET_KEY", "test")

import asyncio  # noqa: E402
import contextlib  # noqa: E402
import csv  # noqa: E402
import pathlib  # noqa: E402
import sqlite3  # noqa: E402
import struct  # noqa: E402
from datetime import datetime, timezone  # noqa: E402

import pytest  # noqa: E402
from sqlalchemy import select  # noqa: E402
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine  # noqa: E402

from app.database import Base  # noqa: E402
from app.models.organization import Organization  # noqa: E402
from app.models.tag import Tag, dataset_tags  # noqa: E402
from app.models.tracked_dataset import TrackedDataset  # noqa: E402
from app.models.user import User  # noqa: E402
from app.models.version_index import VersionIndex  # noqa: E402
from app.services import building_model_dataset as D  # noqa: E402

HOLE = ("MULTIPOLYGON(((34.8 32.1,34.81 32.1,34.81 32.11,34.8 32.11,34.8 32.1),"
        "(34.802 32.102,34.804 32.102,34.804 32.104,34.802 32.102)),"
        "((34.9 32,34.91 32,34.91 32.01,34.9 32)))")


def row(mid, **kw):
    base = {"model_id": mid, "name": "בית, ספר", "place_name": "חיפה", "height_m": 9.5, "floors": 3,
            "uses": ["school", "public"], "has_basement": False, "zero_estimated": True,
            "updated_at": datetime(2026, 12, 30, tzinfo=timezone.utc), "geometry_wkt": HOLE,
            "lng": 34.8, "lat": 32.1, **kw}
    return tuple(base.get(c) for c in D.COLUMNS)


def read_wkb(b):
    """A little-endian WKB multipolygon as polygons of rings of points."""
    pos = 0

    def take(fmt):
        nonlocal pos
        out = struct.unpack_from("<" + fmt, b, pos)
        pos += struct.calcsize("<" + fmt)
        return out
    order, kind, n = take("BII")
    assert (order, kind) == (1, 6)
    polygons = []
    for _ in range(n):
        assert take("BI") == (1, 3)
        polygons.append([[take("2d") for _ in range(take("I")[0])] for _ in range(take("I")[0])])
    assert pos == len(b)
    return polygons


def test_the_files_carry_every_column_but_the_model_itself(tmp_path):
    rows = [row("a", gush=100, plan_url="u"), row("b", geometry_wkt=None, place_name=None)]
    out, gpkg = str(tmp_path / "m.csv"), str(tmp_path / "m.gpkg")
    counts, sha = D.write_csv(rows, out)
    assert "model" not in D.COLUMNS and {"model_id", "geometry_wkt", "geojson_url"} <= set(D.COLUMNS)
    with open(out, encoding="utf-8-sig", newline="") as fh:
        got = list(csv.DictReader(fh))
    assert (got[0]["uses"], got[0]["has_basement"], got[0]["name"]) == ("school; public", "false", "בית, ספר")
    assert got[1]["geometry_wkt"] == "" and got[0]["updated_at"].startswith("2026-12-30T00:00:00")
    assert counts == {"rows": 2, "with_outline": 1, "with_height": 2, "with_parcel": 1, "with_plan": 1,
                      "with_use": 0, "zero_estimated": 2, "places": 1}
    assert D.write_csv(rows, out)[1] == sha
    assert D.write_gpkg(out, gpkg) == 1
    with contextlib.closing(sqlite3.connect(gpkg)) as db:
        blob, floors, height = db.execute("SELECT geom, floors, height_m FROM building_models").fetchone()
        assert (floors, height) == (3, 9.5)
        assert blob[:2] == b"GP" and read_wkb(blob[8:]) == [
            [[(34.8, 32.1), (34.81, 32.1), (34.81, 32.11), (34.8, 32.11), (34.8, 32.1)],
             [(34.802, 32.102), (34.804, 32.102), (34.804, 32.104), (34.802, 32.102)]],
            [[(34.9, 32.0), (34.91, 32.0), (34.91, 32.01), (34.9, 32.0)]]]
        assert db.execute("SELECT min_x, min_y, max_x, max_y FROM gpkg_contents").fetchone() == (
            34.8, 32.0, 34.91, 32.11)
        assert db.execute("SELECT geometry_type_name FROM gpkg_geometry_columns").fetchone() == ("MULTIPOLYGON",)


@pytest.fixture()
def publish(monkeypatch):
    """snapshot() against an in-memory app DB and a fake store, once for each list of rows."""
    engine = create_async_engine("sqlite+aiosqlite://")
    session = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    uploads, now = [], []

    async def upload(key, *, file_path, content_type):
        assert os.path.getsize(file_path) > 0
        uploads.append(key)

    async def read():
        return list(now)

    from app.services.storage_client import storage_client
    monkeypatch.setattr("app.database.background_session", session)
    monkeypatch.setattr(D, "read_rows", read)
    monkeypatch.setattr(storage_client, "is_configured", lambda: True)
    monkeypatch.setattr(storage_client, "upload_object", upload)

    async def run(*steps):
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all, tables=[
                Organization.__table__, User.__table__, TrackedDataset.__table__, Tag.__table__,
                dataset_tags, VersionIndex.__table__])
        assert not await D.has_version()
        out = []
        for rows, force in steps:
            now[:] = rows
            out.append(await D.snapshot(force=force))
        async with session() as db:
            ds = (await db.execute(select(TrackedDataset))).scalar_one()
            versions = (await db.execute(select(VersionIndex))).scalars().all()
        await engine.dispose()
        return out, ds, versions, uploads

    return lambda *steps: asyncio.run(run(*steps))


MANY = [row(f"m{i}") for i in range(20)]


def test_a_new_model_makes_a_new_version_and_no_change_makes_none(publish):
    out, ds, versions, uploads = publish((MANY, False), (MANY, False), ([*MANY, row("new")], False))
    assert [r["published"] for r in out] == [True, False, True] and out[1]["reason"] == "unchanged"
    assert [v.change_summary["total_rows"] for v in versions] == [20, 21]
    assert [k.rsplit(".", 1)[1] for k in uploads] == ["csv", "gpkg"] * 2
    assert ds.is_externally_pushed and ds.organization == "גרסאות לעם" and "מידע מעובד" in ds.title
    assert set(versions[0].resource_mappings) == {"over-building-models-csv", "_gpkg", "_names"}


def test_outlines_on_their_way_and_models_gone_hold_a_version_back(publish):
    waiting = [*MANY[:18], row("x", geometry_wkt=None), row("y", geometry_wkt=None)]
    out, ds, versions, _ = publish((waiting, False), (MANY, False), (MANY[:10], False), (MANY[:10], True))
    assert [r["published"] for r in out] == [False, True, False, True]
    assert len(versions) == 2 and ds.last_error is None and "refusal_streak" not in ds.scraper_config


def test_the_site_marks_it_as_processed():
    src = pathlib.Path(__file__).parents[1] / "frontend" / "src"
    assert f'ckan_id === "{D.DATASET_SLUG}"' in (src / "utils" / "sourceBadge.ts").read_text(encoding="utf8")
    page = (src / "pages" / "VersionsPage.tsx").read_text(encoding="utf8")
    assert "<BuildingModelsNotice" in page and "<ProcessedChip" in page
