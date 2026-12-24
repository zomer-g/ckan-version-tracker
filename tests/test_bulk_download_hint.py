"""Row answers point at the whole file (``bulk_download``, ``Link``, /llms.txt).

Agents that want a whole dataset page through /api/append/{id}/rows because
the JSON API is what they find first. Every version is already one file in the
bucket, so every row answer says so, and so does /llms.txt.
"""
import asyncio
import os
import sys
import uuid
from datetime import datetime, timezone

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
os.environ.setdefault("JWT_SECRET_KEY", "test")

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine  # noqa: E402

from app.api import seo  # noqa: E402
from app.mcp import server as mcp  # noqa: E402
from app.models.tracked_dataset import TrackedDataset  # noqa: E402
from app.models.version_index import VersionIndex  # noqa: E402
from app.services import bulk_hint  # noqa: E402
from app.services.storage_client import storage_client  # noqa: E402

AT = datetime(2026, 12, 20, 3, 10, tzinfo=timezone.utc)
BASE = "https://www.over.org.il"


def _ds():
    return TrackedDataset(id=uuid.uuid4(), ckan_id="x", ckan_name="x", title="תחנות",
                          source_type="scraper", poll_interval=86400, is_active=True,
                          status="active", storage_mode="full_snapshot", source_url="u")


async def _db_with(ds, versions):
    engine = create_async_engine("sqlite+aiosqlite://")
    async with engine.begin() as conn:
        for t in (TrackedDataset.__table__, VersionIndex.__table__):
            await conn.run_sync(lambda c, t=t: t.create(c))
    S = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    async with S() as db:
        db.add(ds)
        for v in versions:
            db.add(v)
        await db.commit()
    return S


def _v(ds, n, mappings):
    return VersionIndex(id=uuid.uuid4(), tracked_dataset_id=ds.id, version_number=n,
                        metadata_modified="m", detected_at=AT, resource_mappings=mappings)


def test_hint_lists_the_latest_versions_files_and_skips_symbology():
    ds = _ds()

    async def go():
        S = await _db_with(ds, [
            _v(ds, 1, {"main": "r2:datasets/a/v1/old.csv"}),
            _v(ds, 2, {"main": "r2:datasets/a/v2/new.csv",
                       "_geojson": ["r2:datasets/a/v2/l.geojson.gz"],
                       "_symbology": ["r2:datasets/a/v2/sym.zip"],
                       "_hashes": {"main": "abc"}}),
        ])
        async with S() as db:
            return await bulk_hint.bulk_download_hint(ds, db, BASE + "/")

    h = asyncio.run(go())
    assert h["latest_version"] == 2
    assert h["latest_version_detected_at"].startswith("2026-12-20")
    names = [f["name"] for f in h["files"]]
    assert names == ["main", "_geojson"]
    assert h["files"][0]["download_url"] == storage_client.public_url("r2:datasets/a/v2/new.csv")
    assert h["files"][1]["format"] == "GeoJSON"
    assert h["csv_export"] == f"{BASE}/api/append/{ds.id}/download.csv?current=true"
    assert h["versions_url"] == f"{BASE}/api/v1/datasets/{ds.id}/versions"
    assert h["page_url"] == f"{BASE}/versions/{ds.id}"
    assert "Do not page" in h["advice"] and "אל תעבור" in h["advice_he"]


def test_hint_without_versions_still_points_at_the_csv_export():
    ds = _ds()

    async def go():
        S = await _db_with(ds, [])
        async with S() as db:
            return await bulk_hint.bulk_download_hint(ds, db, BASE)

    h = asyncio.run(go())
    assert h["files"] == [] and h["latest_version"] is None
    assert h["csv_export"].endswith("/download.csv?current=true")
    link = bulk_hint.link_header(h)
    assert 'type="text/csv"' in link and 'rel="version-history"' in link


def test_hint_never_breaks_the_answer():
    class Broken:
        async def execute(self, *a, **k):
            raise RuntimeError("db gone")

    assert asyncio.run(bulk_hint.bulk_download_hint(_ds(), Broken(), BASE)) is None
    assert bulk_hint.link_header(None) is None


def test_link_header_names_the_first_file():
    h = {"files": [{"download_url": "https://r2/x.csv"}],
         "csv_export": "https://o/e.csv", "versions_url": "https://o/v"}
    link = bulk_hint.link_header(h)
    assert link.startswith('<https://r2/x.csv>; rel="alternate"')


def test_mcp_tells_agents_to_download_the_file():
    rows_tool = next(t for t in mcp.TOOLS if t["name"] == "query_dataset_rows")
    assert "bulk_download" in rows_tool["description"]
    assert "bulk_download" in mcp.SERVER_INSTRUCTIONS


def test_llms_txt_leads_with_the_file():
    res = asyncio.run(seo.llms_txt())
    body = res.body.decode("utf-8")
    assert res.media_type.startswith("text/plain")
    assert "DO NOT page" in body
    assert "/versions/latest" in body and "download.csv?current=true" in body
    assert "{id}" in body  # the f-string kept the literal placeholder
