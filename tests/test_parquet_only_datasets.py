"""A ``parquet_only`` dataset never gets a row in SQL, on any path.

The user's condition for the large layers of the Jerusalem GIS (2026-12-28):
collect them, but keep them as Parquet and not in SQL. The source is
``neon_eligible`` and its 137 smaller layers do go to SQL, so every place that
opts a dataset in to a row table has to honour the flag its url_pattern stamps.
"""
import asyncio
import inspect
import os
import sys
import types
import uuid

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
os.environ.setdefault("JWT_SECRET_KEY", "test")

import pytest  # noqa: E402
from fastapi import FastAPI  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from slowapi.errors import RateLimitExceeded  # noqa: E402
from sqlalchemy import delete, select  # noqa: E402
from sqlalchemy.dialects import postgresql  # noqa: E402
from sqlalchemy.ext.asyncio import (  # noqa: E402
    AsyncSession, async_sessionmaker, create_async_engine,
)

from app.api import datasets as datasets_api, worker as worker_api  # noqa: E402
from app.api.admin import router as admin_router  # noqa: E402
from app.api.datasets import (  # noqa: E402
    _apply_registry_match, dataset_is_neon_eligible, storage_target_of,
)
from app.auth.dependencies import get_admin_user  # noqa: E402
from app.config import settings  # noqa: E402
from app.database import Base, get_db  # noqa: E402
from app.models.scrape_task import ScrapeTask  # noqa: E402
from app.models.source_registry import SourceRegistry  # noqa: E402
from app.models.tracked_dataset import TrackedDataset  # noqa: E402
from app.models.user import User  # noqa: E402
from app.models.version_index import VersionIndex  # noqa: E402
from app.rate_limit import limiter, rate_limit_exceeded_handler  # noqa: E402
from app.services import (  # noqa: E402
    append_store, index_mirror, nadlan_layer_links, r2_backfill,
    source_registry as sr, storage_client as storage,
)

_RX = r"^https?://gis\.example\.org/MapServer/(?P<layer>{})$"


def _url(n):
    return f"https://gis.example.org/MapServer/{n}"


MANIFEST = {
    "manifest_version": 1, "id": "toygis", "label_he": "שכבות", "label_en": "GIS",
    "site_url": "https://gis.example.org/",
    "badge": {"bg": "#e0f2fe", "fg": "#075985", "accent": "#0ea5e9"},
    "neon_eligible": True,
    "url_patterns": [
        {"regex": _RX.format("1|2"), "page_type": "toygis_layer",
         "title_he": "שכבה {layer}", "config": {"layer": "{layer}"},
         "companions": [_url(1), _url(2)]},
        {"regex": _RX.format("7|8"), "page_type": "toygis_layer",
         "title_he": "שכבה {layer}",
         "config": {"layer": "{layer}", "parquet_only": True},
         "companions": [_url(7), _url(8)]},
    ],
}
SMALL, LARGE = _url(1), _url(7)
ID = uuid.uuid4()
# The worst case: every opt-in there is, next to the flag.
FORCED = {"kind": "toygis", "layer": "7", "parquet_only": True,
          "archive_neon": True}


def _match(url, manifest=MANIFEST):
    return sr.match_manifests(url, [sr.validate_manifest(manifest)])


def _ds(cfg, **kw):
    return TrackedDataset(**{**dict(
        id=ID, ckan_id="toygis-7", ckan_name="toygis-7", title="שכבה 7",
        source_type="scraper", source_url=LARGE, scraper_config=cfg,
        poll_interval=86400, status="active", is_active=True), **kw})


@pytest.fixture
def sql_writes(monkeypatch):
    """Every append_store function that writes, replaced by a recorder."""
    calls = []
    for name in ("ensure_table", "append_rows", "begin_pass", "fill_geometry"):
        async def _spy(*a, _name=name, **k):
            calls.append(_name)
        monkeypatch.setattr(append_store, name, _spy)
    monkeypatch.setattr(append_store, "is_configured", lambda: True)
    return calls


@pytest.fixture
def stack(monkeypatch):
    monkeypatch.setattr(settings, "odata_api_key", "")
    monkeypatch.setattr(settings, "storage_backend", "r2")
    monkeypatch.setattr(settings, "worker_api_key", "workerkey")
    monkeypatch.setattr(storage.storage_client, "is_configured", lambda: True)
    sr.invalidate_cache()
    engine = create_async_engine("sqlite+aiosqlite://")
    Session = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    async def setup():
        async with engine.begin() as conn:
            for t in Base.metadata.sorted_tables:
                if t.schema:
                    continue
                try:
                    await conn.run_sync(lambda c, t=t: t.create(c))
                except Exception:  # noqa: BLE001 — a Postgres-only table
                    pass
        async with Session() as db:
            db.add(SourceRegistry(id="toygis", manifest=MANIFEST,
                                  manifest_hash="x" * 8, enabled=True))
            await db.commit()

    asyncio.run(setup())

    async def _db():
        async with Session() as db:
            yield db

    app = FastAPI()
    app.state.limiter = limiter
    app.add_exception_handler(RateLimitExceeded, rate_limit_exceeded_handler)
    for r in (admin_router, worker_api.router):
        app.include_router(r)
    app.dependency_overrides[get_db] = _db
    app.dependency_overrides[get_admin_user] = lambda: User(
        id=uuid.uuid4(), email="admin@test", is_admin=True)
    limiter.reset()
    # The first poll approval starts in the background needs a real database.
    yield TestClient(app, raise_server_exceptions=False), Session
    sr.invalidate_cache()


def _add(Session, ds):
    async def go():
        async with Session() as db:
            db.add(ds)
            await db.commit()
    asyncio.run(go())


def _run_task(Session):
    """One running task: the "one active per dataset" index is partial in
    Postgres and covers every status here, so the last one makes room."""
    async def go():
        async with Session() as db:
            await db.execute(delete(ScrapeTask))
            db.add(ScrapeTask(tracked_dataset_id=ID, status="running"))
            await db.commit()
    asyncio.run(go())


def _load(Session, model=TrackedDataset):
    async def go():
        async with Session() as db:
            return (await db.execute(select(model))).scalars().all()
    return asyncio.run(go())


# ── the rule itself ─────────────────────────────────────────────────────────

@pytest.mark.parametrize("cfg", [
    FORCED, {**FORCED, "storage_backend": "neon"}, {**FORCED, "parquet_only": "true"},
])
def test_the_flag_beats_every_opt_in(cfg):
    ds = _ds(cfg)
    assert storage.dataset_archives_neon(ds) is False
    assert dataset_is_neon_eligible(ds) is False


@pytest.mark.parametrize("cfg", [None, {}, {"parquet_only": False},
                                 {"parquet_only": "false"}])
def test_without_the_flag_nothing_changes(cfg):
    assert not storage.is_parquet_only(cfg)
    assert storage.dataset_archives_neon(_ds({**(cfg or {}), "archive_neon": True}))


# ── creation ────────────────────────────────────────────────────────────────

def test_creation_by_an_admin(monkeypatch):
    monkeypatch.setattr(settings, "storage_backend", "r2")
    large = _apply_registry_match(_match(LARGE), {"archive_neon": True})
    assert large["parquet_only"] is True and "archive_neon" not in large
    assert storage_target_of(large) == "r2"
    small = _apply_registry_match(_match(SMALL), {})
    assert small["archive_neon"] is True and "parquet_only" not in small


@pytest.mark.parametrize("pasted,neon", [(LARGE, False), (SMALL, True)])
def test_companions(stack, pasted, neon):
    _, Session = stack

    async def go():
        async with Session() as db:
            await datasets_api._create_companion_requests(db, _match(pasted))
            await db.commit()
    asyncio.run(go())
    rows = _load(Session)
    assert rows
    for ds in rows:
        assert bool(ds.scraper_config.get("archive_neon")) is neon
        assert storage.is_parquet_only(ds.scraper_config) is not neon


def test_every_creation_path_uses_the_one_rule():
    """No path reads the manifest's neon_eligible by itself: that is how the
    flag would be missed on one of them."""
    src = inspect.getsource(datasets_api)
    rule = inspect.getsource(datasets_api._apply_neon_opt_in)
    assert "neon_eligible" in rule
    rest = src.replace(rule, "")
    assert "manifest.neon_eligible" not in rest
    assert 'manifest, "neon_eligible"' not in rest
    assert rest.count("_apply_neon_opt_in(") == 4


# ── approval ────────────────────────────────────────────────────────────────

def test_approval_defaults_to_files_and_refuses_sql(stack):
    client, Session = stack
    _add(Session, _ds(dict(FORCED), status="pending"))
    for plan in ("r2+neon", "neon"):
        r = client.post(f"/api/admin/approve/{ID}", json={"storage_target": plan})
        assert 400 <= r.status_code < 500, (plan, r.status_code, r.text)
    r = client.post(f"/api/admin/approve/{ID}")
    assert r.status_code == 200, r.text
    [ds] = _load(Session)
    assert ds.status == "active"
    assert storage_target_of(ds.scraper_config) == "r2"
    assert ds.scraper_config["parquet_only"] is True


def test_the_admin_list_shows_the_same_plan(stack):
    from app.api.admin import _storage_target_expr
    _, Session = stack
    _add(Session, _ds(dict(FORCED)))

    async def go():
        async with Session() as db:
            return (await db.execute(select(_storage_target_expr()))).scalar_one()
    assert asyncio.run(go()) == storage_target_of(FORCED) == "r2"


# ── push, twice: the first version and a re-poll ────────────────────────────

def test_push_publishes_the_file_and_writes_no_row(stack, sql_writes):
    client, Session = stack
    _add(Session, _ds(dict(FORCED)))
    for v in (1, 2):
        _run_task(Session)
        r = client.post("/api/worker/push-version", json={
            "tracked_dataset_id": str(ID),
            "metadata_modified": f"2026-12-2{v}T00:00:00",
            "resources": [{"name": "נתוני הסורק", "format": "Parquet",
                           "row_count": 5, "records": [], "fields": []}],
            "parquet_resource_ids": [f"r2:datasets/toygis-7/v{v}/layer.parquet"],
            "scraper_config_patch": {"content_sha256": f"s{v}"},
        }, headers={"Authorization": "Bearer workerkey"})
        assert r.status_code == 200, r.text
    versions = _load(Session, VersionIndex)
    assert len(versions) == 2
    for v in versions:
        assert v.resource_mappings["_parquet"][0].endswith("layer.parquet")
        assert not any("append_table" in k for k in v.resource_mappings)
    assert sql_writes == []
    [ds] = _load(Session)
    assert ds.scraper_config["content_sha256"] == "s2"
    assert storage.is_parquet_only(ds.scraper_config)


# ── everything that reads archived files back into SQL ──────────────────────

def test_the_idx_mirror_skips_it():
    row = types.SimpleNamespace(source_type="scraper", status="active",
                                kind="toygis", archive_neon=None)
    assert index_mirror.dataset_is_index_mirror_eligible(row)
    row.parquet_only = "true"
    assert not index_mirror.dataset_is_index_mirror_eligible(row)


def test_the_idx_mirror_queries_carry_the_flag(monkeypatch):
    """The rows it judges are column tuples: a flag that is not selected reads
    as "not set"."""
    monkeypatch.setattr(append_store, "is_configured", lambda: True)
    seen = []

    class _DB:
        async def execute(self, q, *a, **k):
            seen.append(str(q.compile(dialect=postgresql.dialect())))
            raise RuntimeError("stop")

    for fn in (index_mirror.pending, index_mirror.purge_ineligible):
        with pytest.raises(RuntimeError):
            asyncio.run(fn(_DB()))
    assert len(seen) == 2 and all("AS parquet_only" in s for s in seen)


def test_seeding_from_the_archive_is_refused(stack, sql_writes):
    _, Session = stack
    _add(Session, _ds(dict(FORCED)))

    async def go():
        async with Session() as db:
            return await r2_backfill.seed_neon_from_versions(db, ID, apply=True)
    assert "parquet_only" in asyncio.run(go())["error"]
    assert sql_writes == []


def test_the_parcel_links_do_not_copy_its_features(stack, monkeypatch):
    _, Session = stack
    _add(Session, _ds(dict(FORCED)))
    monkeypatch.setattr("app.database.async_session", Session)

    async def _boom(*a, **k):
        raise AssertionError("reached the build")
    monkeypatch.setattr(nadlan_layer_links, "ensure_tables", _boom)
    out = asyncio.run(nadlan_layer_links._build(str(ID), radius_m=50, force=True))
    assert out["status"] == "parquet_only"
