"""The home search through the API: Hebrew-aware matching, relevance order, and
the site's results kept apart from data.gov.il's.

GET /api/home/datasets?q= is the site's own list (shown first on the home
page); GET /api/ckan/search is data.gov.il's (shown below it, as datasets one
can ask OVER to track). These pin that "חלקות" finds "חלקה" and the reverse,
that the most relevant dataset is first (not the newest, not the pinned one),
that a file name is searchable, and that data.gov.il results OVER already
tracks are flagged so the page lists them only once — with the site's.

In-memory SQLite (conftest maps JSONB → JSON), a bare FastAPI app with the two
routers, data.gov.il faked at ckan_client.package_search.
"""
import asyncio
import json
import os
import sys
import uuid
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

os.environ.setdefault("JWT_SECRET_KEY", "test")

import pytest  # noqa: E402
from fastapi import FastAPI  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from slowapi import _rate_limit_exceeded_handler  # noqa: E402
from slowapi.errors import RateLimitExceeded  # noqa: E402
from sqlalchemy.ext.asyncio import (  # noqa: E402
    AsyncSession, async_sessionmaker, create_async_engine,
)

from app.api.home import router as home_router  # noqa: E402
from app.api.proxy import router as proxy_router  # noqa: E402
from app.database import Base, get_db  # noqa: E402
from app.models.organization import Organization  # noqa: E402
from app.models.page_content import PageContent  # noqa: E402
from app.models.tag import Tag, dataset_tags  # noqa: E402
from app.models.tracked_dataset import TrackedDataset  # noqa: E402
from app.models.user import User  # noqa: E402
from app.models.version_index import VersionIndex  # noqa: E402
from app.rate_limit import limiter  # noqa: E402
from app.services import home_catalog  # noqa: E402
from app.services.ckan_client import ckan_client  # noqa: E402

_TABLES = [
    Organization.__table__, User.__table__, TrackedDataset.__table__, Tag.__table__,
    dataset_tags, VersionIndex.__table__, PageContent.__table__,
]
_T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)

# (title, minutes old, extra columns). Listed newest first, so the old
# newest-first order is exactly this order.
_DATASETS = [
    ("בתי חולים פסיכיאטריים ומחלקות", 0, {}),
    ("מכרזי רמ\"י", 1, {"file_names": ["גושים וחלקות.csv", "מכרזים.xlsx"]}),
    ("נקודות גבול חלקה", 2, {}),
    ("תקציב וביצוע 2012-2005", 3, {}),
    ("שינויי תקציב 2008", 4, {}),
    ("רישוי עסקים", 5, {}),
    ("חלקות לא מוסדרות", 6, {"ckan_id": "ckan-parcels"}),
    ("חלקה", 7, {}),
]


@pytest.fixture()
def env(monkeypatch):
    engine = create_async_engine("sqlite+aiosqlite://")
    Session = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    ids: dict[str, str] = {}

    async def setup():
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all, tables=_TABLES)
        async with Session() as db:
            rows = []
            for title, age, extra in _DATASETS:
                extra = dict(extra)
                rows.append(TrackedDataset(
                    id=uuid.uuid4(),
                    ckan_id=extra.pop("ckan_id", f"id-{age}"),
                    ckan_name=f"name-{age}",
                    title=title, poll_interval=3600, is_active=True, status="active",
                    created_at=_T0 - timedelta(minutes=age), **extra,
                ))
            tag = Tag(id=uuid.uuid4(), name="מקרקעין")
            db.add_all(rows + [tag])
            await db.flush()
            # "רישוי עסקים" is about land only by its tag.
            await db.execute(dataset_tags.insert().values(dataset_id=rows[5].id, tag_id=tag.id))
            await db.commit()
            ids.update({r.title: str(r.id) for r in rows})

    asyncio.run(setup())

    async def _db():
        async with Session() as db:
            yield db

    async def pin(*titles):
        async with Session() as db:
            db.add(PageContent(page="home", lang="he", key=home_catalog.FEATURED_KEY,
                               value=json.dumps([ids[t] for t in titles])))
            await db.commit()

    app = FastAPI()
    app.state.limiter = limiter
    app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)
    app.include_router(home_router)
    app.include_router(proxy_router)
    app.dependency_overrides[get_db] = _db
    limiter.reset()
    home_catalog.cache.clear()
    yield TestClient(app), (lambda *t: asyncio.run(pin(*t)))
    home_catalog.cache.clear()


def _titles(client, q):
    r = client.get("/api/home/datasets", params={"q": q})
    assert r.status_code == 200, r.text
    return [i["title"] for i in r.json()["items"]]


def test_plural_finds_singular_and_the_reverse(env):
    client, _ = env
    for q in ("חלקות", "חלקה"):
        found = _titles(client, q)
        assert "חלקה" in found and "נקודות גבול חלקה" in found, (q, found)
        assert "חלקות לא מוסדרות" in found, (q, found)


def test_exact_title_comes_first_not_the_newest(env):
    client, _ = env
    found = _titles(client, "חלקה")
    assert found[0] == "חלקה"
    # A word hidden inside another word ("ומחלקות") ranks under real matches.
    assert found.index("בתי חולים פסיכיאטריים ומחלקות") > found.index("חלקות לא מוסדרות")


def test_title_matches_outrank_file_name_matches(env):
    client, _ = env
    found = _titles(client, "חלקות")
    assert found.index("חלקות לא מוסדרות") < found.index("מכרזי רמ\"י")


def test_file_names_are_searched_and_shown(env):
    client, _ = env
    body = client.get("/api/home/datasets", params={"q": "גושים"}).json()
    assert [i["title"] for i in body["items"]] == ["מכרזי רמ\"י"]
    assert body["items"][0]["matched_files"] == ["גושים וחלקות.csv"]


def test_plural_query_finds_singular_budget(env):
    client, _ = env
    found = _titles(client, "תקציבים")
    assert set(found) == {"תקציב וביצוע 2012-2005", "שינויי תקציב 2008"}


def test_a_typo_still_finds_the_budget(env):
    client, _ = env
    assert set(_titles(client, "תקציוב")) == {"תקציב וביצוע 2012-2005", "שינויי תקציב 2008"}


def test_tags_count_but_below_the_title(env):
    client, _ = env
    assert _titles(client, "מקרקעין") == ["רישוי עסקים"]


def test_a_pin_does_not_jump_the_search_order(env):
    client, pin = env
    pin("נקודות גבול חלקה")
    assert _titles(client, "חלקה")[0] == "חלקה"
    # Not searching: the pin still leads.
    assert _titles(client, "")[0] == "נקודות גבול חלקה"


def test_external_results_are_ranked_and_tracked_ones_flagged(env, monkeypatch):
    """The home page shows the site's results first and data.gov.il's below;
    the API's part is to rank data.gov.il's by the same score and flag what
    the site already lists, so it is not offered for tracking a second time."""
    client, _ = env

    async def fake_search(query, rows=20, start=0):
        return {"count": 3, "results": [
            {"id": "x1", "title": "מאגר כללי", "notes": "בין השאר חלקות"},
            {"id": "ckan-parcels", "title": "חלקות לא מוסדרות"},
            {"id": "x2", "title": "חלקה"},
        ]}

    monkeypatch.setattr(ckan_client, "package_search", fake_search)
    r = client.get("/api/ckan/search", params={"q": "חלקה"})
    assert r.status_code == 200, r.text
    results = r.json()["results"]
    assert [x["id"] for x in results] == ["x2", "ckan-parcels", "x1"]
    assert {x["id"]: x["over_tracked"] for x in results} == {
        "x2": False, "ckan-parcels": True, "x1": False,
    }
    # And the same query on the site's list finds the tracked one itself.
    assert "חלקות לא מוסדרות" in _titles(client, "חלקה")


def test_tracked_flag_matches_a_ckan_name_too(env, monkeypatch):
    """Some tracked datasets keep data.gov.il's *name* in ckan_id ("shape"),
    so a result is tracked when its id or its name is a tracked id or name."""
    client, _ = env

    async def fake_search(query, rows=20, start=0):
        return {"count": 3, "results": [
            {"id": "uuid-a", "name": "id-7", "title": "חלקה"},        # stored id is the name
            {"id": "uuid-b", "name": "name-2", "title": "נקודות גבול חלקה"},  # matches ckan_name
            {"id": "uuid-c", "name": "other", "title": "חלקה אחרת"},
        ]}

    monkeypatch.setattr(ckan_client, "package_search", fake_search)
    r = client.get("/api/ckan/search", params={"q": "חלקה"})
    assert r.status_code == 200, r.text
    flags = {x["id"]: x["over_tracked"] for x in r.json()["results"]}
    assert flags == {"uuid-a": True, "uuid-b": True, "uuid-c": False}
