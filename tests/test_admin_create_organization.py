"""POST /api/admin/organizations — an admin adds a publisher no sync lists.

Organizations arrive only by sync (data.gov.il, gov.il). A source tracked from
a publisher's own site — the Jerusalem municipality's GIS server — had no row
to be filed under, and approval can only assign an existing organization.
"""
import asyncio
import os
import sys
import uuid

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

os.environ.setdefault("JWT_SECRET_KEY", "test")

import pytest  # noqa: E402
from fastapi import FastAPI  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from slowapi.errors import RateLimitExceeded  # noqa: E402
from sqlalchemy import select  # noqa: E402
from sqlalchemy.ext.asyncio import (  # noqa: E402
    AsyncSession, async_sessionmaker, create_async_engine,
)

from app.api.organizations import admin_router  # noqa: E402
from app.auth.dependencies import get_admin_user  # noqa: E402
from app.database import Base, get_db  # noqa: E402
from app.models.organization import Organization  # noqa: E402
from app.models.user import User  # noqa: E402
from app.rate_limit import limiter, rate_limit_exceeded_handler  # noqa: E402

_PARENT = uuid.uuid4()


@pytest.fixture()
def stack():
    engine = create_async_engine("sqlite+aiosqlite://")
    Session = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    async def setup():
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all,
                                tables=[Organization.__table__, User.__table__])
        async with Session() as db:
            db.add(Organization(id=_PARENT, name="haifa", title="עיריית חיפה"))
            await db.commit()

    asyncio.run(setup())

    async def _db():
        async with Session() as db:
            yield db

    app = FastAPI()
    app.state.limiter = limiter
    app.add_exception_handler(RateLimitExceeded, rate_limit_exceeded_handler)
    app.include_router(admin_router)
    app.dependency_overrides[get_db] = _db
    app.dependency_overrides[get_admin_user] = lambda: User(
        id=uuid.uuid4(), email="admin@test", is_admin=True)
    limiter.reset()
    with TestClient(app, raise_server_exceptions=False) as client:
        yield client, Session
    asyncio.run(engine.dispose())


def _orgs(Session):
    async def _load():
        async with Session() as db:
            return (await db.execute(select(Organization))).scalars().all()
    return asyncio.run(_load())


def test_creates_an_organization(stack):
    client, Session = stack
    r = client.post("/api/admin/organizations", json={
        "name": "Jerusalem-Municipality", "title": " עיריית ירושלים ",
        "external_website": "https://www.jerusalem.muni.il/"})
    assert r.status_code == 201, r.text
    body = r.json()
    assert body["name"] == "jerusalem-municipality"     # slug lower-cased
    assert body["title"] == "עיריית ירושלים"            # trimmed
    assert body["external_website"] == "https://www.jerusalem.muni.il/"
    assert {o.name for o in _orgs(Session)} == {"haifa", "jerusalem-municipality"}


def test_duplicate_slug_or_title_is_refused(stack):
    client, Session = stack
    assert client.post("/api/admin/organizations", json={
        "name": "haifa", "title": "משהו אחר"}).status_code == 409
    assert client.post("/api/admin/organizations", json={
        "name": "haifa_city", "title": "עיריית חיפה"}).status_code == 409   # slug ~ haifa-city, title dup
    assert client.post("/api/admin/organizations", json={
        "name": "other", "title": 'עיריית "חיפה"'}).status_code == 409     # normalised title
    assert len(_orgs(Session)) == 1


@pytest.mark.parametrize("name", ["", "a", "עברית", "has space", "-lead", "UPPER!"])
def test_bad_slug_is_refused(stack, name):
    client, _ = stack
    r = client.post("/api/admin/organizations", json={"name": name, "title": "x"})
    assert r.status_code == 400, (name, r.text)


def test_title_required(stack):
    client, _ = stack
    r = client.post("/api/admin/organizations", json={"name": "ok-slug", "title": "  "})
    assert r.status_code == 400


def test_parent_is_checked(stack):
    client, _ = stack
    r = client.post("/api/admin/organizations", json={
        "name": "child-unit", "title": "יחידה", "parent_id": str(_PARENT)})
    assert r.status_code == 201 and r.json()["parent_title"] == "עיריית חיפה"
    r = client.post("/api/admin/organizations", json={
        "name": "orphan", "title": "יתום", "parent_id": str(uuid.uuid4())})
    assert r.status_code == 404


def test_requires_admin(stack):
    client, _ = stack
    from fastapi import HTTPException

    def _deny():
        raise HTTPException(status_code=403, detail="no")

    client.app.dependency_overrides[get_admin_user] = _deny
    r = client.post("/api/admin/organizations", json={"name": "x-y", "title": "x"})
    assert r.status_code == 403
