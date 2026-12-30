"""The library of crime sources: the checked-in list, the search and the API."""
import asyncio
import csv
import io
import os
from collections import Counter
from contextlib import asynccontextmanager

os.environ.setdefault("JWT_SECRET_KEY", "test")

import pytest  # noqa: E402
from fastapi import FastAPI  # noqa: E402
from httpx import ASGITransport, AsyncClient  # noqa: E402
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine  # noqa: E402

from app.api.crime import router  # noqa: E402
from app.auth.dependencies import get_admin_user  # noqa: E402
from app.database import get_db  # noqa: E402
from app.rate_limit import limiter  # noqa: E402
from app.services.crime import sources as lib  # noqa: E402

SEED = lib.read_seed()


def test_the_list_is_whole():
    kinds = Counter(r["kind"] for r in SEED)
    assert kinds == {"sheet": 733, "documents": 310, "dataset": 103}
    for r in SEED:
        prefix, _, ident = r["source_id"].partition(":")
        assert prefix in {"over", "odata", "datagov"} and ident, r["key"]
        assert r["key"].split("#")[0] == r["source_id"]
        assert r["kind"] in lib.KINDS and r["tier"] in lib.TIERS and r["checked"] in lib.CHECKED
        assert r["preference"] is None or (r["preference"] in lib.PREFERENCES and r["preference_reason"])
        assert r["link"].startswith("https://")
        assert (r["year_from"] or 0) <= (r["year_to"] or 0)


def test_values_fit_their_columns():
    for c in lib.CrimeSource.__table__.columns:
        size = getattr(c.type, "length", None)
        assert size is None or max(len(r[c.name] or "") for r in SEED) <= size, c.name


def test_documents_are_one_row_per_package_with_nothing_read_from_them():
    docs = [r for r in SEED if r["kind"] == "documents"]
    assert len({r["link"] for r in docs}) == len(docs)
    assert not any(r[k] for r in docs for k in ("rows", "units", "areas", "sheet", "notes"))


def test_the_migration_makes_the_model_columns():
    text = open(os.path.join(os.path.dirname(__file__), "..", "alembic", "versions",
                             "095_crime_sources.py"), encoding="utf-8").read()
    body = text.split("app.crime_sources (")[1].split('"""')[0]
    assert tuple(ln.split()[0] for ln in body.splitlines() if ln.startswith(" " * 12)) == lib.COLUMNS


def test_copies_fold_under_their_main_row():
    found, _ = lib.search(SEED)
    assert len(found) + sum(len(r["copies"]) for r in found) == len(SEED)
    assert not any(r["copy_of"] for r in found)
    # a text found only in a copy brings up the main row
    main = next(r for r in found if any(c["title"] != r["title"] for c in r["copies"]))
    copy = next(c for c in main["copies"] if c["title"] != main["title"])
    assert main["key"] in {r["key"] for r in lib.search(SEED, source=copy["source_id"])[0]}
    assert main["key"] in {r["key"] for r in lib.search(SEED, q=copy["title"])[0]}


def _row(key, **kw):
    return {**{c: None for c in lib.COLUMNS}, "key": key, "source_id": key, "kind": "sheet",
            "tier": "core", "title": key, "link": "https://x", "checked": "rule", **kw}


def test_filters_and_facets():
    rows = [_row("a", units="תיק + מעצר", year_from=2010, year_to=2014, title='דו״ח תל-אביב'),
            _row("b", units="מעצר", year_from=2015, year_to=2015, tier="adjacent"),
            _row("c", units="תיק")]
    keys = lambda **kw: [r["key"] for r in lib.search(rows, **kw)[0]]  # noqa: E731
    assert keys(unit="מעצר") == ["a", "b"]
    assert keys(year_from=2014, year_to=2014) == ["a"]
    assert keys(year_from=2014) == ["a", "b"]
    assert keys(q='דו"ח תל אביב') == ["a"]
    assert keys(unit="מעצר", tier="core") == ["a"]
    # an option's count is what choosing it would give under the other filters
    facets = lib.search(rows, unit="מעצר", tier="core")[1]
    assert {f["value"]: f["count"] for f in facets["unit"]} == {"תיק": 2, "מעצר": 1}
    assert {f["value"]: f["count"] for f in facets["tier"]} == {"core": 1, "adjacent": 1}


@asynccontextmanager
async def _client(load=True):
    engine = create_async_engine("sqlite+aiosqlite://")
    async with engine.begin() as conn:
        await conn.run_sync(lib.CrimeSource.__table__.create)
    maker = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    app = FastAPI()
    app.state.limiter = limiter
    app.include_router(router)

    async def db():
        async with maker() as s:
            yield s
    app.dependency_overrides[get_db] = db
    lib.forget()
    if load:
        async with maker() as s:
            await lib.load(s)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as c:
        yield app, c
    await engine.dispose()  # else its thread keeps the test process alive


@pytest.fixture(autouse=True)
def _clean():
    limiter.reset()
    yield
    lib.forget()


def test_api_pages_and_csv():
    async def go():
        async with _client() as (_, c):
            first = (await c.get("/api/crime/sources", params={"per_page": 20})).json()
            assert first["loaded"] and first["total"] + first["copies"] == len(SEED)
            assert len(first["rows"]) == 20 and first["pages"] == -(-first["total"] // 20)
            second = (await c.get("/api/crime/sources", params={"per_page": 20, "page": 2})).json()
            assert not {r["key"] for r in first["rows"]} & {r["key"] for r in second["rows"]}
            assert (await c.get("/api/crime/sources", params={"page": 0})).status_code == 422
            r = await c.get("/api/crime/sources.csv", params={"tier": "core", "kind": "documents"})
            assert r.content.startswith(b"\xef\xbb\xbf")
            table = list(csv.reader(io.StringIO(r.text.lstrip("\ufeff"))))
            assert len(table) == 1 + 77 and "מסמכים" in table[1]
            everything = await c.get("/api/crime/sources.csv")
            cells = [x for ln in csv.reader(io.StringIO(everything.text)) for x in ln]
            assert not any(x[:1] in ("=", "+", "-", "@") for x in cells)
    asyncio.run(go())


def test_loading_is_for_admins_and_replaces():
    async def go():
        async with _client(load=False) as (app, c):
            assert (await c.get("/api/crime/sources")).json()["loaded"] is False
            assert (await c.post("/api/crime/sources/load")).status_code in (401, 403)
            app.dependency_overrides[get_admin_user] = lambda: None
            for _ in range(2):
                assert (await c.post("/api/crime/sources/load")).json() == {"loaded": len(SEED)}
            got = (await c.get("/api/crime/sources")).json()
            assert got["total"] + got["copies"] == len(SEED)
    asyncio.run(go())
