"""The monthly look at מידע לעם: what it reports, and when it asks."""
import asyncio
import os
from datetime import datetime, timedelta, timezone

os.environ.setdefault("JWT_SECRET_KEY", "test")

import httpx  # noqa: E402
import pytest  # noqa: E402
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine  # noqa: E402

from app.config import settings  # noqa: E402
from app.models.health_run import HealthRun  # noqa: E402
from app.services import health_checks as hc  # noqa: E402
from app.services.crime import sources as lib  # noqa: E402
from app.services.crime import sources_watch as watch  # noqa: E402

BASE = "https://www.odata.org.il/dataset"


def _row(kind, slug, rid=None, modified="2020-01-01T00:00:00"):
    return {**{c: None for c in lib.COLUMNS}, "kind": kind, "title": slug, "tier": "core", "checked": "rule",
            "key": rid or slug, "source_id": f"odata:{rid or slug}", "file_modified": modified,
            "link": f"{BASE}/{slug}" + (f"/resource/{rid}" if rid else "")}


def _res(rid, modified="2020-01-01T00:00:00", created="2020-01-01T00:00:00"):
    return {"id": rid, "name": rid, "last_modified": modified, "created": created}


def test_what_is_reported():
    rows = [_row("sheet", "p1", "same"), _row("sheet", "p1", "replaced"), _row("sheet", "p1", "removed"),
            _row("sheet", "p2", "r"), _row("documents", "d1"), _row("documents", "d2"),
            {**_row("dataset", "x"), "link": "https://www.over.org.il/versions/x"}]
    packages = [
        {"id": "P1", "name": "p1", "title": "T", "resources": [
            _res("same"), _res("replaced", "2027-02-01T00:00:00"),
            _res("extra", "2027-02-01T00:00:00", "2027-02-01T00:00:00")]},
        {"id": "D1", "name": "d1", "title": "D", "resources": [_res("q", "2027-03-01T00:00:00")]},
        {"id": "D2", "name": "d2", "title": "D", "resources": [_res("q")]}]
    created = [{"id": "n1", "name": "n1", "title": "נתוני מעצרים 2026"},
               {"id": "n2", "name": "n2", "title": "תקציב הרשות"},
               {"id": "n3", "name": "gov-versions-1", "title": "נתוני פשיעה"},
               {"id": "P1", "name": "p1", "title": "עבירות"}]
    items = watch.compare(rows, packages, created)
    assert {i["key"] for i in items} == {
        "changed:replaced", "gone:removed", "added:extra", "gone:p2", "changed:D1", "new:n1"}
    assert all(i["status"] == hc.WARN and i["message"] for i in items)


def _transport(calls, answer):
    def handle(request):
        calls.append(request.url.params["fq"])
        return answer(request)
    return httpx.AsyncClient(transport=httpx.MockTransport(handle), base_url="https://odata.test")


@pytest.fixture(autouse=True)
def _fast(monkeypatch):
    monkeypatch.setattr(watch, "PAUSE", 0)
    yield
    lib.forget()


def test_a_misread_filter_is_an_error_not_a_flood_of_removals():
    async def go():
        ok = {"result": {"count": 0, "results": []}}
        calls = []
        async with _transport(calls, lambda r: httpx.Response(200, json=ok)) as c:
            _, _, n = await watch.fetch([_row("sheet", f"p{i}", f"r{i}") for i in range(41)], c, "2026-12-28T00:00:00")
        assert n == len(calls) == 3 and calls[-1] == "metadata_created:[2026-12-28T00:00:00Z TO NOW]"
        for resp in (httpx.Response(200, json={"result": {"count": 9000, "results": []}}), httpx.Response(429)):
            async with _transport([], lambda r, resp=resp: resp) as c:
                with pytest.raises(RuntimeError):
                    await watch.fetch([_row("sheet", "p", "r")], c)
    asyncio.run(go())


def test_an_id_is_asked_unquoted_and_a_name_quoted():
    u = "c3a7dec3-09d9-4c72-87a4-8f3555afecbe"
    assert watch._listed_query([u, "19-2021"]) == f'(id:({u}) OR name:("{u}" OR "19-2021"))'
    assert watch._listed_query(["19-2021"]) == 'name:("19-2021")'


def test_the_weekly_pass_asks_only_when_on_and_once_a_month(monkeypatch):
    async def go():
        engine = create_async_engine("sqlite+aiosqlite://")
        async with engine.begin() as conn:
            await conn.run_sync(HealthRun.__table__.create)
            await conn.run_sync(lib.CrimeSource.__table__.create)
        S = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
        lib.forget()
        async with S() as db:
            await lib.load(db)
        asked = []

        async def fetch(rows, client, reviewed=None):
            asked.append(len(rows))
            return [], [], 1
        monkeypatch.setattr(watch, "fetch", fetch)
        monkeypatch.setattr(watch, "compare", lambda *a: [])
        now = datetime.now(timezone.utc)

        async def weekly(at):
            r = await watch.check_sources(hc.Ctx(deep=True, session_factory=S, now=at))
            async with S() as db:
                db.add(HealthRun(tier="weekly", trigger="t", status=r.status, started_at=at, finished_at=at,
                                 results=[{"key": watch.KEY, "status": r.status, "message": r.message,
                                           "details": r.details, "items": r.items}]))
                await db.commit()
            return r

        assert settings.crime_sources_watch_enabled is False
        assert (await weekly(now)).status == hc.SKIP and not asked
        monkeypatch.setattr(settings, "crime_sources_watch_enabled", True)
        first = await weekly(now + timedelta(days=1))
        assert first.status == hc.OK and len(asked) == 1
        for d in (8, 15, 22):
            assert (await weekly(now + timedelta(days=d))).message == first.message
        assert len(asked) == 1
        await weekly(now + timedelta(days=29))
        assert len(asked) == 2
        # an admin's "run again" asks whatever the date and the setting
        monkeypatch.setattr(settings, "crime_sources_watch_enabled", False)
        await watch.check_sources(hc.Ctx(deep=False, session_factory=S))
        assert len(asked) == 3
        await engine.dispose()  # else its thread keeps the test process alive
    asyncio.run(go())
