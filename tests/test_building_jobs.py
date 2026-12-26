"""The queue of building models to make: from the map site's press to an answer with a
stored plan file, who may call what, and what may be paid (app/api/building_jobs.py)."""
import asyncio
import base64
import copy
import hashlib
import os
import uuid
from datetime import timedelta

os.environ.setdefault("JWT_SECRET_KEY", "test")

import pytest  # noqa: E402
from fastapi import FastAPI  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from sqlalchemy import select  # noqa: E402
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine  # noqa: E402
from sqlalchemy.pool import StaticPool  # noqa: E402

from app.api import building_jobs as Q  # noqa: E402
from app.api import building_models as A  # noqa: E402
from app.api_key_middleware import ApiKeyMiddleware  # noqa: E402
from app.config import settings  # noqa: E402
from app.database import Base, get_db  # noqa: E402
from app.models.building_job import BuildingModelJob, BuildingModelSpend  # noqa: E402
from app.models.building_model import (BuildingModel, BuildingModelParcel,  # noqa: E402
                                       BuildingModelPlan, BuildingPlan)
from app.rate_limit import limiter  # noqa: E402
from app.services import api_keys as K  # noqa: E402
from app.services import building_jobs as J  # noqa: E402
from tests.test_building_models import MODEL, PDF, WRITE, Storage  # noqa: E402

ID, S, W = "a1b2c3d4e5f60718", "/api/building-jobs/", "/api/worker/building-jobs/"
FLEET = {"Authorization": "Bearer " + "w" * 32}
JOB = {"city": "jerusalem", "tik": "2016/0223.00", "context": {"ground": 779, "foot": [[0, 0], [9, 0], [9, 9]]}}
JPG = base64.b64encode(b"\xff\xd8\xff" + b"x" * 50).decode()
SHEET = {"key": "a_p0", "w_cm": 250, "h_cm": 90, "jpg": JPG}
DOC = [{"url": "https://jerarchivews.jerusalem.muni.il/api/items/E11F0FA0-9C6F-454A-A257-9905080A37C5",
        "name": "הרמוניקה", "date": "1/2/2016", "fmt": "pdf"}]
MARKS = {"marks": {"a_p0": [[0, 0, .6, 1]]}, "scale": 100, "ask": {"model": "m", "prompt": "p"}}


@pytest.fixture()
def world(monkeypatch):
    engine = create_async_engine("sqlite+aiosqlite://", poolclass=StaticPool)
    Session = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    async def setup():
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all, tables=[t.__table__ for t in (
                BuildingPlan, BuildingModel, BuildingModelPlan, BuildingModelParcel,
                BuildingModelJob, BuildingModelSpend)])
    asyncio.run(setup())

    async def _db():
        async with Session() as db:
            yield db

    async def verify(key):
        scope = {"over_models": "models", "over_site": "site"}.get(key)
        if not scope:
            raise K.KeyRefused("unknown")
        return K.ApiKeyPrincipal(id=uuid.uuid4(), label="מפה לעם", prefix="x", scopes=frozenset({scope}),
                                 tier="basic", expires_at=None, revoked=False)
    store = Storage()
    monkeypatch.setattr(A, "storage_client", store)
    monkeypatch.setattr(K, "verify", verify)
    monkeypatch.setattr(K, "extract_key", lambda h: h.get("x-api-key"))
    monkeypatch.setattr(settings, "worker_api_key", "w" * 32)
    monkeypatch.setattr(Q, "_seen", None)
    app = FastAPI()
    app.state.limiter = limiter
    app.add_middleware(ApiKeyMiddleware)
    for r in (A.router, Q.site, Q.worker):
        app.include_router(r)
    app.dependency_overrides[get_db] = _db
    limiter.reset()

    class World:
        files = store.files

        def __init__(self):
            self.c = TestClient(app)

        def site(self, method, path, body=None, status=200):
            r = self.c.request(method, S + path, json=body, headers=WRITE)
            assert r.status_code == status, r.text
            return r.json()

        def work(self, path, body=None, status=200):
            r = self.c.post(W + path, json=body or {}, headers=FLEET)
            assert r.status_code == status, r.text
            return r.json()

        def age(self, secs):
            async def go():
                async with Session() as db:
                    j = (await db.execute(select(BuildingModelJob))).scalar_one()
                    j.beat_at = Q._now() - timedelta(seconds=secs)
                    await db.commit()
            asyncio.run(go())

        def read(self):
            self.site("PUT", ID, JOB)
            j = self.work("claim")["job"]
            self.work(f"{ID}/sheets", {"lease": j["lease"], "sheets": [SHEET], "doc": DOC})
            return j

        def model(self):
            self.read()
            self.site("POST", f"{ID}/marks", MARKS)
            return {"lease": self.work("claim")["job"]["lease"]}

        def plan(self, L, data=PDF):
            r = self.work(f"{ID}/plans", {**L, "doc": 0, "ext": "pdf", "size": len(data),
                                          "sha256": hashlib.sha256(data).hexdigest()})
            if r["upload"]:
                self.files[r["upload"]["url"].split("store.test/")[1]] = data
            assert self.work(f"{ID}/plans/{r['id']}/complete", L)["ready"]
            return r["id"]
    yield World()
    limiter.reset()


def test_way_to_a_published_model(world):
    first = world.read()
    assert (first["step"], first["tik"], first["city"]) == ("read", "2016/0223.00", "jerusalem")
    assert "context" not in first and "ask" not in first
    assert world.work("claim") == {"job": None}                          # waits for a person
    v = world.site("GET", ID)
    assert (v["st"], v["doc"][0]["name"]) == ("mark", "הרמוניקה") and "sheets" not in v
    assert world.site("GET", f"{ID}/sheets")["sheets"][0]["cm"] == [250, 90]
    for bad in ({"zz": [[0, 0, 1, 1]]}, {}, {"a_p0": [[.6, 0, .5, 1]]}, {"a_p0": [[0, 0, 2, 1]]}):
        world.site("POST", f"{ID}/marks", {**MARKS, "marks": bad}, 422)
    world.site("POST", f"{ID}/marks", MARKS)
    j = world.work("claim")["job"]
    assert (j["step"], j["marks"], j["doc"], j["ask"]) == ("model", MARKS["marks"], DOC, MARKS["ask"])
    assert "context" not in j
    L = {"lease": j["lease"]}
    world.work(f"{ID}/reserve", {**L, "usd": .1}, 422)                   # the plan file comes before any payment
    pid = world.plan(L)
    row = world.work(f"{ID}/reserve", {**L, "usd": .2})["row"]
    assert world.site("GET", "budget")["spent"] == {"building": 0, "day": .2, "month": .2}
    world.work(f"{ID}/settle", {**L, "row": row, "usd": .07})
    world.work(f"{ID}/settle", {**L, "row": row, "usd": 0}, 422)         # once
    world.work(f"{ID}/result", {**L, "answer": {"floors": []}, "crops": [{"name": "plan_1", "m": [25, 25]}]})
    v = world.site("GET", ID)
    assert (v["st"], v["answer"], v["usd"], v["plans"], v["context"]) == (
        "answer", {"floors": []}, .07, [pid], JOB["context"])
    m = {**copy.deepcopy(MODEL), "id": "r-" + ID, "tik": JOB["tik"]}
    r = world.c.put("/api/building-models/r-" + ID, headers=WRITE,
                    json={"city": "jerusalem", "model": m, "plans": [{"plan_id": pid}]})
    assert r.status_code == 200, r.text
    p = world.c.get("/api/building-models/r-" + ID).json()["plans"][0]
    assert "ykpubdata" in p["source_url"] and p["name"] == "הרמוניקה"
    world.site("DELETE", ID)
    assert world.site("GET", ID)["st"] == "none"
    assert world.site("GET", "budget")["spent"]["day"] == .07            # the money stays on the books


def test_caps(world):
    L = world.model()
    world.plan(L)
    world.work(f"{ID}/reserve", {**L, "usd": .3})
    assert "התקרה" in world.work(f"{ID}/reserve", {**L, "usd": .3}, 429)["detail"]
    for usd in (5, -1, 0):
        world.work(f"{ID}/reserve", {**L, "usd": usd}, 422)


def test_an_answer_no_model_can_be_made_of(world):
    L = world.model()
    ok = {**L, "answer": {}, "crops": [{"name": "p", "m": [9, 9]}]}
    world.work(f"{ID}/result", ok, 422)                                  # no plan file, no model
    world.plan(L)
    world.work(f"{ID}/result", {**ok, "crops": []}, 422)
    world.work(f"{ID}/result", ok)
    world.site("POST", f"{ID}/refuse", {"err": "לא נקרא"})
    v = world.site("GET", ID)
    assert (v["st"], v["err"]) == ("failed", "לא נקרא") and "answer" not in v
    world.site("POST", f"{ID}/marks", {**MARKS, "scale": 50})            # marked again without reading again
    assert world.work("claim")["job"]["scale"] == 50


def test_silent_worker(world):
    world.site("PUT", ID, JOB)
    for _ in range(3):
        assert world.c.get(W + "waiting", headers=FLEET).json() == {"waiting": 1}
        old = world.work("claim")["job"]
        assert world.c.get(W + "waiting", headers=FLEET).json() == {"waiting": 0}
        world.site("PUT", ID, JOB, 409)
        world.age(901)
    assert world.site("GET", ID)["st"] == "failed"
    world.work(f"{ID}/beat", {"lease": old["lease"]}, 409)
    L = world.model()                                                    # a paid step is not done again by itself
    world.plan(L)
    world.work(f"{ID}/reserve", {**L, "usd": .1})
    world.age(901)
    assert world.c.get(W + "waiting", headers=FLEET).json() == {"waiting": 0}
    v = world.site("GET", ID)
    assert v["st"] == "failed" and "חויבה" in v["err"] and v["usd"] == .1


@pytest.mark.parametrize("bad", [
    {"sheets": []}, {"sheets": [dict(SHEET, key="../x")]}, {"sheets": [dict(SHEET, jpg="PHN2Zz4=")]},
    {"doc": []}, {"doc": [dict(DOC[0], url="https://evil.example/x")]}])
def test_what_the_worker_may_send(world, bad):
    world.site("PUT", ID, JOB)
    L = {"lease": world.work("claim")["job"]["lease"]}
    world.work(f"{ID}/sheets", {**L, "sheets": [SHEET], "doc": DOC, **bad}, 422)
    world.work(f"{ID}/reserve", {**L, "usd": .1}, 422)                   # reading costs nothing
    assert world.site("GET", ID)["st"] == "busy"


def test_a_plan_of_another_building_is_not_taken(world):
    L = world.model()
    r = world.c.post("/api/building-models/plans", headers=WRITE, json={
        "city": "jerusalem", "tik": "1987/0700.00", "ext": "pdf", "size": len(PDF),
        "sha256": hashlib.sha256(PDF).hexdigest(), "source_url": "https://a.example/x"}).json()
    world.work(f"{ID}/plans/{r['id']}/complete", L, 404)


def test_doors(world):
    for body, status in (({**JOB, "city": "eilat"}, 422), ({**JOB, "tik": "2016/223"}, 422)):
        world.site("PUT", ID, body, status)
    world.site("PUT", "nope", JOB, 422)
    for h, want in (({}, 403), ({"X-API-Key": "over_site"}, 403), (FLEET, 403)):
        for method, path in (("GET", "budget"), ("GET", ID), ("PUT", ID), ("DELETE", ID), ("GET", f"{ID}/sheets"),
                             ("POST", f"{ID}/marks"), ("POST", f"{ID}/refuse")):
            assert world.c.request(method, S + path, json={}, headers=h).status_code == want, (method, path)
    for h in ({}, {"Authorization": "Bearer " + "x" * 32}, WRITE):
        assert world.c.get(W + "waiting", headers=h).status_code in (401, 403)
        for p in ("claim", f"{ID}/beat", f"{ID}/sheets", f"{ID}/plans", f"{ID}/reserve", f"{ID}/result"):
            assert world.c.post(W + p, json={}, headers=h).status_code in (401, 403), p


GUID = "40EE8938-3A66-4235-BE04-2CEAEBFD9D52"
COMPLOT = ("https://handasi.complot.co.il/magicscripts/mgrqispi.dll?appname=cixpa&prgname=GetDocumentIFN&siteid=16"
           f"&guid=%7B{GUID}%7D&arguments=siteid,guid")


@pytest.mark.parametrize("city,tik,url,sid", [
    ("haifa", "20070423", COMPLOT, GUID),
    ("beersheva", "10040160", f"https://archive.gis-net.co.il/Beer-Sheva/Pirsumim/1/{GUID.lower()}.jpg", GUID.lower()),
    ("negev", "151534", "https://ngm.bartech-net.co.il/DocumentViewer?Number_Drawing=720047&pageId=14009", None)])
def test_another_city(world, city, tik, url, sid):
    """A long address is kept whole, and the plan names the archive it came from."""
    world.site("PUT", ID, {**JOB, "city": city, "tik": tik})
    L = {"lease": world.work("claim")["job"]["lease"]}
    world.work(f"{ID}/sheets", {**L, "sheets": [SHEET], "doc": [{**DOC[0], "url": url}]})
    assert world.site("GET", ID)["doc"][0]["url"] == url
    world.site("POST", f"{ID}/marks", MARKS)
    job = world.work("claim")["job"]
    assert (job["city"], job["doc"][0]["url"]) == (city, url)
    pid = world.plan({"lease": job["lease"]})
    p = world.c.get(f"/api/building-models/plans/{pid}", headers=WRITE)
    if p.status_code == 200:
        assert p.json()["source_url"] == url
    assert J.source_id(city, url) == sid


@pytest.mark.parametrize("city,url", [
    ("haifa", "https://evil.example/handasi.complot.co.il/x.pdf"), ("haifa", "https://handasi.complot.co.il.evil.example/abcd"),
    ("haifa", "http://handasi.complot.co.il/abcd"), ("haifa", 'https://handasi.complot.co.il/ab"<b>cd'),
    ("telaviv", COMPLOT), ("jerusalem", COMPLOT)])
def test_a_document_only_from_its_own_citys_archive(city, url):
    with pytest.raises(J.BadJob):
        J.check_docs(city, [{"url": url}])


def test_file_numbers():
    assert J.TIK["telaviv"].match("00030130") and J.TIK["jerusalem"].match("2016/0223.00")
    assert not J.TIK["haifa"].match("../..") and not J.TIK["haifa"].match("a b1") and not J.TIK["jerusalem"].match("20070423")
