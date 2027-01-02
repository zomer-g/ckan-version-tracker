"""Building models: who may write, what is refused, and that every published model
has a plan file to download (app/api/building_models.py, scripts/push_building_models.py)."""
import asyncio
import copy
import hashlib
import json
import os
import uuid

os.environ.setdefault("JWT_SECRET_KEY", "test")

import httpx  # noqa: E402
import pytest  # noqa: E402
from fastapi import FastAPI  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from slowapi import _rate_limit_exceeded_handler  # noqa: E402
from slowapi.errors import RateLimitExceeded  # noqa: E402
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine  # noqa: E402
from sqlalchemy.pool import StaticPool  # noqa: E402

from app.api import building_models as A  # noqa: E402
from app.api_key_middleware import ApiKeyMiddleware  # noqa: E402
from app.database import APP_TABLES, Base, get_db  # noqa: E402
from app.models.building_model import (BuildingFile, BuildingModel, BuildingModelParcel,  # noqa: E402
                                       BuildingModelPlan, BuildingPlan)
from app.rate_limit import limiter  # noqa: E402
from app.services import api_keys as K  # noqa: E402
from app.services import building_model_links as L  # noqa: E402
from app.services import building_models as B  # noqa: E402
from app.services import nadlan_query  # noqa: E402
from scripts import push_building_models as push  # noqa: E402

PDF = b"%PDF-1.4 " + b"x" * 500
SQUARE = [[-5, -5], [5, -5], [5, 5], [-5, 5]]
MODEL = {"id": "p-1987-0700", "name": 'בית "לדוגמה"', "tik": "1987/0700.00", "year": 1987,
         "at": [35.2, 31.78], "zero": 750.5, "f": [{"k": "ground", "b": 0, "t": 3.3, "a": 100, "r": [SQUARE]}]}
WRITE = {"X-API-Key": "over_models"}


class Storage:
    def __init__(self):
        self.files = {}

    def is_configured(self):
        return True

    async def presign_upload(self, key, *, content_type, size, expires_s=3600):
        return f"https://store.test/{key}"

    async def presign_download(self, key, *, filename=None, expires_s=3600):
        return f"https://store.test/{key}?name={filename}"

    async def object_size(self, key):
        return len(self.files[key]) if key in self.files else None

    async def iter_object_chunks(self, key, chunk_size=0):
        yield self.files[key][:100]
        yield self.files[key][100:]


@pytest.fixture()
def store(monkeypatch):
    s = Storage()
    monkeypatch.setattr(A, "storage_client", s)
    return s


@pytest.fixture()
def client(store, monkeypatch):
    engine = create_async_engine("sqlite+aiosqlite://", poolclass=StaticPool)
    Session = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    async def setup():
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all, tables=[
                BuildingPlan.__table__, BuildingModel.__table__, BuildingModelPlan.__table__,
                BuildingModelParcel.__table__, BuildingFile.__table__])
    asyncio.run(setup())

    async def _db():
        async with Session() as db:
            yield db

    async def verify(key):
        scope = {"over_models": "models", "over_site": "site"}.get(key)
        if not scope:
            raise K.KeyRefused("unknown")
        return K.ApiKeyPrincipal(id=uuid.uuid4(), label="ירושלים", prefix="x", scopes=frozenset({scope}),
                                 tier="basic", expires_at=None, revoked=False)
    monkeypatch.setattr(K, "verify", verify)
    monkeypatch.setattr(L, "async_session", Session)
    monkeypatch.setattr(L, "background_session", Session)
    monkeypatch.setattr(K, "extract_key", lambda h: h.get("x-api-key"))
    A._export.update(version=None, body=b"")
    app = FastAPI()
    app.state.limiter = limiter
    app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)
    app.add_middleware(ApiKeyMiddleware)
    app.include_router(A.router)
    app.dependency_overrides[get_db] = _db
    limiter.reset()
    yield TestClient(app)
    limiter.reset()
    asyncio.run(engine.dispose())          # its thread would keep the test run from ending


def plan_body(data=PDF, **kw):
    return {"city": "jerusalem", "tik": MODEL["tik"], "doc_no": "68", "name": "הרמוניקה", "ext": "pdf",
            "size": len(data), "sha256": hashlib.sha256(data).hexdigest(),
            "source_url": "https://jerarchivews.jerusalem.muni.il/api/items/A", **kw}


def add_plan(client, store, data=PDF, **kw):
    body = plan_body(data, **kw)
    r = client.post("/api/building-models/plans", json=body, headers=WRITE)
    assert r.status_code == 200, r.text
    d = r.json()
    if d["upload"]:
        store.files[d["upload"]["url"].split("store.test/")[1]] = data
        assert client.post(f"/api/building-models/plans/{d['id']}/complete", headers=WRITE).json()["ready"]
    return d["id"]


def put(client, model=MODEL, plans=(), city="jerusalem", **kw):
    return client.put(f"/api/building-models/{model['id']}", headers=WRITE, json={
        "city": city, "model": model, "plans": [{"plan_id": p} for p in plans], **kw})


# ── access ───────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("headers,status", [({}, 403), ({"X-API-Key": "over_site"}, 403), ({"X-API-Key": "over_x"}, 401)])
def test_only_a_models_key_writes(client, headers, status):
    for method, path, body in (
            ("POST", "/plans", plan_body()), ("POST", f"/plans/{uuid.uuid4()}/complete", None),
            ("PUT", "/p-1", {"city": "jerusalem", "model": MODEL}), ("DELETE", "/p-1?city=jerusalem", None)):
        r = client.request(method, "/api/building-models" + path, json=body, headers=headers)
        assert r.status_code == status, (method, path, r.text)


def test_the_tables_are_private_and_the_scope_is_its_own():
    assert {"building_plans", "building_models", "building_model_plans", "building_model_parcels"} <= APP_TABLES
    assert K.scope_of_path("/api/building-models/export") == "models"
    assert K.scope_of_path("/api/buildings/floors") == "site"


# ── the whole way ────────────────────────────────────────────────────────────

def test_upload_publish_read_and_download(client, store):
    pid = add_plan(client, store)
    r = client.put(f"/api/building-models/{MODEL['id']}", headers=WRITE, json={
        "city": "jerusalem", "model": MODEL, "plans": [{"plan_id": pid, "pages": [3, 1, 3], "role": "חתך"}]})
    assert r.status_code == 200 and r.json()["created"], r.text

    d = client.get(f"/api/building-models/{MODEL['id']}").json()
    assert d["model"] == MODEL                                    # exactly what was sent
    assert d["source_url"].startswith("https://ykpubdata.jerusalem.muni.il/")
    (p,) = d["plans"]
    assert p["used_pages"] == [1, 3] and p["role"] == "חתך"
    r = client.get(p["download_url"], follow_redirects=False)
    assert r.status_code == 302 and r.headers["location"].endswith("?name=1987-0700.00_68.pdf")

    li = client.get("/api/building-models", params={"q": "לדוגמה 1987"}).json()
    assert li["total"] == 1 and li["items"][0]["plans"] == 1
    assert li["cities"] == [{"id": "jerusalem", "name": "ירושלים", "n": 1}]
    assert client.get("/api/building-models", params={"q": "%"}).json()["total"] == 0


def test_export_is_whole_and_answers_304_until_something_changes(client, store):
    pid = add_plan(client, store)
    put(client, plans=[pid])
    r = client.get("/api/building-models/export")
    assert r.json()["m"] == [{**MODEL, "city_id": "jerusalem", "plans": 1}]
    again = {"If-None-Match": r.headers["etag"]}
    assert client.get("/api/building-models/export", headers=again).status_code == 304
    put(client, {**MODEL, "name": "שם אחר"}, plans=[pid])
    r = client.get("/api/building-models/export", headers=again)
    assert r.status_code == 200 and r.json()["m"][0]["name"] == "שם אחר"


def test_a_removed_model_and_its_plan_are_gone_and_come_back(client, store):
    pid = add_plan(client, store)
    put(client, plans=[pid])
    url = f"/api/building-models/{MODEL['id']}"
    assert client.delete(url, params={"city": "haifa"}, headers=WRITE).status_code == 404
    assert client.delete(url, params={"city": "jerusalem"}, headers=WRITE).status_code == 200
    assert client.get(url).status_code == 404
    assert client.get(f"/api/building-models/plans/{pid}/download", follow_redirects=False).status_code == 404
    assert client.get("/api/building-models/export").json()["m"] == []
    assert put(client, plans=[pid]).status_code == 200
    assert client.get(url).status_code == 200


def test_drafts_are_not_shown(client, store):
    assert put(client, status="draft").status_code == 200
    assert client.get(f"/api/building-models/{MODEL['id']}").status_code == 404
    assert client.get("/api/building-models").json()["total"] == 0


# ── plans ────────────────────────────────────────────────────────────────────

def test_the_same_file_is_sent_once(client, store):
    a = add_plan(client, store)
    r = client.post("/api/building-models/plans", json=plan_body(tik="1987/0700.01"), headers=WRITE).json()
    assert r["ready"] and r["upload"] is None and r["id"] != a
    assert client.post("/api/building-models/plans", json=plan_body(), headers=WRITE).json()["id"] == a
    assert len(store.files) == 1


@pytest.mark.parametrize("stored,status", [(None, 409), (PDF[:-1], 422), (PDF[:-1] + b"y", 422)])
def test_a_file_that_did_not_arrive_whole_is_not_accepted(client, store, stored, status):
    d = client.post("/api/building-models/plans", json=plan_body(), headers=WRITE).json()
    if stored:
        store.files[d["upload"]["url"].split("store.test/")[1]] = stored
    assert client.post(f"/api/building-models/plans/{d['id']}/complete", headers=WRITE).status_code == status
    assert put(client, plans=[d["id"]]).status_code == 422


def test_a_dwf_plan_is_kept_and_served_as_dwf(client, store):
    pid = add_plan(client, store, b"(DWF V06.20)PK\x03\x04" + b"x" * 500, ext="dwf", doc_no="460996")
    assert put(client, plans=[pid]).status_code == 200
    plan = client.get(f"/api/building-models/{MODEL['id']}").json()["plans"][0]
    assert plan["ext"] == "dwf"
    r = client.get(f"/api/building-models/plans/{pid}/download", follow_redirects=False)
    assert r.status_code in (302, 307) and r.headers["location"].endswith(".dwf"), r.text


def test_a_pdf_named_dwf_is_refused(client, store):
    d = client.post("/api/building-models/plans", json=plan_body(ext="dwf"), headers=WRITE).json()
    store.files[d["upload"]["url"].split("store.test/")[1]] = PDF
    assert client.post(f"/api/building-models/plans/{d['id']}/complete", headers=WRITE).status_code == 422


def test_a_page_of_html_is_not_a_plan(client, store):
    data = b"<html>blocked</html>" * 20
    d = client.post("/api/building-models/plans", json=plan_body(data), headers=WRITE).json()
    store.files[d["upload"]["url"].split("store.test/")[1]] = data
    assert client.post(f"/api/building-models/plans/{d['id']}/complete", headers=WRITE).status_code == 422


# ── models ───────────────────────────────────────────────────────────────────

def test_no_publishing_without_a_plan(client, store):
    assert put(client).status_code == 422
    assert put(client, missing_plan="הקובץ לא נמצא").status_code == 200      # Jerusalem, with the reason
    haifa = {**MODEL, "id": "hfa-1", "at": [35.0, 32.8], "url": "https://haifa.example/1"}
    assert put(client, haifa, city="haifa", missing_plan="אין").status_code == 422


def test_a_plan_of_another_city_is_refused(client, store):
    pid = add_plan(client, store, city="haifa")
    assert put(client, plans=[pid]).status_code == 422


def test_a_bad_replacement_leaves_the_good_model(client, store):
    pid = add_plan(client, store)
    put(client, plans=[pid])
    bad = copy.deepcopy(MODEL)
    bad["f"][0]["t"] = -1
    assert put(client, bad, plans=[pid]).status_code == 422
    assert client.get(f"/api/building-models/{MODEL['id']}").json()["model"] == MODEL


@pytest.mark.parametrize("change", [
    {"id": "tlv-1"}, {"id": "p-../x"}, {"id": 5}, {"name": "<b>"}, {"name": ""}, {"tik": None}, {"at": [34.8, 32.1]},
    {"at": [35.2]}, {"zero": None}, {"zero": float("nan")}, {"zero": True}, {"year": 87}, {"f": []},
    {"f": [{"k": "ground", "b": 0, "t": 3, "r": []}]}, {"f": [{"k": "x", "b": 0, "t": 3, "r": [SQUARE]}]},
    {"f": [{"k": "ground", "b": 0, "t": 3, "r": [SQUARE[:2]]}]},
    {"f": [{"k": "ground", "b": 0, "t": 3, "r": [[[0, 0], [1, 1], [2, float("inf")]]]}]},
    {"f": [{"k": "balcony", "b": 0, "t": 3, "r": [SQUARE]}]},
])
def test_models_the_map_cannot_draw_are_refused(change):
    B.check_model("jerusalem", MODEL)
    with pytest.raises(B.BadModel):
        B.check_model("jerusalem", {**MODEL, **change})


def test_outside_jerusalem_the_archive_page_must_be_given():
    assert B.source_url("haifa", {"tik": "1"}) is None
    assert B.source_url("haifa", {"tik": "1", "url": "javascript:alert(1)"}) is None


# ── the upload script against the real routes ────────────────────────────────

def _through(client):
    def handle(req: httpx.Request) -> httpx.Response:
        r = client.request(req.method, req.url.raw_path.decode(), content=req.read(), headers=dict(req.headers))
        return httpx.Response(r.status_code, content=r.content, headers={"content-type": "application/json"})
    return httpx.MockTransport(handle)


def _manifest(tmp_path):
    (tmp_path / "a.pdf").write_bytes(PDF)
    return {"model": MODEL, "plans": [
        {"path": "a.pdf", "source_url": "https://x.example/1", "used_pages": [2]},
        {"path": "a.pdf", "source_url": "https://x.example/1", "used_pages": [1]}]}


def test_the_script_uploads_once_and_survives_a_broken_upload(client, store, tmp_path):
    sent = []

    def bucket(req):
        sent.append(req)
        if len(sent) == 1:
            raise httpx.ConnectError("cut")
        store.files[req.url.path.lstrip("/")] = req.read()
        assert req.headers["content-length"] == str(len(PDF)) and req.headers["content-type"] == "application/pdf"
        return httpx.Response(200)

    c = push.Client("http://t", "over_models", _through(client), httpx.MockTransport(bucket), wait=lambda s: None)
    item = _manifest(tmp_path)
    assert push.problems("jerusalem", tmp_path, [item]) == []
    assert c.model("jerusalem", tmp_path, item)["plans"] == 1
    c.model("jerusalem", tmp_path, item)
    assert len(sent) == 2                                          # one failure, one success, nothing the second time
    assert client.get(f"/api/building-models/{MODEL['id']}").json()["plans"][0]["used_pages"] == [1, 2]


def test_the_script_finds_problems_before_sending(tmp_path):
    (tmp_path / "page.pdf").write_bytes(b"<html>" * 50)
    items = [{"model": MODEL}, {"model": MODEL, "plans": [{"path": "none.pdf", "source_url": "https://x.example"}]},
             {"model": {**MODEL, "id": "p-3"}, "plans": [{"path": "page.pdf", "source_url": "ftp://x"}]}]
    text = "\n".join(push.problems("jerusalem", tmp_path, items))
    for part in ("no plan file", "twice", "no file none.pdf", "not really a pdf", "https source_url"):
        assert part in text
    (tmp_path / "m.json").write_text(json.dumps({"city": "jerusalem", "models": items}), encoding="utf-8")
    assert push.main([str(tmp_path / "m.json"), "--dry-run"]) == 1


# ── parcels, for נדל"ן לעם ───────────────────────────────────────────────────

@pytest.fixture()
def parcels(monkeypatch):
    """The parcel layer: what the database answers for each outline."""
    on = {MODEL["id"]: [("30001-0-7", 0.03), ("30001-0-5", 0.3), ("30001-0-4", 0.67), (None, 0.5)]}
    asked = []

    async def ready():
        return True

    async def fetch(sql, ids, wkts):
        asked.append(list(ids))
        assert all(w.startswith("GEOMETRYCOLLECTION(POLYGON((") for w in wkts)
        if "p-bad" in ids:
            raise RuntimeError("invalid outline")
        return [{"id": i, "parcel_key": k, "share": s, "outline": f"MULTIPOLYGON {i}"}
                for i in ids for k, s in on.get(i, [(None, None)])]
    monkeypatch.setattr(nadlan_query, "is_ready", ready)
    monkeypatch.setattr(nadlan_query, "_fetch", fetch)
    return asked


def test_a_model_is_found_by_the_parcels_it_stands_on(client, store, parcels):
    pid = add_plan(client, store)
    put(client, plans=[pid])
    url = f"/api/building-models/{MODEL['id']}"
    assert client.get(url).json()["parcels"] == []
    assert asyncio.run(L.link_pending()) == 1
    got = client.get(url).json()["parcels"]
    assert [(p["parcel_key"], p["share"]) for p in got] == [("30001-0-4", 0.67), ("30001-0-5", 0.3)]
    assert asyncio.run(L.link_pending()) == 0 and len(parcels) == 1        # not asked again

    n = lambda **p: client.get("/api/building-models", params=p).json()["total"]  # noqa: E731
    assert n(gush=30001) == n(gush=30001, helka=5) == 1 and n(gush=30001, helka=7) == 0
    assert client.get("/api/building-models", params={"helka": 5}).status_code == 422

    (m,) = asyncio.run(L.for_parcels(["30001-0-4", "9-0-9"]))["30001-0-4"]
    assert m["share"] == 0.67 and "model" not in m
    assert m["plans"][0]["download_url"] == f"https://www.over.org.il/api/building-models/plans/{pid}/download"
    assert asyncio.run(L.for_parcels(["30001-0-4"], floors=True))["30001-0-4"][0]["model"] == MODEL

    put(client, {**MODEL, "at": [35.21, 31.79]}, plans=[pid])                # moved: looked up again
    assert asyncio.run(L.link_pending()) == 1
    client.delete(url, params={"city": "jerusalem"}, headers=WRITE)
    assert asyncio.run(L.for_parcels(["30001-0-4"]))["30001-0-4"] == []


def test_one_bad_outline_does_not_hold_the_others(client, store, parcels):
    pid = add_plan(client, store)
    put(client, plans=[pid])
    put(client, {**MODEL, "id": "p-bad"}, plans=[pid])
    assert asyncio.run(L.link_pending()) == 2
    assert len(client.get(f"/api/building-models/{MODEL['id']}").json()["parcels"]) == 2
    assert asyncio.run(L.link_pending()) == 0


def test_the_building_under_a_point(client, store, parcels):
    pid = add_plan(client, store)
    put(client, plans=[pid])
    asyncio.run(L.link_pending())
    (m,) = asyncio.run(L.at_point(31.78, 35.2))
    assert m["at_point"] and len(m["plans"]) == 1
    assert asyncio.run(L.at_point(31.78 + 8 / 110900, 35.2)) == []         # 8 m north, outside
    near = lambda **p: client.get("/api/building-models", params={"lat": 31.78, **p})  # noqa: E731
    assert near(lon=35.2005, radius_m=60).json()["total"] == 1
    assert near(lon=35.2005, radius_m=40).json()["total"] == 0
    assert near().status_code == 422


def test_the_model_as_geojson(client, store):
    put(client, plans=[add_plan(client, store)])
    r = client.get(f"/api/building-models/{MODEL['id']}/geojson")
    assert r.headers["content-type"].startswith("application/geo+json")
    ring = r.json()["features"][0]["geometry"]["coordinates"][0]
    assert len(ring) == 5 and ring[0] == ring[4] and abs(ring[0][0] - 35.2) < 1e-4
    assert client.get("/api/building-models/p-none/geojson").status_code == 404


def test_any_valid_key_reads(client, store):
    put(client, plans=[add_plan(client, store)])
    assert client.get("/api/building-models", headers={"X-API-Key": "over_site"}).status_code == 200
    assert client.get("/api/building-models", headers={"X-API-Key": "over_x"}).status_code == 401


def test_buried_floors_and_balconies_do_not_place_a_building():
    big = [[-50, -50], [50, -50], [50, 50], [-50, 50]]
    m = {**MODEL, "f": [{"k": "basement", "b": -6, "t": 0, "r": [big]}, {"k": "balcony", "b": 3, "t": 4, "r": [big]},
                        *MODEL["f"], {**MODEL["f"][0], "b": 3.3, "t": 6}]}
    assert B.footprint(m) == B.footprint(MODEL) and len(B.footprint(m)) == 1


def test_the_western_negev_is_a_place_of_its_own():
    roof = {"k": "roof", "b": 3.3, "t": 3.6, "a": 100, "r": [SQUARE]}        # the kibbutz houses have sloping roofs
    m = {**MODEL, "id": "neg-beeri-1", "at": [34.4925, 31.4242], "f": [*MODEL["f"], roof]}
    B.check_model("negev", m)
    for bad in ({"id": "b7-1"}, {"at": [34.79, 31.25]}):
        with pytest.raises(B.BadModel):
            B.check_model("negev", {**m, **bad})


def test_the_number_of_floors_is_a_number():
    """The public view casts it, so text there would fail every query on the view."""
    for ok in (None, 0, 5, 5.0):
        B.check_model("jerusalem", {**MODEL, "floors": ok})
    for bad in ("5-6", "5", True, -1, float("nan"), [5]):
        with pytest.raises(B.BadModel):
            B.check_model("jerusalem", {**MODEL, "floors": bad})


def test_the_mcp_tool_names_every_place():
    from app.mcp.nadlan_server import TOOLS
    text = next(t["description"] for t in TOOLS if t["name"] == "building_models")
    assert all(c.name in text for c in B.CITIES.values())


def test_hof_ashkelon_is_a_place_of_its_own():
    m = {**MODEL, "id": "hof-netiv-haasara-1", "at": [34.5392, 31.5723]}
    B.check_model("hof-ashkelon", m)
    for bad in ({"id": "neg-1"}, {"at": [34.4925, 31.4242]}):
        with pytest.raises(B.BadModel):
            B.check_model("hof-ashkelon", {**m, **bad})
    with pytest.raises(B.BadModel):
        B.check_model("negev", m)


def test_settlements_of_a_committee_are_places():
    assert all(p.city in B.CITIES and p.prefix.startswith(B.CITIES[p.city].prefixes) for p in B.PLACES.values())
    assert not set(B.PLACES) & set(B.CITIES)
    assert B.place_of("negev", "neg-nir-oz-1-2") == ("nir-oz", "ניר עוז")
    assert B.place_of("negev", "neg-elsewhere-1") == ("negev", "הנגב המערבי")
    assert B.place_of("jerusalem", "p-1") == ("jerusalem", "ירושלים")


def test_ramat_gan_is_taken_in(client, store):
    url = "https://handasa.ramat-gan.muni.il/tikbinyan/#building/1"
    pid = add_plan(client, store, city="ramatgan", tik="1")
    row = {**MODEL, "id": "rg-1", "name": "מגדל", "tik": "1", "at": [34.803, 32.084], "url": url}
    r = put(client, row, [pid], "ramatgan")
    assert r.status_code == 200, r.text
    one = client.get("/api/building-models", params={"city": "ramatgan"}).json()
    assert one["total"] == 1 and one["items"][0]["place_name"] == "רמת גן"
    assert put(client, {**row, "at": [34.99, 32.79]}, [pid], "ramatgan").status_code == 422


def test_givatayim_is_taken_in(client, store):
    url = "https://handasi.complot.co.il/gtm/building-search.min.htm#building/1"
    pid = add_plan(client, store, city="givatayim", tik="1")
    row = {**MODEL, "id": "gv-1", "name": "מגדל", "tik": "1", "at": [34.7988, 32.0802], "url": url}
    r = put(client, row, [pid], "givatayim")
    assert r.status_code == 200, r.text
    one = client.get("/api/building-models", params={"city": "givatayim"}).json()
    assert one["total"] == 1 and one["items"][0]["place_name"] == "גבעתיים"
    assert put(client, {**row, "at": [34.99, 32.79]}, [pid], "givatayim").status_code == 422


def test_towns_of_single_buildings_are_taken_in(client, store):
    for city, i, name, at, url, system in (
            ("nof-hagalil", "il-nof-hagalil-1", "נוף הגליל", [35.31, 32.701], "https://nzr.bartech-net.co.il/PermitApplicationDetails?Entity_Number=1", "bartech"),
            ("beit-shemesh", "il-beit-shemesh-1", "בית שמש", [34.993, 31.7475], "https://www.handasabs.org.il/iturbakashot/#request/1", "complot"),
            ("betar-illit", "il-betar-illit-1", "ביתר עילית", [35.1167, 31.7046], "https://betar-illit.complot.co.il/iturbakashot/#request/1", "complot"),
            ("bat-yam", "il-bat-yam-1", "בת ים", [34.7472, 32.0091], "https://batyam.complot.co.il/tikbinyan/#request/1", "complot"),
            ("rishon-lezion", "il-rishon-lezion-1", "ראשון לציון", [34.8047, 31.9705], "https://rishonlezion.complot.co.il/tikbinyan/#building/1", "complot"),
            ("herzliya", "il-herzliya-1", "הרצליה", [34.8442, 32.1621], "https://handasa.herzliya.muni.il/tikbinyan/#building/1", "complot"),
            ("rehovot", "il-rehovot-1", "רחובות", [34.8054, 31.91], "https://rechovot.complot.co.il/buildings/#building/1", "complot"),
            ("akko", "il-akko-213-1", "עכו", [35.0715, 32.9227], "https://mavat.iplan.gov.il/SV4/1/2000318383/310", "mavat"),
            ("kfar-saba", "il-kfar-saba-1", "כפר סבא", [34.9251, 32.1683], "https://ksaba.complot.co.il/iturbakashot/#request/1", "complot"),
            ("givat-shmuel", "il-givat-shmuel-1", "גבעת שמואל", [34.8462, 32.0801], "https://gsm.bartech-net.co.il/PermitApplicationDetails?Entity_Number=1", "bartech"),
            ("ganei-tikva", "il-ganei-tikva-1", "גני תקווה", [34.8679, 32.057], "https://handasa.ganeytikva.org.il/iturbakashot/#request/1", "complot"),
            ("yehud", "il-yehud-1", "יהוד-מונוסון", [34.8966, 32.0311], "https://yhd.bartech-net.co.il/PermitApplicationDetails?Entity_Number=1", "bartech"),
            ("ashdod", "il-ashdod-1", "אשדוד", [34.6481, 31.7876], "https://ashdod.complot.co.il/newengine/Pages/request2.aspx#request/1", "complot"),
            ("nahariya", "il-nahariya-1", "נהריה", [35.1016, 33.0247], "https://www.nahariya.muni.il/iturbakashot/#request/1", "complot"),
            ("raanana", "il-raanana-1", "רעננה", [34.8499, 32.1961], "https://www.raanana.muni.il/iturbakashot/#request/1", "complot"),
            ("ramat-hasharon", "il-ramat-hasharon-1", "רמת השרון", [34.8408, 32.1411], "https://www.ramat-hasharon.muni.il/iturbakashot/#request/1", "complot"),
            ("neta", "il-neta-1", "נטע", [34.9258, 31.4763], "https://www.vaada-lachish.co.il/PermitApplicationDetails?Entity_Number=1", "bartech"),
            ("haifa", "il-haifa-1", "חיפה", [34.9695, 32.8125], "https://haifa.complot.co.il/tikbinyan/#building/1", "complot"),
            ("eilat", "il-eilat-1", "אילת", [34.903, 29.4909], "https://eilat.complot.co.il/iturbakashot/#request/1", "complot"),
            ("binyamina", "il-binyamina-1", "בנימינה-גבעת עדה", [34.9535, 32.5211], "https://www.vaada-habaron.org.il/newengine/Pages/request2.aspx#request/1", "complot"),
            ("merav", "il-merav-1", "מירב", [35.4188, 32.4552], "https://emy.bartech-net.co.il/PermitApplicationDetails?Entity_Number=1", "bartech")):
        pid = add_plan(client, store, city=city, tik="1")
        row = {**MODEL, "id": i, "name": "בניין", "tik": "1", "at": at, "url": url}
        assert put(client, row, [pid], city).status_code == 200
        one = client.get("/api/building-models", params={"city": city}).json()
        assert one["total"] == 1 and one["items"][0]["place_name"] == name
        assert client.get("/api/building-models", params={"committee": city, "system": system}).json()["total"] == 1
        assert put(client, {**row, "at": [34.80, 32.08]}, [pid], city).status_code == 422       # not in that town
        assert put(client, {**row, "id": "il-elsewhere-1"}, [pid], city).status_code == 422
    ids = [p for c in B.CITIES.values() for p in c.prefixes]
    assert not [(a, b) for a in ids for b in ids if a != b and a.startswith(b)]


def test_kfar_aza_and_zikim_are_taken_in(client, store):
    for city, i, place, name, at in (("negev", "neg-kfar-aza-1", "kfar-aza", "כפר עזה", [34.535, 31.484]),
                                     ("hof-ashkelon", "hof-zikim-1", "zikim", "זיקים", [34.522, 31.609]),
                                     ("negev", "il-kerem-shalom-1", "kerem-shalom", "כרם שלום", [34.283, 31.2277]),
                                     ("golan", "il-alonei-habashan-1", "alonei-habashan", "אלוני הבשן", [35.8413, 33.0393]),
                                     ("etzba-hagalil", "il-metula-1", "metula", "מטולה", [35.5754, 33.2853]),
                                     ("golan", "il-hermon-1", "hermon", "אתר החרמון", [35.7844, 33.3059])):
        url = "https://ngm.bartech-net.co.il/PermitApplicationDetails?Entity_Number=1"
        pid = add_plan(client, store, city=city, tik="1")
        r = put(client, {**MODEL, "id": i, "name": "מבנה", "tik": "1", "at": at, "url": url}, [pid], city)
        assert r.status_code == 200, r.text
        one = client.get("/api/building-models", params={"city": place}).json()
        assert one["total"] == 1 and one["items"][0]["place_name"] == name
    high = {**MODEL, "id": "il-hermon-2", "name": "מבנה", "tik": "1", "at": [35.7844, 33.3059], "url": url}
    assert put(client, {**high, "zero": 2023.05}, [pid], "golan").status_code == 200      # the ski site's upper station
    assert put(client, {**high, "zero": 2400}, [pid], "golan").status_code == 422


def test_the_list_shows_settlements_beside_the_committees(client, store):
    url = "https://ngm.bartech-net.co.il/PermitApplicationDetails?Entity_Number=1"
    pid = add_plan(client, store, city="negev", tik="1")
    for i, name in (("neg-beeri-1", "חדר האוכל"), ("neg-beeri-2", "מבנה"), ("neg-nir-oz-1", "מרפאה"), ("neg-other-1", "אחר")):
        r = put(client, {**MODEL, "id": i, "name": name, "tik": "1", "at": [34.4, 31.31], "url": url}, [pid], "negev")
        assert r.status_code == 200, r.text
    d = client.get("/api/building-models").json()
    assert d["cities"] == [{"id": "negev", "name": "הנגב המערבי", "n": 4}]
    assert {p["id"]: (p["name"], p["n"]) for p in d["places"]} == {
        "negev": ("הנגב המערבי", 1), "beeri": ("בארי", 2), "nir-oz": ("ניר עוז", 1)}
    one = client.get("/api/building-models", params={"city": "nir-oz"}).json()
    assert one["total"] == 1 and one["items"][0]["place_name"] == "ניר עוז" and one["items"][0]["city"] == "negev"
    assert client.get("/api/building-models", params={"city": "negev"}).json()["total"] == 4
    assert client.get("/api/building-models", params={"city": "beeri", "q": "מרפאה"}).json()["total"] == 0


# ── built without a plan ─────────────────────────────────────────────────────

SEEN = {**MODEL, "id": "neg-beeri-1-2", "tik": "", "at": [34.49, 31.42], "zero": 86.6, "noplan": 1,
        "url": "https://mg1.gis-net.co.il/NegevMaaraviGis/",
        "vol": {"outline": ["מפת הוועדה", "https://mg1.gis-net.co.il/"], "heights": ["בניין דומה", "https://www.govmap.gov.il/"]}}


def test_a_model_without_a_plan_says_so_and_names_its_sources(client):
    assert put(client, SEEN, city="negev").status_code == 200
    d = client.get(f"/api/building-models/{SEEN['id']}").json()
    assert d["no_plan"] and d["plans"] == [] and "מפת הוועדה" in d["note"] and "בניין דומה" in d["note"]
    assert client.get(f"/api/building-models/{SEEN['id']}/geojson").json()["note"] == d["note"]
    assert client.get("/api/building-models?city=beeri").json()["items"][0]["no_plan"]


@pytest.mark.parametrize("change", [
    {"vol": None}, {"vol": {"outline": SEEN["vol"]["outline"]}}, {"noplan": None}, {"tik": None}, {"tik": "20100"},
    {"vol": {**SEEN["vol"], "heights": ["ראינו", "http://x.test"]}}])
def test_without_a_plan_and_without_sources_it_is_refused(client, change):
    assert put(client, {**SEEN, **change}, city="negev", missing_plan="x").status_code == 422


# ── building files with no model yet ─────────────────────────────────────────

FILE = {"city": "jerusalem", "tik": MODEL["tik"], "name": "בית ספר יסודי, רחביה", "gush": 30025, "helka": 210,
        "source_url": "https://ykpubdata.jerusalem.muni.il/"}
FILES = "/api/building-models/files"


def test_a_building_file_opens_its_plans_until_a_model_takes_them(client, store):
    assert client.post(FILES, json=FILE, headers=WRITE).status_code == 422   # no plan yet
    pid = add_plan(client, store)
    get = lambda: client.get(f"/api/building-models/plans/{pid}/download", follow_redirects=False).status_code  # noqa: E731
    assert get() == 404
    r = client.post(FILES, json=FILE, headers=WRITE)
    assert r.status_code == 200 and r.json()["plans"] == 1
    assert get() == 302
    d = client.get(FILES).json()
    assert d["total"] == 1 and d["places"] == [{"id": "jerusalem", "name": "ירושלים", "n": 1}]
    assert d["items"][0]["plans"][0]["id"] == pid and d["items"][0]["helka"] == 210
    for query, n in (("q=רחביה 1987", 1), ("q=חיפה", 0), ("city=haifa", 0), ("gush=30025&helka=210", 1), ("gush=1", 0)):
        assert client.get(f"{FILES}?{query}").json()["total"] == n, query
    assert put(client, plans=[pid]).status_code == 200
    assert client.get(FILES).json()["total"] == 0 and get() == 302
    client.delete(f"/api/building-models/{MODEL['id']}?city=jerusalem", headers=WRITE)
    assert client.get(FILES).json()["total"] == 1
    assert client.request("DELETE", FILES, params={"city": "jerusalem", "tik": MODEL["tik"]}, headers=WRITE).status_code == 200
    assert client.get(FILES).json()["total"] == 0 and get() == 404


@pytest.mark.parametrize("change", [{"city": "x"}, {"place": "beeri"}, {"at": [34.0, 31.7]}, {"source_url": "http://a.test"},
                                    {"name": "<b>"}, {"name": ""}])
def test_a_wrong_building_file_is_refused(client, store, change):
    add_plan(client, store)
    assert client.post(FILES, json={**FILE, **change}, headers=WRITE).status_code == 422


def test_only_a_models_key_writes_building_files(client):
    assert client.post(FILES, json=FILE).status_code == 403
    assert client.request("DELETE", FILES, params={"city": "jerusalem", "tik": "1"}).status_code == 403


def test_pages_of_building_files(client, store):
    for i in range(3):
        for j in range(2):
            add_plan(client, store, PDF + bytes([i, j]), tik=f"T{i}")
        assert client.post(FILES, json={**FILE, "tik": f"T{i}", "name": f"בניין {i}"}, headers=WRITE).status_code == 200
    d = client.get(f"{FILES}?limit=2&offset=1").json()
    assert d["total"] == 3 and [x["name"] for x in d["items"]] == ["בניין 1", "בניין 2"]
    assert [len(x["plans"]) for x in d["items"]] == [2, 2]


def _summary_without_the_body():
    """The parcel card reads the rows without ``body``."""
    m = BuildingModel(id=SEEN["id"], city="negev", name="מבנה", tik="", lng=34.49, lat=31.42,
                      source_url=SEEN["url"], missing_plan=B.model_note(SEEN))
    d = L.summary(m)
    assert "בניין דומה" in d["note"]
    return d


def test_the_script_sends_building_files_and_models_without_a_plan(client, store, tmp_path):
    (tmp_path / "a.pdf").write_bytes(PDF)
    item = {**FILE, "plans": [{"path": "a.pdf", "source_url": FILE["source_url"]}]}
    assert push.problems("jerusalem", tmp_path, [item]) == []
    assert push.problems("jerusalem", tmp_path, [{**item, "plans": []}]) == [f"{FILE['tik']}: no plan file"]
    assert push.problems("negev", tmp_path, [{"model": SEEN}]) == []
    assert _summary_without_the_body()["no_plan"]
    c = push.Client("http://t", "over_models", _through(client), wait=lambda s: None)
    add_plan(client, store)
    assert c.file("jerusalem", tmp_path, item)["plans"] == 1
    assert client.get(FILES).json()["total"] == 1
