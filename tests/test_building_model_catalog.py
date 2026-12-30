"""The catalogue of the building models: the rules, the upload, the filters and the search
(app/services/building_model_catalog.py, building_model_filters.py)."""
import asyncio
import importlib.util
import pathlib
import re

import pytest
from sqlalchemy import update

from app.models.building_model import BuildingModel, BuildingModelParcel
from app.services import building_model_catalog as C
from app.services import building_model_filters as F
from app.services import building_models as B
from scripts import push_building_models as push
from tests.test_building_models import (MODEL, PDF, SEEN, _through, add_plan, client, put, store)  # noqa: F401

LIST = "/api/building-models"
BARTECH = "https://ngm.bartech-net.co.il/PermitApplicationDetails?Entity_Number=1"
MAVAT = {**MODEL, "id": "p-101-1", "name": "מגדל, רוממה", "tik": "101-0055632", "year": 2015, "floors": 30,
         "url": "https://mavat.iplan.gov.il/SV4/1/1/310", "st": "תוכנית מאושרת"}
HOUSE = {**MODEL, "id": "neg-beeri-7", "name": "מבנה, קיבוץ בארי", "tik": "920320", "year": 1992, "floors": 1,
         "at": [34.49, 31.42], "url": BARTECH}


# ── the rules ────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("city,m,want", [
    ("jerusalem", {**MODEL, "st": "הופק או הוצא היתר בנייה", "floors": 4}, ("permit_plan", "own", "issued", "1980s", "3_5")),
    ("jerusalem", {**MODEL, "st": "הוכנה טיוטת היתר בנייה"}, ("permit_plan", "own", "draft", "1980s", "unknown")),
    ("jerusalem", {**MODEL, "st": "משהו חדש", "year": None, "floors": 0}, ("permit_plan", "own", "unknown", "unknown", "unknown")),
    ("jerusalem", MAVAT, ("mavat_plan", "mavat", "not_a_request", "2010s", "from_21")),
    ("negev", HOUSE, ("permit_plan", "bartech", "unknown", "1990s", "1")),
    ("negev", {**HOUSE, "vol": SEEN["vol"]}, ("plan_and_map", "bartech", "unknown", "1990s", "1")),
    ("negev", {**SEEN, "year": None}, ("no_plan", "none", "unknown", "unknown", "unknown")),
    ("ramatgan", {**MODEL, "url": "https://handasa.ramat-gan.muni.il/tikbinyan/#building/1"}, ("permit_plan", "complot", "unknown", "1980s", "unknown")),
    ("telaviv", {**MODEL, "url": "https://handasa.tel-aviv.gov.il/x"}, ("permit_plan", "own", "unknown", "1980s", "unknown")),
    # An address nobody knows is not taken for the committee's own archive.
    ("haifa", {**MODEL, "url": "https://bartech-net.co.il.example.com/x"}, ("unknown", "unknown", "unknown", "1980s", "unknown")),
])
def test_what_the_data_tells(city, m, want):
    d = C.derive(city, m)
    assert (d["basis"], d["system"], d["permit"], d["period"], d["storeys"]) == want


@pytest.mark.parametrize("name,uses", [
    ("מבנה, קיבוץ בארי", ["unknown"]), ("מגדל משה אביב", ["unknown"]), ("יפו 37", ["unknown"]),
    ("בניין מגורים ומסחר, דרך יריחו", ["home", "office_trade"]),
    ("ממ\"ד, נתיב העשרה", ["shelter"]), ("ממ״ד, נתיב העשרה", ["shelter"]),
    ("אולם הספורט של בית ספר אפרתה", ["education", "culture"]),
    ("בניין 32, כיתות ומועדון הסגל, אוניברסיטת בן-גוריון", ["education", "culture"]),
    ("בית דו-משפחתי, ששת הימים 42", ["home"]),
    ("מבנה משרדים ליד בניין הכיתות, אוניברסיטת בן-גוריון", ["office_trade"]),
    # A street's name is not a use.
    ("בניין מדורג, רחוב בית הכנסת 6", ["unknown"]), ("בניין, התעשייה 12, תלפיות", ["unknown"]),
    ("מלון תיאטרון, רחוב שופן", ["hotel"]),
])
def test_the_use_is_read_from_the_name_only_when_it_says_so(name, uses):
    assert C.derive("jerusalem", {**MODEL, "name": name})["use"] == uses


def test_every_value_is_of_the_fixed_lists_and_fits_its_column():
    for city, m in (("jerusalem", MODEL), ("jerusalem", MAVAT), ("negev", HOUSE), ("negev", SEEN)):
        v = C.values(city, m, 0, None)
        for facet, (_, labels) in C.FACETS.items():
            got = city if facet == "committee" else v["uses"].split() if facet == "use" else v[facet]
            assert set([got] if isinstance(got, str) else got) <= set(labels), facet
    for facet, (_, labels) in C.FACETS.items():
        assert facet in ("place", "committee", "use") or all(len(k) <= 16 for k in labels)
    every = C.values("jerusalem", {**MODEL, "name": "אבג דהו זחט " * 25}, 1, {"use": [u for u in C.FACETS["use"][1]]})
    assert len(every["uses"]) <= 200 and len(every["search"]) <= 2000


def test_no_label_says_that_a_building_has_no_permit():
    text = " ".join(label for _, labels in C.FACETS.values() for label in labels.values())
    assert not re.search("ללא היתר|בלי היתר|אין היתר", text) and "—" not in text


def test_a_plan_that_is_not_attached_is_not_a_model_without_a_plan():
    assert C.values("jerusalem", MODEL, 0, None)["plan_file"] == "not_attached"
    assert C.values("jerusalem", MODEL, 2, None)["plan_file"] == "attached"
    assert C.values("negev", SEEN, 0, None)["plan_file"] == "no_plan"


# ── the upload ───────────────────────────────────────────────────────────────

def tags(client, mid):  # noqa: F811
    out = {}
    for t in client.get(f"{LIST}/{mid}").json()["tags"]:
        out.setdefault(t["facet"], []).append(t["value"])
    return out


def test_an_old_upload_is_catalogued_and_told_what_is_unknown(client, store):  # noqa: F811
    r = put(client, plans=[add_plan(client, store)]).json()
    assert "use" in r["unknown"] and "permit" in r["unknown"] and "basis" not in r["unknown"]
    assert tags(client, MODEL["id"]) == {
        "basis": ["permit_plan"], "place": ["jerusalem"], "committee": ["jerusalem"], "system": ["own"],
        "period": ["1980s"], "plan_file": ["attached"]}


def test_what_the_uploader_states_wins_and_stays_until_it_is_taken_back(client, store):  # noqa: F811
    pid = add_plan(client, store)
    assert put(client, plans=[pid], catalog={"use": ["health", "home"], "permit": "issued"}).status_code == 200
    assert tags(client, MODEL["id"])["use"] == ["home", "health"]
    put(client, {**MODEL, "name": "בית כנסת"}, plans=[pid])            # an old uploader says nothing of it
    assert tags(client, MODEL["id"])["use"] == ["home", "health"]
    put(client, {**MODEL, "name": "בית כנסת"}, plans=[pid], catalog={})
    assert tags(client, MODEL["id"])["use"] == ["religion"]


@pytest.mark.parametrize("bad", [
    {"use": "מגורים"}, {"use": []}, {"use": ["home", "unknown"]}, {"permit": ["issued"]}, {"basis": "no_plan"},
    {"plan_file": "attached"}, {"committee": "haifa"}, {"x": "y"}])
def test_a_wrong_category_is_refused_and_nothing_is_written(client, store, bad):  # noqa: F811
    r = put(client, plans=[add_plan(client, store)], catalog=bad)
    assert r.status_code == 422 and "catalog." in r.json()["detail"]
    assert client.get(LIST).json()["total"] == 0


def test_the_script_sends_what_is_stated_and_refuses_what_is_wrong(client, store, tmp_path, capsys):  # noqa: F811
    (tmp_path / "a.pdf").write_bytes(PDF)
    item = {"model": MODEL, "plans": [{"path": "a.pdf", "source_url": "https://x.example/1"}], "catalog": {"use": "hotel"}}
    assert push.problems("jerusalem", tmp_path, [item]) == []
    assert "catalog.use" in push.problems("jerusalem", tmp_path, [{**item, "catalog": {"use": "x"}}])[0]
    add_plan(client, store)
    push.Client("http://t", "over_models", _through(client), wait=lambda s: None).model("jerusalem", tmp_path, item)
    assert tags(client, MODEL["id"])["use"] == ["hotel"]


# ── the backfill ─────────────────────────────────────────────────────────────

def _sql(*statements):
    async def go():
        async with F.background_session() as db:
            for s in statements:
                await db.execute(s) if not isinstance(s, BuildingModelParcel) else db.add(s)
            await db.commit()
    asyncio.run(go())


@pytest.fixture()
def db(client, monkeypatch):  # noqa: F811
    from app.services import building_model_links as L
    monkeypatch.setattr(F, "background_session", L.background_session)
    monkeypatch.setattr(F, "BATCH", 2)


def test_older_rows_are_filled_once_and_the_map_is_not_told_of_a_change(client, store, db):  # noqa: F811
    pid = add_plan(client, store)
    for i in range(5):
        put(client, {**MODEL, "id": f"p-{i}", "name": "בית ספר"}, plans=[pid])
    put(client, SEEN, city="negev")
    etag = client.get(f"{LIST}/export").headers["etag"]
    _sql(update(BuildingModel).values(**{k: None for k in C.values("negev", SEEN, 0, None)}))
    got = {f["id"]: {v["id"]: v["n"] for v in f["values"]} for f in client.get(LIST).json()["facets"]}
    assert got["basis"] == {"unknown": 6}                              # before: unknown, never missing
    assert asyncio.run(F.backfill()) == 6 and asyncio.run(F.backfill()) == 0
    got = {f["id"]: {v["id"]: v["n"] for v in f["values"]} for f in client.get(LIST).json()["facets"]}
    assert got["basis"] == {"permit_plan": 5, "no_plan": 1} and got["plan_file"] == {"attached": 5, "no_plan": 1}
    assert client.get(f"{LIST}/export").headers["etag"] == etag


def test_new_rules_keep_what_was_stated(client, store, db, monkeypatch):  # noqa: F811
    put(client, plans=[add_plan(client, store)], catalog={"use": "hotel"})
    monkeypatch.setattr(F, "RULES", 99)
    monkeypatch.setattr(C, "RULES", 99)
    assert asyncio.run(F.backfill()) == 1
    assert tags(client, MODEL["id"])["use"] == ["hotel"]


# ── the list ─────────────────────────────────────────────────────────────────

@pytest.fixture()
def some(client, store):  # noqa: F811
    j = add_plan(client, store)
    n = add_plan(client, store, city="negev", tik="920320")
    put(client, {**MODEL, "st": "הופק או הוצא היתר בנייה", "name": 'בית ספר "אוהל שרה", הרב צדקה 13'}, plans=[j])
    put(client, MAVAT, plans=[j])
    put(client, HOUSE, [n], "negev")
    put(client, SEEN, city="negev")
    _sql_parcel = BuildingModelParcel(model_id=MODEL["id"], parcel_key="30001-0-5", gush=30001, helka=5, share=1.0)
    return _sql_parcel


def ids(client, **q):  # noqa: F811
    r = client.get(LIST, params=q)
    assert r.status_code == 200, r.text
    return {i["id"] for i in r.json()["items"]}


def test_filters_narrow_each_other_and_the_counts_say_what_would_come(client, some):  # noqa: F811
    j, mv, h, s = MODEL["id"], MAVAT["id"], HOUSE["id"], SEEN["id"]
    assert ids(client, basis="no_plan") == {s} and ids(client, basis="mavat_plan") == {mv}
    assert ids(client, basis="no_plan,mavat_plan") == {s, mv}
    assert ids(client, system="bartech") == {h} and ids(client, committee="negev") == {h, s}
    assert ids(client, committee="negev", basis="permit_plan") == {h}
    assert ids(client, committee="jerusalem", basis="no_plan") == set()
    assert ids(client, use="education", permit="issued", period="1980s") == {j}
    d = client.get(LIST, params={"committee": "negev", "basis": "no_plan"}).json()
    n = {f["id"]: {v["id"]: v["n"] for v in f["values"]} for f in d["facets"]}
    assert n["basis"] == {"permit_plan": 1, "no_plan": 1}              # of the Negev, whatever its basis
    assert n["committee"] == {"negev": 1}                              # without a plan, in every place
    for f in d["facets"]:
        for v in f["values"]:
            alone = {k: x for k, x in (("committee", "negev"), ("basis", "no_plan")) if k != f["id"]}
            assert len(ids(client, **alone, **{f["id"]: v["id"]})) == v["n"], (f["id"], v)
    assert client.get(LIST, params={"basis": "ללא היתר"}).status_code == 422


def test_the_old_city_links_keep_working(client, some):  # noqa: F811
    d = client.get(LIST, params={"city": "beeri"}).json()
    assert d["total"] == 2 and d["chosen"] == {"place": ["beeri"]}
    d = client.get(LIST, params={"city": "negev"}).json()
    assert d["total"] == 2 and d["chosen"] == {"committee": ["negev"]}
    assert client.get(LIST, params={"city": "nowhere"}).json()["total"] == 0


@pytest.mark.parametrize("q", ["אוהל שרה", "״אוהל שרה״", "בבית הספר", "בתי ספר ירושלים", "רחוב הרב צדקה 13",
                               "1987/0700", "1987/0700.00", "19870700", "תיק 0700", "גוש 30001 חלקה 5", "30001/5", "גוש 30001", "30001"])
def test_a_building_is_found_however_it_is_typed(client, store, db, some, q):  # noqa: F811
    _sql(some)
    assert ids(client, q=q) == {MODEL["id"]}, q


@pytest.mark.parametrize("q,want", [("ועדת נגב מערבי", {HOUSE["id"], SEEN["id"]}), ("בר טכנולוגיה", {HOUSE["id"]}),
                                    ("920320", {HOUSE["id"]}), ("מבא\"ת", {MAVAT["id"]}), ("בארי", {HOUSE["id"], SEEN["id"]}),
                                    ("גוש 30001 חלקה 6", set()), ("צדקה 3", set()), ("%", set()), ("_", set()), ("אין כזה", set())])
def test_the_search_knows_places_committees_and_systems(client, store, db, some, q, want):  # noqa: F811
    _sql(some)
    assert ids(client, q=q) == want


# ── the migration ────────────────────────────────────────────────────────────

def test_the_migration_makes_every_column_the_catalogue_writes():
    path = pathlib.Path(__file__).parents[1] / "alembic" / "versions" / "092_building_model_catalog.py"
    spec = importlib.util.spec_from_file_location("m092", path)
    mig = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mig)
    assert mig.down_revision == "091"
    # "sketch" came with 093 (tests/test_building_model_sketch.py), "facts" with 097 (test_building_model_views.py).
    assert set(mig.COLUMNS) | {"sketch", "facts"} == set(C.values("negev", SEEN, 0, None))
    table = BuildingModel.__table__.c
    for name, kind in mig.COLUMNS.items():
        size = re.search(r"\((\d+)\)", kind)
        assert not size or table[name].type.length == int(size[1]), name
    assert B.CITIES.keys() == C.FACETS["committee"][1].keys()


def test_a_mavat_plan_is_told_by_its_address_in_every_city(client, store):  # noqa: F811
    for city in B.CITIES:
        d = C.derive(city, MAVAT)
        assert (d["basis"], d["system"]) == ("mavat_plan", "mavat"), city
    m = {**MAVAT, "id": "tlv-507-0271700", "tik": "507-0271700", "src_name": "מינהל התכנון", "at": [34.79, 32.07]}
    r = put(client, m, plans=[add_plan(client, store, city="telaviv", tik=m["tik"])], city="telaviv")
    assert r.status_code == 200, r.text
    assert ids(client, basis="mavat_plan", committee="telaviv", place="telaviv") == {m["id"]}
    assert ids(client, q="507-0271700") == {m["id"]}
    assert client.get(f"{LIST}/{m['id']}").json()["source_url"] == MAVAT["url"]
