"""The building models' table of the SQL console (alembic 097, building_model_catalog.facts,
building_model_views)."""
import asyncio
import importlib.util
import pathlib
import re

from sqlalchemy import select

from app.models.building_model import BuildingModel
from app.services import building_model_catalog as C
from app.services import building_model_links as L
from app.services import building_model_views as V
from tests.test_building_models import (MODEL, SEEN, SQUARE, add_plan, client, parcels, put, store)  # noqa: F401


def part(k, b, t):
    return {"k": k, "b": b, "t": t, "a": 100, "r": [SQUARE]}


def facts(city="jerusalem", stated=None, **change):
    return C.values(city, {**MODEL, **change}, 1, stated)["facts"]


def test_what_the_body_holds_becomes_columns():
    f = facts(name="בית ספר ומועדון", zero=750.5, zest=1, place="grid", place_m=2, area=[316.5, None], tik2="720046",
              st="הופק או הוצא היתר בנייה", tag="מודל לפי נספח בינוי", more="הגג  משוער.",
              f=[part("basement", -3, 0), part("ground", 0, 3.3), part("roof", 3.3, 5.5)])
    assert f == {
        "place_name": "ירושלים", "city_name": "ירושלים", "archive_name": "ארכיון תיקי הבניין של עיריית ירושלים",
        "basis_name": "תוכנית מתיק הבניין", "system_name": "מערכת של העירייה", "use_names": "חינוך והשכלה; תרבות, קהילה וספורט",
        "permit_name": "הופק או הוצא היתר", "request_status": "הופק או הוצא היתר בנייה", "height_m": 5.5,
        "top_above_sea_m": 756.0, "zero_estimated": True, "has_basement": True, "sloped_roof": True, "area_m2": 316.5,
        "parts": 3, "located_by": "לפי רשת הקואורדינטות שבתוכנית", "location_accuracy_m": 2, "second_tik": "720046",
        "note": "מודל לפי נספח בינוי. הגג משוער"}


def test_what_is_not_known_is_left_out():
    f = facts(name="יפו 37", st="", place="?", place_m="grid", era="check")
    assert not {"use_names", "permit_name", "request_status", "located_by", "location_accuracy_m", "area_m2", "era_name",
                "note", "outline_source"} & set(f)
    assert facts(stated={"use": "hotel"})["use_names"] == "מלונאות ואירוח"


def test_height_is_the_one_the_map_and_the_page_show():
    up = lambda *f, **kw: C.height({**MODEL, "f": list(f), **kw})  # noqa: E731
    assert up(part("basement", -6, 0), part("upper", 0, 9)) == 9
    assert up(part("upper", 27, 185)) == 158                     # a tower that starts above the mall
    assert up(part("basement", -6, -1)) is None
    assert C.height({**SEEN, "f": [part("roof", 3, 3.2)]}) == 3.2   # a shed: the ground is its 0.00


def test_a_model_with_no_plan_names_its_sources_and_no_archive():
    f = C.values("negev", SEEN, 0, None)["facts"]
    assert f["outline_source"] == SEEN["vol"]["outline"][0] and f["height_source"] == SEEN["vol"]["heights"][0]
    assert "archive_name" not in f and f["basis_name"] == "לא לפי תוכנית היתר"


def test_the_outline_comes_with_the_parcels_and_goes_when_the_model_changes(client, store, parcels):  # noqa: F811
    async def outline():
        async with L.async_session() as db:
            return (await db.execute(select(BuildingModel.outline_wkt))).scalar_one()
    pid = add_plan(client, store)
    put(client, plans=[pid])
    assert asyncio.run(outline()) is None
    asyncio.run(L.link_pending())
    assert asyncio.run(outline()) == f"MULTIPOLYGON {MODEL['id']}"
    put(client, plans=[pid])
    assert asyncio.run(outline()) is None


def test_a_model_on_no_parcel_still_gets_its_outline(client, store, parcels):  # noqa: F811
    put(client, {**MODEL, "id": "p-field"}, plans=[add_plan(client, store)])
    asyncio.run(L.link_pending())
    d = client.get("/api/building-models/p-field").json()

    async def outline():
        async with L.async_session() as db:
            return (await db.execute(select(BuildingModel.outline_wkt))).scalar_one()
    assert d["parcels"] == [] and asyncio.run(outline()) == "MULTIPOLYGON p-field"


def _migration(name):
    path = next((pathlib.Path(__file__).parents[1] / "alembic" / "versions").glob(f"{name}_*.py"))
    spec = importlib.util.spec_from_file_location(f"m{name}", path)
    mig = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mig)
    return mig


def _columns(sql):
    """The names a view's outer SELECT gives, in order."""
    text = sql.split("SELECT", 1)[1].split("FROM app.building_models")[0]
    parts, depth, cur = [], 0, ""
    for ch in text:
        depth += {"(": 1, ")": -1}.get(ch, 0)
        if ch == "," and not depth:
            parts.append(cur)
            cur = ""
        else:
            cur += ch
    return [re.split(r"\s+AS\s+|\.", p.strip())[-1].strip() for p in [*parts, cur]]


def test_the_view_grows_only_at_its_end_and_every_column_is_explained():
    new, old = _migration("097"), _migration("092")
    before = _columns(old.VIEW.format(more=", place, basis, system, permit, x AS uses, period, storeys, plan_file"))
    cols = _columns(new.VIEW)
    assert cols[:len(before)] == before and len(set(cols)) == len(cols)
    assert set(cols) == set(V.VIEWS["over_building_models"][1])
    assert set(new.COLUMNS) == {"facts", "outline_wkt"} <= set(BuildingModel.__table__.c.keys())


def test_every_fact_the_view_reads_is_written_and_every_fact_written_is_read():
    read = set(re.findall(r"facts->>'(\w+)'", _migration("097").VIEW))
    written = set(facts(name="בית ספר", place="grid", place_m=2, area=[1, None], tik2="1", st="הופק", more="א", era="oct7"))
    written |= set(C.values("negev", SEEN, 0, None)["facts"])
    assert read == written
