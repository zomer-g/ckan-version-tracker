"""The pieces of underground stations read from plans: the checks, the statements and the wiring (no database)."""
import asyncio
import json

import pytest

from app.services import layer_licences, station_elements as E
from tests.test_road_plans import Conn

RING = [[35.1, 31.8], [35.1, 31.801], [35.11, 31.801], [35.11, 31.8], [35.1, 31.8]]


def feature(ring=RING, **kw):
    p = {"station": "s", "plan": "1", "plan_name": "p", "approved": "", "url": E.SOURCES[1] + "x", "sheet": "חתך", "part": "hall", "name": "n", "kind": "vault",
         "seq": 1, "floor_a": 740, "floor_b": 741, "top_a": 750, "top_b": 751, "how": "read", "status": "built", "note": "", **kw}
    return {"properties": p, "geometry": {"type": "Polygon", "coordinates": [ring]}}


def read(*features):
    return E.rows(json.dumps({"features": list(features)}).encode())


def test_the_file_is_sound():
    out = E.rows()
    assert {r[0] for r in out if r[10] == "planned"} == {"תחנת מרכז העיר", "תחנת החאן", "תחנת לוינסקי", "תחנת קרליבך (הקו הירוק)", "תחנת קפלן", "תחנת כיכר רבין", "תחנת אבן גבירול-ארלוזורוב"}
    by = {r[6]: r for r in out if r[0] == "תחנת ירושלים - יצחק נבון"}
    assert set(E.CAPTIONS) == {*E._TEXT, *E._NUM} and len(by) >= 12
    street, platform = by["entrance"][15], by["platform-north"][15]
    assert 74 < street - platform < 77                                     # how deep the platforms lie


def test_tel_aviv():
    out = E.rows()
    at = {c: i for i, c in enumerate((*E._TEXT, *E._NUM))}
    lrt = [r for r in out if r[at["plan"]] in ("תתל/71/ב", "תתל/102", "תממ/5/1") or r[at["plan"]].startswith("הרשאה ")]
    assert len({r[0] for r in lrt}) == 13
    for name in {r[0] for r in lrt}:
        mine = [r for r in lrt if r[0] == name]
        rail = [r[at["floor_a"]] for r in mine if r[at["kind"]] == "platform"]
        street = [r[at["floor_a"]] for r in mine if r[at["part"]] in ("opening", "entrance-site")]
        assert rail and street and 6 < min(street) - rail[0] < 30, name      # every platform well under its street; Levinsky's, in a cut, by 6.3
        assert {r[at["status"]] for r in mine} == {"built" if rail[0] in (0, -3, -4.5, -9.5, -13.5, -2, 2.5, 0.9) else "planned"}
        parts = {r[at["part"]] for r in mine}
        assert {"lifts", "stairs", "escalators"} <= parts or "לוינסקי" in name, name      # one can always get down to the platform
    assert sum(r[at["part"]] == "opening" for r in lrt) >= 14
    # nothing of the Red Line's heights is said to have been read off a sheet, but in the four stations whose own plans are known
    assert all(r[at["how"]] != "read" for r in lrt if r[at["status"]] == "built" and not r[at["plan"]].startswith("הרשאה "))


def test_the_red_line_by_its_own_plans():
    """Four stations by the plans of 2015: the written heights, every entrance's way down meets the hall, and the hall's meets the platform."""
    at = {c: i for i, c in enumerate((*E._TEXT, *E._NUM))}
    for name, platform, hall, doors in (("תחנת אלנבי", .35, 12.95, 3), ("תחנת יהודית", -4.15, 8.45, 4), ("תחנת שאול המלך", -9.15, 3.45, 3), ("תחנת ארלוזורוב (הקו האדום)", -13.15, -.55, 2)):
        mine = [r for r in E.rows() if r[0] == name]
        assert all(r[at["plan"]].startswith("הרשאה 201511") for r in mine)
        assert {r[at["top_a"]] for r in mine if r[at["kind"]] == "platform"} == {platform}
        assert {r[at["floor_a"]] for r in mine if r[at["part"]] == "hall"} == {hall}
        assert sum(r[at["part"]] == "opening" for r in mine) == doors and not any(r[at["part"]] == "entrance-site" for r in mine)
        ends = [{r[at["top_a"]], r[at["top_b"]]} for r in mine if r[at["part"]] in ("stairs", "escalators")]
        assert {platform, hall} in ends and all(any(f == r[at["floor_a"]] for e in ends for f in e) for r in mine if r[at["part"]] == "opening")


def test_two_sets_in_the_east():
    """In the three stations east of Tel Aviv the stairs, the escalators and the lift here go between the platform and the hall only."""
    at = {c: i for i, c in enumerate((*E._TEXT, *E._NUM))}
    for name in ("תחנת אבא הלל", "תחנת ביאליק", "תחנת בן גוריון"):
        mine = [r for r in E.rows() if r[0] == name]
        hall, platform = (next(r for r in mine if r[at["part"]] == p) for p in ("hall", "platform-north"))
        for r in mine:
            if r[at["part"]] in ("stairs", "escalators"):
                assert {r[at["top_a"]], r[at["top_b"]]} == {hall[at["floor_a"]], platform[at["top_a"]]}
            if r[at["part"]] == "lifts":
                assert r[at["floor_a"]] == platform[at["top_a"]] and hall[at["floor_a"]] < r[at["top_a"]] < hall[at["top_a"]]
            assert r[at["how"]] == "assumed" and r[at["note"]]


def test_good_rows():
    assert len(read(feature(), feature(seq=2, how="assumed", note="n"))[0]) == len(E._TEXT) + len(E._NUM) + 1


@pytest.mark.parametrize("change", [{"url": "https://example.com/"}, {"kind": "room"}, {"how": "assumed"}, {"how": "guess"}, {"status": "soon"}, {"top_a": 700}, {"floor_b": None}, {"name": ""},
                                    {"ring": RING[:4]}, {"ring": [[10, 10]] * 5}])
def test_a_bad_row_is_refused(change):
    with pytest.raises(ValueError):
        read(feature(**change))


def test_twice_is_refused():
    with pytest.raises(ValueError):
        read(feature(), feature())


def test_load():
    c = Conn()
    assert asyncio.run(E.load(c, ext="public", role="ro")) == len(E.rows())
    insert = next(s for s in c.sql if s.startswith("INSERT"))
    assert f"ST_GeomFromGeoJSON(${len(c.data[0])}::text)" in insert and f"${len(c.data[0]) + 1}" not in insert
    assert any("geometry(Polygon, 4326)" in s for s in c.sql)
    assert asyncio.run(E.load(c, ext="public")) is None


def test_licence_names_the_source():
    out = layer_licences.auto_licence({"table": E.TABLE, "source_type": "over", "source_url": E.SOURCE_URL})
    assert out["owner"] == E.OWNER and "ירושלים" in out["credit"]
