"""The elements of bridges read from plans: the checks, the statements and the wiring (no database)."""
import asyncio
import json

import pytest

from app.services import bridge_elements as B, layer_licences
from tests.test_road_plans import Conn


def feature(**kw):
    p = {"plan": "1", "plan_name": "p", "approved": "", "url": B.SOURCE_URL + "x", "sheet": "חתך 1", "bridge": "b", "osm_way": "5;6", "role": "deck",
         "line": "A", "road": "r", "kind": "road", "element": "surface", "station": 0, "side": 0, "value": 100.5, "how": "read", "note": "", **kw}
    return {"properties": p, "geometry": {"coordinates": [35.1, 31.8]}}


def read(*features):
    return B.rows(json.dumps({"features": list(features)}).encode())


def test_the_file_is_sound():
    B.rows()


def test_good_rows():
    out = read(feature(), feature(element="depth", value=1.8, how="calculated", note="n"), feature(element="pier", value=None),
               feature(role="under", element="clearance", value=5.2), feature(element="underside", value=None, how="missing", sheet=""))
    assert len(out) == 5 and all(len(r) == len(B._TEXT) + 5 for r in out)
    assert set(B.CAPTIONS) == {*B._TEXT, "station", "side", "value"}


@pytest.mark.parametrize("change", [
    {"url": "https://example.com/"}, {"element": "guess"}, {"how": "assumed"}, {"how": "missing"}, {"value": None}, {"value": 9000}, {"sheet": ""}, {"how": "calculated"},
    {"element": "pier"}, {"element": "clearance", "value": 5}, {"role": "under", "element": "depth", "value": 2}, {"osm_way": "x"}, {"side": 99}, {"kind": "path"}])
def test_a_bad_row_is_refused(change):
    with pytest.raises(ValueError):
        read(feature(**change))


def test_twice_is_refused():
    with pytest.raises(ValueError):
        read(feature(), feature())


def test_load(tmp_path, monkeypatch):
    f = tmp_path / "x.geojson"
    monkeypatch.setattr(B, "FILE", f)
    f.write_text(json.dumps({"features": []}), encoding="utf-8")
    c = Conn()
    assert asyncio.run(B.load(c, ext="public")) is None and not c.sql         # nothing read yet: no table
    f.write_text(json.dumps({"features": [feature()]}), encoding="utf-8")
    assert asyncio.run(B.load(c, ext="public", role="ro")) == 1
    insert = next(s for s in c.sql if s.startswith("INSERT"))
    assert f"${len(c.data[0])})" in insert and f"${len(c.data[0]) + 1}" not in insert
    assert asyncio.run(B.load(c, ext="public")) is None


def test_licence_names_the_source():
    out = layer_licences.auto_licence({"table": B.TABLE, "source_type": "over", "source_url": B.SOURCE_URL})
    assert out["owner"] == B.OWNER and "מבא״ת" in out["credit"]


def test_the_ground_is_only_under_a_bridge():
    """A line of kind `ground` is the ground along the bridge; a deck is a road's or a railway's."""
    for f in B.json.loads(B.FILE.read_bytes())["features"]:
        if f["properties"]["kind"] == "ground":
            assert B.rows(B.json.dumps({"features": [f]}).encode())
            f["properties"]["role"] = "deck"
            with pytest.raises(ValueError):
                B.rows(B.json.dumps({"features": [f]}).encode())
            break
    else:
        pytest.fail("no ground line in the file")
