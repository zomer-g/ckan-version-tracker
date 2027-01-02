"""The planned railway tracks: the checks, the statements and the wiring (no database)."""
import asyncio
import json

import pytest

from app.services import layer_licences, rail_tracks as R, road_plans
from tests.test_road_plans import Conn

LINE = [[35.2, 31.78], [35.21, 31.78]]


def feature(line=LINE, **kw):
    p = {"plan": "1", "plan_name": "p", "approved": "2024-08-14", "url": road_plans.SOURCE_URL + "x", "sheet": "s", "track": "1", "name": "n", "kind": "passenger",
         "status": "planned", "how": "read", "note": "", "heights": "700 701.5", "width": 8, **kw}
    return {"properties": p, "geometry": {"type": "LineString", "coordinates": line}}


def read(*features):
    return R.rows(json.dumps({"features": list(features)}).encode())


def test_the_file_is_sound():
    out = {r[5]: r for r in R.rows()}
    assert set(R.CAPTIONS) == {*R._TEXT, "width"} and len(out) == 18
    h = [float(v) for v in out["1"][11].split()]
    assert max(h) < 740 and 685 < h[-1] < 687                               # from the platforms at Navon down to the plan's end


def test_tel_aviv():
    """Steps and grades a tram can climb, and the heights the sheets write at the crossing of the two lines."""
    for r in R.rows():
        if not r[5].startswith(("ירוק", "אדום")):
            continue
        h, line = [float(v) for v in r[11].split()], json.loads(r[13])["coordinates"]
        d = [((b[0] - a[0]) * 94400) ** 2 + ((b[1] - a[1]) * 110900) ** 2 for a, b in zip(line, line[1:])]
        assert all(1 < v ** .5 < 75 for v in d) and all(abs(b - a) < .065 * v ** .5 for a, b, v in zip(h, h[1:], d) if v > 9), r[5]
        assert (r[8] == "planned") == r[5].startswith("ירוק") and (r[8] == "planned" or r[9] == "assumed")
        if r[5].startswith("ירוק"):
            assert 7.5 in h and min(h) == -10.45
        if r[5].startswith("אדום-מרכז"):
            assert h[0] == -3


def test_good_rows():
    assert len(read(feature(), feature(track="2", how="calculated", note="n"))[0]) == len(R._TEXT) + 2


@pytest.mark.parametrize("change", [{"url": "https://example.com/"}, {"kind": "tram"}, {"status": "soon"}, {"how": "calculated"}, {"heights": "700"}, {"heights": "700 x"},
                                    {"heights": "700 9000"}, {"heights": None}, {"width": 0}, {"name": ""}, {"line": [[10, 10], [11, 11]]}])
def test_a_bad_row_is_refused(change):
    with pytest.raises(ValueError):
        read(feature(**change))


def test_twice_is_refused():
    with pytest.raises(ValueError):
        read(feature(), feature())


def test_load():
    c = Conn()
    assert asyncio.run(R.load(c, ext="public", role="ro")) == len(R.rows())
    insert = next(s for s in c.sql if s.startswith("INSERT"))
    assert f"ST_GeomFromGeoJSON(${len(c.data[0])}::text)" in insert and f"${len(c.data[0]) + 1}" not in insert
    assert any("geometry(LineString, 4326)" in s for s in c.sql)
    assert asyncio.run(R.load(c, ext="public")) is None


def test_licence_names_the_source():
    out = layer_licences.auto_licence({"table": R.TABLE, "source_type": "over", "source_url": road_plans.SOURCE_URL})
    assert out["owner"] == road_plans.OWNER
