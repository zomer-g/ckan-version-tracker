"""The aviation page: NOTAM states and shapes, the layer files, and the wiring."""
import json
import os

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api import seo as seo_api
from app.api.aviation import router
from app.services import aviation, seo

NOW = "2026-12-28T19:00Z"
FRONT = os.path.join(os.path.dirname(__file__), "..", "frontend", "src")


def row(nid="A0001/26", **kw):
    return {**dict.fromkeys(aviation._NOTAM_COLS, ""), "notam_id": nid, "notam_type": "N",
            "valid_from": "2026-12-01T00:00Z", "valid_to": "2027-01-01T00:00Z",
            "estimated_end": "לא", "first_seen": "2026-12-28 18:44", **kw}


@pytest.fixture
def client():
    from app.rate_limit import limiter
    app = FastAPI()
    app.state.limiter = limiter
    app.include_router(router)
    aviation._cache.clear()
    yield TestClient(app)
    aviation._cache.clear()


@pytest.mark.parametrize("change,state", [
    ({}, "active"),
    ({"valid_to": "", "permanent": "כן"}, "active"),
    ({"valid_from": "2026-12-29T00:00Z"}, "future"),
    ({"valid_to": "2026-12-28T18:59Z"}, "ended"),
    ({"valid_to": "2026-12-28T18:59Z", "estimated_end": "כן"}, "overdue"),
    ({"notam_type": "C"}, "replaced"),
])
def test_the_state_of_a_notam(change, state):
    assert aviation.with_status([row(**change)], NOW)[0]["status"] == state


def test_a_replacement_ends_the_old_one_only_once_it_started():
    def old(start):
        rows = [row(), row("A0002/26", notam_type="R", refers_to="A0001/26", valid_from=start)]
        return aviation.with_status(rows, NOW)[0]["status"]
    assert old("2026-12-28T00:00Z") == "replaced"
    assert old("2026-12-30T00:00Z") == "active"


def test_shapes():
    assert aviation.shape("POLYGON ((34.1 31, 34.2 31, 34.2 31.1, 34.1 31))") == {
        "type": "Polygon", "coordinates": [[[34.1, 31], [34.2, 31], [34.2, 31.1], [34.1, 31]]]}
    assert aviation.shape("MULTIPOINT ((34.1 31), (34.2 32))")["coordinates"] == [[34.1, 31], [34.2, 32]]
    for bad in ("", None, "LINESTRING (1 2, 3 4)", "POLYGON ((a b))",
                "POLYGON ((0 0, 1 0, 1 1, 0 0), (0 0, 1 0, 1 1, 0 0))"):
        assert aviation.shape(bad) is None


def test_notams_over_http(client, monkeypatch):
    async def rows(source, cols):
        return [row(), row("C0002/26", created="2026-12-28T00:00Z",
                           geometry_wkt="MULTIPOINT ((34.1 31))")]
    monkeypatch.setattr(aviation, "_rows", rows)
    out = client.get("/api/aviation/notams").json()
    assert [r["notam_id"] for r in out["rows"]] == ["C0002/26", "A0001/26"]
    assert out["rows"][0]["geometry"]["type"] == "MultiPoint" and out["rows"][1]["geometry"] is None
    assert out["changed"] == "2026-12-28 18:44"


def test_the_geojson_has_only_what_is_in_force_and_drawable(client, monkeypatch):
    at = {"geometry_wkt": "MULTIPOINT ((34.1 31))", "valid_from": "2020-01-01T00:00Z",
          "valid_to": "2099-01-01T00:00Z"}
    past = {**at, "valid_to": "2020-02-01T00:00Z"}

    async def rows(source, cols):
        return [row("A1/26", **at), row("A2/26", **{**at, "geometry_wkt": ""}), row("A3/26", **past),
                row("A4/26", **past, estimated_end="כן"),
                row("A5/26", **{**at, "valid_from": "2098-01-01T00:00Z"}),
                row("A6/26", **at), row("A7/26", **at, notam_type="C", refers_to="A6/26")]
    monkeypatch.setattr(aviation, "_rows", rows)
    r = client.get("/api/aviation/notams.geojson")
    out = r.json()
    assert r.headers["content-type"] == "application/geo+json"
    assert {f["id"]: f["properties"]["status"] for f in out["features"]} == {
        "A1/26": "active", "A4/26": "overdue"}
    assert (out["in_force"], out["without_shape"]) == (3, 1)
    assert out["data_as_of"] == "2026-12-28T18:44Z" == out["features"][0]["properties"]["data_as_of"]
    assert out["features"][0]["geometry"] == {"type": "MultiPoint", "coordinates": [[34.1, 31]]}


def test_the_layer_files_agree_with_the_index(client):
    index = client.get("/api/aviation/layers").json()
    assert len(index["layers"]) == 19
    for x in index["layers"]:
        r = client.get(f"/api/aviation/layers/{x['key']}.geojson")
        feats = json.loads(r.text)["features"]
        states = [f["properties"]["status"] for f in feats]
        assert (len(feats), *(states.count(s) for s in ("matched", "review", "unchecked"))) == (
            x["records"], x["matched"], x["review"], x["unchecked"]), x["key"]
        assert sum(bool(f["geometry"]) for f in feats) == x["shapes"]
        assert len({f["id"] for f in feats}) == len(feats), x["key"]
        for f in feats:
            if f["geometry"]:
                lon, lat = _first(f["geometry"]["coordinates"])
                assert 31 < lon < 37 and 29 < lat < 34.5, f["id"]


def _first(c):
    return c if isinstance(c[0], (int, float)) else _first(c[0])


def test_the_two_crossed_shapes_are_marked_for_review():
    for key, fid in (("nature_areas", "aip-il:LLP2077"), ("control_zones", "aip-il:ctr:CTR-LLHZ-הרצליה")):
        feats = json.loads(aviation.layer_path(key).read_text(encoding="utf-8"))["features"]
        assert next(f for f in feats if f["id"] == fid)["properties"]["status"] == "review"


def test_heights_say_what_the_source_said():
    def props(key):
        feats = json.loads(aviation.layer_path(key).read_text(encoding="utf-8"))["features"]
        return [f["properties"] for f in feats]
    areas = props("restricted_areas")
    assert all(p.get("lower") and p.get("upper") for p in areas)
    assert next(p for p in areas if p["designator"] == "LLR36")["upper"] == "ללא הגבלת גובה"
    assert sum(p["upper"] == "ללא הגבלת גובה" for p in areas) == 9
    assert all("lower" not in p for p in props("airfields") + props("cvfr_routes"))
    assert next(p for p in props("airfields") if p["designator"] == "LLHZ")["elevation"].startswith("121 ")


def test_heights_for_drawing_agree_with_the_text():
    """Every limit that is written also has its number, and only then."""
    both = 0
    for x in aviation.layer_index()["layers"]:
        feats = json.loads(aviation.layer_path(x["key"]).read_text(encoding="utf-8"))["features"]
        for f in feats:
            p = f["properties"]
            for side in ("lower", "upper"):
                text, m, ref = (p.get(side + s) for s in ("", "_m", "_ref"))
                if not text:
                    assert m is None and ref is None, f["id"]
                elif text == "ללא הגבלת גובה":
                    assert (m, ref) == (None, "unlimited"), f["id"]
                elif text.startswith("FL"):
                    assert (m, ref) == (round(int(text[2:]) * 30.48, 1), "pressure")
                elif text.startswith("פני"):
                    assert (m, ref) == (0, {"פני הים": "amsl", "פני הקרקע": "ground"}.get(text, "surface"))
                else:
                    feet, where = text.split(" רגל ")
                    assert (m, ref) == (round(int(feet.replace(",", "")) * 0.3048, 1),
                                        {"מעל פני הים": "amsl", "מעל הקרקע": "ground"}[where]), f["id"]
            if f["geometry"] and "Polygon" in f["geometry"]["type"] and p.get("lower") and p.get("upper"):
                both += 1
                if p["lower_ref"] == p["upper_ref"]:
                    assert p["lower_m"] < p["upper_m"], f["id"]
    assert both == 800


@pytest.mark.parametrize("key", ["index", "..%2F..%2Fcrime_outcomes", "nope"])
def test_only_listed_layers_are_served(client, key):
    assert client.get(f"/api/aviation/layers/{key}.geojson").status_code == 404


def test_the_page_is_published_everywhere_at_once():
    meta = seo._STATIC["/projects/aviation"]
    assert not meta.noindex and "לא לניווט" in meta.description
    assert '("/projects/aviation",' in open(seo_api.__file__, encoding="utf-8").read()

    def read(*p):
        return open(os.path.join(FRONT, *p), encoding="utf-8").read()
    assert seo.AVIATION_TITLE in read("pages", "aviation", "AviationPage.tsx")
    assert '"/projects/aviation"' in read("components", "Navbar.tsx")
    assert '"/projects/aviation"' in read("App.tsx")
