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
    assert len(index["layers"]) == 24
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
    # heights the extraction read wrongly, as the page has them (READ_AGAIN)
    low = {p["designator"]: p for p in props("airfields") if p.get("designator") in ("LLMZ", "LLEY")}
    assert {c: p["elevation"] for c, p in low.items()} == {
        "LLMZ": "1,233 רגל מתחת לפני הים", "LLEY": "177 רגל מתחת לפני הים"}
    assert all("limits_note" not in p for p in low.values())
    kziot = next(p for p in props("airfields") if p["designator"] == "LLKZ")
    assert kziot["elevation"] == "כ-900 רגל מעל פני הים" and "limits_note" not in kziot
    hadassah = {p["name"]: p["elevation"] for p in props("helipads") if p["designator"] == "LLHD"}
    assert {n[-8:].strip("( )"): v[:5] for n, v in hadassah.items()} == {"קרקעי": "2,088", "מוגבה": "2,379"}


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


def test_the_planning_limits_say_where_they_are_from():
    plans = [x for x in aviation.layer_index()["layers"] if x.get("dataset_id")]
    assert [(x["key"], x["records"]) for x in plans] == [
        ("herzliya_height", 7), ("herzliya_noise", 4), ("natbag_limits", 2), ("natbag_noise", 4),
        ("natbag_height", 22)]
    tab = open(os.path.join(FRONT, "pages", "aviation", "MapTab.tsx"), encoding="utf-8").read()
    for x in plans:
        assert tab.count(x["key"]) == 2, x["key"]  # its colour and its group
        feats = json.loads(aviation.layer_path(x["key"]).read_text(encoding="utf-8"))["features"]
        for p in (f["properties"] for f in feats):
            assert "התכנית עצמה" in p["warning"] and p["source_url"].startswith("https://")
            assert p["geometry_source"] and "lower_m" not in p and "upper_m" not in p
        kinds = {f["geometry"]["type"] for f in feats}
        # Plan 3/21 published lines for Ben Gurion, and they stay lines.
        assert kinds == {"MultiLineString" if x["plan"] == 'תמ"מ 3/21' else "MultiPolygon"}


def test_ben_gurion_heights_are_the_plans_own():
    """TAMA 2/4, chapter D and annex C."""
    feats = {f["id"][len("2-4-"):]: f for f in json.loads(
        aviation.layer_path("natbag_height").read_text(encoding="utf-8"))["features"]}
    p = {k: f["properties"] for k, f in feats.items()}
    assert {k: tuple(p[f"{k}-{s}"][m] for s, m in (("a", "base_m"), ("b", "base_m"), ("b", "edge_m"), ("c", "edge_m")))
            for k in ("12", "30", "08", "26", "21", "03")} == {
        "12": (31, 91, 180, 180), "30": (40, 100, 190, 190), "08": (29, 89, 180, 180),
        "26": (41, 101, 190, 190), "21": (41, 101, 190, 190), "03": (37, 97, 190, 190)}
    assert (p["horizontal"]["base_m"], p["horizontal"]["edge_m"]) == (86, 86)
    assert (p["conical"]["base_m"], p["conical"]["edge_m"]) == (86, 186)
    # No single height where these begin, so none is given.
    assert "base_m" not in p["transition"] and not {"base_m", "edge_m"} & set(p["strip"])
    assert {k for k, x in p.items() if x["status"] == "review"} == {"transition", "strip", "26-c", "30-c"}
    for k, f in feats.items():
        rings = f["geometry"]["coordinates"][0]
        assert all(r[0] == r[-1] for r in rings) and len(rings) == (2 if k in ("conical", "transition", "strip") else 1)
        if k[-2:] in ("-a", "-b", "-c"):
            r = rings[0]
            turns = [(b[0] - a[0]) * (c[1] - b[1]) - (b[1] - a[1]) * (c[0] - b[0])
                     for a, b, c in zip(r, r[1:], r[2:] + r[1:2])]
            assert len(r) == 5 and (min(turns) > 0 or max(turns) < 0), k  # four corners, sides not crossed
        if k[-2:] in ("-b", "-c"):  # begins on the edge where the one before it ends
            before = feats[k[:-1] + chr(ord(k[-1]) - 1)]["geometry"]["coordinates"][0][0]
            assert sum(q in before for q in rings[0][:4]) == 2, k


@pytest.mark.parametrize("key", ["plans", "index", "..%2F..%2Fcrime_outcomes", "nope"])
def test_only_listed_layers_are_served(client, key):
    assert client.get(f"/api/aviation/layers/{key}.geojson").status_code == 404


def _webp_size(body):
    if body[12:16] == b"VP8L":
        bits = int.from_bytes(body[21:25], "little")
        return (bits & 0x3FFF) + 1, (bits >> 14 & 0x3FFF) + 1
    assert body[12:16] == b"VP8 "
    return int.from_bytes(body[26:28], "little") & 0x3FFF, int.from_bytes(body[28:30], "little") & 0x3FFF


@pytest.mark.parametrize("key,missing", [("restricted_areas", {"LLR01", "LLR02"}), ("drone_prohibited_areas", set()),
                                         ("drone_flying_areas", set()), ("lla_drone_activities", set()),
                                         ("nature_areas", set()), ("airfields", set()), ("helipads", set()),
                                         ("offshore_rigs", set())])
def test_the_source_passages(client, key, missing):
    """Every record has the passage of its own page (the two read from the English AIP
    have none); each picture is there, its size is right, and none is left over."""
    out = client.get(f"/api/aviation/sources/{key}.json").json()
    records = [f["properties"] for f in client.get(f"/api/aviation/layers/{key}.geojson").json()["features"]]
    codes = [p.get("designator") for p in records]
    found, none = set(), set()
    for p in records:
        code = p.get("designator")
        name = code if code and codes.count(code) == 1 else f"{code}|{p['name']}" if code else p["name"]
        if name not in out["areas"]:
            none.add(name)
            continue
        found.add(name)
        assert p["source_page"] in {x["page"] for x in out["areas"][name]}, name
    assert none == missing and found == set(out["areas"])
    pictures = {p["file"]: p for v in out["areas"].values() for p in v}
    folder = aviation.LAYERS / "source" / key
    assert {f.name for f in folder.iterdir()} == set(pictures)
    for p in pictures.values():
        assert _webp_size((folder / p["file"]).read_bytes()) == (p["width"], p["height"]), p
    r = client.get(p["url"])
    assert r.status_code == 200 and r.headers["content-type"] == "image/webp"


@pytest.mark.parametrize("path", ["tma.json", "plans.json", "restricted_areas/LLP99-r.webp",
                                  "restricted_areas/..%2Frestricted_areas.json", "tma/LLP01-r.webp"])
def test_no_other_source_file_is_served(client, path):
    assert client.get(f"/api/aviation/sources/{path}").status_code == 404


def test_the_page_is_published_everywhere_at_once():
    meta = seo._STATIC["/projects/aviation"]
    assert not meta.noindex and "לא לניווט" in meta.description
    assert '("/projects/aviation",' in open(seo_api.__file__, encoding="utf-8").read()

    def read(*p):
        return open(os.path.join(FRONT, *p), encoding="utf-8").read()
    assert seo.AVIATION_TITLE in read("pages", "aviation", "AviationPage.tsx")
    assert '"/projects/aviation"' in read("components", "Navbar.tsx")
    assert '"/projects/aviation"' in read("App.tsx")


SQUARE = "POLYGON ((34.8 32, 34.9 32, 34.9 32.1, 34.8 32.1, 34.8 32))"


def ask(monkeypatch, **args):
    import asyncio
    from types import SimpleNamespace
    from app.mcp import server

    async def rows(source, cols):
        return [row("A1/26", location="LLBG", location_name="Ben-Gurion", text="RWY 08 CLSD", geometry_wkt=SQUARE),
                row("C2/26", location="LLLL", mentions_drones="כן", text="DRONE ACT", created="2026-12-20T00:00Z"),
                row("C3/26", valid_from="2026-12-30T00:00Z", geometry_wkt="MULTIPOINT ((34.7 32.05))"),
                row("A4/26"), row("A5/26", notam_type="R", refers_to="A4/26", valid_from="2026-12-30T00:00Z")]
    monkeypatch.setattr(aviation, "_rows", rows)
    monkeypatch.setattr(server, "base_url", lambda r: "https://x")
    return asyncio.run(server._tool_search_notams(SimpleNamespace(), None, None, {"at": NOW, **args}))[0]


@pytest.mark.parametrize("args,ids", [
    ({}, ["C2/26", "A4/26", "A1/26"]),
    ({"state": "future"}, ["C3/26", "A5/26"]),
    ({"at": "2026-12-31"}, ["C2/26", "C3/26", "A5/26", "A1/26"]),
    ({"at": "2026-12-30T01:59+02:00", "state": "future"}, ["C3/26", "A5/26"]),
    ({"state": "ended", "at": "2026-12-31"}, ["A4/26"]),
    ({"drones": True}, ["C2/26"]),
    ({"location": "llbg"}, ["A1/26"]),
    ({"location": "gurion"}, ["A1/26"]),
    ({"q": "clsd rwy"}, ["A1/26"]),
    ({"notam_id": "a5/26", "state": "all"}, ["A5/26"]),
    ({"limit": 1, "offset": 1}, ["A4/26"]),
])
def test_the_mcp_tool_filters(monkeypatch, args, ids):
    assert [r["notam_id"] for r in ask(monkeypatch, **args)["items"]] == ids


def test_the_mcp_tool_near_a_point(monkeypatch):
    inside = ask(monkeypatch, lat=32.05, lon=34.85, radius_km=0)
    assert [(r["notam_id"], r["distance_km"]) for r in inside["items"]] == [("A1/26", 0.0)]
    assert inside["matching_without_shape"] == 2 and "geometry" not in inside["items"][0]
    # 0.1 degree of longitude at 32 N is 9.4 km
    west = dict(lat=32.05, lon=34.7)
    assert ask(monkeypatch, **west, radius_km=9)["items"] == []
    hit = ask(monkeypatch, **west, radius_km=10, include_geometry=True)["items"][0]
    assert 9.3 < hit["distance_km"] < 9.5 and hit["geometry"]["type"] == "Polygon"
    assert ask(monkeypatch, **west, state="future", radius_km=1)["items"][0]["distance_km"] == 0


@pytest.mark.parametrize("args", [{"state": "x"}, {"at": "tomorrow"}, {"lat": 32}])
def test_the_mcp_tool_refuses_what_it_cannot_read(monkeypatch, args):
    with pytest.raises(ValueError):
        ask(monkeypatch, **args)


def test_the_hebrew_word_finds_the_latin_title():
    from app.services.hebrew_search import spellings
    assert spellings("נוטאם") == ["נוטאם", "NOTAM"]
    assert spellings("הודעות הנוטאמים") == ["הודעות הנוטאמים", "הודעות NOTAM"]
    assert spellings("תקציב") == ["תקציב"]


def test_the_sql_catalog_search_knows_the_hebrew_word(monkeypatch):
    import asyncio
    from app.mcp import sql_server

    async def catalog(db):
        return [{"table": t, "schema": "public", "title": title, "columns": [{"name": "id"}]}
                for t, title in (("a", "הודעות NOTAM"), ("b", "תקציב"))]
    monkeypatch.setattr(sql_server, "_catalog", catalog)
    monkeypatch.setattr(sql_server, "base_url", lambda r: "https://x")
    out = asyncio.run(sql_server._tool_list_tables(None, None, None, {"q": "נוטאם"}))[0]
    assert [t["table"] for t in out["tables"]] == ["a"]
