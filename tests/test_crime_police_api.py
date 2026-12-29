"""/api/crime/map, /trend, /breakdown, /search: one filter, and what is not shown."""
import asyncio
import csv
import io
import json
import os
import re

import pytest

os.environ.setdefault("JWT_SECRET_KEY", "test")

from fastapi.testclient import TestClient  # noqa: E402

from app.services.crime import (model, police, police_build, police_geo, police_layers,  # noqa: E402
                                police_refresh)

PROPERTY, BODY, PERSON, SEX = ("עבירות כלפי הרכוש", "עבירות נגד גוף", "עבירות נגד אדם", "עבירות מין")
CODES = {PROPERTY: (700, 701, "גניבה"), BODY: (400, 401, "תקיפה"),
         PERSON: (300, 301, "רצח"), SEX: (500, 501, "מעשה מגונה")}
STATION_CODE, STATION = next(iter(police.station_areas().items()))


def row(case, group=PROPERTY, year=2025, q=1, city=("5000", "תל אביב יפו"), area="50000511"):
    g, t, name = CODES[group]
    return [case, str(year), f"Q{q}", *city, "1", "מחוז", "2", "מרחב", STATION_CODE, "תחנה", "", "",
            area, "אזור" if area else "", str(g), group, str(t), name]


def square(x):
    return json.dumps({"type": "Polygon", "coordinates": [[[x, 32], [x + 1, 32], [x + 1, 33], [x, 32]]]})


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    d = tmp_path_factory.mktemp("police")
    files = {}
    for year, quarters in ((2024, 4), (2025, 4), (2026, 2)):
        rows = [row(f"{year}-{q}-{i}", year=year, q=q) for q in range(1, quarters + 1) for i in range(10)]
        rows += [row(f"{year}-1-0", BODY, year=year)]                      # the same case, second group
        rows += [row(f"{year}-s{i}", SEX, year=year, q=1 + i % 2) for i in range(6)]
        rows += [row(f"{year}-p", PERSON, year=year)]
        rows += [row(f"{year}-h{i}", year=year, city=("4000", "חיפה"), area="") for i in range(3)]
        path = d / f"{year}.csv"
        with open(path, "w", encoding="utf-8", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(police_build.COLUMNS)
            w.writerows(rows)
        files[year] = {"path": str(path), "dataset_id": f"ds{year}", "source_id": f"over:ds{year}"}
    out = str(d / "out")
    police_build.build(files, out)
    areas = [dict(code="50000511", settlement_code="5000", settlement="תל אביב יפו", population="2000", geo=square(34)),
             dict(code="50000512", settlement_code="5000", settlement="תל אביב יפו", population="900", geo=square(35)),
             dict(code="70000001", settlement_code="7000", settlement="לוד", population="5000", geo=square(36))]
    cities = [dict(code=c, settlement=n, geo=square(34)) for c, n in
              (("5000", "תל אביב יפו"), ("7000", "לוד"))]
    police_geo.write(out, areas, cities, [dict(code=STATION, geo=square(34))])
    return out


@pytest.fixture
def api(built, monkeypatch):
    monkeypatch.setattr(police, "_state", {"db": None, "manifest": None, "dir": None})
    police.load(built)
    from app.main import app
    from app.rate_limit import limiter
    monkeypatch.setattr(limiter, "enabled", False)
    client = TestClient(app)

    def get(path, status=200, **params):
        r = client.get(f"/api/crime/{path}", params=params)
        assert r.status_code == status, r.text
        return r
    return get


def items(r):
    return {i["code"]: i for i in r.json()["items"]}


def test_not_loaded_is_503(monkeypatch):
    monkeypatch.setattr(police, "_state", {"db": None, "manifest": None, "dir": None})
    from app.main import app
    r = TestClient(app).get("/api/crime/trend")
    # With a built frontend main.py's error handler drops the Retry-After header.
    assert r.status_code == 503 and "נטענים" in r.json()["detail"]


def test_map_rates_zeros_and_places_without_data(api):
    got = items(api("map", level="stat_area", year_from=2025, year_to=2025))
    # 40 property cases, 6 sex offences and one against a person: 47 cases.
    assert (got["50000511"]["count"], got["50000511"]["rate"]) == (47, 23.5)
    assert (got["50000512"]["count"], got["50000512"]["rate"]) == (0, None)   # under 1,000 residents
    assert "70000001" not in got   # the police give no areas there: no data, not zero
    r = api("map", level="settlement", year_from=2025, year_to=2025).json()
    got = {i["code"]: i for i in r["items"]}
    assert "7000" not in got and got["4000"]["label"] == "פחות מ-5" and got["4000"]["count"] is None
    assert r["without_shape"] == 1 and r["total"]["count"] == 50


def test_a_settlements_rate_is_the_one_of_the_comparison(api):
    """One place in one year has one rate, whichever tab shows it."""
    from app.services.crime import residents
    pop = residents.by_settlement()["5000"]
    one = api("map", level="settlement", year_from=2024, year_to=2024).json()
    tlv = {i["code"]: i for i in one["items"]}["5000"]
    assert one["population_year"] == 2024 and tlv["population"] == pop["2024"]
    assert tlv["rate"] == model.rate_per_1000(tlv["count"], pop["2024"])
    last = api("map", level="settlement", year_from=2025, year_to=2025).json()
    assert last["population_year"] == 2024                     # the last one published
    assert api("map", level="stat_area", year_from=2025, year_to=2025).json()["population_year"] == 2022


def test_residents_over_several_years():
    from app.services.crime import residents
    pop = {"2022": 1000, "2023": 2000}
    assert residents.average(pop, [2022, 2023, 2024]) == 1667
    assert residents.average(pop, [2021]) == 1000 and residents.average({}, [2022]) is None
    assert residents.basis([2024, 2025]) == 2024 and residents.basis([2023, 2024]) is None


def test_a_rate_is_a_years_and_only_of_whole_years(api):
    two = items(api("map", level="stat_area", year_from=2024, year_to=2025))["50000511"]
    assert (two["count"], two["rate"]) == (94, 23.5)
    r = api("map", level="stat_area", year_from=2025, year_to=2026).json()
    assert r["full_years"] is False and all(i["rate"] is None for i in r["items"])


def test_the_four_views_count_the_same_cases(api):
    for f in ({"settlement": 5000, "year_from": 2025, "year_to": 2025}, {"area": 50000511},
              {"station": STATION, "group": 700}, {"settlement": 5000, "type": 701}):
        total = api("trend", **f).json()["total"]
        assert total["count"] > 0
        assert api("breakdown", **f).json()["total"] == total
        assert api("search", **f).json()["cases"] == total
        level = "stat_area" if "area" in f else "station" if "station" in f else "settlement"
        assert api("map", level=level, **f).json()["total"] == total


def test_trend_has_every_period_and_sex_offences_are_yearly(api):
    d = api("trend", group=400).json()["data"]
    assert len(d) == 10 and d[1] == {"year": 2024, "quarter": 2, "partial": False, "quarters": None,
                                     "count": 0, "label": "0", "small": False}
    r = api("trend", group=500, grain="quarter").json()
    assert r["grain"] == "year" and r["yearly_only"] is True
    assert [(x["year"], x["count"], x["partial"]) for x in r["data"]] == [
        (2024, 6, False), (2025, 6, False), (2026, 6, True)]


@pytest.mark.parametrize("path,params", [
    ("map", {"level": "stat_area", "group": 500}), ("map", {"level": "stat_area", "type": 701}),
    ("trend", {"area": 50000511, "group": 500}), ("trend", {"type": 301}), ("search", {"type": 301}),
    ("map", {"level": "district"}), ("trend", {"grain": "month"}), ("trend", {"group": 5}),
    ("trend", {"year_from": 2026, "year_to": 2024}),
])
def test_refused(api, path, params):
    assert api(path, 422, **params).json()["detail"]


def test_breakdown(api):
    b = api("breakdown", settlement=5000, year_from=2025, year_to=2025).json()
    assert b["by"] == "group"
    assert {x["name"]: x["label"] for x in b["data"]} == {
        PROPERTY: "40", SEX: "6", BODY: "פחות מ-5", PERSON: "פחות מ-5"}
    assert {x["name"] for x in api("breakdown", area=50000511).json()["data"]} == {PROPERTY, BODY}
    assert [x["name"] for x in api("breakdown", group=700).json()["data"]] == ["גניבה"]
    assert api("breakdown", group=300).json()["data"] == []


def test_table_withholds_and_the_download_does_not(api):
    r = api("search", settlement=5000, year_from=2025, year_to=2025, limit=100).json()
    by = {}
    for x in r["data"]:
        by.setdefault(x["grp"], x)
    assert by[PROPERTY]["area_kod"] == 50000511 and by[PROPERTY]["withheld"] == []
    assert by[SEX]["area_kod"] is None and by[SEX]["withheld"] == ["area"]
    assert by[PERSON]["typ"] is None and by[PERSON]["withheld"] == ["area", "type"]
    assert "רצח" not in json.dumps(r, ensure_ascii=False)

    area = api("search", area=50000511, limit=100).json()
    assert {x["grp"] for x in area["data"]} == {PROPERTY, BODY}
    assert area["rows_total"] < area["rows_in_download"]

    rows = list(csv.DictReader(io.StringIO(api("search.csv", area=50000511).content.decode("utf-8-sig"))))
    assert len(rows) == area["rows_in_download"]
    assert "רצח" in {x["StatisticType"] for x in rows} and {x["YeshuvKod"] for x in rows} == {"5000"}


def test_csv_of_map_and_trend_hide_small_counts(api):
    text = api("map", level="settlement", year_from=2025, year_to=2025, format="csv").content.decode("utf-8-sig")
    assert re.search(r"^4000,חיפה,פחות מ-5,\d*,\r?$", text, re.M)      # no rate either
    assert api("trend", format="csv").text.count("\n") == 11


def test_options(api):
    o = api("police").json()
    assert o["default_year"] == 2025
    groups = {g["name"]: g for g in o["groups"]}
    assert groups[PERSON]["types"] == [] and groups[SEX]["yearly_only"] and not groups[SEX]["in_stat_area"]
    assert {s["name"]: s["has_areas"] for s in o["settlements"]} == {"תל אביב יפו": True, "חיפה": False}
    assert o["years"][-1]["quarters"] == 2 and o["years"][0]["cases_without_area"] == 3


def test_shapes(api):
    assert len(api("map/shapes", level="stat_area").json()["features"]) == 3
    api("map/shapes", 404, level="../manifest")


# ── the summary layers ───────────────────────────────────────────────────────

def test_layer_rows(api):
    cols, rows = police_layers.rows("stat_area")
    names = [c for c, _ in cols]
    assert len(rows) == 1 and len(names) + 1 <= 30   # what a tile carries
    r = dict(zip(names, rows[0]))
    assert r["code"] == "50000511" and r["settlement_code"] == 5000 and r["population_2022"] == 2000
    assert (r["cases_2025"], r["property_2025"], r["bodily_2025"], r["fraud_2025"]) == (47, 40, None, 0)
    assert r["rate_2025"] == 23.5
    assert set(police_layers.captions(names)) == set(names)
    cols, rows = police_layers.rows("station")
    assert [r[0] for r in rows] == [STATION] and "rate_2025" not in dict(cols)


def test_layer_statements_swap_and_grant():
    build, swap = police_layers.statements("over_crime_station", [("code", "text")], '"postgis"', "sig", "ro")
    assert any("GRANT SELECT" in s and '"ro"' in s for s in build)
    assert swap[0].startswith("DROP TABLE") and "RENAME TO over_crime_station" in swap[1]


def test_layers_are_in_the_catalogue_with_a_source_and_no_licence(monkeypatch):
    from app.services import append_store, data_catalog, layer_licences

    async def cols(_schema):
        return {"over_crime_station": [{"name": "code", "type": "text"}, {"name": "cases_2025", "type": "int"},
                                       {"name": "geom", "type": "geometry"}]}

    async def est():
        return {}
    monkeypatch.setattr(append_store, "schema_table_columns", cols)
    monkeypatch.setattr(append_store, "list_public_tables", est)
    rec = next(r for r in asyncio.run(data_catalog._over_index_records()) if r["table"] == "over_crime_station")
    assert "פשיעה" in rec["title"] and "1 עד 4" in rec["description"]
    assert {c["name"]: c.get("alias") for c in rec["columns"]}["cases_2025"] == "תיקים, 2025"
    src = open(layer_licences.__file__, encoding="utf-8").read()
    assert "police_layers.LAYERS" in src


# ── which files are read ─────────────────────────────────────────────────────

def test_years_are_whole_files_and_the_newest_dataset_wins():
    found = [dict(dataset_id="a", year=2020, whole=False, detected="1"),
             dict(dataset_id="b", year=2025, whole=True, detected="1"),
             dict(dataset_id="c", year=2025, whole=True, detected="2"),
             dict(dataset_id="d", detected="3")]
    assert {y: e["dataset_id"] for y, e in police_refresh.pick_years(found).items()} == {2025: "c"}


def test_signature_follows_the_versions():
    a = [dict(dataset_id="a", version_id="1"), dict(dataset_id="b", version_id="1")]
    assert police_refresh.signature(a) == police_refresh.signature(a[::-1])
    assert police_refresh.signature(a) != police_refresh.signature([a[0], dict(a[1], version_id="2")])


def test_pack_and_unpack(built, tmp_path):
    police_refresh._pack(built, str(tmp_path / "x.tar"))
    police_refresh._unpack(str(tmp_path / "x.tar"), str(tmp_path / "y"))
    assert sorted(os.listdir(tmp_path / "y")) == sorted(os.listdir(built))


def test_the_build_runs_as_a_process_of_its_own(built):
    src = open(police_refresh.__file__, encoding="utf-8").read()
    assert '"-m", "app.services.crime.police_build"' in src


def test_refresh_never_raises_and_tries_again_soon(monkeypatch):
    async def boom():
        raise RuntimeError("db down")
    monkeypatch.setattr(police_refresh, "refresh", boom)
    monkeypatch.setattr(police_refresh, "_state", dict(police_refresh._state))
    asyncio.run(police_refresh.boot())
    assert police_refresh._state["next"] <= police_refresh.time.monotonic() + police_refresh.RETRY_S


@pytest.fixture()
def fresh(monkeypatch, tmp_path):
    """A process that has just started, with one edition in OVER."""
    from app.services import append_store

    async def editions():
        return [{"dataset_id": "d", "version_id": "1"}]
    did = []

    async def ensure(sig):
        did.append("layers")
    monkeypatch.setattr(append_store, "is_configured", lambda: True)
    monkeypatch.setattr(police_refresh, "editions", editions)
    monkeypatch.setattr(police_refresh, "_state", {"next": 0.0, "task": None, "signature": None, "layers": None})
    monkeypatch.setattr(police, "_state", {"db": None, "manifest": None, "dir": None})
    monkeypatch.setattr(police_layers, "ensure", ensure)
    monkeypatch.setenv("CRIME_POLICE_DIR", str(tmp_path))
    return did


def test_the_stored_build_loads_at_start_and_the_layers_wait(fresh, built, monkeypatch):
    import shutil

    async def from_r2(sig, out):
        fresh.append("download")
        shutil.copytree(built, out)
        return True
    monkeypatch.setattr(police_refresh, "_from_r2", from_r2)
    asyncio.run(police_refresh.boot_stored())
    assert police.is_ready() and fresh == ["download"]
    asyncio.run(police_refresh.boot())
    asyncio.run(police_refresh.refresh())
    assert fresh == ["download", "layers"]          # not loaded again, layers once


def test_nothing_is_built_at_start(fresh, monkeypatch):
    async def none(sig, out):
        return False

    async def build(*a):
        fresh.append("build")
    monkeypatch.setattr(police_refresh, "_from_r2", none)
    monkeypatch.setattr(police_refresh, "_build", build)
    asyncio.run(police_refresh.boot_stored())
    assert not police.is_ready() and fresh == []


def test_a_council_gets_the_cases_that_name_no_settlement(api, built, monkeypatch, tmp_path):
    """The police write a small settlement's case under its regional council."""
    import duckdb
    import shutil
    from app.services.crime import councils
    code, name = 5526, councils.names()[5526]
    d = str(tmp_path / "with_council")
    shutil.copytree(built, d)
    src, dst = (os.path.join(d, n).replace("\\", "/") for n in ("rows.parquet", "rows2.parquet"))
    duckdb.connect().execute(
        f"COPY (SELECT * REPLACE (CASE WHEN yeshuv_code = 4000 THEN NULL ELSE yeshuv_code END AS yeshuv_code, "
        f"CASE WHEN yeshuv_code = 4000 THEN '{name}' ELSE municipal END AS municipal) FROM '{src}') "
        f"TO '{dst}' (FORMAT parquet)")
    os.replace(dst, src)
    with open(os.path.join(d, "manifest.json"), "r+", encoding="utf-8") as fh:
        m = json.load(fh)
        fh.seek(0)
        json.dump({**m, "test": "council"}, fh)     # another build: names are kept per manifest
        fh.truncate()
    monkeypatch.setattr(police, "_state", {"db": None, "manifest": None, "dir": None})
    police.load(d)
    got = items(api("map", level="settlement", year_from=2024, year_to=2025))
    assert got[str(code)]["kind"] == "council" and got[str(code)]["count"] == 6
    assert "4000" not in got
    assert {"code": code, "name": name, "has_areas": False} in api("police").json()["settlements"]
    one = {"settlement": code, "year_from": 2024, "year_to": 2025}
    assert api("search", **one).json()["cases"]["count"] == 6      # the rows, by the same choice
    line = api("map/timeline", level="settlement", group=700).json()
    row = next(i for i in line["items"] if i["code"] == str(code))
    assert row["counts"][[p["year"] for p in line["periods"]].index(2025)] == -1


def test_the_timeline_says_what_the_map_says(api):
    for level in ("settlement", "stat_area", "station"):
        line = api("map/timeline", level=level).json()
        at = [p["year"] for p in line["periods"]].index(2025)
        assert line["periods"][at]["total"] == 50 and line["periods"][-1]["partial"] is True
        now = items(api("map", level=level, year_from=2025, year_to=2025))
        rows = {i["code"]: i for i in line["items"]}
        for c, i in now.items():
            if i["kind"] == "council":
                continue
            assert rows[c]["counts"][at] == (-1 if i["small"] else i["count"])
            if level != "station":
                assert rows[c]["rates"][at] == i["rate"] and rows[c]["rates"][-1] is None


def test_the_timeline_goes_back_to_2010_by_settlement_and_group_only(api):
    def first(**q):
        p = api("map/timeline", **q).json()["periods"]
        return p[0]["year"], p[0]["source"], p[0]["quarter"]
    assert first(level="settlement") == first(level="settlement", group=700) == (2010, "foi", None)
    assert first(level="settlement", type=701) == first(level="stat_area") == (2024, "police", None)
    assert first(level="settlement", grain="quarter") == (2024, "police", 1)


def test_the_timeline_keeps_the_rules_of_the_map(api):
    sex = api("map/timeline", level="settlement", group=500, grain="quarter").json()
    assert sex["yearly_only"] is True and sex["grain"] == "year"
    api("map/timeline", 422, level="stat_area", group=500)
    api("map/timeline", 422, level="stat_area", type=701)
    api("map/timeline", 422, level="settlement", type=301)
    api("map/timeline", 422, level="settlement", grain="month")
    text = api("map/timeline", level="settlement", grain="quarter", format="csv").text
    assert "פחות מ-5" in text and ",-1," not in text
    lod = [i for i in api("map/timeline", level="stat_area").json()["items"] if i["code"] == "70000001"]
    assert not lod      # no areas published there: no data, not zero


def test_the_comparison_of_an_offence_type(api, monkeypatch):
    from app.services.crime import series
    monkeypatch.setattr(series, "_store", {"built": 0.0, "data": None})
    r = api("compare", places="5000", type=701).json()
    by = {p["year"]: p for p in r["series"][0]["points"]}
    assert r["typed"] is True and r["group"] == "גניבה" and min(by) >= 2021
    assert by[2025]["count"] == 40 and by[2026]["rate"] is None
    api("compare", 400, places="5000", type=301)
    assert {"code": 701, "name": "גניבה", "group": PROPERTY} in api("series").json()["types"]
