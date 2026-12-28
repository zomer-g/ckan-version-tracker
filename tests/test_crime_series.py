"""Stage 2: the settlement series, its rules and its routes."""
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.crime import series as api
from app.services.crime import series, series_layers

G = "עבירות מין"
COUNCILS = {"5520": "דרום השרון", "5540": "שדות דן"}
SEED = [{"code": 1, "name": "עיר", "local_authority_code": 1},
        {"code": 2, "name": "כפר גדול", "local_authority_code": 5520},
        {"code": 3, "name": "מושב", "local_authority_code": 5520},
        {"code": 4, "name": "קיבוץ", "local_authority_code": 5520}]


def _places():
    s = {c: {"pop": {"2011": n, "2020": n, "2024": 2 * n}, "cluster": 5, "xy": [34.8, 32.1]}
         for c, n in (("1", 50000), ("2", 3000), ("3", 800), ("4", 700))}
    return {"settlements": s, "councils": {"5520": {"cluster": 8, "xy": [34.9, 32.0]}}}


def _cube(code, start, end, n, group="", raw=""):
    return {"area_code": code, "place_raw": raw, "period_start": start, "period_end": end,
            "offence_group": group, "offence_type": "", "count": n}


PUBLISHED = [
    ("1", "settlement", "", 2013, 1000),                      # a total with no groups
    ("2", "settlement", "", 2013, 60), ("3", "settlement", "", 2013, 20),
    ("4", "settlement", "", 2013, 10), ("4", "settlement", G, 2013, 5),
    ("1", "settlement", "", 2014, 900), ("1", "settlement", G, 2014, 3),
    ("2", "settlement", "", 2014, 50), ("2", "settlement", "עבירות מרמה", 2014, 50),
    ("5520", "authority", "", 2014, 31),
]
CUBE = [
    _cube("1", "2025-01-01", "2025-03-31", 400), _cube("1", "2025-10-01", "2025-12-31", 300),
    _cube("3", "2025-01-01", "2025-03-31", 7),
    _cube("", "2025-01-01", "2025-03-31", 20, raw="מועצה אזורית דרום השרון"),
    _cube("", "2025-01-01", "2025-03-31", 9, raw="מועצה אזורית עמק לוד"),
    _cube("", "2025-01-01", "2025-03-31", 99, raw="מקום אחר"),
    _cube("1", "2026-01-01", "2026-03-31", 150),
]


@pytest.fixture
def d():
    return series.assemble(PUBLISHED, CUBE, _places(), COUNCILS, SEED)


def test_quarters_add_up_and_the_last_year_is_partial(d):
    assert series.value(d, "1", "", 2025) == 700
    assert d["partial"] == {2026: 1}
    p = series.point(d, "1", "", 2026)
    assert (p["count"], p["rate"], p["partial"]) == (150, None, True)


def test_no_data_is_not_zero(d):
    assert series.value(d, "3", "", 2014) is None             # counted inside its council
    assert series.point(d, "3", "", 2014)["label"] == "אין נתון"
    assert series.value(d, "1", G, 2013) is None              # that file has no groups for it
    assert series.value(d, "2", G, 2014) == 0                 # that one has, and this is not among them


def test_a_council_is_counted_the_same_way_all_along(d):
    # כפר גדול is listed by name in 2014-2020, so it is never in the council's number.
    assert [series.value(d, "5520", "", y) for y in (2013, 2014, 2025)] == [30, 31, 27]
    assert series.point(d, "5520", "", 2013)["computed"] is True
    assert "computed" not in series.point(d, "5520", "", 2014)
    assert series.value(d, "5520", G, 2013) is None           # one member came without groups
    assert d["info"]["5520"]["pop"]["2020"] == 1500
    assert series.value(d, "5540", "", 2025) == 9             # under its former name


def test_small_counts_and_rates(d):
    p = series.point(d, "1", G, 2014)
    assert (p["count"], p["label"], p["rate"]) == (None, "פחות מ-5", None)
    assert series.point(d, "1", "", 2014)["rate"] == 18.0
    assert series.point(d, "3", "", 2013)["rate"] is None     # under 1,000 residents


def test_population_before_and_after_what_is_published():
    pop = {"2011": 10, "2024": 20}
    assert series.population(pop, 2010) == 10 and series.population(pop, 2026) == 20
    assert series.population(pop, 2015) == 10
    assert series.population({}, 2015) is None


def _town(i, n=300, cluster=5, pop=20000):
    return {"rows": [(str(i), "settlement", "", 2019, n), (str(i), "settlement", G, 2019, i)],
            "seed": {"code": i, "name": f"עיר {i}", "local_authority_code": i},
            "place": {"pop": {"2019": pop, "2020": pop}, "cluster": cluster}}


def _towns(towns):
    return series.assemble([r for t in towns for r in t["rows"]], None,
                           {"settlements": {str(t["seed"]["code"]): t["place"] for t in towns}, "councils": {}},
                           {}, [t["seed"] for t in towns])


def test_peers_are_near_in_size_and_cluster_and_sorted_by_name():
    d = _towns([_town(i, n=100 * i) for i in range(1, 8)] + [_town(8, pop=90000), _town(9, cluster=9)])
    found, rule = series.peers(d, "1")
    assert found == ["2", "3", "4", "5", "6", "7"] and rule["clusters"] == 1
    p = series.peer_series(d, found, "")[0]
    assert p["count"] == 450 and p["rate"] == 22.5 and p["n"] == 6
    small = series.peer_series(d, found, G)[0]                # a quartile under 5 shows nothing
    assert small["count"] is None and small["rate_band"] is None


def test_too_few_peers_is_no_group():
    d = _towns([_town(i) for i in range(1, 5)])
    assert series.peers(d, "1") == ([], None)


def test_layer_rows_follow_the_same_rules(d):
    rows = {r["settlement_code"]: r for r in series_layers.cases(d)}
    assert rows["1"]["cases_2025"] == 700 and rows["1"]["per_1000_2025"] == 7.0
    assert rows["3"]["cases_2014"] is None and rows["3"]["fewer_than_5"] == ""
    assert rows["1"]["geometry_wkt"] == "POINT(34.8 32.1)"
    assert "5540" not in rows                                 # no point, no row
    b = series_layers.burglaries(d, {"1": {2018: 100, 2019: 3}, "77": {2018: 9}})
    assert len(b) == 1 and b[0]["burglaries_2019_partial"] is None
    assert b[0]["fewer_than_5"] == "2019" and b[0]["per_1000_2018"] == 2.0


# --- the committed files and the routes, with and without stage 1

@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(series, "_store", {"built": 0.0, "data": None})
    monkeypatch.setattr(series, "police_rows", lambda: None)
    app = FastAPI()
    app.state.limiter = api.limiter
    monkeypatch.setattr(api.limiter, "enabled", False)
    app.include_router(api.router, prefix="/api/crime")
    return TestClient(app)


def test_without_the_police_cube_it_answers_and_says_so(client):
    r = client.get("/api/crime/compare", params={"places": "70,3000"}).json()
    assert r["police_ready"] is False and r["years"][-1] == 2020
    assert [s["code"] for s in r["series"]] == ["70", "3000"]
    ashdod = {p["year"]: p["count"] for p in r["series"][0]["points"]}
    assert ashdod[2020] == 2470 + 2649 + 2382                 # three answers, one year


def test_catalogue(client):
    r = client.get("/api/crime/series").json()
    names = [p["name"] for p in r["places"]]
    assert names == sorted(names) and G in r["groups"] and "-" not in r["groups"]
    assert not any("count" in p for p in r["places"])


@pytest.mark.parametrize("query, status", [
    ({"places": "70,3000,5000,4000,7100,8300"}, 400), ({"places": "70,3000", "peers": "true"}, 400),
    ({"places": "123456"}, 404), ({"places": "70", "group": "nope"}, 400), ({"places": ","}, 400)])
def test_bad_questions(client, query, status):
    assert client.get("/api/crime/compare", params=query).status_code == status


def test_a_missing_cube_does_not_take_back_what_is_held(monkeypatch):
    held = {"police": True}
    monkeypatch.setattr(series, "_store", {"built": -1e9, "data": held})
    monkeypatch.setattr(series, "police_rows", lambda: None)
    assert series.data() is held
