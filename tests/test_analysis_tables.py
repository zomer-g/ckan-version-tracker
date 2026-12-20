"""Analysis sources without geometry (app/services/analysis_sources.py).

Pins:
  * the police crime years and the settlements reference are catalogued as
    analysis tables: ``kind: "table"``, ``geo: null``, join ``keys``; listed
    only with ``with_tables=true`` (a map would ask them for tiles), and read
    from their ``current.`` view (rows in force only);
  * a recipe runs on them: crime 2025 → offence-type filter → distinct cases
    per settlement → join the settlements' population → per 1,000;
  * spatial steps on a table without geometry are refused in Hebrew, and
    ``join`` with ``"geometry": true`` gives its rows the joined area's outline;
  * resolve_tables marks them ``geo`` False and keeps the licence-free credit
    of a government source.
"""
import asyncio
import os

os.environ.setdefault("JWT_SECRET_KEY", "test")

import pytest  # noqa: E402

from app.api import analysis as A  # noqa: E402
from app.api import geo_layers as g  # noqa: E402
from app.services import analysis_engine as E  # noqa: E402
from app.services import analysis_sources as S  # noqa: E402
from app.services import data_catalog, layer_licences  # noqa: E402

EXT = '"postgis"'
CRIME25 = "append_crime_records_data_69a37f7d"
CRIME_COLS = ["FictiveIDNumber", "Year", "Quarter", "YeshuvKod", "Yeshuv", "PoliceDistrictKod",
              "PoliceDistrict", "PoliceMerhavKod", "PoliceMerhav", "PoliceStationKod",
              "PoliceStation", "municipalKod", "municipalName", "StatisticAreaKod",
              "StatisticArea", "StatisticGroupKod", "StatisticGroup", "StatisticTypeKod",
              "StatisticType"]

CRIME = E.Table(id=CRIME25, relation=f"current.{CRIME25}",
                columns={c: ("text", c) for c in CRIME_COLS},
                credit="משטרת ישראל", version="v1", title="נתוני פשיעה 2025", geo=False)
SETTLEMENTS = E.Table(id="over_settlements", relation='"public"."over_settlements"',
                      columns={"code": ("number", "code"), "name": ("text", "name"),
                               "population": ("number", "population")},
                      credit="הלמ\"ס", version="v2", geo=False)
AREAS11 = E.Table(id=S.STAT_AREAS_2011, relation=f"current.{S.STAT_AREAS_2011}",
                  columns={"YISHUV_STAT11": ("text", "YISHUV_STAT11"),
                           "SHEM_YISHUV": ("text", "SHEM_YISHUV")},
                  credit="הלמ\"ס", version="v3")
TABLES = {t.id: t for t in (CRIME, SETTLEMENTS, AREAS11)}

VEHICLE_THEFT = ["711"]          # גניבה / שימוש ברכב ללא רשות (StatisticTypeKod)
RECIPE = {"steps": [
    {"op": "source", "from": CRIME25},
    {"op": "filter", "where": [["StatisticTypeKod", "in", VEHICLE_THEFT]]},
    {"op": "group", "by": ["YeshuvKod"],
     "agg": [{"fn": "distinct", "field": "FictiveIDNumber", "as": "cases"}]},
    {"op": "join", "from": "over_settlements", "on": ["YeshuvKod", "code"],
     "fields": ["name", "population"]},
    {"op": "filter", "where": [["population", ">=", 5000]]},
    {"op": "ratio", "num": "cases", "den": "population", "per": 1000, "as": "per_1000"},
    {"op": "sort", "by": "per_1000"},
    {"op": "limit", "n": 20},
]}


def compile_(recipe, shape=False):
    return E.compile_recipe(recipe, TABLES, EXT, shape=shape)


# ── the catalogue entry ──────────────────────────────────────────────────────

def test_the_crime_years_and_settlements_are_listed_sources():
    assert set(S.CRIME_YEARS.values()) == {2021, 2022, 2023, 2024, 2025}
    for t in S.CRIME_YEARS:
        assert S.is_source(t)
        assert S.keys(t) == {"FictiveIDNumber": "case_id", "YeshuvKod": "settlement_code",
                             "StatisticAreaKod": "stat_area"}
        assert "municipalKod" not in S.keys(t)      # police-internal, not an authority code
    assert S.keys("over_settlements")["code"] == "settlement_code"
    assert S.keys(S.STAT_AREAS_2011)["YISHUV_STAT11"] == "stat_area"
    assert not S.is_source(S.STAT_AREAS_2011)       # a layer: analysed as one already
    assert not S.is_source("append_anything_else") and S.keys("append_x") == {}


def _crime_rec(table=CRIME25):
    cols = [{"name": c, "type": "text"} for c in CRIME_COLS] + \
        [{"name": "first_seen", "type": "timestamp"}, {"name": "last_seen", "type": "timestamp"}]
    return {"table": table, "schema": "public", "kind": "dataset",
            "title": "נתוני פשיעה — 2025", "organization": "israel-police",
            "source_type": "ckan", "est_rows": 424466,
            "source_url": "https://data.gov.il/he/datasets/israel-police/crime_records_data/x",
            "version_id": "ver-1", "columns": cols, "current_table": f"current.{table}"}


def _fake_catalog(monkeypatch, catalog):
    async def build(db):
        return list(catalog)

    async def release(db):
        return None

    async def estimates():
        return {}

    async def lics(recs):
        # a government source: the source only (layer_licences "none", served null)
        return {r["table"]: {"lic": None, "lic_url": None, "credit": "משטרת ישראל",
                             "owner": "משטרת ישראל", "open_twin": None} for r in recs}

    monkeypatch.setattr(data_catalog, "build_catalog", build)
    monkeypatch.setattr(g, "release_connection", release)
    monkeypatch.setattr(g, "_row_estimates", estimates)
    monkeypatch.setattr(layer_licences, "resolve_all", lics)
    monkeypatch.setattr(g, "WARM", False)
    g.clear_caches()


def test_a_crime_table_is_catalogued_without_geometry(monkeypatch):
    geo = {"table": "append_a", "schema": "public", "title": "a",
           "columns": [{"name": "name"}, {"name": "geom"}]}
    _fake_catalog(monkeypatch, [geo, _crime_rec(), {"table": "append_other", "schema": "public",
                                                    "title": "o", "columns": [{"name": "x"}]}])
    layers, by_table = asyncio.run(g._layers(None))
    assert [d["id"] for d in layers] == ["append_a"]          # the map list is unchanged
    assert CRIME25 not in by_table
    rec, compact = asyncio.run(g._table_record(CRIME25, None))
    assert compact["kind"] == "table" and compact["geo"] is None and compact["mz"] is None
    assert compact["year"] == 2025 and compact["group"] == "crime"
    assert compact["keys"]["YeshuvKod"] == "settlement_code"
    assert compact["lic"] is None and compact["credit"] == "משטרת ישראל"   # no licence text
    assert g._source(rec) == f"current.{CRIME25}"             # rows in force only
    with pytest.raises(Exception):
        asyncio.run(g._table_record("append_other", None))    # not listed: never a source
    with pytest.raises(Exception):
        asyncio.run(g._record(CRIME25, None))                 # and never a map layer


def test_the_layer_list_adds_tables_only_on_request(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from app.database import get_db
    from app.rate_limit import limiter
    _fake_catalog(monkeypatch, [{"table": "append_a", "schema": "public", "title": "a",
                                 "columns": [{"name": "geom"}]}, _crime_rec()])
    app = FastAPI()
    app.state.limiter = limiter
    app.include_router(g.router)

    async def no_db():
        yield None
    app.dependency_overrides[get_db] = no_db
    limiter.reset()
    c = TestClient(app)
    plain = c.get("/api/tables/geo/layers").json()
    assert [d["id"] for d in plain["layers"]] == ["append_a"]
    full = c.get("/api/tables/geo/layers?with_tables=true").json()
    assert [d["id"] for d in full["layers"]] == ["append_a", CRIME25]
    assert c.get("/api/tables/geo/layers?with_tables=true&q=פשיעה").json()["layers"][0]["id"] \
        == CRIME25


def test_geo_info_of_a_table_has_keys_and_no_tiles(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from app.database import get_db
    from app.rate_limit import limiter
    _fake_catalog(monkeypatch, [_crime_rec()])

    class _Conn:
        async def execute(self, *a):
            return None

        async def fetch(self, sql, *a):
            if "pg_stats" in sql:
                return []
            assert f"FROM current.{CRIME25}" in sql
            return [{f"c{i}": "5000" for i in range(30)}]

        def transaction(self, readonly=False):
            return _Ctx(None)

    class _Ctx:
        def __init__(self, v):
            self.v = v

        async def __aenter__(self):
            return self.v

        async def __aexit__(self, *a):
            return False

    class _Pool:
        def acquire(self):
            return _Ctx(_Conn())

    async def pool():
        return _Pool()
    monkeypatch.setattr(g.append_store, "get_readonly_pool", pool)
    app = FastAPI()
    app.state.limiter = limiter
    app.include_router(g.router)

    async def no_db():
        yield None
    app.dependency_overrides[get_db] = no_db
    limiter.reset()
    r = TestClient(app).get(f"/api/tables/{CRIME25}/geo-info")
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["gt"] is None and body["geo"] is None and "tiles" not in body
    assert body["keys"]["StatisticAreaKod"] == "stat_area"
    assert "FictiveIDNumber" in body["props"] and "last_seen" not in body["props"]
    assert body["kinds"]["YeshuvKod"]["k"] == "number"


def test_resolve_tables_marks_a_table_without_geometry(monkeypatch):
    _fake_catalog(monkeypatch, [_crime_rec()])
    t = asyncio.run(A.resolve_tables([CRIME25], None))[CRIME25]
    assert t.geo is False and t.relation == f"current.{CRIME25}"
    assert "FictiveIDNumber" in t.columns and "last_seen" not in t.columns
    with pytest.raises(E.RecipeError) as e:
        asyncio.run(A.resolve_tables(["append_crime_records_data_unknown"], None))
    assert "with_tables=true" in str(e.value)


# ── the recipe ───────────────────────────────────────────────────────────────

def test_vehicle_theft_per_1000_residents_by_settlement():
    assert E.table_ids(RECIPE) == [CRIME25, "over_settlements"]
    plan = compile_(RECIPE)
    assert plan.geo is None                                    # no location: rows only
    assert [f.id for f in plan.fields] == ["YeshuvKod", "cases", "name", "population",
                                           "per_1000"]
    sql = plan.sql
    assert f"FROM current.{CRIME25} t" in sql                  # the current view
    assert "t.geom" not in sql and "ST_" not in sql            # nothing spatial
    assert "count(DISTINCT NULLIF(btrim((c1)::text), ''))" in sql   # cases, not offences
    assert "GROUP BY c4" in sql
    assert 'FROM "public"."over_settlements" o' in sql
    assert ["711"] in plan.params and 5000 in [int(p) for p in plan.params
                                               if not isinstance(p, list)]
    vals = {"YeshuvKod": "5000", "cases": 2366, "name": "תל אביב -יפו",
            "population": 494900, "per_1000": 4.78}
    out = E.answer(plan, [{**{f.col: vals[f.id] for f in plan.fields}, "_n": 1}])
    assert out["geo"] is None and out["rows"][0]["per_1000"] == 4.78


def test_the_same_recipe_on_another_year():
    other = dict(TABLES)
    t21 = "append_crime_records_data_97dc679b"
    other[t21] = E.Table(id=t21, relation=f"current.{t21}", columns=CRIME.columns, geo=False)
    steps = [dict(RECIPE["steps"][0], **{"from": t21})] + RECIPE["steps"][1:]
    assert f"FROM current.{t21} t" in E.compile_recipe({"steps": steps}, other, EXT).sql


@pytest.mark.parametrize("step", [
    {"op": "within", "bbox": [34, 31, 35, 32]},
    {"op": "near", "from": S.STAT_AREAS_2011, "within": 500},
    {"op": "join_within", "from": S.STAT_AREAS_2011, "fields": ["SHEM_YISHUV"]},
])
def test_spatial_steps_on_a_table_without_geometry_are_refused(step):
    with pytest.raises(E.RecipeError) as e:
        compile_({"steps": [{"op": "source", "from": CRIME25}, step]})
    assert "אין מיקום" in str(e.value) and "join" in str(e.value)


@pytest.mark.parametrize("step", [
    {"op": "near", "from": CRIME25, "within": 500},
    {"op": "join_within", "from": "over_settlements", "fields": ["name"]},
])
def test_a_table_without_geometry_is_never_a_spatial_target(step):
    with pytest.raises(E.RecipeError) as e:
        compile_({"steps": [{"op": "source", "from": S.STAT_AREAS_2011}, step]})
    assert "geo: null" in str(e.value)


def test_shape_on_rows_without_location_falls_back():
    plan = compile_(RECIPE, shape=True)
    assert not plan.shape and plan.shape_fallback == "no_geometry"


def test_cases_per_stat_area_drawn_on_the_2011_areas():
    recipe = {"steps": [
        {"op": "source", "from": CRIME25},
        {"op": "filter", "where": [["StatisticTypeKod", "in", VEHICLE_THEFT]]},
        {"op": "group", "by": ["StatisticAreaKod"],
         "agg": [{"fn": "distinct", "field": "FictiveIDNumber", "as": "cases"}]},
        {"op": "join", "from": S.STAT_AREAS_2011, "on": ["StatisticAreaKod", "YISHUV_STAT11"],
         "fields": ["SHEM_YISHUV"], "geometry": True},
        {"op": "sort", "by": "cases"},
    ]}
    plan = compile_(recipe, shape=True)
    assert plan.geo == "geom" and plan.shape
    assert ", o.geom AS g FROM current." in plan.sql and "j.g AS g" in plan.sql
    assert "ST_AsGeoJSON" in plan.sql


@pytest.mark.parametrize("step,msg", [
    ({"op": "join", "from": "over_settlements", "on": ["YeshuvKod", "code"],
      "geometry": True}, "אין"),                                  # no geometry to take
    ({"op": "join", "from": S.STAT_AREAS_2011, "on": ["YeshuvKod", "YISHUV_STAT11"],
      "geometry": "yes"}, "true או false"),
])
def test_join_geometry_is_checked(step, msg):
    with pytest.raises(E.RecipeError) as e:
        compile_({"steps": [{"op": "source", "from": CRIME25}, step]})
    assert msg in str(e.value)


def test_join_geometry_only_for_rows_without_location():
    with pytest.raises(E.RecipeError):
        compile_({"steps": [{"op": "source", "from": S.STAT_AREAS_2011},
                            {"op": "join", "from": S.STAT_AREAS_2011,
                             "on": ["YISHUV_STAT11", "YISHUV_STAT11"],
                             "fields": ["SHEM_YISHUV"], "prefix": "b_", "geometry": True}]})


def test_a_layer_still_reads_its_geometry():
    plan = compile_({"steps": [{"op": "source", "from": S.STAT_AREAS_2011}]})
    assert "t.geom AS g" in plan.sql and plan.geo == "geom"


# ── licence: a government source, the source only ───────────────────────────

def test_crime_and_settlements_are_source_only_government_sources():
    crime = layer_licences.auto_licence(_crime_rec())
    assert crime["lic"] == layer_licences.SOURCE_ONLY and crime["lic_url"] is None
    served = layer_licences.resolve(crime, None)
    assert served["lic"] is None and served["lic_url"] is None
    st = layer_licences.auto_licence({"table": "over_settlements", "schema": "public",
                                      "source_type": "over",
                                      "source_url": "https://www.over.org.il/data"})
    assert st["lic"] == layer_licences.SOURCE_ONLY and st["owner"] == layer_licences.CBS


# ── the CBS 2011 -> 2022 statistical-area crosswalk ─────────────────────────

XWALK = E.Table(id=S.STAT_AREA_CROSSWALK, relation=f'"public"."{S.STAT_AREA_CROSSWALK}"',
                columns={c: ("text", c) for c in (
                    "order", "LocalityCode2011", "YISHUV_STAT11", "LocalityCode2022",
                    "YESHUV_STAT_2022", "TypeChangeCode", "TypeChangeHeb")},
                credit="הלמ\"ס", version="v4", geo=False)
AREAS22 = E.Table(id=S.STAT_AREAS_2022, relation=f"current.{S.STAT_AREAS_2022}",
                  columns={"YISHUV_STAT22": ("text", "YISHUV_STAT22"),
                           "SHEM_YISHUV": ("text", "SHEM_YISHUV"),
                           "Pop_Total": ("number", "Pop_Total")},
                  credit="הלמ\"ס", version="v5")


def test_the_crosswalk_is_a_listed_source_with_both_divisions_as_keys():
    assert S.is_source(S.STAT_AREA_CROSSWALK)
    k = S.keys(S.STAT_AREA_CROSSWALK)
    assert k["YISHUV_STAT11"] == "stat_area"
    assert k["YESHUV_STAT_2022"] == "stat_area_2022"
    assert k["LocalityCode2011"] == k["LocalityCode2022"] == "settlement_code"
    assert not S.is_source(S.STAT_AREAS_2022)         # a layer: keys only
    assert S.keys(S.STAT_AREAS_2022)["YISHUV_STAT22"] == "stat_area_2022"


def test_2024_population_per_2011_area_through_the_crosswalk():
    tables = {t.id: t for t in (CRIME, SETTLEMENTS, AREAS11, XWALK, AREAS22)}
    recipe = {"steps": [
        {"op": "source", "from": S.STAT_AREAS_2022},
        {"op": "join", "from": S.STAT_AREA_CROSSWALK, "on": ["YISHUV_STAT22", "YESHUV_STAT_2022"],
         "fields": ["YISHUV_STAT11"]},
        {"op": "group", "by": ["YISHUV_STAT11"],
         "agg": [{"fn": "sum", "field": "Pop_Total", "as": "pop"}]},
        {"op": "join", "from": S.STAT_AREAS_2011, "on": ["YISHUV_STAT11", "YISHUV_STAT11"],
         "fields": ["SHEM_YISHUV"]},
    ]}
    plan = E.compile_recipe(recipe, tables, EXT)
    assert [f.id for f in plan.fields] == ["YISHUV_STAT11", "pop", "SHEM_YISHUV"]
    assert f'FROM "public"."{S.STAT_AREA_CROSSWALK}" o' in plan.sql
