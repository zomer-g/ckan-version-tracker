"""Analysis recipes on OVER's PostGIS (app/api/analysis.py, app/services/analysis_engine.py).

Pins:
  * only a key with the ``analysis`` scope runs a recipe: anonymous callers and
    keys of other scopes get 403, a bad key 401;
  * a field is a real column of the table, checked against the catalogue: an
    unknown name (an injection attempt included) is refused before any SQL;
  * a name reaches SQL only quoted, and only when it came from the catalogue;
    every value is a bound parameter, never statement text;
  * the spatial join probes the polygon layer's GiST index (&&) and takes one
    polygon per row;
  * answers are cached under the recipe and the tables' versions, at most
    MAX_OUT rows go out, a timeout is 504 and a full queue 503.

With OVER_TEST_PG_DSN pointing at a throwaway Postgres with PostGIS, a small
spatial join also runs for real (temporary tables only).
"""
import asyncio
import json
import os
import uuid
from decimal import Decimal

os.environ.setdefault("JWT_SECRET_KEY", "test")

import pytest  # noqa: E402
from fastapi import FastAPI  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from slowapi.errors import RateLimitExceeded  # noqa: E402

from app.api import analysis as A  # noqa: E402
from app.api_key_middleware import ApiKeyMiddleware  # noqa: E402
from app.database import get_db  # noqa: E402
from app.rate_limit import limiter, rate_limit_exceeded_handler  # noqa: E402
from app.services import analysis_engine as E  # noqa: E402
from app.services import api_keys as K  # noqa: E402

EXT = '"postgis"'

SHELTERS = E.Table(
    id="govmap_1_shelters", relation='"idx"."govmap_1_shelters"',
    columns={"objectId": ("text", "objectId"), "type": ("text", "סוג מקלט"),
             "capacity": ("text", "קיבולת"), 'odd"name': ("text", "שם מוזר"),
             "built": ("date", "נבנה")},
    credit="מקלטים (govmap.gov.il)", version="v1")
AREAS = E.Table(
    id="govmap_2_areas", relation='"idx"."govmap_2_areas"',
    columns={"name": ("text", "שכונה"), "pop": ("text", "אוכלוסייה"), "type": ("text", "סוג")},
    credit="שכונות (govmap.gov.il)", version="v7")
TABLES = {t.id: t for t in (SHELTERS, AREAS)}


def compile_(steps, tables=TABLES):
    return E.compile_recipe({"steps": steps}, tables, EXT)


SRC = {"op": "source", "from": "govmap_1_shelters"}


# ── recipe shape ─────────────────────────────────────────────────────────────

@pytest.mark.parametrize("recipe", [
    None, [], {"steps": []}, {"steps": "x"}, {"steps": [{"op": "drop"}]},
    {"steps": [{"op": "filter", "where": [["type", "empty"]]}]},           # source first
    {"steps": [SRC, {"op": "source", "from": "govmap_2_areas"}]},          # one source
    {"steps": [SRC] + [{"op": "limit", "n": 5}] * E.MAX_STEPS},             # too many steps
])
def test_malformed_recipes_are_refused(recipe):
    with pytest.raises(E.RecipeError):
        E.table_ids(recipe)


def test_table_ids_accept_omaps_spelling_and_cap_the_count():
    ids = E.table_ids({"steps": [{"op": "source", "from": "over:govmap_1_shelters"},
                                 {"op": "join_within", "from": "govmap_2_areas"},
                                 {"op": "join", "from": "govmap_2_areas", "on": ["a", "b"]}]})
    assert ids == ["govmap_1_shelters", "govmap_2_areas"]
    with pytest.raises(E.RecipeError):
        E.table_ids({"steps": [SRC] + [{"op": "join", "from": f"t{i}"} for i in range(3)]})


@pytest.mark.parametrize("tid", ['x"; DROP TABLE y; --', "idx.govmap_1", "a b", "", 5,
                                 "../etc", "t'1"])
def test_a_table_id_is_a_plain_catalogue_id(tid):
    with pytest.raises(E.RecipeError):
        E.table_ids({"steps": [{"op": "source", "from": tid}]})


# ── fields and values ────────────────────────────────────────────────────────

@pytest.mark.parametrize("field", [
    "nope", 'type" ; DROP TABLE x; --', "c1", "g", "geom", "lng", "type ", 7, None, ["type"]])
def test_unknown_fields_are_refused_by_name(field):
    with pytest.raises(E.RecipeError) as e:
        compile_([SRC, {"op": "filter", "where": [[field, "=", "x"]]}])
    assert "אין שדה" in str(e.value)


def test_a_column_name_reaches_sql_only_quoted():
    plan = compile_([SRC, {"op": "filter", "where": [['odd"name', "=", "x"]]}])
    assert 't."odd""name" AS' in plan.sql
    assert 'odd"name' not in plan.sql.replace('"odd""name"', "")


@pytest.mark.parametrize("value", [
    "'; DROP TABLE x; --", "x' OR '1'='1", "$1", "\\'", "%", "\") --", "שלום"])
def test_values_are_bound_never_written_into_the_statement(value):
    for op in ("=", "!=", "contains", "in"):
        plan = compile_([SRC, {"op": "filter", "where": [["type", op, value]]}])
        same = compile_([SRC, {"op": "filter", "where": [["type", op, "harmless"]]}])
        assert plan.sql == same.sql                    # the value changes nothing but a parameter
        flat = [x for p in plan.params for x in (p if isinstance(p, list) else [p])]
        assert value.strip() in flat
    plan = compile_([SRC, {"op": "sort", "by": "type", "order": [value, "b"]}])
    assert plan.params == [[value.strip(), "b"]]


def test_bad_values_and_names_are_refused():
    bad = [
        [SRC, {"op": "filter", "where": [["capacity", ">", "many"]]}],
        [SRC, {"op": "filter", "where": [["type", "=", {"$ne": 1}]]}],
        [SRC, {"op": "filter", "where": [["type", "=", "x" * (E.MAX_VALUE_CHARS + 1)]]}],
        [SRC, {"op": "filter", "where": [["type", "like", "x"]]}],
        [SRC, {"op": "filter", "where": [["type", "in", []]]}],
        [SRC, {"op": "filter", "where": [["built", ">", "last year"]]}],
        [SRC, {"op": "group", "by": ["type"], "agg": [{"fn": "count", "as": "Count; drop"}]}],
        [SRC, {"op": "group", "by": ["type"], "agg": [{"fn": "stddev", "field": "capacity"}]}],
        [SRC, {"op": "ratio", "num": "capacity", "den": "capacity", "as": "x y"}],
        [SRC, {"op": "ratio", "num": "capacity", "den": "capacity", "per": "1); drop"}],
        [SRC, {"op": "limit", "n": E.MAX_OUT + 1}],
        [SRC, {"op": "limit", "n": "5"}],
        [SRC, {"op": "limit", "n": True}],
        [SRC, {"op": "select", "fields": []}],
        [SRC, {"op": "join", "from": "govmap_2_areas", "on": ["type", 'name"; --']}],
        [SRC, {"op": "join", "from": "govmap_2_areas", "on": ["type", "name"], "prefix": "X-"}],
    ]
    for steps in bad:
        with pytest.raises(E.RecipeError):
            compile_(steps)


def test_within_checks_its_area_and_binds_it():
    for area in ({"bbox": [35, 31]}, {"bbox": [36, 31, 35, 32]}, {"bbox": ["35", 31, 36, 32]},
                 {"polygon": [[35, 31], [36, 31]]}, {"polygon": [[35, 31], [36, 31], [999, 32]]},
                 {"polygon": "POLYGON((0 0))"}):
        with pytest.raises(E.RecipeError):
            compile_([SRC, dict(area, op="within")])
    plan = compile_([SRC, {"op": "within", "polygon": [[35, 31], [36, 31], [36, 32]]}])
    gj = json.loads(plan.params[0])
    assert gj["coordinates"][0][0] == gj["coordinates"][0][-1]     # closed
    assert 'OPERATOR("postgis".&&)' in plan.sql and "ST_GeomFromGeoJSON($1::text)" in plan.sql
    plan = compile_([SRC, {"op": "within", "bbox": [35, 31, 36, 32]}])
    assert plan.params == [35.0, 31.0, 36.0, 32.0]


# ── what the steps compile to ────────────────────────────────────────────────

def test_shelters_per_neighbourhood_is_a_spatial_join_on_the_index():
    plan = compile_([
        SRC,
        {"op": "join_within", "from": "govmap_2_areas", "fields": ["name", "pop"]},
        {"op": "group", "by": ["name"], "agg": [{"fn": "count", "as": "shelters"},
                                                {"fn": "max", "field": "pop", "as": "pop"}]},
        {"op": "ratio", "num": "shelters", "den": "pop", "per": 1000, "as": "per_1000"},
        {"op": "sort", "by": "per_1000", "dir": "asc"},
        {"op": "limit", "n": 10},
    ])
    sql = plan.sql
    assert 'LEFT JOIN LATERAL (SELECT o."name" AS' in sql
    assert 'FROM "idx"."govmap_2_areas" o WHERE o.geom OPERATOR("postgis".&&)' in sql
    assert '"postgis".ST_Intersects(o.geom, "postgis".ST_Centroid(p.g)) LIMIT 1' in sql
    assert [f.id for f in plan.fields] == ["name", "shelters", "pop", "per_1000"]
    assert [f.type for f in plan.fields] == ["text", "number", "number", "number"]
    assert plan.geo == "point" and "avg(\"postgis\".ST_X" in sql
    assert plan.credits == ["מקלטים (govmap.gov.il)", "שכונות (govmap.gov.il)"]
    assert sql.rstrip().endswith(f"LIMIT {E.MAX_OUT}")
    assert "ASC NULLS LAST LIMIT 10" in sql


def test_inside_only_drops_rows_outside_every_polygon():
    plan = compile_([SRC, {"op": "join_within", "from": "govmap_2_areas", "fields": ["name"],
                           "inside_only": True}])
    assert " JOIN LATERAL" in plan.sql and "LEFT JOIN LATERAL" not in plan.sql


def test_join_within_needs_rows_with_geometry():
    with pytest.raises(E.RecipeError):
        compile_([SRC, {"op": "group", "by": ["type"]},
                  {"op": "join_within", "from": "govmap_2_areas", "fields": ["name"]}])


def test_a_colliding_joined_field_gets_a_prefix():
    plan = compile_([SRC, {"op": "join_within", "from": "govmap_2_areas", "fields": ["type"]}])
    assert "j_type" in [f.id for f in plan.fields] and "type" in [f.id for f in plan.fields]


def test_join_by_field_takes_one_row_per_key():
    plan = compile_([SRC, {"op": "join", "from": "govmap_2_areas", "on": ["type", "name"],
                           "fields": ["pop"]}])
    assert 'DISTINCT ON (btrim((o."name")::text))' in plan.sql
    assert 'LEFT JOIN (SELECT' in plan.sql


def test_numbers_in_text_columns_never_raise():
    plan = compile_([SRC, {"op": "group", "agg": [{"fn": "sum", "field": "capacity"},
                                                  {"fn": "median", "field": "capacity"},
                                                  {"fn": "distinct", "field": "type"}]}])
    assert "CASE WHEN btrim(replace(" in plan.sql and "::numeric END" in plan.sql
    assert "percentile_cont(0.5)" in plan.sql and "count(DISTINCT NULLIF(" in plan.sql
    assert [f.id for f in plan.fields] == ["sum_capacity", "median_capacity", "distinct_type"]


def test_select_keeps_the_place_and_sort_survives_later_steps():
    plan = compile_([SRC, {"op": "sort", "by": "capacity"}, {"op": "select", "fields": ["type"]}])
    assert [f.id for f in plan.fields] == ["type"] and plan.geo == "geom"
    assert "ST_X(\"postgis\".ST_Centroid(g)) AS lng" in plan.sql
    assert "DESC NULLS LAST LIMIT 2000" in plan.sql


def test_the_cache_key_follows_the_recipe_and_the_table_versions():
    r = {"steps": [SRC]}
    k1 = E.cache_key(r, TABLES)
    assert k1 == E.cache_key(json.loads(json.dumps(r)), TABLES)
    assert k1 != E.cache_key({"steps": [SRC, {"op": "limit", "n": 1}]}, TABLES)
    changed = dict(TABLES, govmap_1_shelters=E.Table(**{**SHELTERS.__dict__, "version": "v2"}))
    assert k1 != E.cache_key(r, changed)


def test_answer_rounds_and_draws_points():
    plan = compile_([SRC, {"op": "group", "by": ["type"]}])
    recs = [{"c6": "ציבורי", "c7": 3, "lng": 35.123456, "lat": 31.987654, "_n": 2},
            {"c6": None, "c7": Decimal("1234.567"), "lng": None, "lat": None, "_n": 2}]
    ids = {f.id: f.col for f in plan.fields}
    recs = [{**{ids["type"]: r["c6"], ids["count"]: r["c7"]}, **{k: r[k] for k in ("lng", "lat", "_n")}}
            for r in recs]
    out = E.answer(plan, recs)
    assert out["rows"] == [{"type": "ציבורי", "count": 3}, {"type": None, "count": 1235}]
    assert out["n"] == 2 and not out["truncated"]
    assert out["geo"]["features"][0]["geometry"]["coordinates"] == [35.12346, 31.98765]
    assert len(out["geo"]["features"]) == 1
    assert out["columns"][1] == {"id": "count", "type": "number", "label": "מספר"}


# ── outlines ("geometry": "shape") ───────────────────────────────────────────

SQUARE = [[35.0, 32.0], [35.01, 32.0], [35.01, 32.01], [35.0, 32.01], [35.0, 32.0]]
HOLE = [[35.002, 32.002], [35.004, 32.002], [35.004, 32.004], [35.002, 32.002]]


def test_shape_is_simplified_in_the_database_only_for_rows_with_their_own_geometry():
    plain = compile_([SRC])
    assert not plain.shape and "ST_AsGeoJSON" not in plain.sql and plain.shape_fallback is None
    plan = E.compile_recipe({"steps": [SRC]}, TABLES, EXT, shape=True)
    assert plan.shape and plan.shape_fallback is None
    assert '"postgis".ST_SimplifyPreserveTopology(g, 0.0002::float8)' in plan.sql
    assert '"postgis".ST_AsGeoJSON(' in plan.sql and ", 5) END AS shape" in plan.sql
    assert '"postgis".ST_Dimension(g) = 2' in plan.sql          # polygons only
    # a join keeps the rows' geometry; a group does not
    joined = E.compile_recipe({"steps": [SRC, {"op": "join_within", "from": "govmap_2_areas",
                                               "fields": ["name"]}]}, TABLES, EXT, shape=True)
    assert joined.shape
    grouped = E.compile_recipe({"steps": [SRC, {"op": "group", "by": ["type"]}]},
                               TABLES, EXT, shape=True)
    assert not grouped.shape and grouped.shape_fallback == "grouped"
    assert "ST_AsGeoJSON" not in grouped.sql


@pytest.mark.parametrize("v,ok", [(None, False), ("point", False), ("shape", True)])
def test_geometry_mode(v, ok):
    assert E.geometry_mode(v) is ok


@pytest.mark.parametrize("v", ["polygon", "SHAPE", 1, True, ["shape"]])
def test_an_unknown_geometry_mode_is_refused(v):
    with pytest.raises(E.RecipeError):
        E.geometry_mode(v)


def test_outline_keeps_holes_rounds_to_5_decimals_and_drops_repeats():
    g = E.outline(json.dumps({"type": "Polygon", "coordinates": [
        [[35.0000001, 32.0], [35.0000002, 32.0], [35.01, 32.0], [35.01, 32.01],
         [35.0, 32.01], [35.0, 32.0]], HOLE]}))
    assert g["type"] == "Polygon" and len(g["coordinates"]) == 2      # the hole stays
    outer = g["coordinates"][0]
    assert outer[0] == outer[-1] == [35.0, 32.0] and len(outer) == 5  # repeat dropped
    assert E.outline('{"type": "Point", "coordinates": [1, 2]}') is None
    assert E.outline("not json") is None and E.outline(None) is None
    # a sliver that rounds to nothing is dropped; a one-part multipolygon is a polygon
    m = E.outline(json.dumps({"type": "MultiPolygon", "coordinates": [
        [SQUARE], [[[35.1, 32.1], [35.100001, 32.1], [35.1, 32.100001], [35.1, 32.1]]]]}))
    assert m == {"type": "Polygon", "coordinates": [SQUARE]}


def test_outline_caps_every_ring_at_300_vertices():
    import math as m
    ring = [[35 + 0.05 * m.cos(2 * m.pi * i / 5000), 32 + 0.05 * m.sin(2 * m.pi * i / 5000)]
            for i in range(5000)]
    ring.append(ring[0])
    hole = [[35 + 0.01 * m.cos(2 * m.pi * i / 2000), 32 + 0.01 * m.sin(2 * m.pi * i / 2000)]
            for i in range(2000)] + [[35.01, 32.0]]
    g = E.outline({"type": "Polygon", "coordinates": [ring, hole]})
    for r in g["coordinates"]:
        assert 4 <= len(r) <= E.SHAPE_RING_POINTS and r[0] == r[-1]
        assert all(len(str(c).split(".")[-1]) <= 5 for p in r for c in p)
    # still the same circle: every kept vertex lies on it
    for x, y in g["coordinates"][0]:
        assert abs(m.hypot(x - 35, y - 32) - 0.05) < 1e-4


def _shape_records(plan, shapes):
    ids = [f.col for f in plan.fields]
    return [{**{c: k for c in ids}, "lng": 35.0, "lat": 32.0, "_n": len(shapes),
             "shape": None if s is None else json.dumps(s)} for k, s in enumerate(shapes)]


def test_answer_draws_outlines_and_falls_back_to_points():
    plan = E.compile_recipe({"steps": [SRC]}, TABLES, EXT, shape=True)
    poly = {"type": "Polygon", "coordinates": [SQUARE, HOLE]}
    out = E.answer(plan, _shape_records(plan, [poly, None]))
    gs = [f["geometry"] for f in out["geo"]["features"]]
    assert gs[0] == poly and gs[1]["type"] == "Point"     # a row with no area keeps its point
    assert "geometry_fallback" not in out
    # a point layer: points, and the reason
    out = E.answer(plan, _shape_records(plan, [None, None]))
    assert out["geometry_fallback"] == "not_polygon"
    assert {f["geometry"]["type"] for f in out["geo"]["features"]} == {"Point"}
    # no rows: nothing to say
    assert "geometry_fallback" not in E.answer(plan, [])
    # after a group: points, and the reason
    grouped = E.compile_recipe({"steps": [SRC, {"op": "group", "by": ["type"]}]},
                               TABLES, EXT, shape=True)
    assert E.answer(grouped, [])["geometry_fallback"] == "grouped"


def test_too_many_outline_bytes_fall_back_to_points(monkeypatch):
    plan = E.compile_recipe({"steps": [SRC]}, TABLES, EXT, shape=True)
    poly = {"type": "Polygon", "coordinates": [SQUARE]}
    monkeypatch.setattr(E, "SHAPE_MAX_BYTES", 150)
    out = E.answer(plan, _shape_records(plan, [poly, poly]))
    assert out["geometry_fallback"] == "too_large"
    assert {f["geometry"]["type"] for f in out["geo"]["features"]} == {"Point"}
    monkeypatch.setattr(E, "SHAPE_MAX_BYTES", 10_000)
    assert "geometry_fallback" not in E.answer(plan, _shape_records(plan, [poly, poly]))


# ── column kinds (geo-info) ──────────────────────────────────────────────────

def test_column_kinds():
    c = E.classify
    assert c(["1", "2,500", " 3.5 ", ""], distinct=None, catalog_type="text")["k"] == "number"
    assert c(["2019", "2020", "2021"], distinct=3, catalog_type="text") == {"k": "number", "nd": 3, "year": True}
    assert c(["2024-01-02", "31/12/2023"], distinct=None, catalog_type="text")["k"] == "date"
    assert c(["א", "ב", "א"], distinct=None, catalog_type="text") == {"k": "category", "nd": 2}
    assert c(["א", "ב"], distinct=5000, catalog_type="text")["k"] == "text"
    assert c([None, ""], distinct=None, catalog_type="text")["k"] == "empty"
    assert c(["x"], distinct=None, catalog_type="timestamp")["k"] == "date"
    assert E.distinct_estimate(-0.5, 1000) == 500
    assert E.distinct_estimate(12, 1000) == 12
    assert E.distinct_estimate(None, 1000) is None


def test_geo_info_kinds_read_a_sample_and_the_planner_statistics():
    from app.api import geo_layers as g

    class Conn:
        def __init__(self):
            self.sql = []

        async def fetch(self, sql, *args):
            self.sql.append((sql, args))
            if "pg_stats" in sql:
                return [{"attname": "pop", "n_distinct": -0.5}, {"attname": "kind", "n_distinct": 3.0}]
            return [{"c0": "1,200", "c1": "א"}, {"c0": "35", "c1": "ב"}, {"c0": None, "c1": "א"}]

    rec = {"schema": "idx", "table": "govmap_9", "columns": [
        {"name": "pop", "type": "text"}, {"name": "kind", "type": "text"}, {"name": "geom", "type": "geometry"}]}
    conn = Conn()
    kinds = asyncio.run(g._kinds(conn, rec, 1000))
    assert kinds == {"pop": {"k": "number", "nd": 500}, "kind": {"k": "category", "nd": 3}}
    sample, stats = conn.sql
    assert f"LIMIT {g.KIND_SAMPLE}" in sample[0] and '"geom"' not in sample[0]
    assert stats[1] == ("idx", "govmap_9")


# ── the route ────────────────────────────────────────────────────────────────

class _Store:
    def __init__(self):
        self.rows = {}

    def add(self, scopes):
        key = K.generate_key()
        self.rows[K.hash_key(key)] = K.ApiKeyPrincipal(
            id=uuid.uuid4(), label="omap", prefix=K.display_prefix(key),
            scopes=frozenset(scopes), tier="standard", expires_at=None, revoked=False)
        return key

    async def load(self, key_hash):
        return self.rows.get(key_hash)


@pytest.fixture
def route(monkeypatch):
    s = _Store()
    monkeypatch.setattr(K, "_load", s.load)
    monkeypatch.setattr(K, "_maybe_touch", lambda _id: None)
    K.clear_cache()
    limiter.reset()
    A._cache.clear()
    calls = []

    async def resolve(ids, db):
        missing = [i for i in ids if i not in TABLES]
        if missing:
            raise E.RecipeError(f"אין שכבה {missing[0]}")
        return {i: TABLES[i] for i in ids}

    async def execute(plan):
        calls.append(plan)
        cols = [f.col for f in plan.fields]
        rec = {**{c: 1 for c in cols}, "lng": 35.0, "lat": 32.0, "_n": 1}
        if plan.shape:
            rec["shape"] = json.dumps({"type": "Polygon", "coordinates": [SQUARE]})
        return [rec]

    async def release(db):
        return None

    monkeypatch.setattr(A, "resolve_tables", resolve)
    monkeypatch.setattr(A, "execute", execute)
    monkeypatch.setattr(A, "release_connection", release)
    app = FastAPI()
    app.state.limiter = limiter
    app.add_exception_handler(RateLimitExceeded, rate_limit_exceeded_handler)
    app.add_middleware(ApiKeyMiddleware)
    app.include_router(A.router)

    async def no_db():
        yield None
    app.dependency_overrides[get_db] = no_db
    yield s, TestClient(app, raise_server_exceptions=False), calls
    K.clear_cache()


BODY = {"steps": [SRC, {"op": "group", "by": ["type"]}]}


def test_analysis_is_its_own_scope():
    assert "analysis" in K.SCOPES
    assert K.scope_of_path("/api/analysis/run") == "analysis"
    assert K.clean_scopes(["analysis"]) == ["analysis"]


def test_only_an_analysis_key_runs_a_recipe(route):
    s, c, calls = route
    assert c.post("/api/analysis/run", json=BODY).status_code == 403           # anonymous
    assert c.post("/api/analysis/run", json={"x": 1}).status_code == 403       # before the body
    site = s.add(("site",))
    assert c.post("/api/analysis/run", json=BODY, headers={"X-API-Key": site}).status_code == 403
    assert c.post("/api/analysis/run", json=BODY,
                  headers={"X-API-Key": "over_" + "x" * 43}).status_code == 401
    assert calls == []
    key = s.add(("site", "analysis"))
    r = c.post("/api/analysis/run", json=BODY, headers={"Authorization": f"Bearer {key}"})
    assert r.status_code == 200, r.text
    out = r.json()
    assert set(out) == {"columns", "rows", "geo", "credits", "n", "truncated", "ms", "cache"}
    assert out["cache"] == "miss" and out["rows"] == [{"type": 1, "count": 1}]
    assert r.headers["cache-control"] == "no-store"
    assert c.get("/api/analysis/ops", headers={"X-API-Key": key}).json()["limits"]["rows_out"] == 2000
    assert c.get("/api/analysis/ops").status_code == 403


def test_a_bad_recipe_is_422_with_a_reason(route):
    s, c, calls = route
    h = {"X-API-Key": s.add(("analysis",))}
    for body in ({"steps": [SRC, {"op": "filter", "where": [["nope", "=", 1]]}]},
                 {"steps": [{"op": "source", "from": "unknown_layer"}]},
                 {"steps": [{"op": "source", "from": 'x"; drop table y'}]},
                 {"steps": "select * from users"}):
        r = c.post("/api/analysis/run", json=body, headers=h)
        assert r.status_code == 422 and r.json()["error"] == "bad_recipe", body
    assert calls == []


def test_the_same_recipe_is_answered_from_the_cache(route):
    s, c, calls = route
    h = {"X-API-Key": s.add(("analysis",))}
    a = c.post("/api/analysis/run", json=BODY, headers=h).json()
    b = c.post("/api/analysis/run", json=json.loads(json.dumps(BODY)), headers=h).json()
    assert (a["cache"], b["cache"]) == ("miss", "hit") and len(calls) == 1
    assert a["rows"] == b["rows"]


def test_geometry_shape_over_the_route(route):
    s, c, calls = route
    h = {"X-API-Key": s.add(("analysis",))}
    ops = c.get("/api/analysis/ops", headers=h).json()
    assert "geometry:shape" in ops["options"]
    assert ops["limits"]["shape_ring_points"] == 300 and ops["limits"]["shape_bytes"] == 1_500_000
    r = c.post("/api/analysis/run", json={"steps": [SRC], "geometry": "shape"}, headers=h)
    assert r.status_code == 200, r.text
    assert r.json()["geo"]["features"][0]["geometry"] == {"type": "Polygon",
                                                          "coordinates": [SQUARE]}
    assert calls[-1].shape
    # the same steps as points are another answer, not the cached outline
    r = c.post("/api/analysis/run", json={"steps": [SRC]}, headers=h)
    assert r.json()["cache"] == "miss" and r.json()["geo"]["features"][0]["geometry"]["type"] == "Point"
    r = c.post("/api/analysis/run", json={**BODY, "geometry": "shape"}, headers=h)
    assert r.json()["geometry_fallback"] == "grouped"
    r = c.post("/api/analysis/run", json={"steps": [SRC], "geometry": "outline"}, headers=h)
    assert r.status_code == 422 and r.json()["error"] == "bad_recipe"


def test_timeout_is_504_and_a_full_queue_503(route, monkeypatch):
    import asyncpg
    s, c, calls = route
    h = {"X-API-Key": s.add(("analysis",))}

    async def slow(plan):
        raise asyncpg.exceptions.QueryCanceledError("canceling statement due to statement timeout")
    monkeypatch.setattr(A, "execute", slow)
    r = c.post("/api/analysis/run", json=BODY, headers=h)
    assert r.status_code == 504 and r.json()["error"] == "timeout"

    monkeypatch.setattr(A, "_runs", asyncio.Semaphore(0))
    monkeypatch.setattr(A, "WAIT_S", 0.05)
    r = c.post("/api/analysis/run", json={"steps": [SRC]}, headers=h)
    assert r.status_code == 503 and r.headers["retry-after"]


def test_a_spatial_join_that_times_out_is_a_422_that_says_to_narrow_the_area(route, monkeypatch):
    import asyncpg
    s, c, calls = route
    h = {"X-API-Key": s.add(("analysis",))}

    async def slow(plan):
        raise asyncpg.exceptions.QueryCanceledError("canceling statement due to statement timeout")
    monkeypatch.setattr(A, "execute", slow)
    body = {"steps": [SRC, {"op": "join_within", "from": "govmap_2_areas", "fields": ["name"],
                            "inside_only": True},
                      {"op": "group", "by": ["name"]}]}
    r = c.post("/api/analysis/run", json=body, headers=h)
    assert r.status_code == 422 and r.json()["error"] == "join_too_large"
    assert "within" in r.json()["detail"] and "צמצמו" in r.json()["detail"]
    assert r.headers["cache-control"] == "no-store"
    # without a spatial join a timeout stays a 504
    assert c.post("/api/analysis/run", json=BODY, headers=h).status_code == 504


def test_the_plan_knows_it_joins_in_space():
    assert not compile_([SRC]).spatial_join
    assert compile_([SRC, {"op": "join_within", "from": "govmap_2_areas"}]).spatial_join


# ── for real, on a throwaway PostGIS ─────────────────────────────────────────

DSN = os.environ.get("OVER_TEST_PG_DSN")


@pytest.mark.skipif(not DSN, reason="OVER_TEST_PG_DSN not set")
def test_a_small_spatial_join_runs_on_postgis():
    import asyncpg

    async def go():
        conn = await asyncpg.connect(DSN)
        try:
            ext = await conn.fetchval("SELECT extnamespace::regnamespace::text FROM pg_extension "
                                      "WHERE extname = 'postgis'")
            if ext is None:
                pytest.skip("no PostGIS")
            q = '"' + ext.strip('"') + '"'
            await conn.execute(f"""
                CREATE TEMP TABLE pts (kind text, cap text, geom geometry);
                CREATE TEMP TABLE areas (name text, pop text, geom geometry);
                INSERT INTO areas VALUES
                  ('צפון', '2,000', {q}.ST_GeomFromText('POLYGON((0 1,2 1,2 2,0 2,0 1))', 4326)),
                  ('דרום', '500',   {q}.ST_GeomFromText('POLYGON((0 0,2 0,2 1,0 1,0 0))', 4326));
                INSERT INTO pts VALUES
                  ('ציבורי', '50', {q}.ST_SetSRID({q}.ST_MakePoint(0.5, 1.5), 4326)),
                  ('ציבורי', 'n/a', {q}.ST_SetSRID({q}.ST_MakePoint(1.5, 1.5), 4326)),
                  ('פרטי', '10', {q}.ST_SetSRID({q}.ST_MakePoint(0.5, 0.5), 4326)),
                  ('פרטי', '7', {q}.ST_SetSRID({q}.ST_MakePoint(5, 5), 4326));
                CREATE INDEX ON areas USING gist (geom);
            """)
            tables = {
                "pts": E.Table("pts", "pts", {"kind": ("text", "סוג"), "cap": ("text", "קיבולת")}),
                "areas": E.Table("areas", "areas", {"name": ("text", "שם"), "pop": ("text", "אוכ")}),
            }
            plan = E.compile_recipe({"steps": [
                {"op": "source", "from": "pts"},
                {"op": "join_within", "from": "areas", "fields": ["name", "pop"], "inside_only": True},
                {"op": "filter", "where": [["kind", "!=", "x'; drop table pts; --"]]},
                {"op": "group", "by": ["name"], "agg": [{"fn": "count", "as": "n"},
                                                        {"fn": "sum", "field": "cap", "as": "cap"},
                                                        {"fn": "max", "field": "pop", "as": "pop"}]},
                {"op": "ratio", "num": "n", "den": "pop", "per": 1000, "as": "per_1000"},
                {"op": "sort", "by": "name", "dir": "asc"},
            ]}, tables, q)
            recs = await conn.fetch(plan.sql, *plan.params)
            return E.answer(plan, recs)
        finally:
            await conn.close()

    out = asyncio.run(go())
    assert out["rows"] == [
        {"name": "דרום", "n": 1, "cap": 10, "pop": 500, "per_1000": 2},
        {"name": "צפון", "n": 2, "cap": 50, "pop": 2000, "per_1000": 1},
    ]
    assert out["n"] == 2 and len(out["geo"]["features"]) == 2


@pytest.mark.skipif(not DSN, reason="OVER_TEST_PG_DSN not set")
def test_outlines_run_on_postgis():
    import asyncpg

    async def go():
        conn = await asyncpg.connect(DSN)
        try:
            ext = await conn.fetchval("SELECT extnamespace::regnamespace::text FROM pg_extension "
                                      "WHERE extname = 'postgis'")
            if ext is None:
                pytest.skip("no PostGIS")
            q = '"' + ext.strip('"') + '"'
            await conn.execute(f"""
                CREATE TEMP TABLE parcels (name text, geom geometry);
                INSERT INTO parcels VALUES
                  ('א', {q}.ST_GeomFromText('POLYGON((35 32,35.01 32,35.01 32.01,35.00001 32.005,
                         35 32.01,35 32),(35.002 32.002,35.004 32.002,35.004 32.004,35.002 32.002))',
                         4326)),
                  ('ב', {q}.ST_SetSRID({q}.ST_MakePoint(35.5, 32.5), 4326));
            """)
            tables = {"parcels": E.Table("parcels", "parcels", {"name": ("text", "שם")})}
            plan = E.compile_recipe({"steps": [{"op": "source", "from": "parcels"},
                                               {"op": "sort", "by": "name", "dir": "asc"}]},
                                    tables, q, shape=True)
            return E.answer(plan, await conn.fetch(plan.sql, *plan.params))
        finally:
            await conn.close()

    out = asyncio.run(go())
    a, b = (f["geometry"] for f in out["geo"]["features"])
    assert a["type"] == "Polygon" and len(a["coordinates"]) == 2      # the hole kept
    assert [35.00001, 32.005] not in a["coordinates"][0]              # under 20 m: simplified away
    assert b["type"] == "Point"
