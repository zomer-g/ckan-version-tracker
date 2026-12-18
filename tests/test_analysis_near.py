"""The near step of the analysis engine (count / nearest / none / any).

Compile checks run everywhere. The PostGIS check runs when OVER_TEST_PG_DSN
names a database with PostGIS (the OSM layers check workflow sets it) and
compares every mode with a brute-force haversine reference: omap's own method.
Imports only the engine, so it runs without the app's dependencies.
"""
import asyncio
import math
import os
import random

import pytest

from app.services import analysis_engine as E

EXT = '"postgis"'
FRAMES = E.Table(id="frames", relation='public."frames"',
                 columns={"name": ("text", "שם"), "kind": ("text", "סוג")},
                 credit="מסגרות רווחה", title="מסגרות הרווחה (משרד הרווחה)")
PHARM = E.Table(id="osm_health", relation='public."osm_health"',
                columns={"name": ("text", "שם"), "tag_value": ("text", "ערך התגית"),
                         "beds": ("text", "מיטות")},
                credit="© OpenStreetMap contributors",
                title="OpenStreetMap: בריאות (OSM)")
TABLES = {t.id: t for t in (FRAMES, PHARM)}


def compile_(steps, tables=TABLES):
    return E.compile_recipe({"steps": steps}, tables, EXT)


SRC = {"op": "source", "from": "frames"}


def test_near_is_listed_and_reads_its_layer():
    assert "near" in E.STEP_OPS
    ids = E.table_ids({"steps": [SRC, {"op": "near", "from": "over:osm_health", "within": 500}]})
    assert ids == ["frames", "osm_health"]


@pytest.mark.parametrize("st", [
    {"within": 0}, {"within": 10001}, {"within": "500"}, {"within": True},
    {"within": 500, "mode": "closest"},
    {"within": 50001, "mode": "nearest"},
    {"within": 500, "where": [["nope", "=", 1]]},
    {"within": 500, "sum": "nope"},
    {"within": 500, "mode": "nearest", "take": "nope"},
    {"within": 500, "as": "Bad Name"},
])
def test_bad_near_steps_are_refused(st):
    with pytest.raises(E.RecipeError):
        compile_([SRC, {"op": "near", "from": "osm_health", **st}])


def test_limits_per_mode():
    compile_([SRC, {"op": "near", "from": "osm_health", "within": 50000, "mode": "nearest"}])
    compile_([SRC, {"op": "near", "from": "osm_health", "within": 10000, "mode": "none"}])


def test_count_labels_fields_and_credit():
    plan = compile_([SRC, {"op": "near", "from": "osm_health", "within": 500,
                           "where": [["tag_value", "=", "pharmacy"]], "sum": "beds"}])
    f = {x.id: x for x in plan.fields}
    assert f["near_n"].label == "OpenStreetMap: בריאות: מספר עד 500 מ'"
    assert f["near_n_sum"].label == "מיטות בטווח 500 מ'"
    assert f["near_n"].type == f["near_n_sum"].type == E.N
    assert plan.credits == ["מסגרות רווחה", "© OpenStreetMap contributors"]
    assert "pharmacy" not in plan.sql and "pharmacy" in plan.params
    # the plain comparison is there for the planner's statistics
    assert 'o."tag_value" = $' in plan.sql
    assert 'OPERATOR("postgis".&&)' in plan.sql and "ST_Expand" in plan.sql


def test_nearest_labels_and_knn():
    plan = compile_([SRC, {"op": "near", "from": "osm_health", "within": 1500,
                           "mode": "nearest", "take": "name", "as": "pharm"}])
    f = {x.id: x for x in plan.fields}
    assert f["pharm"].label == "מרחק לOpenStreetMap: בריאות הקרוב (מ')"
    assert f["pharm_v"].label == "שם (הקרוב)" and f["pharm_v"].type == E.T
    assert 'OPERATOR("postgis".<->)' in plan.sql and "LIMIT 8" in plan.sql


def test_given_label_wins_and_km():
    plan = compile_([SRC, {"op": "near", "from": "osm_health", "within": 2500, "label": "בתי מרקחת"}])
    assert {x.id: x for x in plan.fields}["near_n"].label == "בתי מרקחת"
    assert E.near_distance(2500) == '2.5 ק"מ'
    assert E.near_distance(1000) == '1 ק"מ' and E.near_distance(300) == "300 מ'"


def test_none_and_any_add_no_field():
    for mode in ("none", "any"):
        plan = compile_([SRC, {"op": "near", "from": "osm_health", "within": 300, "mode": mode}])
        assert [x.id for x in plan.fields] == ["name", "kind"]
        assert ("NOT EXISTS" in plan.sql) == (mode == "none")


def test_a_name_in_use_is_refused():
    with pytest.raises(E.RecipeError):
        compile_([SRC, {"op": "near", "from": "osm_health", "within": 300, "as": "name"}])


def test_self_match_only_on_the_source_before_group():
    own = compile_([SRC, {"op": "near", "from": "frames", "within": 300}])
    assert 'OPERATOR("postgis".=)' in own.sql
    other = compile_([SRC, {"op": "near", "from": "osm_health", "within": 300}])
    assert 'OPERATOR("postgis".=)' not in other.sql
    grouped = compile_([SRC, {"op": "group", "by": ["kind"]},
                        {"op": "near", "from": "frames", "within": 300}])
    assert 'OPERATOR("postgis".=)' not in grouped.sql and "p.lng" in grouped.sql
    plan = compile_([SRC, {"op": "near", "from": "frames", "within": 300, "mode": "nearest"}])
    assert "LIMIT 9" in plan.sql


def test_an_area_row_is_measured_from_its_edge():
    """A Polygon/MultiPolygon row: ST_DWithin / ST_Distance on geography from
    the outline; any other row keeps the haversine from its point."""
    for mode in ("count", "none", "any"):
        plan = compile_([SRC, {"op": "near", "from": "osm_health", "within": 1, "mode": mode}])
        assert "GeometryType" in plan.sql and "'MULTIPOLYGON'" in plan.sql
        assert '"postgis".ST_DWithin(p.g::"postgis".geography' in plan.sql
        assert "12742000.0" in plan.sql            # the haversine, for non-area rows
        assert '"postgis".ST_Expand(p.g,' in plan.sql
    plan = compile_([SRC, {"op": "near", "from": "osm_health", "within": 500, "mode": "nearest"}])
    assert '"postgis".ST_Distance(p.g::"postgis".geography' in plan.sql
    assert 'OPERATOR("postgis".<->) (CASE WHEN p.' in plan.sql


def test_after_group_the_mean_point_stays():
    plan = compile_([SRC, {"op": "group", "by": ["kind"]},
                     {"op": "near", "from": "osm_health", "within": 300, "mode": "none"}])
    assert "ST_DWithin" not in plan.sql and "GeometryType" not in plan.sql
    assert "p.lng" in plan.sql and "12742000.0" in plan.sql
    plan = compile_([SRC, {"op": "group", "by": ["kind"]},
                     {"op": "near", "from": "osm_health", "within": 300, "mode": "nearest"}])
    assert "ST_Distance" not in plan.sql


# ── for real, on a throwaway PostGIS ─────────────────────────────────────────

DSN = os.environ.get("OVER_TEST_PG_DSN")


def hav(x1, y1, x2, y2):
    p1, p2 = math.radians(y1), math.radians(y2)
    a = (math.sin((p2 - p1) / 2) ** 2
         + math.cos(p1) * math.cos(p2) * math.sin(math.radians(x2 - x1) / 2) ** 2)
    return 12742000.0 * math.asin(min(1.0, math.sqrt(a)))


@pytest.mark.skipif(not DSN, reason="OVER_TEST_PG_DSN not set")
def test_every_mode_matches_a_brute_force_reference():
    import asyncpg

    rnd = random.Random(7)
    frames = [(f"f{i}", rnd.choice(["א", "ב"]), 34.78 + rnd.random() * 0.03,
               32.07 + rnd.random() * 0.03) for i in range(120)]
    pharm = [(f"p{i}", rnd.choice(["pharmacy", "clinic"]), str(rnd.randint(1, 9)),
              34.78 + rnd.random() * 0.03, 32.07 + rnd.random() * 0.03) for i in range(150)]
    # one pharmacy sits exactly on a frame
    pharm.append(("on", "pharmacy", "5", frames[0][2], frames[0][3]))

    async def go():
        conn = await asyncpg.connect(DSN)
        try:
            ext = await conn.fetchval("SELECT extnamespace::regnamespace::text FROM pg_extension "
                                      "WHERE extname = 'postgis'")
            if ext is None:
                pytest.skip("no PostGIS")
            q = '"' + ext.strip('"') + '"'
            await conn.execute("DROP TABLE IF EXISTS public.frames, public.osm_health_t")
            await conn.execute(f"CREATE TABLE public.frames (name text, kind text, geom {q}.geometry)")
            await conn.execute(f"CREATE TABLE public.osm_health_t (name text, tag_value text, "
                               f"beds text, geom {q}.geometry)")
            await conn.executemany(
                f"INSERT INTO public.frames VALUES ($1, $2, {q}.ST_SetSRID({q}.ST_MakePoint($3, $4), 4326))",
                frames)
            await conn.executemany(
                f"INSERT INTO public.osm_health_t VALUES ($1, $2, $3, "
                f"{q}.ST_SetSRID({q}.ST_MakePoint($4, $5), 4326))", pharm)
            await conn.execute("CREATE INDEX ON public.frames USING gist (geom)")
            await conn.execute("CREATE INDEX ON public.osm_health_t USING gist (geom)")
            tables = {"frames": FRAMES,
                      "osm_health": E.Table(**{**PHARM.__dict__,
                                               "relation": 'public."osm_health_t"'})}

            async def run(st):
                plan = E.compile_recipe({"steps": [
                    {"op": "source", "from": "frames"}, st,
                    {"op": "sort", "by": "name", "dir": "asc"}]}, tables, q)
                return E.answer(plan, await conn.fetch(plan.sql, *plan.params))["rows"]
            out = {
                "count": await run({"op": "near", "from": "osm_health", "within": 400,
                                    "where": [["tag_value", "=", "pharmacy"]], "sum": "beds"}),
                "nearest": await run({"op": "near", "from": "osm_health", "within": 600,
                                      "mode": "nearest", "take": "name"}),
                "none": await run({"op": "near", "from": "osm_health", "within": 150, "mode": "none"}),
                "any": await run({"op": "near", "from": "osm_health", "within": 150, "mode": "any"}),
                "self": await run({"op": "near", "from": "frames", "within": 300}),
                "self_nearest": await run({"op": "near", "from": "frames", "within": 3000,
                                           "mode": "nearest", "take": "name"}),
            }
            await conn.execute("DROP TABLE IF EXISTS public.frames, public.osm_health_t")
            return out
        finally:
            await conn.close()

    out = asyncio.run(go())
    by_name = lambda rows: {r["name"]: r for r in rows}  # noqa: E731
    for name, kind, x, y in frames:
        hits = [p for p in pharm if p[1] == "pharmacy" and hav(x, y, p[3], p[4]) <= 400]
        row = by_name(out["count"])[name]
        assert row["near_n"] == len(hits), name
        assert row["near_n_sum"] == sum(int(p[2]) for p in hits), name
        ds = sorted((hav(x, y, p[3], p[4]), p[0]) for p in pharm)
        ds = [d for d in ds if d[0] <= 600]
        row = by_name(out["nearest"])[name]
        assert row["near_m"] == (round(ds[0][0]) if ds else None), name
        if ds and len(ds) > 1 and abs(ds[0][0] - ds[1][0]) > 0.01:
            assert row["near_m_v"] == ds[0][1]
        own = [f for f in frames if f[0] != name and hav(x, y, f[2], f[3]) <= 300]
        assert by_name(out["self"])[name]["near_n"] == len(own), name
        od = sorted(hav(x, y, f[2], f[3]) for f in frames if f[0] != name)
        assert by_name(out["self_nearest"])[name]["near_m"] == (
            round(od[0]) if od and od[0] <= 3000 else None)
    near150 = {f[0] for f in frames if any(hav(f[2], f[3], p[3], p[4]) <= 150 for p in pharm)}
    assert {r["name"] for r in out["any"]} == near150
    assert {r["name"] for r in out["none"]} == {f[0] for f in frames} - near150
    assert by_name(out["nearest"])["f0"]["near_m"] == 0


@pytest.mark.skipif(not DSN, reason="OVER_TEST_PG_DSN not set")
def test_areas_are_measured_from_the_edge():
    """Squares of ~1.1 km; a school inside, one 0.5 m outside the edge, one
    300 m outside. Its centroid is ~550 m from the edge points, so the old
    centroid rule would answer otherwise."""
    import asyncpg

    AREAS = E.Table(id="areas", relation='public."areas_t"',
                    columns={"name": ("text", "שם")}, title="אזורים")
    SCH = E.Table(id="schools", relation='public."schools_t"',
                  columns={"name": ("text", "שם"), "stage": ("text", "שלב")}, title="בתי ספר")
    tables = {"areas": AREAS, "schools": SCH}
    # one degree of latitude is 110,574 m here; of longitude 111,320 · cos(lat)
    lat0, lng0 = 32.0, 34.8
    dy = 1 / 110574.0
    dx = 1 / (111320.0 * math.cos(math.radians(lat0)))
    side = 0.01
    squares = {f"a{i}": (lng0 + i * 0.05, lat0) for i in range(4)}
    sch = [
        ("in", "עליונה", lng0 + side / 2, lat0 + side / 2),               # a0 inside
        ("edge", "עליונה", lng0 + 0.05 + side + 0.5 * dx, lat0 + side / 2),  # a1, 0.5 m out
        ("far", "עליונה", lng0 + 0.10 + side + 300 * dx, lat0 + side / 2),   # a2, 300 m out
        ("low", "יסודי", lng0 + 0.15 + side / 2, lat0 + side / 2),          # a3, filtered out
    ]

    async def go():
        conn = await asyncpg.connect(DSN)
        try:
            ext = await conn.fetchval("SELECT extnamespace::regnamespace::text FROM pg_extension "
                                      "WHERE extname = 'postgis'")
            if ext is None:
                pytest.skip("no PostGIS")
            q = '"' + ext.strip('"') + '"'
            await conn.execute("DROP TABLE IF EXISTS public.areas_t, public.schools_t")
            await conn.execute(f"CREATE TABLE public.areas_t (name text, geom {q}.geometry)")
            await conn.execute(f"CREATE TABLE public.schools_t (name text, stage text, geom {q}.geometry)")
            for name, (x, y) in squares.items():
                await conn.execute(
                    f"INSERT INTO public.areas_t VALUES ($1, {q}.ST_Multi({q}.ST_MakeEnvelope("
                    f"$2, $3, $4, $5, 4326)))", name, x, y, x + side, y + side)
            await conn.executemany(
                f"INSERT INTO public.schools_t VALUES ($1, $2, {q}.ST_SetSRID({q}.ST_MakePoint($3, $4), 4326))",
                sch)
            await conn.execute("CREATE INDEX ON public.schools_t USING gist (geom)")

            async def run(st, mid=()):
                plan = E.compile_recipe({"steps": [
                    {"op": "source", "from": "areas"}, *mid, st,
                    {"op": "sort", "by": "name", "dir": "asc"}]}, tables, q)
                return E.answer(plan, await conn.fetch(plan.sql, *plan.params))["rows"]
            hs = [["stage", "contains", "עליונה"]]
            out = {
                "none": await run({"op": "near", "from": "schools", "within": 1, "mode": "none",
                                   "where": hs}),
                "any": await run({"op": "near", "from": "schools", "within": 1, "mode": "any",
                                  "where": hs}),
                "count": await run({"op": "near", "from": "schools", "within": 350, "where": hs}),
                "nearest": await run({"op": "near", "from": "schools", "within": 5000,
                                      "mode": "nearest", "take": "name"}),
            }
            await conn.execute("DROP TABLE IF EXISTS public.areas_t, public.schools_t")
            return out
        finally:
            await conn.close()

    out = asyncio.run(go())
    assert {r["name"] for r in out["none"]} == {"a2", "a3"}
    assert {r["name"] for r in out["any"]} == {"a0", "a1"}
    assert {r["name"]: r["near_n"] for r in out["count"]} == {"a0": 1, "a1": 1, "a2": 1, "a3": 0}
    nearest = {r["name"]: (r["near_m"], r["near_m_v"]) for r in out["nearest"]}
    assert nearest["a0"] == (0, "in") and nearest["a3"] == (0, "low")
    assert nearest["a1"][1] == "edge" and nearest["a1"][0] in (0, 1)
    assert nearest["a2"][1] == "far" and abs(nearest["a2"][0] - 300) <= 2
