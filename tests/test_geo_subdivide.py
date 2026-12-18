"""Subdivided copies of area layers for join_within (app/services/geo_subdivide.py).

Pins:
  * one copy per (layer, version): the name changes with the version, so a
    changed layer is never answered from an old copy;
  * only Polygon/MultiPolygon rows are cut, invalid outlines made valid first,
    pieces of at most MAX_VERTICES vertices, a GiST index on the pieces;
  * join_within reads the copy when the caller set one, the layer otherwise;
  * the route uses a copy only for a listed layer at its current version, never
    changes a Table in place, and otherwise starts a background build;
  * a national join that times out while its copy is being built is a 503 with
    Retry-After, not the 422 join_too_large.

With OVER_TEST_PG_DSN (a throwaway PostGIS), the copy answers exactly as the
layer does.
"""
import asyncio
import os

os.environ.setdefault("JWT_SECRET_KEY", "test")

import pytest  # noqa: E402

from app.api import analysis as A  # noqa: E402
from app.services import analysis_engine as E  # noqa: E402
from app.services import geo_subdivide as G  # noqa: E402

EXT = '"postgis"'
STOPS = E.Table(id="govmap_20_stops", relation='"idx"."govmap_20_stops"',
                columns={"name": ("text", "תחנה")}, credit="תחנות", version="s1")
MUNI = E.Table(id="govmap_125_eddf0e6e_53d1b1e3", relation='"idx"."govmap_125_eddf0e6e_53d1b1e3"',
               columns={"muni": ("text", "רשות"), "geom": ("text", "geom")},
               credit="רשויות", version="v9")
RECIPE = {"steps": [
    {"op": "source", "from": "govmap_20_stops"},
    {"op": "join_within", "from": "govmap_125_eddf0e6e_53d1b1e3", "fields": ["muni"],
     "inside_only": True},
    {"op": "group", "by": ["muni"]},
]}


def test_the_copy_is_named_by_layer_and_version():
    a = G.relname("govmap_125_eddf0e6e_53d1b1e3", "v9")
    assert a == G.relname("govmap_125_eddf0e6e_53d1b1e3", "v9")
    assert a != G.relname("govmap_125_eddf0e6e_53d1b1e3", "v10")
    assert a != G.relname("govmap_23_d882fbdb_493df16d", "v9")
    assert a.startswith("s_") and len(a.encode()) < 63
    assert G.relation(a) == f'"geo_subdiv"."{a}"'


def test_the_listed_layers_and_the_env_extension(monkeypatch):
    assert {"govmap_125_eddf0e6e_53d1b1e3", "append_cbs_pub_file_42a1e1f0_693e114c"} <= G.layers()
    monkeypatch.setenv("ANALYSIS_SUBDIVIDE_LAYERS", " govmap_9_x , ,")
    assert "govmap_9_x" in G.layers() and "" not in G.layers()


def test_build_sql_cuts_only_areas_and_indexes_the_pieces():
    sql = G.build_sql('"idx"."m"', ["muni", 'od"d', "geom"], '"geo_subdiv"."s_1"', EXT)
    create, index, analyze = sql
    assert create.startswith('CREATE TABLE "geo_subdiv"."s_1" AS SELECT t."muni", t."od""d", ')
    assert 't."geom"' not in create                        # the original outline is not copied
    assert f'"postgis".ST_Subdivide(CASE WHEN "postgis".ST_IsValid(t.geom) THEN t.geom' in create
    assert "ST_CollectionExtract(\"postgis\".ST_MakeValid(t.geom), 3)" in create
    assert f", {G.MAX_VERTICES}) AS geom" in create
    assert "GeometryType(t.geom) IN ('POLYGON', 'MULTIPOLYGON')" in create
    assert index == 'CREATE INDEX ON "geo_subdiv"."s_1" USING gist (geom)'
    assert analyze == 'ANALYZE "geo_subdiv"."s_1"'


def test_join_within_reads_the_copy_when_there_is_one():
    plain = E.compile_recipe(RECIPE, {"govmap_20_stops": STOPS, MUNI.id: MUNI}, EXT)
    assert 'FROM "idx"."govmap_125_eddf0e6e_53d1b1e3" o WHERE o.geom' in plain.sql
    sub = E.Table(**{**MUNI.__dict__, "subdivided": '"geo_subdiv"."s_abc"'})
    fast = E.compile_recipe(RECIPE, {"govmap_20_stops": STOPS, MUNI.id: sub}, EXT)
    assert 'FROM "geo_subdiv"."s_abc" o WHERE o.geom OPERATOR("postgis".&&)' in fast.sql
    assert "LIMIT 1) j ON true" in fast.sql
    # the answer and its cache key do not depend on which one was read
    assert [f.id for f in plain.fields] == [f.id for f in fast.fields]


def test_use_subdivided_only_for_a_listed_layer_at_its_version(monkeypatch):
    seen, started = [], []

    async def lookup(layer, version):
        seen.append((layer, version))
        return '"geo_subdiv"."s_x"' if version == "v9" else None
    monkeypatch.setattr(G, "lookup", lookup)
    monkeypatch.setattr(G, "build_soon", lambda *a: started.append(a[0]))

    tables = {"govmap_20_stops": STOPS, MUNI.id: MUNI}
    asyncio.run(A.use_subdivided(RECIPE, tables))
    assert tables[MUNI.id].subdivided == '"geo_subdiv"."s_x"'
    assert MUNI.subdivided is None                   # the given Table is not changed
    assert seen == [(MUNI.id, "v9")] and started == []

    stale = {"govmap_20_stops": STOPS, MUNI.id: E.Table(**{**MUNI.__dict__, "version": "v10"})}
    asyncio.run(A.use_subdivided(RECIPE, stale))
    assert stale[MUNI.id].subdivided is None and started == [MUNI.id]

    # a layer that is not listed: no lookup, no build
    other = {"govmap_20_stops": STOPS,
             "govmap_2_areas": E.Table(id="govmap_2_areas", relation="x", columns={"muni": ("text", "")})}
    recipe = {"steps": [RECIPE["steps"][0], {**RECIPE["steps"][1], "from": "govmap_2_areas"}]}
    seen.clear()
    asyncio.run(A.use_subdivided(recipe, other))
    assert seen == [] and started == [MUNI.id]


def test_join_targets():
    assert A.join_targets(RECIPE) == [MUNI.id]
    assert A.join_targets({"steps": [RECIPE["steps"][0]]}) == []


def test_lookup_ignores_unlisted_layers_and_trusts_its_cache(monkeypatch):
    assert asyncio.run(G.lookup("govmap_2_areas", "v1")) is None
    import time
    monkeypatch.setitem(G._seen, MUNI.id, (time.monotonic(), "v9", "s_cached"))
    assert asyncio.run(G.lookup(MUNI.id, "v9")) == '"geo_subdiv"."s_cached"'
    assert asyncio.run(G.lookup(MUNI.id, "v10")) is None


def test_a_join_that_times_out_while_its_copy_is_built_is_503(monkeypatch):
    import asyncpg
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.database import get_db

    async def resolve(ids, db):
        return {i: {"govmap_20_stops": STOPS, MUNI.id: MUNI}[i] for i in ids}

    async def slow(plan):
        raise asyncpg.exceptions.QueryCanceledError("canceling statement due to statement timeout")

    async def release(db):
        return None

    async def lookup(layer, version):
        return None
    monkeypatch.setattr(A, "resolve_tables", resolve)
    monkeypatch.setattr(A, "execute", slow)
    monkeypatch.setattr(A, "release_connection", release)
    monkeypatch.setattr(G, "lookup", lookup)
    monkeypatch.setattr(G, "build_soon", lambda *a: G._building.add(a[0]))
    A._cache.clear()
    app = FastAPI()
    from app.rate_limit import limiter
    app.state.limiter = limiter
    limiter.reset()
    app.include_router(A.router)
    app.dependency_overrides[A.require_analysis_key] = lambda: None

    async def no_db():
        yield None
    app.dependency_overrides[get_db] = no_db
    c = TestClient(app, raise_server_exceptions=False)
    try:
        r = c.post("/api/analysis/run", json=RECIPE)
        assert r.status_code == 503 and r.json()["error"] == "join_building"
        assert r.headers["retry-after"] == str(A.BUILD_RETRY_AFTER)
        G._building.discard(MUNI.id)
        monkeypatch.setattr(G, "build_soon", lambda *a: None)
        r = c.post("/api/analysis/run", json=RECIPE)
        assert r.status_code == 422 and r.json()["error"] == "join_too_large"
    finally:
        G._building.discard(MUNI.id)


# ── for real, on a throwaway PostGIS ─────────────────────────────────────────

DSN = os.environ.get("OVER_TEST_PG_DSN")


@pytest.mark.skipif(not DSN, reason="OVER_TEST_PG_DSN not set")
def test_the_copy_answers_as_the_layer_does():
    import math
    import random

    import asyncpg

    rnd = random.Random(3)

    def star(cx, cy, n, r):
        """A jagged polygon of n vertices: many pieces after ST_Subdivide."""
        pts = []
        for k in range(n):
            a = 2 * math.pi * k / n
            rr = r * (0.6 + 0.4 * ((k % 2) or rnd.random()))
            pts.append((cx + rr * math.cos(a), cy + rr * math.sin(a)))
        pts.append(pts[0])
        return "POLYGON((" + ", ".join(f"{x} {y}" for x, y in pts) + "))"

    areas = [(f"m{i}", star(34.8 + (i % 3) * 0.2, 32.0 + (i // 3) * 0.2, 1500, 0.09))
             for i in range(6)]
    stops = [(f"s{i}", 34.7 + rnd.random() * 0.6, 31.9 + rnd.random() * 0.4) for i in range(3000)]

    async def go():
        conn = await asyncpg.connect(DSN)
        try:
            ext = await conn.fetchval("SELECT extnamespace::regnamespace::text FROM pg_extension "
                                      "WHERE extname = 'postgis'")
            if ext is None:
                pytest.skip("no PostGIS")
            q = '"' + ext.strip('"') + '"'
            await conn.execute('DROP TABLE IF EXISTS public.muni_t, public.stops_t, public."sub_t"')
            await conn.execute(f"CREATE TABLE public.muni_t (muni text, geom {q}.geometry)")
            await conn.execute(f"CREATE TABLE public.stops_t (name text, geom {q}.geometry)")
            await conn.executemany(
                f"INSERT INTO public.muni_t VALUES ($1, {q}.ST_Multi({q}.ST_GeomFromText($2, 4326)))",
                areas)
            await conn.executemany(
                f"INSERT INTO public.stops_t VALUES ($1, {q}.ST_SetSRID({q}.ST_MakePoint($2, $3), 4326))",
                stops)
            await conn.execute("CREATE INDEX ON public.muni_t USING gist (geom)")
            for s in G.build_sql("public.muni_t", ["muni"], 'public."sub_t"', q):
                await conn.execute(s)
            pieces = await conn.fetchval('SELECT count(*) FROM public."sub_t"')
            most = await conn.fetchval(f'SELECT max({q}.ST_NPoints(geom)) FROM public."sub_t"')
            tables = {"stops": E.Table(id="stops", relation="public.stops_t",
                                       columns={"name": ("text", "")}),
                      "muni": E.Table(id="muni", relation="public.muni_t",
                                      columns={"muni": ("text", "")})}
            recipe = {"steps": [{"op": "source", "from": "stops"},
                                {"op": "join_within", "from": "muni", "fields": ["muni"]},
                                {"op": "group", "by": ["muni"]},
                                {"op": "sort", "by": "muni", "dir": "asc"}]}
            out = []
            for sub in (None, 'public."sub_t"'):
                t = dict(tables)
                t["muni"] = E.Table(**{**tables["muni"].__dict__, "subdivided": sub})
                plan = E.compile_recipe(recipe, t, q)
                out.append(E.answer(plan, await conn.fetch(plan.sql, *plan.params))["rows"])
            await conn.execute('DROP TABLE IF EXISTS public.muni_t, public.stops_t, public."sub_t"')
            return pieces, most, out
        finally:
            await conn.close()

    pieces, most, (plain, fast) = asyncio.run(go())
    assert pieces > len(areas) * 5 and most <= G.MAX_VERTICES + 1
    strip = lambda rows: [{k: v for k, v in r.items() if k not in ("lng", "lat")} for r in rows]  # noqa: E731
    assert strip(plain) == strip(fast)
    assert sum(r["count"] for r in fast) == 3000
