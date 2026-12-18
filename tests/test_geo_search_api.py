"""Feature search across the map layers (/api/tables/geo/search) and the name
index behind it (app/services/geo_names.py).

Pinned here: the query contract topo-il's client is written against (422s,
caps, response shape, cache header), the normalisation shared by the index's
SQL function and the query, which columns count as names (and that columns
about a person never do), the ranking, and that the search SQL reads only the
index through its index operators, with a cap on every step.
"""
import os
import sys

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from slowapi.errors import RateLimitExceeded

_HERE = os.path.dirname(os.path.abspath(__file__))
_ROOT = os.path.abspath(os.path.join(_HERE, ".."))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

os.environ.setdefault("JWT_SECRET_KEY", "test")

from app.api import geo_layers as g  # noqa: E402
from app.rate_limit import limiter, rate_limit_exceeded_handler  # noqa: E402
from app.services import geo_names as gn  # noqa: E402


# ── normalisation ───────────────────────────────────────────────────────────

def test_normalize_ignores_case_niqqud_quotes_and_finals():
    assert gn.normalize("גַּן סָאקֶר") == gn.normalize("גן סאקר") == "גנ סאקר"
    assert gn.normalize('צה"ל') == gn.normalize("צה״ל") == "צהל"
    assert gn.normalize("ג'בל") == gn.normalize("ג׳בל") == "גבל"
    assert gn.normalize("Herzl  ST") == "herzl st"


def test_normalize_turns_hyphens_and_maqaf_into_spaces():
    assert gn.normalize("בית-הכרם") == gn.normalize("בית־הכרם") == gn.normalize("בית הכרם")


def test_normalize_folds_double_vav_and_yod():
    assert gn.normalize("שכונת קטמון") == gn.normalize("שכונת קטמוון")
    assert gn.normalize("ריינס") == gn.normalize("רינס")


def test_normalize_matches_what_postgres_returned_for_the_sql_function():
    # The same input went through the SQL function's body on production's
    # Postgres (read-only console, 2026-12-07) and came back as this string.
    assert gn.normalize("בֵּית־הַכֶּרֶם \"צה\"ל\" ג'בל") == "בית הכרמ צהל גבל"


def test_sql_function_carries_the_same_classes():
    sql = gn.norm_function_sql()
    assert "IMMUTABLE" in sql and "public.over_geo_norm" in sql
    assert gn.SEP_CLASS in sql
    assert gn.MARK_CLASS.replace("'", "''") in sql
    assert gn.FINALS_FROM in sql and gn.FINALS_TO in sql
    # the separator step runs before the mark step, as in normalize()
    assert sql.index(gn.SEP_CLASS) < sql.index(gn.MARK_CLASS.replace("'", "''"))


# ── which columns are names ─────────────────────────────────────────────────

def _cols(*specs):
    out = []
    for s in specs:
        name, _, alias = s.partition(":")
        out.append({"name": name, "type": "text", **({"alias": alias} if alias else {})})
    return out


def test_candidates_rank_names_then_addresses_and_skip_people_and_codes():
    cols = _cols("OBJECTID", "semel", "shem", "sug", "streetname", "phone",
                 "shemMenahel", "remarks", "geometry_wkt", "geom", "shuna")
    got = gn.choose_candidates(cols)
    names = [c[0] for c in got]
    assert names[0] == "shem" and names[1] == "streetname"
    for never in ("OBJECTID", "semel", "phone", "shemMenahel", "remarks", "geom",
                  "geometry_wkt", "sug"):
        assert never not in names
    assert dict((c[0], c[2]) for c in got)["shuna"] == 1


def test_govmap_value_columns_go_by_their_caption():
    got = gn.choose_candidates(_cols("value0:שם המעיין", "value1", "value2:טלפון"))
    assert [(c[0], c[1], c[2]) for c in got] == [("value0", "שם המעיין", 3)]


def test_non_text_columns_are_never_candidates():
    assert gn.choose_candidates([{"name": "name", "type": "numeric"}]) == []


def _st(n=1000, d=900, avg=12, letters=None, urls=0):
    return {"n": n, "d": d, "avg": avg, "letters": n if letters is None else letters, "urls": urls}


def test_a_category_is_not_a_name():
    cands = [("LANDUSE_NA", "LANDUSE_NA", 3)]
    assert gn.choose_columns(cands, [_st(d=30)]) == []


def test_names_and_addresses_are_taken_up_to_the_cap():
    cands = [("shem", "שם", 3), ("name_eng", "name_eng", 3), ("address", "address", 2),
             ("street", "street", 2)]
    got = gn.choose_columns(cands, [_st()] * 4)
    assert [c for c, _ in got] == ["shem", "name_eng", "address"]
    assert len(got) == gn.MAX_COLUMNS


def test_numbers_urls_and_long_text_are_rejected():
    cands = [("a", "a", 3), ("b", "b", 3), ("c", "c", 3)]
    stats = [_st(letters=100), _st(urls=500), _st(avg=200)]
    assert gn.choose_columns(cands, stats) == []


def test_a_container_only_when_nothing_better_and_unique():
    cands = [("city", "city", 1)]
    assert gn.choose_columns(cands, [_st(d=100)]) == []
    assert gn.choose_columns(cands, [_st(d=990)]) == [("city", "city")]
    both = [("shem", "shem", 3), ("city", "city", 1)]
    assert gn.choose_columns(both, [_st(), _st(d=990)]) == [("shem", "shem")]


def test_build_sql_dedups_per_cell_and_caps_the_layer():
    sql = gn.build_sql('idx."t"', ["shem", "street"], '"postgis"')
    assert "GROUP BY f.ci, f.k" in sql and str(gn.CELL_DEG) in sql
    assert f"LIMIT {gn.MAX_ENTRIES}" in sql
    assert "ST_PointOnSurface" in sql and "ST_Extent" in sql
    assert 't."shem"' in sql and 't."street"' in sql
    robust = gn.build_sql('idx."t"', ["shem"], '"postgis"', robust=True)
    assert "ST_PointOnSurface" not in robust and "ST_ClosestPoint" in robust


def test_rebuild_only_when_the_layer_or_the_rules_changed():
    prev = {"stamp": "m:4", "rules": gn.RULES_VERSION, "error": None}
    assert not gn.needs_build(prev, "m:4")
    assert gn.needs_build(prev, "m:5")
    assert gn.needs_build({**prev, "rules": gn.RULES_VERSION - 1}, "m:4")
    assert gn.needs_build({**prev, "error": "boom"}, "m:4")
    assert gn.needs_build(None, "m:4")
    assert gn.stamp_of({"table": "a", "version_id": "x"}, {}) == "v:x"
    assert gn.stamp_of({"table": "a"}, {"a": 7}) == "m:7"


# ── query parsing and SQL ───────────────────────────────────────────────────

def test_bbox_parses_and_rejects():
    assert g.parse_bbox("35.1,31.7,35.3,31.9") == (35.1, 31.7, 35.3, 31.9)
    assert g.parse_bbox(None) is None
    for bad in ("1,2,3", "a,b,c,d", "35.3,31.7,35.1,31.9", "0,95,1,96"):
        with pytest.raises(HTTPException) as e:
            g.parse_bbox(bad)
        assert e.value.status_code == 422


def test_tables_are_capped_and_checked():
    assert g.parse_tables("a_1, b_2,a_1") == ["a_1", "b_2"]
    assert g.parse_tables("") is None
    with pytest.raises(HTTPException):
        g.parse_tables(",".join(f"t{i}" for i in range(g.SEARCH_MAX_TABLES + 1)))
    with pytest.raises(HTTPException):
        g.parse_tables("x; drop table y")


def test_prefix_bounds_cover_exactly_the_prefix():
    lo, hi = g.prefix_bounds("גנ")
    assert lo == "גנ" and "גנ" <= "גנ סאקר" < hi and not ("גס" < hi)


def test_search_sql_reads_the_index_with_a_cap_on_every_step():
    steps = g.search_sqls(lids=True, bbox=True, trgm=True)
    assert [s for s, _ in steps] == ["prefix", "contains_in_view", "contains"]
    for _, sql in steps:
        assert "public.over_geo_names" in sql and f"LIMIT {g.SEARCH_CANDIDATES}" in sql
        assert gn.norm_expr("n.name") in sql
        assert "n.lid = ANY($4::int[])" in sql
    assert "~>=~" in steps[0][1] and "~<~" in steps[0][1]
    assert "LIKE $3" in steps[2][1]
    assert "n.lng BETWEEN $5 AND $7" in steps[1][1]
    # two-letter queries: prefix only (a trigram index cannot help them)
    assert [s for s, _ in g.search_sqls(lids=False, bbox=False, trgm=False)] == ["prefix"]
    # each step binds exactly the parameters up to its highest $n
    assert len(g._bind(steps[2][1], [1, 2, 3, 4, 5, 6, 7, 8])) == 4
    assert len(g._bind(steps[1][1], [1, 2, 3, 4, 5, 6, 7, 8])) == 8


def _row(lid, k, lng=35.2, lat=31.77, ci=0, name=None):
    return {"lid": lid, "ci": ci, "name": name or k, "lng": lng, "lat": lat,
            "w": None, "s": None, "e": None, "n": None, "k": k}


def test_rank_puts_the_view_first_then_exact_prefix_word_substring():
    rows = [_row(1, "אבגנ סאקר"), _row(1, "גנ סאקר הגדול"), _row(1, "פארק גנ סאקר"),
            _row(1, "גנ סאקר"), _row(2, "גנ סאקר", lng=34.8, lat=32.1)]
    box = (35.1, 31.7, 35.3, 31.9)
    got = g.rank(rows, "גנ סאקר", box, 10)
    assert [r["k"] for r in got] == ["גנ סאקר", "גנ סאקר הגדול", "פארק גנ סאקר",
                                     "אבגנ סאקר", "גנ סאקר"]
    assert got[-1]["lid"] == 2  # outside the view comes last
    assert len(g.rank(rows, "גנ סאקר", box, 2)) == 2


def test_rank_collapses_one_name_along_a_street_but_not_across_cities():
    rows = [_row(1, "הרצל", lng=35.20), _row(1, "הרצל", lng=35.22),
            _row(1, "הרצל", lng=34.78, lat=32.07)]
    assert len(g.rank(rows, "הרצל", None, 10)) == 2


def test_result_shape_uses_the_caption():
    meta = {"table_id": "append_jerusalem_gis_layer_x", "title": "גנים", "cols": ["NAME"],
            "captions": ["שם הגן"]}
    r = {**_row(1, "גנ סאקר", name="גן סאקר"), "w": 35.2, "s": 31.7, "e": 35.21, "n": 31.71}
    out = g._result(r, meta)
    assert out == {"t": "append_jerusalem_gis_layer_x", "title": "גנים", "name": "גן סאקר",
                   "col": "שם הגן", "lng": 35.2, "lat": 31.77,
                   "bbox": [35.2, 31.7, 35.21, 31.71]}
    assert g._result(_row(1, "x"), {**meta, "captions": [""]})["bbox"] is None
    assert g._result(_row(1, "x"), {**meta, "captions": [""]})["col"] == "NAME"


# ── the route ───────────────────────────────────────────────────────────────

class _Conn:
    def __init__(self, rows):
        self.rows, self.sql = rows, []

    def transaction(self, readonly=False):
        conn = self

        class _T:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *a):
                return False
        return _T()

    async def execute(self, sql, *a):
        self.sql.append(sql)

    async def fetch(self, sql, *params):
        self.sql.append(sql)
        rows = [r for r in self.rows if "LIKE" in sql or r["k"].startswith(params[0])]
        if "ANY($4::int[])" in sql:
            rows = [r for r in rows if r["lid"] in params[3]]
        return rows


class _Pool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self, **kw):
        conn = self.conn

        class _A:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *a):
                return False
        return _A()


META = {1: {"lid": 1, "table_id": "append_jerusalem_gis_layer_a", "title": "גנים",
            "cols": ["NAME"], "captions": ["שם"]},
        2: {"lid": 2, "table_id": "govmap_1_a", "title": "מעיינות",
            "cols": ["value0"], "captions": ["שם המעיין"]}}


@pytest.fixture
def client(monkeypatch):
    conn = _Conn([_row(1, "גנ סאקר", name="גן סאקר"), _row(2, "גנ סאקר", name="גן סאקר",
                                                         lng=34.9, lat=32.0)])

    async def meta():
        return META, {m["table_id"]: lid for lid, m in META.items()}

    async def pool():
        return _Pool(conn)

    monkeypatch.setattr(g, "_search_meta", meta)
    monkeypatch.setattr(g.append_store, "get_readonly_pool", pool)
    g._search_cache.clear()
    limiter.reset()
    app = FastAPI()
    app.state.limiter = limiter
    app.add_exception_handler(RateLimitExceeded, rate_limit_exceeded_handler)
    app.include_router(g.router)
    c = TestClient(app)
    c.conn = conn
    yield c
    g._search_cache.clear()
    limiter.reset()


def test_route_answers_the_contract(client):
    r = client.get("/api/tables/geo/search", params={"q": "גן סאקר", "bbox": "35.1,31.7,35.3,31.9"})
    assert r.status_code == 200
    assert r.headers["cache-control"] == "public, max-age=600"
    body = r.json()
    assert set(body) == {"results", "partial"} and body["partial"] is False
    first = body["results"][0]
    assert set(first) == {"t", "title", "name", "col", "lng", "lat", "bbox"}
    assert first["t"] == "append_jerusalem_gis_layer_a" and first["col"] == "שם"
    assert all("SET LOCAL statement_timeout" in s for s in client.conn.sql if s.startswith("SET"))


def test_route_tables_filter_limits_the_layers(client):
    r = client.get("/api/tables/geo/search", params={"q": "גן סאקר", "tables": "govmap_1_a"})
    assert [x["t"] for x in r.json()["results"]] == ["govmap_1_a"]
    assert any("ANY($4::int[])" in s for s in client.conn.sql)
    r = client.get("/api/tables/geo/search", params={"q": "גן סאקר", "tables": "nope_1"})
    assert r.status_code == 200 and r.json() == {"results": [], "partial": False}


@pytest.mark.parametrize("params", [
    {"q": "א"}, {"q": "  א  "}, {"q": "א" * 61}, {"q": '""'}, {},
    {"q": "גן", "limit": "51"}, {"q": "גן", "limit": "0"},
    {"q": "גן", "bbox": "1,2,3"}, {"q": "גן", "tables": "a b"},
])
def test_route_422s(client, params):
    assert client.get("/api/tables/geo/search", params=params).status_code == 422


def test_route_limit_caps_results(client):
    r = client.get("/api/tables/geo/search", params={"q": "גן סאקר", "limit": "1"})
    assert len(r.json()["results"]) == 1


def test_route_is_rate_limited(client):
    codes = [client.get("/api/tables/geo/search", params={"q": f"גן {i:02d}"}).status_code
             for i in range(31)]
    assert codes[:30] == [200] * 30 and codes[30] == 429


# ── pacing: the build must not starve tile serving ───────────────────────────

def test_pause_rests_half_the_layer_time_within_bounds():
    from app.services import geo_names as g
    assert g.pause_after(0) == g.PAUSE_MIN_S
    assert g.pause_after(10_000) == 5.0
    assert g.pause_after(10 * 60 * 1000) == g.PAUSE_MAX_S


def test_budget_stops_only_when_set_and_spent():
    from app.services import geo_names as g
    assert not g.over_budget(0.0, None, now=10_000.0)
    assert not g.over_budget(0.0, 60, now=59.9)
    assert g.over_budget(0.0, 60, now=60.0)


def test_build_waits_while_every_tile_slot_is_taken():
    import asyncio
    from app.api import geo_layers
    from app.services import geo_names as g

    async def go():
        n = geo_layers.CONCURRENCY
        for _ in range(n):
            await geo_layers._slots.acquire()
        try:
            assert g.tiles_busy()
            loop = asyncio.get_running_loop()
            loop.call_later(0.6, lambda: geo_layers._slots.release())
            waited = await g.yield_to_tiles(max_s=5)
            assert 0.5 <= waited < 5
            assert not g.tiles_busy()
        finally:
            for _ in range(n - 1):
                geo_layers._slots.release()
        # free slots: no wait at all
        assert await g.yield_to_tiles(max_s=5) < 0.1

    asyncio.run(go())


def test_yield_gives_up_after_its_limit():
    import asyncio
    from app.api import geo_layers
    from app.services import geo_names as g

    async def go():
        n = geo_layers.CONCURRENCY
        for _ in range(n):
            await geo_layers._slots.acquire()
        try:
            waited = await g.yield_to_tiles(max_s=0.6)
            assert 0.6 <= waited < 2
        finally:
            for _ in range(n):
                geo_layers._slots.release()

    asyncio.run(go())


def test_the_nightly_job_runs_with_a_budget():
    import inspect
    from app.worker import scheduler
    src = inspect.getsource(scheduler)
    assert "max_seconds=geo_names.NIGHTLY_BUDGET_S" in src


# ── the read-only role refused on the index (production, 2026-12-18) ─────────

class _RefusingConn:
    """Refuses SELECT until the grant has run, like Postgres without the GRANT."""
    def __init__(self, state):
        self.state = state

    async def fetch(self, sql, *a):
        if not self.state["granted"]:
            raise Exception("permission denied for table over_geo_name_layers")
        return [{"lid": 1, "table_id": "t1", "title": "T", "cols": [], "captions": []}]


def _meta_setup(monkeypatch, grant_ok=True):
    import asyncio  # noqa: F401
    state = {"granted": False, "grants": 0}

    async def pool():
        return _Pool(_RefusingConn(state))

    async def grant():
        state["grants"] += 1
        state["granted"] = grant_ok
        return grant_ok

    monkeypatch.setattr(g.append_store, "get_readonly_pool", pool)
    monkeypatch.setattr(gn, "grant_readonly", grant)
    monkeypatch.setattr(g, "_meta_cache",
                        {"t": 0.0, "by_lid": None, "by_table": None, "grant_t": float("-inf")})
    return state


def test_search_meta_regrants_when_the_readonly_role_is_refused(monkeypatch):
    import asyncio
    state = _meta_setup(monkeypatch)
    by_lid, by_table = asyncio.run(g._search_meta())
    assert by_table == {"t1": 1} and state["grants"] == 1


def test_search_meta_regrants_at_most_once_per_window(monkeypatch):
    import asyncio
    state = _meta_setup(monkeypatch, grant_ok=False)
    for _ in range(3):
        with pytest.raises(Exception, match="permission denied"):
            asyncio.run(g._search_meta())
    assert state["grants"] == 1


def test_grant_failure_is_logged_as_a_warning(monkeypatch, caplog):
    import asyncio
    import logging

    class _C:
        async def execute(self, sql):
            raise Exception("boom")

    monkeypatch.setattr("app.services.index_mirror._readonly_role", lambda: "ro_role")
    with caplog.at_level(logging.WARNING, logger="app.services.geo_names"):
        assert asyncio.run(gn._grant(_C())) is False
    assert "GRANT SELECT" in caplog.text and "boom" in caplog.text


# ── the boot grant (main.py lifespan) ────────────────────────────────────────

class _BootConn:
    def __init__(self, exists=True, fail=False):
        self.exists, self.fail, self.sql = exists, fail, []

    async def fetchval(self, sql, *a):
        return "public.t" if self.exists else None

    async def execute(self, sql):
        if self.fail:
            raise Exception("boom")
        self.sql.append(sql)


def _boot(monkeypatch, conn, configured=True, role="ro_role"):
    async def pool():
        return _Pool(conn)
    monkeypatch.setattr(gn.append_store, "is_configured", lambda: configured)
    monkeypatch.setattr(gn.append_store, "get_pool", pool)
    monkeypatch.setattr("app.services.index_mirror._readonly_role", lambda: role)


def test_boot_grant_grants_both_tables(monkeypatch):
    import asyncio
    conn = _BootConn()
    _boot(monkeypatch, conn)
    asyncio.run(gn.grant_readonly_at_boot())
    assert len(conn.sql) == 2 and all("GRANT SELECT" in s and "ro_role" in s for s in conn.sql)


def test_boot_grant_skips_an_index_not_built_yet(monkeypatch):
    import asyncio
    conn = _BootConn(exists=False)
    _boot(monkeypatch, conn)
    asyncio.run(gn.grant_readonly_at_boot())
    assert conn.sql == []


def test_boot_grant_never_raises_and_skips_without_a_role(monkeypatch):
    import asyncio
    conn = _BootConn(fail=True)
    _boot(monkeypatch, conn)
    asyncio.run(gn.grant_readonly_at_boot())   # logged, not raised
    conn2 = _BootConn()
    _boot(monkeypatch, conn2, role=None)
    asyncio.run(gn.grant_readonly_at_boot())
    assert conn2.sql == []
