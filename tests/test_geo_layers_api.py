"""Map layers for outside web maps (/api/tables/geo/layers, geo-info, MVT tiles).

The rules pinned here are the load protections: a minimum zoom that grows with
the layer, a row cap per tile that the client can see, the index operator in
the tile query, and a byte-bounded tile cache.
"""
import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
_ROOT = os.path.abspath(os.path.join(_HERE, ".."))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

os.environ.setdefault("JWT_SECRET_KEY", "test")

from app.api import geo_layers as g  # noqa: E402


def test_min_zoom_grows_with_the_layer():
    zs = [g.min_zoom(n) for n in (10, 3000, 20000, 100000, 400000, 1500000, 5000000)]
    assert zs == sorted(zs)
    assert zs[0] == 5 and zs[-1] == 14


def test_unknown_size_is_not_served_country_wide():
    assert g.min_zoom(None) >= 10
    assert g.min_zoom(-1) >= 10


LAYERS = [
    {"id": "govmap_1_a", "title": "מעיינות", "org": "govmap.gov.il", "src": "govmap", "url": "", "n": 10, "mz": 5},
    {"id": "append_b", "title": "אתרי עתיקות", "org": "iaa", "src": "ckan", "url": "", "n": 10, "mz": 5},
    {"id": "govmap_2_c", "title": "שמורות טבע ומעיינות", "org": "govmap.gov.il", "src": "govmap", "url": "", "n": 10, "mz": 5},
]


def test_search_needs_every_word_and_ranks_prefix_first():
    assert [d["id"] for d in g.search(LAYERS, "מעיינות", 10)] == ["govmap_1_a", "govmap_2_c"]
    assert [d["id"] for d in g.search(LAYERS, "שמורות מעיינות", 10)] == ["govmap_2_c"]
    assert g.search(LAYERS, "iaa", 10)[0]["id"] == "append_b"
    assert len(g.search(LAYERS, "מעיינות", 1)) == 1


def test_tile_query_uses_the_index_operator_and_a_bound_cap():
    sql = g.tile_sql('idx."t"', ["name"], '"postgis"')
    assert 'OPERATOR("postgis".&&)' in sql
    assert "LIMIT $4" in sql and "LIMIT $4 - 1" in sql
    assert "'_over'" in sql and "n.c >= $4" in sql
    assert f'left(t."name"::text, {g.PROP_CHARS})' in sql


def test_hidden_columns_never_reach_a_tile():
    rec = {"columns": [{"name": n} for n in ("objectId", "geom", "geometry_wkt", "_row_hash",
                                             "_first_seen", "Shape_Area", "name")]}
    assert g._columns(rec) == ["objectId", "name"]


def test_current_view_is_preferred():
    assert g._source({"schema": "public", "table": "append_x", "current_table": "current.append_x"}) == "current.append_x"
    assert g._source({"schema": "idx", "table": "govmap_1"}) == '"idx"."govmap_1"'


def test_extent_box_parses():
    assert g._parse_box("BOX(34.2 29.5,35.8 33.3)") == [34.2, 29.5, 35.8, 33.3]
    assert g._parse_box(None) is None
    assert g._parse_box("nonsense") is None


def test_tile_cache_is_bounded_by_bytes():
    c = g._TileCache(1000)
    for i in range(20):
        c.put(str(i), b"x" * 100)
    assert c.size <= 1000
    assert c.get("0") is None and c.get("19") == b"x" * 100
    c.put("big", b"x" * 500)  # over max/8: not kept
    assert c.get("big") is None


def test_labels_are_the_column_captions():
    rec = {"columns": [{"name": "value1", "alias": "שם מעיין"}, {"name": "value2"}, {"name": "geom", "alias": "x"}]}
    assert g._labels(rec, g._columns(rec)) == {"value1": "שם מעיין"}


# ── freshness: a new layer shows promptly ───────────────────────────────────

import asyncio  # noqa: E402

from app.services import data_catalog  # noqa: E402


def _rec(table, geom=True):
    cols = [{"name": "name"}] + ([{"name": "geom"}] if geom else [])
    return {"table": table, "schema": "public", "title": table, "columns": cols}


def _fake_catalog(monkeypatch, catalog):
    calls = {"n": 0}

    async def build(db):
        calls["n"] += 1
        return list(catalog)

    async def release(db):
        return None

    async def estimates():
        return {}

    monkeypatch.setattr(data_catalog, "build_catalog", build)
    monkeypatch.setattr(g, "release_connection", release)
    monkeypatch.setattr(g, "_row_estimates", estimates)
    g.clear_caches()
    return calls


def _ids():
    layers, _ = asyncio.run(g._layers(None))
    return [d["id"] for d in layers]


def test_invalidating_the_catalog_rebuilds_the_layer_list(monkeypatch):
    catalog = [_rec("append_a"), _rec("append_no_geom", geom=False)]
    calls = _fake_catalog(monkeypatch, catalog)
    assert _ids() == ["append_a"]
    catalog.append(_rec("append_jerusalem_gis_layer_bikes"))
    assert _ids() == ["append_a"] and calls["n"] == 1  # still cached
    data_catalog.invalidate_catalog_cache()
    assert _ids() == ["append_a", "append_jerusalem_gis_layer_bikes"]
    assert calls["n"] == 2


def test_the_list_expires_with_the_catalog_ttl(monkeypatch):
    catalog = [_rec("append_a")]
    _fake_catalog(monkeypatch, catalog)
    assert g.LIST_TTL <= data_catalog._CACHE_TTL_SECONDS
    assert _ids() == ["append_a"]
    catalog.append(_rec("append_b"))
    g._list_cache["t"] -= g.LIST_TTL + 1
    assert _ids() == ["append_a", "append_b"]


def test_a_new_catalog_generation_forgets_geo_info(monkeypatch):
    _fake_catalog(monkeypatch, [_rec("append_a")])
    _ids()
    g._info_cache["append_a"] = (0.0, {"gt": "POINT", "bbox": None})
    _ids()
    assert "append_a" in g._info_cache  # same generation: kept
    data_catalog.invalidate_catalog_cache()
    _ids()
    assert g._info_cache == {}


def test_a_table_that_later_gets_geom_is_found(monkeypatch):
    catalog = [_rec("append_a", geom=False)]
    _fake_catalog(monkeypatch, catalog)
    import pytest
    from fastapi import HTTPException
    with pytest.raises(HTTPException):
        asyncio.run(g._record("append_a", None))
    catalog[0] = _rec("append_a")
    data_catalog.invalidate_catalog_cache()
    rec, compact = asyncio.run(g._record("append_a", None))
    assert compact["id"] == "append_a"


def test_list_is_cached_briefly_by_browsers():
    cc = g.LIST_HEADERS["Cache-Control"]
    assert "max-age=300" in cc and "stale-while-revalidate" in cc


def test_clear_caches_empties_tiles_and_info():
    g._tiles.put("t/1/0/0", b"abc")
    g._info_cache["t"] = (0.0, {})
    g.clear_caches()
    assert g._tiles.get("t/1/0/0") is None and g._tiles.size == 0
    assert g._info_cache == {} and g._list_cache["layers"] is None


def test_cache_clear_route_is_admin_only():
    from app.auth.dependencies import get_admin_user
    route = next(r for r in g.router.routes if r.path.endswith("/geo/cache/clear"))
    assert "POST" in route.methods
    assert any(d.call is get_admin_user for d in route.dependant.dependencies)


def test_new_append_table_and_new_geom_invalidate_the_catalog(monkeypatch):
    from app.services import append_store

    class Conn:
        def __init__(self):
            self.geom = False
            self.sql = []

        async def fetch(self, q, *a):
            return []  # no columns yet: the table is new

        async def fetchval(self, q, *a):
            return self.geom if "geom" in q else None

        async def execute(self, q, *a):
            self.sql.append(q)

    conn = Conn()

    class Pool:
        def acquire(self):
            class Ctx:
                async def __aenter__(s):
                    return conn

                async def __aexit__(s, *e):
                    return False
            return Ctx()

    async def pool():
        return Pool()

    monkeypatch.setattr(append_store, "get_pool", pool)
    gen = data_catalog.catalog_generation()
    asyncio.run(append_store.ensure_table("append_new", ["a"], key_col="a", keyless=False))
    assert any("CREATE TABLE" in q for q in conn.sql)
    assert data_catalog.catalog_generation() == gen + 1

    from app.services import append_geometry

    async def fill(c, table, cols):
        conn.geom = True
        return {"rows": 1}

    monkeypatch.setattr(append_geometry, "fill", fill)
    asyncio.run(append_store.fill_geometry("append_new", ["a"]))
    assert data_catalog.catalog_generation() == gen + 2
    # A later load of a table that already has geom does not invalidate again.
    asyncio.run(append_store.fill_geometry("append_new", ["a"]))
    assert data_catalog.catalog_generation() == gen + 2
