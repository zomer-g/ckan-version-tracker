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
