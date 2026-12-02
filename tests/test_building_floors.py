"""The building floors tiles: the query, what a row becomes, and the zoom gate."""
import asyncio
import json
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
os.environ.setdefault("JWT_SECRET_KEY", "test")

import pytest  # noqa: E402
from fastapi import HTTPException  # noqa: E402
from starlette.requests import Request  # noqa: E402

from app.api import building_floors as bf  # noqa: E402

GEOM = '{"type":"Polygon","coordinates":[[[34,32],[34.1,32],[34.1,32.1],[34,32]]]}'


def test_query_reads_the_shapes_through_the_index_and_joins_on_the_exact_key():
    sql = bf.build_sql("postgis")
    assert "current.append_shape_ff3176b1" in sql and "over_re_parcel_gazetteer" in sql
    assert 'OPERATOR(postgis.&&) bx.g' in sql and "ST_TileEnvelope($1, $2, $3)" in sql
    # suffix-aware key, so a suffixed block neither borrows floors nor doubles a parcel
    assert 'over_parcel_key(s."GUSH_NUM", s."GUSH_SUFFI", s."PARCEL")' in sql
    assert "g.parcel_key = a.k" in sql and "gp_key" not in sql
    # the shape table keeps several versions in force: one per parcel, newest
    assert "DISTINCT ON (k)" in sql and 'sd DESC NULLS LAST' in sql
    assert "floors_max IS NOT NULL" in sql
    assert f"ST_SimplifyPreserveTopology(a.geom, {bf.TOL}), 6)" in sql
    assert f"LIMIT {bf.MAX_FEATURES + 1}" in sql


def test_a_row_becomes_a_feature_without_null_fields():
    f = bf.feature({"id": "6106-12", "floors_max": 7, "building_year_min": 1962,
                    "building_year_max": 1975, "n_dwellings": 21, "geom": GEOM})
    assert f["id"] == "6106-12"
    assert f["properties"] == {"id": "6106-12", "f": 7, "y0": 1962, "y1": 1975, "d": 21}
    thin = bf.feature({"id": "1-2", "floors_max": 3, "building_year_min": None,
                       "building_year_max": None, "n_dwellings": None, "geom": GEOM})
    assert thin["properties"] == {"id": "1-2", "f": 3}
    assert bf.feature({"id": "1-3", "floors_max": 3, "geom": None}) is None
    assert bf.feature({"id": "1-4", "floors_max": None, "geom": GEOM}) is None


def _request() -> Request:
    return Request({"type": "http", "method": "GET", "path": "/", "headers": [],
                    "query_string": b"", "client": ("127.0.0.1", 1), "app": None})


def _call(z, x, y):
    # the limiter decorator wants a Request; call the wrapped function directly
    fn = getattr(bf.floors_tile, "__wrapped__", bf.floors_tile)
    return asyncio.run(fn(request=_request(), z=z, x=x, y=y))


def test_other_zooms_and_out_of_range_tiles_are_400():
    with pytest.raises(HTTPException) as e:
        _call(14, 9774, 6648)
    assert e.value.status_code == 400
    with pytest.raises(HTTPException) as e:
        _call(15, 2 ** 15, 1)
    assert e.value.status_code == 400


def test_a_tile_is_geojson_with_open_cors_and_a_long_cache(monkeypatch):
    calls = []

    async def fake_fetch(sql, *args):
        calls.append(args)
        return [{"id": "6106-12", "floors_max": 7, "building_year_min": None,
                 "building_year_max": None, "n_dwellings": 4, "geom": GEOM}]

    monkeypatch.setattr(bf, "_fetch", fake_fetch)
    monkeypatch.setattr(bf.postgis_schema, "qschema", lambda: "postgis")
    bf._cache.clear()
    r = _call(15, 19549, 13297)
    body = json.loads(r.body)
    assert r.media_type == "application/geo+json"
    assert r.headers["access-control-allow-origin"] == "*"
    assert "max-age=604800" in r.headers["cache-control"]
    assert body["type"] == "FeatureCollection" and body["capped"] is False
    assert body["features"][0]["properties"] == {"id": "6106-12", "f": 7, "d": 4}
    assert calls == [(15, 19549, 13297)]
    _call(15, 19549, 13297)  # served from the process cache
    assert len(calls) == 1
    bf._cache.clear()
