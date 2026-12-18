"""The spatial surface: /api/tables/{table}/features and its bbox.

Written after an outside developer read the public API page, concluded that
OVER's mapping layers were "whole files behind CORS, no geographic functions",
and started planning a client-side ITM reprojection. Every part of that was
wrong — 815 mirrored layers carry a PostGIS `geom` in EPSG:4326 behind a GiST
index — but nothing in the documented API surface said so, and the one
documented route for a dataset's rows (/api/append) answered a bare 409 for
every GovMap layer.

So the rules pinned here are the ones that make the capability findable and
hard to misuse:
  * a bbox is min-corner-first, in WGS84 degrees, and a malformed one is a 400
    rather than an empty FeatureCollection (which reads as "nothing here");
  * a table with no geometry 404s with the reason, not with an empty result;
  * ?columns= is validated against the live column list, never interpolated;
  * the SQL filters with && (the index operator) against ST_MakeEnvelope.
"""
import asyncio
import os
import sys

import pytest
from fastapi import HTTPException

_HERE = os.path.dirname(os.path.abspath(__file__))
_ROOT = os.path.abspath(os.path.join(_HERE, ".."))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

os.environ.setdefault("JWT_SECRET_KEY", "test")

from app.api import tables as api  # noqa: E402
from app.services import append_store  # noqa: E402

LAYER = "govmap_200541_b19acb42_c2bd90e1"
_REC = {
    "table": LAYER, "schema": "idx", "kind": "index",
    "title": "גבולות ישובים", "source_url": "https://www.govmap.gov.il/",
    "columns": [{"name": "objectId"}, {"name": "name_name"},
                {"name": "geometry_wkt"}, {"name": "_row_hash"},
                {"name": "_first_seen"}, {"name": "geom"}],
}


# -- bbox parsing ------------------------------------------------------------

def test_bbox_is_min_corner_first_in_wgs84():
    assert api._parse_bbox("35.0,31.8,35.3,32.0") == (35.0, 31.8, 35.3, 32.0)


def test_no_bbox_means_no_filter():
    assert api._parse_bbox(None) is None
    assert api._parse_bbox("") is None


@pytest.mark.parametrize("raw", [
    "35.0,31.8,35.3",          # three numbers
    "35.0,31.8,35.3,32.0,1",   # five numbers
    "a,b,c,d",                 # not numbers
    "35.3,31.8,35.0,32.0",     # lon reversed
    "35.0,32.0,35.3,31.8",     # lat reversed
    "35.0,31.8,35.0,32.0",     # zero width
    "200,31.8,201,32.0",       # lon out of range
    "35.0,-91,35.3,32.0",      # lat out of range
])
def test_a_malformed_bbox_is_an_error_not_an_empty_result(raw):
    """An empty FeatureCollection for a typo'd box is indistinguishable from
    "the layer has nothing here" — the caller would draw an empty map and
    believe it."""
    with pytest.raises(ValueError):
        api._parse_bbox(raw)


def test_the_bbox_error_says_the_expected_order():
    """The single most likely mistake is lat,lon (Leaflet's own LatLng order),
    so the message has to name the order rather than say "invalid"."""
    with pytest.raises(ValueError) as e:
        api._parse_bbox("35.3,31.8,35.0,32.0")
    assert "min_lon" in str(e.value)


# -- the endpoint's gates ----------------------------------------------------

def _call(table, monkeypatch, *, catalog=(_REC,), **kw):
    async def fake_catalog(_db):
        return list(catalog)

    async def no_session_to_release(_db):
        pass

    monkeypatch.setattr(api.data_catalog, "build_catalog", fake_catalog)
    # db is None here; the release itself is covered in test_db_pool_release.
    monkeypatch.setattr(api, "release_connection", no_session_to_release)
    monkeypatch.setattr(api.append_store, "is_configured", lambda: True)
    # The route is rate-limited, and slowapi's wrapper reaches into the real
    # Request; turn it off so these tests exercise the handler, not the limiter.
    monkeypatch.setattr(api.limiter, "enabled", False)
    return asyncio.run(api.table_features(table, None, db=None, **kw))


def test_an_unknown_table_404s(monkeypatch):
    """The catalog is the security gate: only a table it lists is ever named in
    SQL, so an arbitrary identifier can never reach the database."""
    with pytest.raises(HTTPException) as e:
        _call("pg_authid", monkeypatch)
    assert e.value.status_code == 404


def test_a_table_without_geometry_404s_and_says_why(monkeypatch):
    flat = {**_REC, "table": "append_x", "schema": "public",
            "columns": [{"name": "a"}, {"name": "b"}]}
    with pytest.raises(HTTPException) as e:
        _call("append_x", monkeypatch, catalog=(flat,))
    assert e.value.status_code == 404
    assert "geometry" in str(e.value.detail)


def test_an_unknown_column_is_rejected_rather_than_ignored(monkeypatch):
    """Silently dropping it would hand back a FeatureCollection whose properties
    are missing the field the caller asked to join on."""
    with pytest.raises(HTTPException) as e:
        _call(LAYER, monkeypatch, columns="name_name,no_such_col")
    assert e.value.status_code == 400
    assert "no_such_col" in str(e.value.detail)


def test_a_bad_bbox_reaches_the_caller_as_400(monkeypatch):
    with pytest.raises(HTTPException) as e:
        _call(LAYER, monkeypatch, bbox="35.3,31.8,35.0,32.0")
    assert e.value.status_code == 400


def test_geometry_columns_are_not_repeated_in_the_properties(monkeypatch):
    """`geom` is already the feature's geometry and `geometry_wkt` is the same
    shape again as TOASTed text — including either would double (or triple) the
    payload for nothing. `_row_hash` is the mirror's bookkeeping."""
    seen = {}

    async def fake(table, **kw):
        seen.update(kw, table=table)
        return {"features": [], "number_returned": 0,
                "exceeded_transfer_limit": False}

    monkeypatch.setattr(api.append_store, "geo_features", fake)
    _call(LAYER, monkeypatch)
    assert seen["columns"] == ["objectId", "name_name", "_first_seen"]
    assert seen["schema"] == "idx"


def test_the_response_is_a_geojson_feature_collection(monkeypatch):
    async def fake(table, **kw):
        return {"features": [{"type": "Feature", "geometry": None,
                              "properties": {}}],
                "number_returned": 1, "exceeded_transfer_limit": True}

    monkeypatch.setattr(api.append_store, "geo_features", fake)
    out = _call(LAYER, monkeypatch, bbox="35.0,31.8,35.3,32.0")
    assert out["type"] == "FeatureCollection"
    assert out["numberReturned"] == 1
    # The caller has no other way to tell a full page from a truncated one.
    assert out["exceededTransferLimit"] is True
    assert out["crs"]["properties"]["name"].endswith("CRS84")


# -- the SQL geo_features builds ---------------------------------------------

class _FakeConn:
    def __init__(self, sink):
        self.sink = sink

    def transaction(self, **_kw):
        conn = self

        class _Tx:
            async def __aenter__(_self):
                return conn

            async def __aexit__(_self, *a):
                return False

        return _Tx()

    async def execute(self, sql):
        self.sink.setdefault("execute", []).append(sql)

    async def fetch(self, sql, *params):
        self.sink["sql"], self.sink["params"] = sql, params
        return [{"name_name": "טלמון",
                 "_geojson": '{"type":"Point","coordinates":[35.1,31.9]}'}]


class _FakePool:
    def __init__(self, sink):
        self.sink = sink

    def acquire(self):
        pool = self

        class _Acq:
            async def __aenter__(_self):
                return _FakeConn(pool.sink)

            async def __aexit__(_self, *a):
                return False

        return _Acq()


def _features(monkeypatch, **kw):
    sink = {}

    async def fake_pool():
        return _FakePool(sink)

    monkeypatch.setattr(append_store, "get_readonly_pool", fake_pool)
    res = asyncio.run(append_store.geo_features(
        LAYER, schema="idx", columns=["name_name"], **kw))
    return res, sink


def test_bbox_filters_with_the_index_operator(monkeypatch):
    """`&&` is what the GiST index answers, which is what makes a viewport query
    an index probe instead of a scan over a million polygons. ST_Intersects
    would be exact and would cost a per-candidate recheck for a difference no
    one can see at viewport scale."""
    _, sink = _features(monkeypatch, bbox=(35.0, 31.8, 35.3, 32.0))
    assert "&&" in sink["sql"] and "ST_MakeEnvelope" in sink["sql"]
    assert "4326)" in sink["sql"]
    # The numbers are BOUND, never formatted into the statement.
    assert sink["params"][:4] == (35.0, 31.8, 35.3, 32.0)
    assert "35.0" not in sink["sql"]


def test_no_bbox_means_no_where_clause(monkeypatch):
    _, sink = _features(monkeypatch)
    assert "WHERE" not in sink["sql"]


def test_postgis_is_schema_qualified(monkeypatch):
    """PostGIS lives in its own `extensions` schema so its ~1,000 functions stay
    out of the catalog — which means an unqualified ST_ call does not resolve."""
    _, sink = _features(monkeypatch, bbox=(35.0, 31.8, 35.3, 32.0))
    assert '"extensions".ST_MakeEnvelope' in sink["sql"]
    assert '"extensions".ST_AsGeoJSON' in sink["sql"]


def test_geometry_comes_back_parsed_not_as_a_string(monkeypatch):
    res, _ = _features(monkeypatch)
    geom = res["features"][0]["geometry"]
    assert geom["type"] == "Point" and geom["coordinates"] == [35.1, 31.9]
    assert res["features"][0]["properties"] == {"name_name": "טלמון"}


def test_one_extra_row_is_fetched_to_detect_truncation(monkeypatch):
    """LIMIT n would make "exactly n rows" and "n rows and more behind them"
    identical, and a map would stop paging one screen early."""
    _, sink = _features(monkeypatch, limit=1)
    assert sink["params"][-2] == 2      # limit + 1
    assert sink["params"][-1] == 0      # offset


def test_the_page_is_capped(monkeypatch):
    """A GeoJSON feature carries its whole polygon; the national layers hold
    million-vertex geometries, so an unbounded page is tens of MB on the wire."""
    _, sink = _features(monkeypatch, limit=10 ** 6)
    assert sink["params"][-2] == append_store.MAX_FEATURES + 1


def test_a_statement_timeout_is_always_set(monkeypatch):
    _, sink = _features(monkeypatch)
    assert any("statement_timeout" in s for s in sink["execute"])


def test_an_injected_schema_name_is_refused(monkeypatch):
    async def fake_pool():
        return _FakePool({})

    monkeypatch.setattr(append_store, "get_readonly_pool", fake_pool)
    with pytest.raises(ValueError):
        asyncio.run(append_store.geo_features(
            LAYER, schema="public; DROP TABLE x", columns=[]))


# -- current rows ------------------------------------------------------------

_HIST = {"table": "append_air_x", "schema": "public",
         "current_table": "current.append_air_x",
         "columns": [{"name": "id"}, {"name": "value"}, {"name": "geometry_wkt"},
                     {"name": "first_seen"}, {"name": "last_seen"}, {"name": "row_hash"},
                     {"name": "geom"}]}


def _seen_call(monkeypatch, **kw):
    seen = {}

    async def fake(table, **k):
        seen.update(k, table=table)
        return {"features": [], "number_returned": 0, "exceeded_transfer_limit": False}

    monkeypatch.setattr(api.append_store, "geo_features", fake)
    out = _call("append_air_x", monkeypatch, catalog=(_HIST,), **kw)
    return seen, out


def test_a_table_with_history_is_read_from_its_current_view(monkeypatch):
    """A snapshot read every hour keeps every reading in place; a map asking
    for features wants the source as it is now, as the tiles draw it."""
    seen, out = _seen_call(monkeypatch)
    assert seen["schema"] == "current" and seen["table"] == "append_air_x"
    # the view has neither the validity stamp nor the hash
    assert seen["columns"] == ["id", "value", "first_seen"]
    assert out["current"] is True and out["schema"] == "public"


def test_history_reads_the_whole_table(monkeypatch):
    seen, out = _seen_call(monkeypatch, history=True)
    assert seen["schema"] == "public"
    assert seen["columns"] == ["id", "value", "first_seen", "last_seen", "row_hash"]
    assert out["current"] is False


def test_a_column_the_view_lacks_is_rejected_on_current_rows(monkeypatch):
    with pytest.raises(HTTPException) as e:
        _seen_call(monkeypatch, columns="id,last_seen")
    assert e.value.status_code == 400


def test_a_table_without_a_view_keeps_its_own_schema(monkeypatch):
    seen = {}

    async def fake(table, **k):
        seen.update(k)
        return {"features": [], "number_returned": 0, "exceeded_transfer_limit": False}

    monkeypatch.setattr(api.append_store, "geo_features", fake)
    out = _call(LAYER, monkeypatch)
    assert seen["schema"] == "idx" and out["current"] is False


# -- a busy pool is never a 500 ----------------------------------------------

class _BusyDb:
    """A session whose pool has no connection left (QueuePool limit reached)."""

    async def get(self, *_a, **_k):
        from sqlalchemy.exc import TimeoutError as SATimeoutError
        raise SATimeoutError("QueuePool limit of size 5 overflow 5 reached")


def _all_columns_call(monkeypatch, db):
    seen = {}

    async def fake_catalog(_db):
        return [{**_REC, "dataset_id": "8b0c6a52-2f4e-4c8f-9a51-6f7c2a7e0f11"}]

    async def no_release(_db):
        pass

    async def fake(table, **k):
        seen.update(k)
        return {"features": [], "number_returned": 0, "exceeded_transfer_limit": False}

    monkeypatch.setattr(api.data_catalog, "build_catalog", fake_catalog)
    monkeypatch.setattr(api, "release_connection", no_release)
    monkeypatch.setattr(api.append_store, "is_configured", lambda: True)
    monkeypatch.setattr(api.limiter, "enabled", False)
    monkeypatch.setattr(api.append_store, "geo_features", fake)
    return seen, asyncio.run(api.table_features(LAYER, None, db=db))


def test_without_columns_every_column_comes_back_even_when_the_pool_is_full(monkeypatch):
    """omap.org.il saw 500s on /features without ?columns= (2026-12-18). The
    cause was not the columns: the optional import_warning lookup waited on a
    full pool and raised. It is skipped now, and the features still go out."""
    seen, out = _all_columns_call(monkeypatch, _BusyDb())
    assert seen["columns"] == ["objectId", "name_name", "_first_seen"]
    assert out["type"] == "FeatureCollection" and "import_warning" not in out


def test_a_catalog_read_on_a_full_pool_is_a_503_not_a_500(monkeypatch):
    from sqlalchemy.exc import TimeoutError as SATimeoutError

    async def busy_catalog(_db):
        raise SATimeoutError("QueuePool limit of size 5 overflow 5 reached")

    monkeypatch.setattr(api.data_catalog, "build_catalog", busy_catalog)
    monkeypatch.setattr(api.append_store, "is_configured", lambda: True)
    monkeypatch.setattr(api.limiter, "enabled", False)
    with pytest.raises(append_store.PublicReadBusy):
        asyncio.run(api.table_features(LAYER, None, db=None))
