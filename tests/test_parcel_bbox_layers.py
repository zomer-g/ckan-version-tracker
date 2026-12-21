"""bbox reads for the crosswalk layers (רמ"י תב"ע) and per-parcel ownership."""
import asyncio
from contextlib import asynccontextmanager

from fastapi.testclient import TestClient

from app.services import nadlan_layer_links, parcel_ownership


def test_ownership_aggregation_folds_subparcels():
    sql = parcel_ownership.build_sql("t_new")
    assert 'GROUP BY 1, 2' in sql
    assert "'מעורב'" in sql
    assert "count(DISTINCT NULLIF(btrim(\"סוג בעלות\"), '')) = 1" in sql
    assert "last_seen IS NULL" in sql


def test_ownership_bbox_is_index_driven_and_paged():
    sql = parcel_ownership.bbox_sql()
    assert "&&" in sql and "ST_Intersects" in sql
    assert "LIMIT $5 OFFSET $6" in sql
    assert "LEFT JOIN public.\"over_re_parcel_ownership\"" in sql


def test_layer_build_stores_the_outline():
    import inspect
    src = inspect.getsource(nadlan_layer_links._build)
    assert "distances, geom)" in src and "b.g" in src
    assert "with_geom = true" in src


def test_layer_without_outlines_is_rebuilt(monkeypatch):
    built = []

    async def state():
        return [{"dataset_id": "d", "generation": 3, "version_number": 5, "with_geom": None}]

    async def latest(ds):
        return 5, {}

    async def build(ds, radius_m=0.0):
        built.append(ds)
        return {}

    monkeypatch.setattr(nadlan_layer_links, "get_state", state)
    monkeypatch.setattr(nadlan_layer_links, "latest_version", latest)
    monkeypatch.setattr(nadlan_layer_links, "build", build)
    asyncio.run(nadlan_layer_links.refresh_stale())
    assert built == ["d"]


def test_bbox_read_reports_missing_outlines(monkeypatch):
    async def gens():
        return {"d": {"generation": 1, "with_geom": False}}
    monkeypatch.setattr(nadlan_layer_links, "current_generations", gens)
    res = asyncio.run(nadlan_layer_links.features_in_bbox("d", (34, 32, 35, 33)))
    assert res["with_geom"] is False and res["features"] == []


def test_bbox_read_builds_geojson(monkeypatch):
    class Conn:
        async def fetch(self, sql, *a, **k):
            assert "ST_MakeEnvelope" in sql and "ST_Area" in sql and a[1] == 7
            return [{"feature_key": "k", "attrs": '{"PL": "1"}',
                     "g": '{"type":"Point","coordinates":[34.5,32.1]}',
                     "area_m2": 123.4}]

    class Pool:
        @asynccontextmanager
        async def acquire(self):
            yield Conn()

    async def gens():
        return {"d": {"generation": 7, "with_geom": True}}

    async def pool():
        return Pool()

    monkeypatch.setattr(nadlan_layer_links, "current_generations", gens)
    monkeypatch.setattr(nadlan_layer_links.append_store, "get_pool", pool)
    res = asyncio.run(nadlan_layer_links.features_in_bbox("d", (34, 32, 35, 33)))
    f = res["features"][0]
    assert f["properties"] == {"PL": "1", "area_m2": 123.4} and f["geometry"]["type"] == "Point"
    assert res["more"] is False
