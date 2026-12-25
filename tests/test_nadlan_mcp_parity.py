"""נדל"ן לעם: every REST route has an MCP tool, and both call the same code.

The parity map below is the contract. A new /api/nadlan route without an
entry here fails ``test_every_rest_route_has_an_mcp_tool``, so the MCP cannot
silently fall behind the API again.
"""
import asyncio
import os

os.environ.setdefault("JWT_SECRET_KEY", "test")

import pytest  # noqa: E402

from app.api.nadlan import router as nadlan_router  # noqa: E402
from app.mcp import nadlan_server as N  # noqa: E402
from app.services import (nadlan_layers, nadlan_query, nadlan_search,  # noqa: E402
                          nadlan_sources)

# REST route template → the MCP tool that offers the same thing.
PARITY = {
    "/api/nadlan/stats": "coverage_stats",
    "/api/nadlan/parcel/{gush}/{helka}": "lookup_property",
    "/api/nadlan/parcel/{gush}/{helka}/geometry": "parcel_geometry",
    "/api/nadlan/parcel/{gush}/{helka}/deals": "parcel_deals",
    "/api/nadlan/parcel/{gush}/{helka}/source/{source}": "parcel_source",
    "/api/nadlan/parcel/{gush}/{helka}/models": "building_models",
    "/api/nadlan/layers": "layer_catalog",
    "/api/nadlan/parcel/{gush}/{helka}/layers": "parcel_layers",
    "/api/nadlan/parcel/{gush}/{helka}/registers": "parcel_registers",
    "/api/nadlan/parcel/{gush}/{helka}/layer/{cube_id}": "parcel_layer",
    "/api/nadlan/point": "lookup_property",
    "/api/nadlan/zip/{zip_code}": "lookup_property",
    "/api/nadlan/address": "lookup_property",
    "/api/nadlan/streets": "suggest_streets",
    "/api/nadlan/resolve": "lookup_property",
    "/api/nadlan/search": "search",
    "/api/nadlan/lookup": "lookup_property",
    "/api/nadlan/layer/{cube_id}/features": "features_in_bbox",
    "/api/nadlan/ownership/features": "features_in_bbox",
    # The same features, cut for drawing.
    "/api/nadlan/layer/{cube_id}/tiles/{z}/{x}/{y}.mvt": "features_in_bbox",
}

_PARCEL = {"parcel_key": "6319-0-225", "gush": 6319, "gush_suffix": 0, "parcel": 225,
           "lat": 32.0789, "lon": 34.9171}


def test_every_rest_route_has_an_mcp_tool():
    routes = {r.path for r in nadlan_router.routes}
    assert routes == set(PARITY), sorted(routes ^ set(PARITY))
    tools = {t["name"] for t in N.TOOLS}
    assert set(PARITY.values()) <= tools
    assert tools == set(N._IMPL)


def _call(tool, args):
    return asyncio.run(N._IMPL[tool](None, None, None, args))


@pytest.fixture(autouse=True)
def _ready(monkeypatch):
    async def _yes():
        return True

    async def _row(g, h, s=None):
        return dict(_PARCEL) if (g, h) == (6319, 225) else None
    monkeypatch.setattr(nadlan_query, "is_ready", _yes)
    monkeypatch.setattr(nadlan_layers, "parcel_row", _row)


def test_parcel_layers_uses_the_shared_catalog_with_hits(monkeypatch):
    async def _cat():
        return [{"id": "taba_bounds", "grain": "spatial"}, {"id": "crime", "grain": "stat_area"}]

    async def _probe(parcel):
        assert parcel["parcel_key"] == "6319-0-225"
        return {"taba_bounds": 3}
    monkeypatch.setattr(nadlan_layers, "catalog", _cat)
    monkeypatch.setattr(nadlan_layers, "probe", _probe)
    out, n = _call("parcel_layers", {"gush": 6319, "helka": 225})
    assert n == 2
    assert {c["id"]: c["hits"] for c in out["cubes"]} == {"taba_bounds": 3, "crime": None}


def test_parcel_layer_opens_one_cube_through_the_shared_dispatcher(monkeypatch):
    seen = {}

    async def _spatial(c, parcel):
        seen["cube"] = c["id"]
        return {"features": [{"a": 1}], "count": 1}
    monkeypatch.setattr(nadlan_layers, "spatial_cube", _spatial)
    cube_id = next(c["id"] for c in nadlan_layers.registry() if c["grain"] == "spatial")
    out, n = _call("parcel_layer", {"gush": 6319, "helka": 225, "cube_id": cube_id})
    assert seen["cube"] == cube_id and n == 1
    assert out["cube"]["id"] == cube_id and "datasets" not in out["cube"]
    assert out["parcel_key"] == "6319-0-225"


def test_parcel_layer_passes_the_year_to_the_crime_cube(monkeypatch):
    seen = {}

    async def _crime(parcel, year=None):
        seen["year"] = year
        return {"available": True}
    monkeypatch.setattr(nadlan_layers, "crime_cube", _crime)
    _call("parcel_layer", {"gush": 6319, "helka": 225, "cube_id": nadlan_layers.CRIME_ID,
                           "year": "2024"})
    assert seen["year"] == "2024"


@pytest.mark.parametrize("args,msg", [
    ({"gush": 6319, "helka": 225, "cube_id": "nope"}, "קובייה לא מוכרת"),
    ({"gush": 6319, "helka": 225, "cube_id": "crime", "year": "24"}, "year"),
    ({"gush": 1, "helka": 1, "cube_id": "crime"}, "לא נמצאה חלקה"),
])
def test_parcel_layer_refuses_bad_input(args, msg):
    with pytest.raises(ValueError, match=msg):
        _call("parcel_layer", args)


def test_parcel_source_reads_the_same_rows_as_rest(monkeypatch):
    seen = {}

    async def _rows(source, parcel, *, limit=50, offset=0):
        seen.update(source=source, limit=limit, offset=offset)
        return {"columns": [], "rows": [[1], [2]], "total": 2}
    monkeypatch.setattr(nadlan_sources, "source_rows", _rows)
    out, n = _call("parcel_source", {"gush": 6319, "helka": 225, "source": "gazetteer",
                                     "limit": 999, "offset": 5})
    assert seen == {"source": "gazetteer", "limit": nadlan_sources.MAX_ROWS, "offset": 5}
    assert n == 2 and out["processed"] is False


def test_parcel_source_refuses_an_unknown_source():
    with pytest.raises(ValueError, match="source"):
        _call("parcel_source", {"gush": 6319, "helka": 225, "source": "secret"})


def test_search_runs_the_shared_search(monkeypatch):
    async def _search(q):
        return {"q": q, "properties": [1], "tenders": [1, 2], "plans": [], "streets": [3]}
    monkeypatch.setattr(nadlan_search, "search", _search)
    out, n = _call("search", {"q": "גוש 6319 חלקה 225"})
    assert out["q"] == "גוש 6319 חלקה 225" and n == 4 and out["caveats"]


def test_lookup_by_point_widens_like_the_rest_point_route(monkeypatch):
    calls = []

    async def _point(lat, lon, r=0.0, limit=50):
        calls.append(r)
        return [] if r == 0 else [_PARCEL]

    async def _env(parcels, **kw):
        return [{"parcel_key": p["parcel_key"]} for p in parcels]
    monkeypatch.setattr(nadlan_query, "by_point", _point)
    monkeypatch.setattr(nadlan_query, "property_envelope", _env)
    out, n = _call("lookup_property", {"lat": 32.07, "lon": 34.91})
    assert calls == [0.0, nadlan_query.POINT_FALLBACK_RADIUS_M] and n == 1
    assert out["query"]["widened"] is True


def test_lookup_can_include_the_polygon_and_explains_an_address_miss(monkeypatch):
    seen = {}

    async def _addr(city, street, number=None):
        return [], []

    async def _env(parcels, **kw):
        seen.update(kw)
        return []

    async def _miss(city, street, addrs, number=None):
        return {"reason": "street_unknown"}
    monkeypatch.setattr(nadlan_query, "by_address", _addr)
    monkeypatch.setattr(nadlan_query, "property_envelope", _env)
    monkeypatch.setattr(nadlan_query, "explain_address_miss", _miss)
    out, _ = _call("lookup_property", {"city": "תל אביב", "street": "הרצל",
                                       "include_geometry": True})
    assert seen["with_geometry"] is True
    assert out["miss"] == {"reason": "street_unknown"}


def test_building_models_by_parcel_and_by_point(monkeypatch):
    from app.services import building_model_links as L

    async def _for(keys, point=None, floors=False):
        return {k: [{"id": "p-1"}] for k in keys}

    async def _at(lat, lon):
        return [{"id": "p-2"}]
    monkeypatch.setattr(L, "for_parcels", _for)
    monkeypatch.setattr(L, "at_point", _at)
    assert _call("building_models", {"gush": 6319, "helka": 225})[0]["building_models"] == [{"id": "p-1"}]
    assert _call("building_models", {"lat": 31.7, "lon": 35.2})[0]["building_models"] == [{"id": "p-2"}]
    with pytest.raises(ValueError):
        _call("building_models", {"gush": 6319})
