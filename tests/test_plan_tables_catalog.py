"""The catalogue's own records for the tables read from plans. An error there fails every layer's page, not only theirs."""
import asyncio

import pytest

from app.services import append_store, bridge_elements, data_catalog, rail_tracks, road_plans, station_elements, union_views

MODULES = (road_plans, bridge_elements, station_elements, rail_tracks)


@pytest.mark.parametrize("module", MODULES, ids=lambda m: m.TABLE)
def test_a_record(module, monkeypatch):
    async def columns(schema):
        return {module.TABLE: [{"name": c, "type": "text"} for c in module.CAPTIONS]}

    async def nothing(*a, **k):
        return {}

    monkeypatch.setattr(append_store, "schema_table_columns", columns)
    monkeypatch.setattr(append_store, "list_public_tables", nothing)
    monkeypatch.setattr(union_views, "ensure_views_safely", nothing)
    (r,) = asyncio.run(data_catalog._over_index_records())
    assert (r["table"], r["title"], r["description"]) == (module.TABLE, module.TITLE, module.DESCRIPTION)
    assert r["source_url"].startswith("https://mavat.iplan.gov.il/")
