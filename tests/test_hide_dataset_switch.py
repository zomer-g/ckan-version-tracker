"""PATCH hidden=true/false moves a dataset between 'active' and 'hidden'."""
import pytest
from fastapi import HTTPException

from tests.test_reactivate_schedules_poll import (  # noqa: F401
    _committee, _dispose_engines, _patch, _session_with)
from app.models.tracked_dataset import TrackedDataset
from app.services.dataset_visibility import is_hidden


async def _read(S, ds_id):
    async with S() as db:
        return await db.get(TrackedDataset, ds_id)


@pytest.mark.asyncio
async def test_hide_and_publish_again(monkeypatch):
    ds = _committee(is_active=True)
    S = await _session_with(ds)
    await _patch(S, ds.id, monkeypatch, hidden=True)
    row = await _read(S, ds.id)
    assert is_hidden(row) and row.is_active
    await _patch(S, ds.id, monkeypatch, title="שם אחר")
    assert is_hidden(await _read(S, ds.id)), "another edit must not publish it"
    await _patch(S, ds.id, monkeypatch, hidden=False)
    assert (await _read(S, ds.id)).status == "active"


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["pending", "rejected", "duplicate"])
async def test_only_an_approved_dataset(monkeypatch, status):
    ds = _committee(is_active=True)
    ds.status = status
    S = await _session_with(ds)
    for hidden in (True, False):
        with pytest.raises(HTTPException) as e:
            await _patch(S, ds.id, monkeypatch, hidden=hidden)
        assert e.value.status_code == 409
    assert (await _read(S, ds.id)).status == status


@pytest.mark.asyncio
async def test_rows_in_the_public_sql_console_cannot_be_hidden(monkeypatch):
    ds = _committee(is_active=True)
    ds.scraper_config = {"archive_neon": True}
    S = await _session_with(ds)
    with pytest.raises(HTTPException) as e:
        await _patch(S, ds.id, monkeypatch, hidden=True)
    assert e.value.status_code == 409
    assert (await _read(S, ds.id)).status == "active"
