"""The archive checkpoint lives in app.dataset_checkpoints, not scraper_config."""
import asyncio
import types
import uuid

from app.services import dataset_checkpoint as dc


class _Db:
    def __init__(self, stored=None):
        self.stored = stored
        self.calls: list[tuple[str, dict]] = []

    async def execute(self, sql, params=None):
        q = str(sql)
        self.calls.append((q, params or {}))
        if q.lstrip().startswith("SELECT"):
            return types.SimpleNamespace(
                first=lambda: None if self.stored is None else (self.stored,))
        if "INSERT" in q:
            self.stored = params["cp"]
        if q.lstrip().startswith("DELETE"):
            self.stored = None
        return None


def _ds(cfg):
    return types.SimpleNamespace(id=uuid.uuid4(), scraper_config=cfg)


def test_a_checkpoint_patch_goes_to_its_table_and_leaves_the_config():
    db, ds = _Db(), _ds({"archive": True, "checkpoint": {"old": 1}, "x": 1})
    rest = asyncio.run(dc.apply_patch(db, ds, {"checkpoint": {"seen": [1, 2]}, "poll_at_hour": 3}))
    assert rest == {"poll_at_hour": 3}
    assert "checkpoint" not in ds.scraper_config
    assert ds.scraper_config == {"archive": True, "x": 1, "poll_at_hour": 3}
    assert '"seen": [1, 2]' in db.stored


def test_a_patch_without_a_checkpoint_merges_as_before():
    db, ds = _Db(), _ds({"a": 1})
    asyncio.run(dc.apply_patch(db, ds, {"b": 2}))
    assert ds.scraper_config == {"a": 1, "b": 2}
    assert db.calls == []


def test_the_worker_gets_the_stored_checkpoint():
    db, ds = _Db(stored='{"seen": [7]}'), _ds({"archive": True})
    cfg = asyncio.run(dc.with_checkpoint(db, ds, {"archive": True}))
    assert cfg["checkpoint"] == {"seen": [7]}


def test_a_checkpoint_still_in_the_config_is_newer_and_wins():
    db, ds = _Db(stored='{"seen": [7]}'), _ds({})
    cfg = asyncio.run(dc.with_checkpoint(db, ds, {"checkpoint": {"fresh": True}}))
    assert cfg["checkpoint"] == {"fresh": True}
    assert db.calls == []


def test_no_stored_checkpoint_leaves_the_config_alone():
    db, ds = _Db(), _ds({})
    assert asyncio.run(dc.with_checkpoint(db, ds, {"a": 1})) == {"a": 1}


def test_a_null_checkpoint_clears_the_row():
    db, ds = _Db(stored='{"seen": [7]}'), _ds({"archive": True})
    asyncio.run(dc.apply_patch(db, ds, {"checkpoint": None}))
    assert db.stored is None


def test_the_worker_routes_both_patch_sites_and_the_task_through_it():
    src = open("app/api/worker.py", encoding="utf-8").read()
    assert src.count("dataset_checkpoint.apply_patch(db, ds, body.scraper_config_patch)") == 2
    assert "current.update(body.scraper_config_patch)" not in src
    assert "dataset_checkpoint.with_checkpoint(" in src
