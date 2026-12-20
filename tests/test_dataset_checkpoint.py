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


class _Session:
    """One transaction of move_out against an in-memory pair of tables."""

    def __init__(self, world):
        self.w = world

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def execute(self, sql, params=None):
        q, p = " ".join(str(sql).split()), params or {}
        w = self.w
        if q.startswith("SET LOCAL"):
            return None
        size = lambda i: w.get("size", {}).get(i, 100)  # noqa: E731
        if q.startswith("SELECT id FROM ("):
            assert "pg_column_size(scraper_config) <= :cap" in q and "OFFSET 0" in q
            return types.SimpleNamespace(all=lambda: [(i,) for i, c in w["cfg"].items()
                                                      if "checkpoint" in c and size(i) <= p["cap"]])
        if q.startswith("SELECT id, pg_column_size"):
            return types.SimpleNamespace(all=lambda: [(i, size(i)) for i in w["cfg"]
                                                      if size(i) > p["cap"]])
        if "FOR UPDATE SKIP LOCKED" in q:
            assert q.startswith("SELECT 1 "), "the value must not come back to the app"
            assert "CASE WHEN pg_column_size(scraper_config) <= :cap" in q
            i = p["id"]
            hit = i not in w["locked"] and "checkpoint" in w["cfg"][i] and size(i) <= p["cap"]
            return types.SimpleNamespace(first=lambda: (1,) if hit else None)
        if q.startswith("INSERT INTO app.dataset_checkpoints"):
            w["cp"][p["id"]] = w["cfg"][p["id"]]["checkpoint"]
            return None
        if q.startswith("UPDATE app.tracked_datasets"):
            w["cfg"][p["id"]].pop("checkpoint", None)
            return None
        if q.startswith("DELETE FROM app.dataset_checkpoints"):
            gone = [k for k in w["cp"] if k not in w["cfg"]]
            for k in gone:
                del w["cp"][k]
            return types.SimpleNamespace(rowcount=len(gone))
        raise AssertionError(q)

    async def commit(self):
        pass

    async def rollback(self):
        pass


def test_move_out_moves_each_checkpoint_skips_locked_rows_and_drops_orphans():
    world = {"cfg": {"a": {"archive": True, "checkpoint": {"seen": [1]}},
                     "b": {"checkpoint": {"seen": [2]}},
                     "c": {"kind": "x"}},
             "cp": {"gone": {"seen": [9]}}, "locked": {"b"}}
    res = asyncio.run(dc.move_out(lambda: _Session(world)))
    assert res == {"moved": 1, "left": 1, "orphans": 1, "large": []}
    assert world["cp"] == {"a": {"seen": [1]}}
    assert world["cfg"]["a"] == {"archive": True}
    assert "checkpoint" in world["cfg"]["b"], "a row a poll holds waits for the next run"
    world["locked"] = set()
    assert asyncio.run(dc.move_out(lambda: _Session(world)))["moved"] == 1
    assert world["cp"]["b"] == {"seen": [2]}


def test_the_migration_takes_no_lock_on_tracked_datasets():
    src = open("alembic/versions/086_dataset_checkpoints.py", encoding="utf-8").read()
    upgrade = src.split("def upgrade")[1].split("def downgrade")[0]
    assert "REFERENCES" not in upgrade and "tracked_datasets" not in upgrade
    assert "lock_timeout" in upgrade


def test_a_config_over_the_cap_is_never_moved_by_the_job():
    """The 196 MB checkpoint took Postgres down when the job moved it."""
    world = {"cfg": {"big": {"checkpoint": {"seen": list(range(5))}},
                     "small": {"checkpoint": {"seen": [1]}}},
             "cp": {}, "locked": set(), "size": {"big": 196_000_000}}
    res = asyncio.run(dc.move_out(lambda: _Session(world)))
    assert res["moved"] == 1 and res["large"] == ["big"]
    assert "checkpoint" in world["cfg"]["big"] and "big" not in world["cp"]
    assert dc.MOVE_MAX_BYTES == 4 * 1024 * 1024
