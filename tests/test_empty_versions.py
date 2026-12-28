"""No run that brought nothing creates a version, and a failed run stays on the
dataset until a good one (app/services/run_problems.py)."""
import asyncio
import uuid
from datetime import datetime, timezone

import pytest
from sqlalchemy import select

from app.api import admin as admin_api
from app.api import worker as worker_api
from app.models.tracked_dataset import TrackedDataset
from app.models.version_index import VersionIndex
from app.services import health_checks as hc
from app.services import run_problems as rp
from tests.test_health_checks import _ctx, _db, _ds
from tests.test_worker_task_reclaim import DS_ID, _client, _DB, _task
from tests.test_worker_task_reclaim import worker_key  # noqa: F401 — autouse

HEAD = {"x-worker-key": "workerkey", "Authorization": "Bearer workerkey"}


def _version(rows, n=1):
    return VersionIndex(id=uuid.uuid4(), tracked_dataset_id=DS_ID, version_number=n,
                        metadata_modified="old", resource_mappings={},
                        change_summary={"type": "scraper", "total_rows": rows,
                                        "total_attachments": 0})


def _push(db, **extra):
    body = {"tracked_dataset_id": str(DS_ID), "metadata_modified": "new",
            "resources": [{"name": "נתוני הסורק", "records": [], "row_count": 0}], **extra}
    return _client(db).post("/api/worker/push-version", json=body, headers=HEAD)


def _made(db):
    return [o for o in db.added if isinstance(o, VersionIndex)]


@pytest.mark.parametrize("latest", [None, _version(0, 2), _version(500)],
                         ids=["new", "only-empty", "good"])
def test_an_empty_run_is_refused_and_recorded(latest):
    db = _DB(_task("running"), latest_version=latest)
    r = _push(db)
    assert r.status_code == 409 and r.json()["detail"]["error"] == "empty_version"
    assert not _made(db)
    assert db.task.status == "failed" and db.task.phase == "empty_version"
    assert rp.is_failed_run(db.ds.last_error) and db.ds.last_error_at


def test_a_csv_of_zero_rows_is_still_empty():
    db = _DB(_task("running"))
    assert _push(db, csv_resource_ids={"נתוני הסורק": "r2:x"}).status_code == 409


def test_the_workers_echo_does_not_replace_the_reason():
    db = _DB(_task("running"))
    _push(db)
    before = db.ds.last_error
    r = _client(db).post(f"/api/worker/fail/{db.task.id}", headers=HEAD, json={
        "error": "push-version failed: 409 {...}", "phase": "exporting"})
    assert r.status_code == 200 and db.ds.last_error == before
    assert db.task.phase == "empty_version"


def test_a_partial_run_that_found_nothing_is_fine():
    db = _DB(_task("running"), latest_version=_version(500))
    assert _push(db, partial_run=True).status_code == 200
    assert db.task.status == "completed" and not _made(db) and not db.ds.last_error


@pytest.mark.parametrize("latest", [None, _version(0)])
def test_a_source_declared_empty_completes_without_a_version(latest):
    db = _DB(_task("running"), latest_version=latest)
    db.ds.scraper_config = {**db.ds.scraper_config, rp.ALLOW_EMPTY: True}
    db.ds.last_error = rp.PREFIX + "x"
    assert _push(db).status_code == 200
    assert db.task.status == "completed" and not _made(db)
    assert db.ds.last_error is None and db.ds.last_error_at is None


@pytest.mark.parametrize("files", [
    {"attachments": [{"name": "a.pdf", "url": "u"}]}, {"zip_resource_ids": ["r"]},
    {"parquet_resource_ids": ["r"]}, {"gpkg_resource_ids": ["r"]}])
def test_files_without_rows_are_not_empty(files):
    body = worker_api.PushVersionRequest(
        tracked_dataset_id="d", metadata_modified="m",
        resources=[{"name": "n", "row_count": 0}], **files)
    assert not rp.push_is_empty(body)
    assert rp.push_is_empty(worker_api.PushVersionRequest(
        tracked_dataset_id="d", metadata_modified="m"))


def test_an_unchanged_source_clears_a_failed_run_and_nothing_else():
    for text, left in ((rp.PREFIX + "HTTP 403", None), ("קובץ אחד חסר", "קובץ אחד חסר")):
        db = _DB(_task("running"))
        db.ds.last_error = text
        assert _push(db, skip_version=True).status_code == 200
        assert db.ds.last_error == left


def test_a_failed_read_is_recorded_without_the_machine_name():
    db = _DB(_task("running"))
    _client(db).post(f"/api/worker/fail/{db.task.id}", headers=HEAD, json={
        "error": "HTTP 403  [worker: SOME-PC]", "phase": "empty_result"})
    assert db.ds.last_error == rp.PREFIX + "HTTP 403"
    assert db.ds.last_error_at


def test_admin_filter_and_health_check():
    async def go():
        S = await _db()
        async with S() as db:
            bad = _ds("jerusalem_gis-scraper-51", last_error=rp.PREFIX + "HTTP 403")
            db.add_all([bad, _ds("a", "ckan", last_error="ℹ הערה"), _ds("b")])
            await db.commit()
            for want, n in (("only", 1), ("exclude", 2)):
                conds = admin_api._admin_dataset_conds(problem=want)
                rows = (await db.execute(select(TrackedDataset.id).where(*conds))).all()
                assert len(rows) == n
        r = await hc.REGISTRY["datasets.problems"].fn(_ctx(S))
        assert r.status == "warn"
        (item,) = r.items
        assert item["key"] == "jerusalem_gis"
        assert item["samples"][0]["error"] == "HTTP 403" and item["samples"][0]["at"]
    asyncio.run(go())


def test_a_title_with_an_edition_is_renamed_by_the_next_one(monkeypatch):
    class M:
        source_id, title = "s", "template"

    async def classify(db, url):
        return M
    monkeypatch.setattr(worker_api.source_registry, "classify_url", classify)
    ds = TrackedDataset(title="template", source_url="u", scraper_config={"kind": "s"})
    go = lambda t: asyncio.run(worker_api.promote_registry_title(None, ds, {"dataset_title_he": t}))
    assert go("א 11.2025") and go("א 12.2025") and ds.title == "א 12.2025"
    ds.title = "שם ידני"
    assert not go("א 01.2026") and ds.title == "שם ידני"
