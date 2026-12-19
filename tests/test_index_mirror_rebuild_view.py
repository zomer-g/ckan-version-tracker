"""A force_rebuild must survive the table's current.<table> view.

Production, 2026-12-19: the rebuild of idx.govmap_226453 (shelters) and of
idx.govmap_253176 (clinics) failed with "cannot drop table ... because other
objects depend on it — view current.<table> depends on table". Every table that
carries _last_seen gets that view, so without CASCADE a table could be rebuilt
once and never again.
"""
import os

os.environ.setdefault("JWT_SECRET_KEY", "test")

import asyncio  # noqa: E402
import inspect  # noqa: E402

from app.services import current_views, index_mirror  # noqa: E402


def test_rebuild_drops_the_table_with_cascade():
    src = inspect.getsource(index_mirror._rebuild)
    assert 'DROP TABLE IF EXISTS {_qt(table)} CASCADE' in src


def test_purge_drops_with_cascade_too():
    src = inspect.getsource(index_mirror)
    assert src.count("DROP TABLE IF EXISTS {_qt(table)}\")") == 0, (
        "every drop of a mirrored table must CASCADE past its current view")


def test_rebuild_schedules_the_view_back(monkeypatch):
    calls = []

    async def fake_ensure(*, force=False):
        calls.append((force, current_views._state["checked_at"]))
        return {}

    monkeypatch.setattr(current_views, "ensure_views", fake_ensure)
    current_views._state["checked_at"] = 10**9

    async def main():
        index_mirror._refresh_current_views()
        await asyncio.sleep(0)
        await asyncio.sleep(0)

    asyncio.run(main())
    assert calls == [(False, 0.0)], "TTL lifted, no force (which would rebuild every view)"


def test_refresh_without_a_loop_is_harmless():
    index_mirror._refresh_current_views()   # no running loop: must not raise
