"""Speed invariants of "שאלות לעם", from the 2026-12-10 production incident.

What was measured then: the app-DB pool (5+5) ran dry for 30s; the מידע לעם
column, whose upstream had answered in 0.3s, timed out because its usage-log
insert waited on that pool inside the column's 25s ceiling; the תאגידים column
took 17-24s and held three app connections while it ran; the engagements search
was a sequential scan because its trigram index had never been built.

Each test pins one of those down without a database.
"""
import asyncio
import contextlib
import inspect
import os
import sys
import time
import types

import pytest

os.environ.setdefault("JWT_SECRET_KEY", "test")

from app.services import deep_search, deep_search_sources  # noqa: E402


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


# ── telemetry never holds a column ─────────────────────────────────────────

def test_local_call_returns_without_waiting_for_the_usage_log(monkeypatch):
    """A usage insert stuck on an exhausted pool must not delay the answer."""
    import app.database
    import app.mcp.usage

    fake = types.ModuleType("fake_mcp_server")

    async def _impl(request, db, user, args):
        return {"items": [{"id": 1}]}, 1

    fake._IMPL = {"search_datasets": _impl}
    monkeypatch.setitem(sys.modules, "fake_mcp_server", fake)
    monkeypatch.setitem(deep_search.LOCAL_MODULES, "fake", "fake_mcp_server")

    @contextlib.asynccontextmanager
    async def _session():
        yield object()

    monkeypatch.setattr(app.database, "async_session", _session)

    started_logs: list = []

    async def _stuck_log_usage(**kw):
        started_logs.append(kw)
        await asyncio.sleep(30)          # the pool's timeout, as in production

    monkeypatch.setattr(app.mcp.usage, "log_usage", _stuck_log_usage)

    src = deep_search_sources.Source(
        id="x", name="x", color="#000000", attribution={"text": "t", "href": "h"},
        local="fake", tool="search_datasets", build_args=lambda q, n, f: {})

    async def go():
        call = deep_search._local_caller(None, src)
        t0 = time.monotonic()
        out = await call("search_datasets", {"query": "q"})
        elapsed = time.monotonic() - t0
        await asyncio.sleep(0)           # let the background task start
        for t in list(deep_search._BACKGROUND):
            t.cancel()
        return out, elapsed

    out, elapsed = _run(go())
    assert out == {"items": [{"id": 1}]}
    assert elapsed < 1.0
    assert started_logs and started_logs[0]["status"] == "ok"


# ── the תאגידים column ─────────────────────────────────────────────────────

def test_corporate_column_searches_names_without_the_mcp_tool(monkeypatch):
    seen: list = []

    async def _table(dataset_id):
        return "append_reg_" + dataset_id[:8].replace("-", "")

    async def _search(table, search_in, q, limit):
        seen.append((table, search_in, q, limit))
        spec = next(s for s in deep_search_sources.CORPORATE_REGISTRIES
                    if search_in == s["name"])
        return [{spec["name"][0]: f"{q} בע\"מ", spec["number"][0]: "51-1"}]

    async def _no_tool(tool, args):
        raise AssertionError(f"the column must not call {tool}")

    monkeypatch.setattr(deep_search_sources, "_corporate_table", _table)
    monkeypatch.setattr(deep_search, "append_name_search", _search)

    out = _run(deep_search_sources._run_corporate(_no_tool, "אלפא", 15, {}))
    assert len(seen) == len(deep_search_sources.CORPORATE_REGISTRIES)
    assert {s[2] for s in seen} == {"אלפא"}
    assert out["total"] == len(out["results"]) == 3
    assert all(c.url.endswith("/versions/" + spec["dataset_id"])
               for c, spec in zip(out["results"], deep_search_sources.CORPORATE_REGISTRIES))


def test_append_name_search_binds_the_term_and_skips_count(monkeypatch):
    from app.services import append_store

    async def _cols(table, validity):
        return ["שם חברה", "שם באנגלית", "מספר חברה"], False

    executed: list = []

    class _Conn:
        async def fetch(self, sql, *args):
            executed.append((sql, args))
            return []

    @contextlib.asynccontextmanager
    async def _read(timeout):
        yield _Conn()

    monkeypatch.setattr(append_store, "_columns_for", _cols)
    monkeypatch.setattr(append_store, "public_read", _read)

    _run(deep_search.append_name_search(
        "append_ica_companies_cc6286ac", ("שם חברה", "שם באנגלית", "לא קיים"),
        "50%_x'; drop", 5))
    sql, args = executed[0]
    assert "count(" not in sql.lower() and "order by" not in sql.lower()
    assert "LIMIT 5" in sql and '"לא קיים"' not in sql
    assert "drop" not in sql and args == ("%50\\%\\_x'; drop%",)


def test_append_name_search_rejects_a_foreign_table():
    with pytest.raises(deep_search.SourceError):
        _run(deep_search.append_name_search('x"; select 1', ("a",), "q", 5))


# ── the engagements trigram index ──────────────────────────────────────────

def test_engagements_trigram_index_is_built_concurrently_with_a_long_ceiling():
    from app.services import engagements

    src = inspect.getsource(engagements.ensure_search_index)
    assert "CREATE INDEX CONCURRENTLY" in src and "timeout=TRGM_BUILD_TIMEOUT_S" in src
    assert engagements.TRGM_BUILD_TIMEOUT_S >= 3600
    # pg_trgm lives in its own schema in production (``ocal``); an unqualified
    # opclass failed every build with "operator class does not exist".
    assert "{sch}.gin_trgm_ops" in src and "extnamespace" in src
    # Not in ensure_tables any more: an in-line build on 4M rows would also run
    # into the pool's 180s command_timeout.
    assert "gin_trgm_ops" not in inspect.getsource(engagements.ensure_tables)
    import app.main
    assert "ensure_search_index" in inspect.getsource(app.main._start_writers)
