"""Medium findings of the 2026-11-29 stability and security audits."""
import asyncio
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
os.environ.setdefault("JWT_SECRET_KEY", "test")

import httpx  # noqa: E402
import pytest  # noqa: E402
from fastapi import HTTPException  # noqa: E402

from app.api import ocal, proxy  # noqa: E402
from app.services import append_store  # noqa: E402


# ── console: functions that reach outside the visitor's own query ────────────
@pytest.mark.parametrize("sql", [
    "SELECT pg_advisory_lock(42)",
    "SELECT pg_try_advisory_xact_lock(1)",
    "SELECT set_config('search_path', 'app', false)",
    "SELECT pg_notify('x', 'y')",
    "SELECT * FROM dblink('host=x', 'select 1') AS t(a int)",
    "SELECT pg_terminate_backend(123)",
])
def test_console_refuses_session_reaching_functions(sql):
    with pytest.raises(ValueError):
        append_store.validate_readonly_sql(sql)


def test_a_function_name_inside_a_string_literal_is_not_refused():
    append_store.validate_readonly_sql("SELECT 'set_config' AS word")


def test_console_still_allows_an_ordinary_select():
    append_store.validate_readonly_sql(
        "SELECT name, count(*) FROM settlements GROUP BY name")


# ── CKAN proxy: upstream failures are not our 500s ───────────────────────────
def _status_error(code):
    req = httpx.Request("GET", "https://data.gov.il/api")
    return httpx.HTTPStatusError("x", request=req, response=httpx.Response(code, request=req))


@pytest.mark.parametrize("exc,code", [
    (_status_error(404), 404),
    (_status_error(503), 502),
    (httpx.ReadTimeout("slow"), 504),
    (httpx.ConnectError("down"), 502),
    (RuntimeError("CKAN API error: x"), 502),
])
def test_proxy_maps_upstream_failures(exc, code):
    async def boom():
        raise exc

    with pytest.raises(HTTPException) as e:
        asyncio.run(proxy._upstream(boom()))
    assert e.value.status_code == code


# ── ocal entity cache has a ceiling ──────────────────────────────────────────
def test_entity_cache_is_bounded(monkeypatch):
    monkeypatch.setattr(ocal, "_ent_cache", {})
    monkeypatch.setattr(ocal, "_ENT_CACHE_MAX", 3)
    far = 10 ** 12
    for i in range(10):
        ocal._ent_cache_put(f"k{i}", [], far)
    assert len(ocal._ent_cache) == 3
    assert list(ocal._ent_cache) == ["k7", "k8", "k9"]


def test_entity_cache_drops_expired_entries_first(monkeypatch):
    monkeypatch.setattr(ocal, "_ent_cache", {})
    monkeypatch.setattr(ocal, "_ENT_CACHE_MAX", 3)
    ocal._ent_cache_put("old-but-live", [], 10 ** 12)
    ocal._ent_cache_put("expired", [], 0)
    ocal._ent_cache_put("live", [], 10 ** 12)
    ocal._ent_cache_put("new", [], 10 ** 12)
    assert "expired" not in ocal._ent_cache
    assert "old-but-live" in ocal._ent_cache
