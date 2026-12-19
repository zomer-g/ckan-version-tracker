"""LOW findings of the 2026-12 security review: error text the public sees,
the access log, response caching, the uvicorn launch flags, the h11 pin and
the SPA's script-src. (The OAuth findings are in test_token_hardening.py, the
ZIP streaming ones in test_version_download_zip.py.)"""
import asyncio
import json
import logging
import os
import re
import sys
import types
from pathlib import Path

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
os.environ.setdefault("JWT_SECRET_KEY", "test")

import asyncpg  # noqa: E402
import httpx  # noqa: E402
import pytest  # noqa: E402
from starlette.responses import Response  # noqa: E402

from app import access_log_redact  # noqa: E402
from app.api.utils import public_error  # noqa: E402
from app.csp import inline_script_hashes, spa_script_policy  # noqa: E402
from app.models.tracked_dataset import TrackedDataset  # noqa: E402
from app.services.error_text import MAX_PUBLIC_ERROR_CHARS, public_error_text  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent


# ── last_error: no presigned URLs, credentials or SQL blocks ─────────────────
PRESIGNED = ("https://acc.r2.cloudflarestorage.com/bucket/x/a.csv?X-Amz-Algorithm=AWS4"
             "&X-Amz-Credential=AKIAEXAMPLE%2F20261219&X-Amz-Signature=deadbeef")


def test_presigned_url_loses_its_query_string():
    out = public_error_text(f"ReadTimeout: GET {PRESIGNED} timed out")
    assert "X-Amz" not in out and "deadbeef" not in out
    assert "https://acc.r2.cloudflarestorage.com/bucket/x/a.csv?…" in out


def test_url_credentials_are_removed():
    out = public_error_text("connect failed: postgresql://over:hunter2@db.internal:5432/over")
    assert "hunter2" not in out and "over:" not in out
    assert "db.internal:5432" in out


def test_plain_url_is_kept():
    msg = "HTTPStatusError: 403 Forbidden for https://data.gov.il/dataset/x"
    assert public_error_text(msg) == msg


def test_sqlalchemy_blocks_are_dropped():
    raw = ("IntegrityError: (sqlalchemy.dialects.postgresql.asyncpg.IntegrityError) "
           "duplicate key value violates unique constraint \"t_pkey\"\n"
           "DETAIL:  Key (id)=(42) already exists.\n"
           "[SQL: INSERT INTO t (id, email) VALUES ($1::INTEGER, $2::VARCHAR)]\n"
           "[parameters: (42, 'someone@example.org')]\n"
           "(Background on this error at: https://sqlalche.me/e/20/gkpj)")
    out = public_error_text(raw)
    assert "INSERT INTO" not in out and "someone@example.org" not in out
    assert "Key (id)=(42)" not in out
    assert out.startswith("IntegrityError:") and "[SQL omitted]" in out


def test_length_is_capped():
    assert len(public_error_text("x" * 10_000)) == MAX_PUBLIC_ERROR_CHARS


def test_info_notes_and_none_pass_through():
    assert public_error_text(None) is None
    assert public_error_text("") == ""
    note = "ℹ ממתין לגירוד בדפדפן — 2 קבצים חסומים"
    assert public_error_text(note) == note


def test_every_writer_of_last_error_is_covered():
    """The model validates the attribute, so poll_job, delta_archiver and any
    later writer store the redacted text."""
    ds = TrackedDataset()
    ds.last_error = f"ConnectError: {PRESIGNED}"
    assert "X-Amz-Signature" not in ds.last_error
    ds.last_error = None
    assert ds.last_error is None


# ── public_error: Postgres DETAIL is not served ──────────────────────────────
def test_public_sql_error_drops_detail_keeps_hint():
    e = asyncpg.exceptions.UniqueViolationError("duplicate key value")
    e.detail = "Key (email)=(someone@example.org) already exists."
    e.hint = "Perhaps you meant something else."
    exc = public_error(e, 400)
    assert exc.status_code == 400
    assert "someone@example.org" not in exc.detail and "DETAIL" not in exc.detail
    assert exc.detail.startswith("UniqueViolationError: duplicate key value")
    assert "HINT:  Perhaps you meant something else." in exc.detail


def test_public_sql_error_without_detail_is_unchanged():
    e = asyncpg.exceptions.UndefinedColumnError('column "x" does not exist')
    assert public_error(e, 400).detail == 'UndefinedColumnError: column "x" does not exist'


# ── /api/sources/preview: no raw exception text ──────────────────────────────
def test_preview_failure_is_answered_generically(monkeypatch, caplog):
    from app.api import sources
    from app.database import get_db
    from app.main import app

    async def classify(db, url):
        return types.SimpleNamespace(source_id="cbs_pub",
                                     manifest=types.SimpleNamespace(file_picker=True))

    def factory():
        async def preview(url):
            raise RuntimeError("upstream http://10.0.0.7:9000/internal?token=abc failed")
        return preview

    async def _no_db():
        yield None

    monkeypatch.setattr(sources.source_registry, "classify_url", classify)
    monkeypatch.setitem(sources.PREVIEWERS, "cbs_pub", factory)
    app.dependency_overrides[get_db] = _no_db
    try:
        async def go():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                         base_url="http://test") as c:
                return await c.post("/api/sources/preview", json={"url": "https://www.cbs.gov.il/x"})
        with caplog.at_level(logging.WARNING, logger="app.api.sources"):
            r = asyncio.run(go())
    finally:
        app.dependency_overrides.pop(get_db, None)
    assert r.status_code == 502
    detail = r.json()["detail"]
    assert "10.0.0.7" not in detail and "token" not in detail and "RuntimeError" not in detail
    assert any("10.0.0.7" in rec.getMessage() for rec in caplog.records), "detail must be logged"


# ── access log: OAuth code/state and keys are redacted ───────────────────────
@pytest.mark.parametrize("path,secret", [
    ("/mcp/google/callback?code=4/0AbCdEf&state=eyJhbGciOi.x.y", "4/0AbCdEf"),
    ("/mcp/google/callback?code=4/0AbCdEf&state=eyJhbGciOi.x.y", "eyJhbGciOi"),
    ("/admin/login?code=SECRETCODE", "SECRETCODE"),
    ("/api/v1/datasets?api_key=over_123&limit=5", "over_123"),
    ("/api/x?Access_Token=tok1", "tok1"),
    ("/api/x?refresh_token=r1&key=k1", "k1"),
])
def test_access_log_redacts_secrets(path, secret):
    record = logging.LogRecord("uvicorn.access", logging.INFO, __file__, 1,
                               '%s - "%s %s HTTP/%s" %d',
                               ("1.2.3.4:5", "GET", path, "1.1", 200), None)
    access_log_redact.RedactQueryFilter().filter(record)
    line = record.getMessage()
    assert secret not in line
    assert "[redacted]" in line


def test_access_log_keeps_other_params():
    out = access_log_redact.redact_query("/api/datasets?limit=5&search=code&statement=1")
    assert out == "/api/datasets?limit=5&search=code&statement=1"


def test_filter_is_installed_on_uvicorn_access():
    import app.main  # noqa: F401 — installs at import
    assert any(isinstance(f, access_log_redact.RedactQueryFilter)
               for f in logging.getLogger("uvicorn.access").filters)


# ── launch flags and the h11 pin ─────────────────────────────────────────────
def test_uvicorn_runs_without_the_server_header():
    for name in ("launch.sh", "render.yaml"):
        text = (ROOT / name).read_text(encoding="utf-8")
        assert "--no-server-header" in text, name


def test_h11_is_pinned():
    req = (ROOT / "requirements.txt").read_text(encoding="utf-8")
    m = re.search(r"^h11==(\S+)", req, re.MULTILINE)
    assert m, "h11 must be pinned"
    major, minor = (int(x) for x in m.group(1).split(".")[:2])
    assert (major, minor) >= (0, 16)


# ── Cache-Control: no-store on user-dependent responses ──────────────────────
def _req(path, headers=None):
    return types.SimpleNamespace(url=types.SimpleNamespace(path=path), headers=headers or {})


@pytest.mark.parametrize("path", ["/api/auth/me", "/api/auth", "/api/admin/datasets",
                                  "/mcp/oauth/token", "/admin/login"])
def test_private_paths_are_never_stored(path):
    from app.main import _apply_private_cache_control
    resp = Response(headers={"Cache-Control": "public, max-age=60"})
    _apply_private_cache_control(_req(path), resp)
    assert resp.headers["Cache-Control"] == "no-store"


def test_authorized_request_gets_no_store_by_default():
    from app.main import _apply_private_cache_control
    resp = Response()
    _apply_private_cache_control(_req("/api/datasets", {"authorization": "Bearer x"}), resp)
    assert resp.headers["Cache-Control"] == "no-store"


def test_public_caching_is_left_alone():
    from app.main import _apply_private_cache_control
    tile = Response(headers={"Cache-Control": "public, max-age=86400"})
    _apply_private_cache_control(_req("/api/geo/tiles/1/2/3.pbf", {"authorization": "Bearer x"}), tile)
    assert tile.headers["Cache-Control"] == "public, max-age=86400"
    anon = Response()
    _apply_private_cache_control(_req("/api/datasets"), anon)
    assert "cache-control" not in anon.headers


def test_middleware_applies_it_end_to_end():
    from app.main import app

    async def go():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                     base_url="http://test") as c:
            return (await c.get("/healthz", headers={"Authorization": "Bearer x"}),
                    await c.get("/healthz"))
    authed, anon = asyncio.run(go())
    assert authed.headers.get("cache-control") == "no-store"
    assert anon.headers.get("cache-control") != "no-store"


# ── CSP script-src for the SPA shell ─────────────────────────────────────────
def test_script_src_covers_the_shells_inline_scripts():
    shell = (ROOT / "frontend" / "index.html").read_text(encoding="utf-8")
    hashes = inline_script_hashes(shell)
    assert len(hashes) == 2      # theme snippet + gtag bootstrap
    policy = spa_script_policy(shell)
    assert policy.startswith("script-src 'self' ")
    assert all(h in policy for h in hashes)
    assert "https://www.googletagmanager.com" in policy
    assert "'unsafe-inline'" not in policy


def test_hash_is_the_browsers_hash():
    import base64
    import hashlib
    body = "\n  alert(1)\n"
    expected = "'sha256-" + base64.b64encode(hashlib.sha256(body.encode()).digest()).decode() + "'"
    html = f'<script>{body}</script><script src="/a.js"></script>' \
           '<script type="application/ld+json">{"a":1}</script>'
    assert inline_script_hashes(html) == [expected]


def test_cbs_preview_errors_are_public_messages():
    """The previewer's own messages are written for the visitor; they are the
    one kind the preview route still shows."""
    from app.services.cbs_pub_preview import CbsPreviewError
    from app.services.error_text import PublicMessageError
    assert issubclass(CbsPreviewError, PublicMessageError)
