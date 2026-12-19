"""MCP OAuth: registration accepts only safe redirect URIs, and a code bound
for a host that is not a known MCP client waits for the user's consent."""
import asyncio
import time
import uuid
from urllib.parse import parse_qs, urlsplit

import jwt
import pytest

from app.mcp import oauth
from app.models.mcp import ApiUser, McpOauthClient, McpOauthCode

SECRET = "test-secret-" + "x" * 32
CLIENT_ID = "00000000-0000-4000-8000-0000000000aa"


class _Result:
    def __init__(self, row):
        self._row = row

    def scalar_one_or_none(self):
        return self._row


class _FakeDb:
    def __init__(self, existing=None):
        self.existing = existing
        self.added = []

    async def execute(self, _stmt):
        return _Result(self.existing)

    def add(self, obj):
        self.added.append(obj)

    async def flush(self):
        pass

    async def commit(self):
        pass

    async def refresh(self, obj):
        obj.client_id = uuid.uuid4()
        from datetime import datetime, timezone
        obj.created_at = datetime.now(timezone.utc)


class _JsonReq:
    def __init__(self, body):
        self._body = body

    async def json(self):
        return self._body


class _FormReq:
    def __init__(self, form):
        self._form = form

    async def form(self):
        return self._form


class _Resp:
    def __init__(self, data):
        self._data = data

    def raise_for_status(self):
        pass

    def json(self):
        return self._data


@pytest.fixture(autouse=True)
def _secret(monkeypatch):
    monkeypatch.setattr(oauth, "mcp_jwt_secret", lambda: SECRET)


def _google(monkeypatch, email="u@example.com"):
    class _Client:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        async def post(self, *a, **k):
            return _Resp({"access_token": "t"})

        async def get(self, *a, **k):
            return _Resp({"email": email, "verified_email": True})

    monkeypatch.setattr(oauth.httpx, "AsyncClient", _Client)


def _register(uris):
    db = _FakeDb()
    body = {"client_name": "c", "redirect_uris": uris}
    return asyncio.run(oauth.register_client(_JsonReq(body), db)), db


# ── registration ────────────────────────────────────────────────────────────

@pytest.mark.parametrize("uri", [
    "javascript:alert(1)",
    "data:text/html,hi",
    "file:///etc/passwd",
    "http://evil.example/cb",
    "http://127.0.0.1.evil.example/cb",
    "https://evil.example/cb#frag",
    "https://user:pw@evil.example/cb",
    "https://claude.ai@evil.example/cb",
    "https:///no-host",
    "ftp://example.com/cb",
    "myapp://cb",
    "https://evil.example/c b",
    "",
])
def test_registration_rejects_unsafe_redirect_uris(uri):
    resp, db = _register(["https://claude.ai/api/mcp/auth_callback", uri])
    assert resp.status_code == 400
    assert b"invalid_redirect_uri" in resp.body or b"invalid_client_metadata" in resp.body
    assert db.added == []


@pytest.mark.parametrize("uri", [
    "https://claude.ai/api/mcp/auth_callback",
    "https://claude.com/api/mcp/auth_callback",
    "https://chatgpt.com/connector_platform_oauth_redirect",
    "https://some-other-client.example/oauth/callback?x=1",
    "http://127.0.0.1:33418/callback",
    "http://localhost:6274/oauth/callback",
    "http://[::1]:8080/cb",
    "http://localhost/cb",
    "cursor://anysphere.cursor-mcp/oauth/callback",
])
def test_registration_accepts_https_and_loopback(uri):
    resp, db = _register([uri])
    assert resp.status_code == 201, resp.body
    assert db.added[0].redirect_uris == [uri]


def test_bad_uri_error_is_rfc7591_invalid_redirect_uri():
    resp, _ = _register(["http://evil.example/cb"])
    assert resp.status_code == 400
    assert b'"invalid_redirect_uri"' in resp.body


# ── authorize → callback ────────────────────────────────────────────────────

def _state(redirect_uri, client_name="Evil <script>alert(1)</script>", client_state="cs"):
    return jwt.encode({
        "client_id": CLIENT_ID, "client_name": client_name,
        "redirect_uri": redirect_uri, "code_challenge": "x" * 43,
        "client_state": client_state, "aud": oauth._STATE_AUDIENCE,
        "exp": int(time.time()) + 60,
    }, SECRET, algorithm="HS256")


def _callback_req(state):
    class _Req:
        query_params = {"code": "c", "state": state}
        headers = {"host": "over.org.il", "x-forwarded-proto": "https"}

        class url:
            scheme = "https"
            netloc = "over.org.il"

    return _Req()


def test_authorize_carries_the_client_name_and_refuses_a_legacy_bad_uri(monkeypatch):
    monkeypatch.setattr(oauth.settings, "google_client_id", "gid")
    monkeypatch.setattr(oauth.settings, "google_client_secret", "gsec")
    monkeypatch.setattr(oauth, "google_callback_url", lambda r: "https://over.org.il/cb")

    class _Req:
        def __init__(self, redirect):
            self.query_params = {"response_type": "code", "client_id": CLIENT_ID,
                                 "redirect_uri": redirect, "code_challenge": "y" * 43}

    good = McpOauthClient(client_name="Claude", redirect_uris=["https://claude.ai/api/mcp/auth_callback"])
    resp = asyncio.run(oauth.authorize(_Req("https://claude.ai/api/mcp/auth_callback"), _FakeDb(good)))
    assert resp.status_code in (302, 307)
    st = parse_qs(urlsplit(resp.headers["location"]).query)["state"][0]
    assert jwt.decode(st, SECRET, algorithms=["HS256"],
                      audience=oauth._STATE_AUDIENCE)["client_name"] == "Claude"

    legacy = McpOauthClient(client_name="old", redirect_uris=["javascript:alert(1)"])
    resp = asyncio.run(oauth.authorize(_Req("javascript:alert(1)"), _FakeDb(legacy)))
    assert resp.status_code == 400


@pytest.mark.parametrize("uri", [
    "https://claude.ai/api/mcp/auth_callback",
    "http://localhost:9/cb",
    "http://127.0.0.1:33418/callback",
])
def test_a_known_client_is_redirected_straight_back(monkeypatch, uri):
    _google(monkeypatch)
    db = _FakeDb(existing=None)
    resp = asyncio.run(oauth.google_callback(_callback_req(_state(uri)), db))
    assert resp.status_code in (302, 307)
    loc = resp.headers["location"]
    assert loc.startswith(uri)
    assert parse_qs(urlsplit(loc).query)["state"] == ["cs"]
    assert any(isinstance(o, McpOauthCode) for o in db.added)


def test_a_lookalike_host_is_not_known():
    assert not oauth._is_known_redirect("https://claude.ai.evil.example/cb")
    assert not oauth._is_known_redirect("https://evilclaude.ai/cb")
    assert not oauth._is_known_redirect("http://claude.ai/cb")


def _consent_flow(monkeypatch, uri="https://evil.example/cb?keep=1"):
    _google(monkeypatch)
    db = _FakeDb(existing=None)
    resp = asyncio.run(oauth.google_callback(_callback_req(_state(uri)), db))
    return resp, db


def test_an_unknown_host_gets_the_consent_page_not_a_code(monkeypatch):
    resp, db = _consent_flow(monkeypatch)
    assert resp.status_code == 200
    page = resp.body.decode("utf-8")
    assert "dir='rtl'" in page
    assert "אישור" in page and "ביטול" in page
    assert "evil.example" in page
    # client-provided text is escaped
    assert "<script>" not in page
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in page
    assert resp.headers["x-frame-options"] == "DENY"
    assert "frame-ancestors 'none'" in resp.headers["content-security-policy"]
    # no code yet; the new user is kept
    assert not any(isinstance(o, McpOauthCode) for o in db.added)
    assert any(isinstance(o, ApiUser) for o in db.added)


def _ticket_from(page: str) -> str:
    return page.split("name='ticket' value='", 1)[1].split("'", 1)[0]


def test_confirming_issues_the_code_to_the_exact_registered_uri(monkeypatch):
    resp, db = _consent_flow(monkeypatch)
    (user,) = [o for o in db.added if isinstance(o, ApiUser)]
    user.id = uuid.uuid4()
    ticket = _ticket_from(resp.body.decode("utf-8"))
    # the ticket names a uid; rebuild one for this test's user id
    claims = jwt.decode(ticket, SECRET, algorithms=["HS256"], audience=oauth._CONSENT_AUDIENCE)
    claims["uid"] = str(user.id)
    ticket = jwt.encode(claims, SECRET, algorithm="HS256")

    db2 = _FakeDb(existing=user)
    out = asyncio.run(oauth.consent(_FormReq({"ticket": ticket, "decision": "allow"}), db2))
    assert out.status_code in (302, 307)
    loc = urlsplit(out.headers["location"])
    assert (loc.scheme, loc.netloc, loc.path) == ("https", "evil.example", "/cb")
    q = parse_qs(loc.query)
    assert q["keep"] == ["1"] and q["state"] == ["cs"]
    (code,) = [o for o in db2.added if isinstance(o, McpOauthCode)]
    assert code.redirect_uri == "https://evil.example/cb?keep=1"
    assert code.code == q["code"][0]
    assert code.api_user_id == user.id


def test_cancel_issues_nothing(monkeypatch):
    resp, _ = _consent_flow(monkeypatch)
    ticket = _ticket_from(resp.body.decode("utf-8"))
    db2 = _FakeDb(existing=ApiUser(email="u@example.com", tier="beta", is_active=True))
    out = asyncio.run(oauth.consent(_FormReq({"ticket": ticket, "decision": "deny"}), db2))
    assert out.status_code == 200
    assert "location" not in out.headers
    assert db2.added == []


@pytest.mark.parametrize("ticket", [
    None,
    "",
    "garbage",
    # signed with the wrong key
    jwt.encode({"client_id": CLIENT_ID, "redirect_uri": "https://evil.example/cb",
                "code_challenge": "x" * 43, "uid": str(uuid.uuid4()),
                "aud": "over-mcp-consent", "exp": int(time.time()) + 60},
               "wrong-key-" + "y" * 32, algorithm="HS256"),
    # the Google-roundtrip state is not a consent ticket
    "STATE",
    # expired
    jwt.encode({"client_id": CLIENT_ID, "redirect_uri": "https://evil.example/cb",
                "code_challenge": "x" * 43, "uid": str(uuid.uuid4()),
                "aud": "over-mcp-consent", "exp": int(time.time()) - 10},
               SECRET, algorithm="HS256"),
])
def test_a_forged_or_absent_ticket_is_refused(ticket):
    if ticket == "STATE":
        ticket = _state("https://evil.example/cb")
    form = {"decision": "allow"}
    if ticket is not None:
        form["ticket"] = ticket
    db = _FakeDb(existing=ApiUser(email="u@example.com", tier="beta", is_active=True))
    out = asyncio.run(oauth.consent(_FormReq(form), db))
    assert out.status_code == 400
    assert db.added == []


def test_a_disabled_user_cannot_confirm():
    ticket = jwt.encode({"client_id": CLIENT_ID, "redirect_uri": "https://evil.example/cb",
                         "code_challenge": "x" * 43, "uid": str(uuid.uuid4()),
                         "aud": oauth._CONSENT_AUDIENCE, "exp": int(time.time()) + 60},
                        SECRET, algorithm="HS256")
    db = _FakeDb(existing=None)
    out = asyncio.run(oauth.consent(_FormReq({"ticket": ticket, "decision": "allow"}), db))
    assert out.status_code == 403
    assert db.added == []
