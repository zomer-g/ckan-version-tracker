"""OAuth 2.1 + PKCE authorization server for the MCP endpoint.

Google is the upstream identity provider (reusing OVER's existing Google
OAuth client); the ``api_users`` table is the user list: a first Google login
self-registers the user at tier ``beta``, and an admin gates by disabling a
row, not by inviting one. Ported from the Ocal project. Flow: client
DCR-registers → /authorize redirects to Google → /google/callback finds or
creates the api_users row, refuses a disabled one, and mints our
own PKCE auth code → client exchanges it at /token for a JWT access token.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import html
import logging
import secrets
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import httpx
import jwt
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse, RedirectResponse, Response

from app.config import settings
from app.mcp.config import (
    MCP_ACCESS_TOKEN_TTL_SECONDS,
    MCP_AUTH_CODE_TTL_SECONDS,
    MCP_JWT_AUDIENCE,
    MCP_REFRESH_TOKEN_TTL_SECONDS,
    MCP_STATE_TTL_SECONDS,
    base_url,
    cbs_mcp_url,
    deals_mcp_url,
    elections_mcp_url,
    prices_mcp_url,
    nadlan_mcp_url,
    google_callback_url,
    knesset_mcp_url,
    ocal_mcp_url,
    odata_mcp_url,
    questions_mcp_url,
    sql_mcp_url,
    mcp_jwt_secret,
    mcp_url,
    ocoi_mcp_url,
)
from app.models.mcp import ApiUser, McpOauthClient, McpOauthCode, McpRefreshToken

logger = logging.getLogger(__name__)

GOOGLE_AUTH_URL = "https://accounts.google.com/o/oauth2/v2/auth"
GOOGLE_TOKEN_URL = "https://oauth2.googleapis.com/token"
GOOGLE_USERINFO_URL = "https://www.googleapis.com/oauth2/v2/userinfo"


def _s256(verifier: str) -> str:
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


def _err_html(status: int, title: str, message: str) -> HTMLResponse:
    return HTMLResponse(
        status_code=status,
        content=(
            f"<!doctype html><html dir='rtl' lang='he'><head><meta charset='utf-8'>"
            f"<title>{title}</title></head>"
            f"<body style=\"font-family:sans-serif;max-width:560px;margin:80px auto;"
            f"padding:0 20px;text-align:center;\"><h1>{title}</h1><p>{message}</p></body></html>"
        ),
    )


def _oauth_error(status: int, code: str, description: str) -> JSONResponse:
    return JSONResponse(status_code=status, content={"error": code, "error_description": description})


# ── RFC 9728 / RFC 8414 metadata ───────────────────────────────────────────

def protected_resource_metadata(request: Request) -> JSONResponse:
    return JSONResponse({
        "resource": mcp_url(request),
        "authorization_servers": [mcp_url(request)],
        "bearer_methods_supported": ["header"],
        "resource_documentation": f"{base_url(request)}/api",
        "scopes_supported": ["mcp"],
    })


def cbs_protected_resource_metadata(request: Request) -> JSONResponse:
    """RFC 9728 metadata for the CBS index MCP. Its authorization server is the
    SAME as the main MCP's (the /mcp OAuth endpoints) — only the resource
    identity differs, so one Google login (which self-registers in api_users) grants both."""
    return JSONResponse({
        "resource": cbs_mcp_url(request),
        "authorization_servers": [mcp_url(request)],
        "bearer_methods_supported": ["header"],
        "resource_documentation": f"{base_url(request)}/cbs",
        "scopes_supported": ["mcp"],
    })


def knesset_protected_resource_metadata(request: Request) -> JSONResponse:
    """RFC 9728 metadata for the Knesset committee-protocols MCP. Same
    authorization server as the main MCP — one Google login (which self-registers in api_users)
    (or the service token) grants all three resources."""
    return JSONResponse({
        "resource": knesset_mcp_url(request),
        "authorization_servers": [mcp_url(request)],
        "bearer_methods_supported": ["header"],
        "resource_documentation": f"{base_url(request)}/knesset",
        "scopes_supported": ["mcp"],
    })


def ocal_protected_resource_metadata(request: Request) -> JSONResponse:
    """RFC 9728 metadata for the יומן לעם (Ocal) MCP. Same authorization server
    as the main MCP — one Google login (which self-registers in api_users) (or the service token)
    grants all resources."""
    return JSONResponse({
        "resource": ocal_mcp_url(request),
        "authorization_servers": [mcp_url(request)],
        "bearer_methods_supported": ["header"],
        "resource_documentation": f"{base_url(request)}/projects/ocal",
        "scopes_supported": ["mcp"],
    })


def ocoi_protected_resource_metadata(request: Request) -> JSONResponse:
    """RFC 9728 metadata for the ניגוד עניינים לעם (OCOI) MCP. Same authorization
    server as the main MCP — one Google login (which self-registers in api_users) (or the service
    token) grants all resources."""
    return JSONResponse({
        "resource": ocoi_mcp_url(request),
        "authorization_servers": [mcp_url(request)],
        "bearer_methods_supported": ["header"],
        "resource_documentation": f"{base_url(request)}/projects/ocoi",
        "scopes_supported": ["mcp"],
    })


def odata_protected_resource_metadata(request: Request) -> JSONResponse:
    """RFC 9728 metadata for the מידע לעם (odata.org.il) MCP. Same authorization
    server as the main MCP — one Google login (which self-registers in api_users) (or the service
    token) grants all resources."""
    return JSONResponse({
        "resource": odata_mcp_url(request),
        "authorization_servers": [mcp_url(request)],
        "bearer_methods_supported": ["header"],
        "resource_documentation": f"{base_url(request)}/projects/odata",
        "scopes_supported": ["mcp"],
    })


def sql_protected_resource_metadata(request: Request) -> JSONResponse:
    """RFC 9728 metadata for the whole-site SQL MCP. Same authorization server
    as the main MCP — one Google login (which self-registers in api_users) (or the service token)
    grants all resources."""
    return JSONResponse({
        "resource": sql_mcp_url(request),
        "authorization_servers": [mcp_url(request)],
        "bearer_methods_supported": ["header"],
        "resource_documentation": f"{base_url(request)}/data",
        "scopes_supported": ["mcp"],
    })


def elections_protected_resource_metadata(request: Request) -> JSONResponse:
    """RFC 9728 metadata for the election-finance MCP. Same authorization server
    as the main MCP — one Google login (which self-registers in api_users) (or the service token)
    grants all resources."""
    return JSONResponse({
        "resource": elections_mcp_url(request),
        "authorization_servers": [mcp_url(request)],
        "bearer_methods_supported": ["header"],
        "resource_documentation": f"{base_url(request)}/projects/elections",
        "scopes_supported": ["mcp"],
    })


def prices_protected_resource_metadata(request: Request) -> JSONResponse:
    """RFC 9728 metadata for the retail-prices MCP. Same authorization server as
    the main MCP — one Google login (or the service token) grants all resources."""
    return JSONResponse({
        "resource": prices_mcp_url(request),
        "authorization_servers": [mcp_url(request)],
        "bearer_methods_supported": ["header"],
        "resource_documentation": f"{base_url(request)}/api",
        "scopes_supported": ["mcp"],
    })


def nadlan_protected_resource_metadata(request: Request) -> JSONResponse:
    """RFC 9728 metadata for the נדל"ן לעם MCP. Same authorization server as the
    main MCP — one Google login (which self-registers in api_users) (or the service token) grants
    all resources."""
    return JSONResponse({
        "resource": nadlan_mcp_url(request),
        "authorization_servers": [mcp_url(request)],
        "bearer_methods_supported": ["header"],
        "resource_documentation": f"{base_url(request)}/projects/nadlan",
        "scopes_supported": ["mcp"],
    })


def deals_protected_resource_metadata(request: Request) -> JSONResponse:
    """RFC 9728 metadata for the עסקאות נדל"ן MCP. Same authorization server."""
    return JSONResponse({
        "resource": deals_mcp_url(request),
        "authorization_servers": [mcp_url(request)],
        "bearer_methods_supported": ["header"],
        "resource_documentation": f"{base_url(request)}/projects/deals",
        "scopes_supported": ["mcp"],
    })


def questions_protected_resource_metadata(request: Request) -> JSONResponse:
    """RFC 9728 metadata for the שאלות לעם MCP. Same authorization server."""
    return JSONResponse({
        "resource": questions_mcp_url(request),
        "authorization_servers": [mcp_url(request)],
        "bearer_methods_supported": ["header"],
        "resource_documentation": f"{base_url(request)}/projects/questions",
        "scopes_supported": ["mcp"],
    })


def authorization_server_metadata(request: Request) -> JSONResponse:
    base = mcp_url(request)
    return JSONResponse({
        "issuer": base,
        "authorization_endpoint": f"{base}/oauth/authorize",
        "token_endpoint": f"{base}/oauth/token",
        "registration_endpoint": f"{base}/oauth/register",
        "response_types_supported": ["code"],
        "grant_types_supported": ["authorization_code", "refresh_token"],
        "code_challenge_methods_supported": ["S256"],
        "token_endpoint_auth_methods_supported": ["none", "client_secret_post"],
        "scopes_supported": ["mcp"],
    })


# ── Redirect URI rules ─────────────────────────────────────────────────────
#
# Registration is anonymous, so a redirect URI is whatever a stranger typed.
# Only two kinds are accepted (RFC 8252 / OAuth 2.1): https with a host, and
# http to the loopback interface for native clients (Claude Code, MCP
# Inspector, mcp-remote). Plus the private-use schemes of the desktop editors
# the API page names (Cursor, VS Code), which only an app on the user's own
# machine can receive.
_LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1"}
_NATIVE_SCHEMES = {"cursor", "vscode", "vscode-insiders"}
# Clients whose redirect hosts the user is sent to without a consent page.
# Exact host match: a subdomain is not the client.
_KNOWN_REDIRECT_HOSTS = {
    "claude.ai", "claude.com",
    "chatgpt.com", "chat.openai.com",
    "vscode.dev", "insiders.vscode.dev",
}
_CONSENT_AUDIENCE = "over-mcp-consent"
_CONSENT_TTL_SECONDS = 5 * 60
CONSENT_PATH = "/mcp/oauth/consent"


def redirect_uri_problem(uri) -> str | None:
    """Why ``uri`` may not be registered as a redirect URI, or None if it may."""
    if not isinstance(uri, str) or not uri or len(uri) > 2000:
        return "redirect URI must be a non-empty string"
    if any(c.isspace() or ord(c) < 0x20 or ord(c) == 0x7F for c in uri):
        return "redirect URI must not contain whitespace or control characters"
    if "#" in uri:
        return "redirect URI must not contain a fragment"
    try:
        parts = urlsplit(uri)
        port_ok = parts.port is None or 0 < parts.port < 65536
    except ValueError:
        return "redirect URI is not a valid URI"
    if not port_ok:
        return "redirect URI has an invalid port"
    if "@" in parts.netloc:
        return "redirect URI must not contain userinfo"
    scheme = parts.scheme.lower()
    if scheme in _NATIVE_SCHEMES:
        return None if parts.netloc else "redirect URI must name a host"
    if scheme not in ("https", "http"):
        return "redirect URI scheme must be https (or http to loopback)"
    host = (parts.hostname or "").lower()
    if not host:
        return "redirect URI must name a host"
    if scheme == "http" and host not in _LOOPBACK_HOSTS:
        return "http redirect URIs are allowed only to 127.0.0.1, localhost or [::1]"
    return None


def _is_known_redirect(uri: str) -> bool:
    """True when the code may go to ``uri`` without asking the user first:
    loopback (the user's own machine), a desktop editor's private scheme, or a
    known MCP client's https host."""
    if redirect_uri_problem(uri):
        return False
    parts = urlsplit(uri)
    scheme = parts.scheme.lower()
    if scheme in _NATIVE_SCHEMES:
        return True
    host = (parts.hostname or "").lower()
    if host in _LOOPBACK_HOSTS:
        return True
    return scheme == "https" and host in _KNOWN_REDIRECT_HOSTS


# ── RFC 7591 Dynamic Client Registration ───────────────────────────────────

async def register_client(request: Request, db: AsyncSession) -> Response:
    try:
        body = await request.json()
    except Exception:
        return _oauth_error(400, "invalid_client_metadata", "body must be JSON")
    name = (body or {}).get("client_name")
    redirect_uris = (body or {}).get("redirect_uris")
    if not isinstance(name, str) or not name.strip():
        return _oauth_error(400, "invalid_client_metadata", "client_name required")
    if not isinstance(redirect_uris, list) or not redirect_uris or not all(isinstance(u, str) for u in redirect_uris):
        return _oauth_error(400, "invalid_client_metadata", "redirect_uris must be a non-empty string list")
    for uri in redirect_uris[:10]:
        problem = redirect_uri_problem(uri)
        if problem:
            return _oauth_error(400, "invalid_redirect_uri", problem)

    auth_method = body.get("token_endpoint_auth_method") or "none"
    plain_secret = secret_hash = None
    if auth_method != "none":
        plain_secret = secrets.token_urlsafe(32)
        secret_hash = hashlib.sha256(plain_secret.encode()).hexdigest()

    client = McpOauthClient(
        client_name=name.strip()[:200],
        redirect_uris=redirect_uris[:10],
        grant_types=body.get("grant_types") or ["authorization_code", "refresh_token"],
        response_types=body.get("response_types") or ["code"],
        token_endpoint_auth_method=auth_method,
        scope=body.get("scope") or "mcp",
        client_secret_hash=secret_hash,
    )
    db.add(client)
    await db.commit()
    await db.refresh(client)
    logger.info("MCP OAuth client registered: %s (%s)", client.client_id, client.client_name)

    out = {
        "client_id": str(client.client_id),
        "client_name": client.client_name,
        "redirect_uris": client.redirect_uris,
        "grant_types": client.grant_types,
        "response_types": client.response_types,
        "token_endpoint_auth_method": client.token_endpoint_auth_method,
        "scope": client.scope,
        "client_id_issued_at": int(client.created_at.timestamp()),
    }
    if plain_secret:
        out["client_secret"] = plain_secret
    return JSONResponse(status_code=201, content=out)


# ── Authorization endpoint (wraps Google) ──────────────────────────────────

async def authorize(request: Request, db: AsyncSession) -> Response:
    q = request.query_params
    if q.get("response_type") != "code":
        return _err_html(400, "בקשה לא תקינה", "response_type חייב להיות 'code'.")
    client_id = q.get("client_id") or ""
    redirect_uri = q.get("redirect_uri") or ""
    code_challenge = q.get("code_challenge") or ""
    if not client_id or not redirect_uri or len(code_challenge) < 43:
        return _err_html(400, "בקשה לא תקינה", "פרמטרי OAuth חסרים או שגויים (client_id / redirect_uri / code_challenge).")

    client = (await db.execute(
        select(McpOauthClient).where(McpOauthClient.client_id == _as_uuid(client_id))
    )).scalar_one_or_none() if _is_uuid(client_id) else None
    if not client:
        return _err_html(400, "לקוח לא רשום", "ה-MCP client לא רשום במערכת.")
    if redirect_uri not in (client.redirect_uris or []):
        return _err_html(400, "redirect_uri לא מאושר", "ה-redirect URI לא תואם למה שנרשם.")
    if redirect_uri_problem(redirect_uri):
        # A client registered before the redirect rules existed.
        return _err_html(400, "redirect_uri לא מאושר", "כתובת החזרה של הלקוח אינה מותרת.")
    if not settings.google_client_id or not settings.google_client_secret:
        return _err_html(503, "הזדהות לא זמינה", "Google OAuth לא מוגדר בשרת.")

    state = jwt.encode({
        "client_id": client_id,
        "client_name": (client.client_name or "")[:200],
        "redirect_uri": redirect_uri,
        "code_challenge": code_challenge,
        "code_challenge_method": q.get("code_challenge_method") or "S256",
        "client_state": q.get("state"),
        "scope": q.get("scope") or "mcp",
        # Its own audience, required on the way back, so the state can never
        # be taken for (or confused with) any other token on this secret.
        "aud": _STATE_AUDIENCE,
        "exp": int(time.time()) + MCP_STATE_TTL_SECONDS,
    }, mcp_jwt_secret(), algorithm="HS256")

    params = {
        "client_id": settings.google_client_id,
        "redirect_uri": google_callback_url(request),
        "response_type": "code",
        # Email only. The gate needs nothing more, and what is not asked for
        # cannot be stored or leaked (see ApiUser / migration 070).
        "scope": "openid email",
        "prompt": "select_account",
        "access_type": "online",
        "state": state,
    }
    return RedirectResponse(url=f"{GOOGLE_AUTH_URL}?{urlencode(params)}")


async def google_callback(request: Request, db: AsyncSession) -> Response:
    code = request.query_params.get("code")
    state = request.query_params.get("state")
    if not code or not state:
        return _err_html(400, "תגובה חלקית", "חסר code או state בתגובה מ-Google.")
    try:
        st = jwt.decode(state, mcp_jwt_secret(), algorithms=["HS256"],
                        audience=_STATE_AUDIENCE)
    except Exception:
        return _err_html(400, "state לא תקין", "ה-state פג תוקף או לא תקף. נסה להתחבר מחדש.")

    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            tok = await client.post(GOOGLE_TOKEN_URL, data={
                "code": code,
                "client_id": settings.google_client_id,
                "client_secret": settings.google_client_secret,
                "redirect_uri": google_callback_url(request),
                "grant_type": "authorization_code",
            })
            tok.raise_for_status()
            access = tok.json().get("access_token")
            ui = await client.get(GOOGLE_USERINFO_URL, headers={"Authorization": f"Bearer {access}"})
            ui.raise_for_status()
            info = ui.json()
    except Exception:
        logger.exception("MCP Google token/userinfo exchange failed")
        return _err_html(502, "שגיאת הזדהות", "כשל בחילופי הטוקן מול Google. נסה שוב.")

    email = (info.get("email") or "").lower()
    if not email:
        return _err_html(400, "חסר אימייל", "Google לא החזיר כתובת אימייל.")

    if info.get("verified_email") is False:
        return _err_html(403, "אימייל לא מאומת",
                         "חשבון ה-Google הזה לא אימת את כתובת האימייל שלו, ולכן אי אפשר "
                         "להתחבר איתו ל-MCP.")

    api_user = (await db.execute(select(ApiUser).where(ApiUser.email == email))).scalar_one_or_none()
    if not api_user:
        # Open sign-up: anyone who completes Google SSO joins the list at the
        # default tier (beta), no invite needed. The admin's lever is the
        # other direction, disabling a row (is_active=false), which the branch
        # below still enforces. invited_by stays NULL, which is how the admin
        # list tells a self-registered user from an invited one.
        # The email is all that is kept of the person (ApiUser docstring).
        api_user = ApiUser(email=email, tier="beta", is_active=True)
        db.add(api_user)
        await db.flush()
        logger.info("MCP: self-registered api_user %s", api_user.id)
    if not api_user.is_active:
        return _err_html(403, "חשבון מושבת", "החשבון שלך מושבת. פנה למנהל המערכת.")

    api_user.last_seen_at = datetime.now(timezone.utc)

    if not _is_known_redirect(st["redirect_uri"]):
        # The code would leave for a host that is not a known MCP client: the
        # user says yes first, on a page only their browser was given.
        await db.commit()
        return _consent_page(st, api_user.id)
    return await _issue_code(db, st, api_user.id)


async def _issue_code(db: AsyncSession, st: dict, api_user_id) -> Response:
    """Mint the PKCE auth code for ``st`` (the decoded state) and send the
    browser back to the registered redirect URI with it."""
    auth_code = secrets.token_urlsafe(32)
    db.add(McpOauthCode(
        code=auth_code,
        client_id=_as_uuid(st["client_id"]),
        api_user_id=api_user_id,
        redirect_uri=st["redirect_uri"],
        code_challenge=st["code_challenge"],
        code_challenge_method=st.get("code_challenge_method", "S256"),
        scope=st.get("scope", "mcp"),
        expires_at=datetime.now(timezone.utc) + timedelta(seconds=MCP_AUTH_CODE_TTL_SECONDS),
    ))
    await db.commit()

    parts = urlsplit(st["redirect_uri"])
    query = dict(parse_qsl(parts.query))
    query["code"] = auth_code
    if st.get("client_state"):
        query["state"] = st["client_state"]
    dest = urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))
    # Log the row id, not the address: the server log is one more place an
    # email would otherwise accumulate.
    logger.info("MCP authorization code issued for api_user %s (client %s)",
                api_user_id, st["client_id"])
    return RedirectResponse(url=dest)


_STATE_KEYS = ("client_id", "client_name", "redirect_uri", "code_challenge",
               "code_challenge_method", "client_state", "scope")


def _consent_page(st: dict, api_user_id) -> HTMLResponse:
    """The "allow this client?" page. Its form carries the flow's state, signed
    again under its own audience and bound to the signed-in user, so the POST
    can only come from the page this user was just shown (no cookie, no
    session: a cross-site form cannot forge the signature)."""
    ticket = jwt.encode({
        **{k: st.get(k) for k in _STATE_KEYS},
        "uid": str(api_user_id),
        "aud": _CONSENT_AUDIENCE,
        "exp": int(time.time()) + _CONSENT_TTL_SECONDS,
    }, mcp_jwt_secret(), algorithm="HS256")
    name = html.escape(st.get("client_name") or "לקוח ללא שם")
    host = html.escape(urlsplit(st["redirect_uri"]).netloc or st["redirect_uri"])
    btn = ("font:inherit;padding:10px 28px;margin:0 6px;border-radius:6px;"
           "cursor:pointer;border:1px solid #888;")
    body = (
        "<!doctype html><html dir='rtl' lang='he'><head><meta charset='utf-8'>"
        "<meta name='viewport' content='width=device-width,initial-scale=1'>"
        "<title>אישור חיבור לקוח MCP</title></head>"
        "<body style=\"font-family:sans-serif;max-width:560px;margin:80px auto;"
        "padding:0 20px;text-align:center;line-height:1.6\">"
        "<h1>לאשר חיבור?</h1>"
        f"<p>הלקוח <strong>{name}</strong> מבקש גישה לחשבון ה-MCP שלך ב-OVER.</p>"
        f"<p>אם תאשר, קוד הגישה יישלח לכתובת <strong dir='ltr'>{host}</strong>.</p>"
        "<p>אשר רק אם אתה מזהה את הלקוח ואת הכתובת, ורק אם אתה התחלת את החיבור.</p>"
        f"<form method='post' action='{CONSENT_PATH}'>"
        f"<input type='hidden' name='ticket' value='{html.escape(ticket)}'>"
        f"<button type='submit' name='decision' value='allow' style='{btn}background:#1a7f37;color:#fff'>אישור</button>"
        f"<button type='submit' name='decision' value='deny' style='{btn}background:#fff'>ביטול</button>"
        "</form></body></html>"
    )
    return HTMLResponse(content=body, headers={
        # Not inside someone else's frame: a click there is not a yes.
        "X-Frame-Options": "DENY",
        "Content-Security-Policy": "frame-ancestors 'none'",
        "Cache-Control": "no-store",
        "Referrer-Policy": "no-referrer",
    })


async def consent(request: Request, db: AsyncSession) -> Response:
    """POST from the consent page: issue the code on allow, stop on deny."""
    try:
        form = await request.form()
    except Exception:
        form = {}
    ticket = form.get("ticket") or ""
    try:
        st = jwt.decode(ticket, mcp_jwt_secret(), algorithms=["HS256"],
                        audience=_CONSENT_AUDIENCE)
    except Exception:
        return _err_html(400, "בקשה לא תקפה", "אישור החיבור פג תוקף או לא תקף. התחל את החיבור מחדש.")
    if form.get("decision") != "allow":
        return _err_html(200, "החיבור בוטל", "לא ניתנה גישה. אפשר לסגור את החלון.")
    if not st.get("uid") or not _is_uuid(st["uid"]) or redirect_uri_problem(st.get("redirect_uri")):
        return _err_html(400, "בקשה לא תקפה", "אישור החיבור לא תקף. התחל את החיבור מחדש.")
    user = (await db.execute(
        select(ApiUser).where(ApiUser.id == _as_uuid(st["uid"]), ApiUser.is_active.is_(True))
    )).scalar_one_or_none()
    if not user:
        return _err_html(403, "חשבון מושבת", "החשבון שלך מושבת. פנה למנהל המערכת.")
    return await _issue_code(db, st, user.id)


# ── Token endpoint ─────────────────────────────────────────────────────────

_STATE_AUDIENCE = "over-mcp-state"
# A spent refresh token presented again within this window is a retry, not
# theft: clients lose responses and race their own refreshes.
REFRESH_REUSE_GRACE_SECONDS = 60

def _sign_access(request: Request, api_user_id: str, client_id: str) -> str:
    return jwt.encode({
        "sub": str(api_user_id), "cid": str(client_id), "scope": "mcp",
        "aud": MCP_JWT_AUDIENCE, "iss": mcp_url(request),
        "exp": int(time.time()) + MCP_ACCESS_TOKEN_TTL_SECONDS,
    }, mcp_jwt_secret(), algorithm="HS256")


def _sign_refresh(request: Request, api_user_id: str, client_id: str,
                  jti: str | None = None, family: str | None = None,
                  exp: int | None = None) -> str:
    claims = {
        "sub": str(api_user_id), "cid": str(client_id), "typ": "refresh",
        "aud": MCP_JWT_AUDIENCE, "iss": mcp_url(request),
        "exp": exp if exp is not None else int(time.time()) + MCP_REFRESH_TOKEN_TTL_SECONDS,
    }
    if jti:
        claims["jti"], claims["fam"] = jti, family
    return jwt.encode(claims, mcp_jwt_secret(), algorithm="HS256")


def _successor_jti(jti: str) -> str:
    """The jti of the token that replaces ``jti``: derived from it, not drawn.

    So a retry of the same refresh (a lost response, or two racing requests of
    one client) is handed the SAME successor rather than a second one — a
    second would be a parallel chain inside one family, each half of which
    later reads as a reuse of the other."""
    mac = hmac.new(mcp_jwt_secret().encode(), b"mcp-refresh-successor:" + jti.encode(),
                   hashlib.sha256).digest()
    return base64.urlsafe_b64encode(mac[:24]).decode().rstrip("=")


async def _issue_refresh(db: AsyncSession, request: Request, api_user_id, client_id,
                         family: str | None = None, jti: str | None = None) -> str:
    """Record a single-use refresh token (in ``family``, or a new one) and
    return it signed. Expired rows are swept on the way.

    With ``jti`` given (the successor of a spent token) the call is
    idempotent: if that row exists already, the same token is signed again —
    same claims, same expiry, so the same string."""
    from sqlalchemy.exc import IntegrityError

    now = datetime.now(timezone.utc)
    family = family or secrets.token_urlsafe(18)
    if jti:
        existing = await db.get(McpRefreshToken, jti)
        if existing is not None:
            return _sign_existing_refresh(request, existing)
    jti = jti or secrets.token_urlsafe(24)
    expires_at = now + timedelta(seconds=MCP_REFRESH_TOKEN_TTL_SECONDS)
    await db.execute(delete(McpRefreshToken).where(McpRefreshToken.expires_at < now))
    row = McpRefreshToken(
        jti=jti, family=family, api_user_id=_as_uuid(api_user_id),
        client_id=_as_uuid(client_id), expires_at=expires_at,
    )
    db.add(row)
    try:
        await db.commit()
    except IntegrityError:
        # A concurrent request for the same refresh inserted the successor
        # first: hand out that one.
        await db.rollback()
        existing = await db.get(McpRefreshToken, jti)
        if existing is None:
            raise
        return _sign_existing_refresh(request, existing)
    return _sign_refresh(request, api_user_id, client_id, jti=jti, family=family,
                         exp=int(expires_at.timestamp()))


def _sign_existing_refresh(request: Request, row: McpRefreshToken) -> str:
    exp = row.expires_at if row.expires_at.tzinfo else row.expires_at.replace(tzinfo=timezone.utc)
    return _sign_refresh(request, row.api_user_id, row.client_id, jti=row.jti,
                         family=row.family, exp=int(exp.timestamp()))


async def _spend_refresh(db: AsyncSession, payload: dict) -> tuple[str | None, str | None]:
    """Spend the refresh token ``payload`` names. Returns (family, error).

    family is the chain the next token joins (None: start a new one, for a
    token minted before rotation existed). error is set when it must be
    refused: unknown or revoked, or spent before — which revokes its family.
    The successor is ``_successor_jti(payload["jti"])`` either way, so a
    retry inside the grace window gets the token the first call issued.
    """
    from sqlalchemy import update

    jti = payload.get("jti")
    if not jti:
        # Minted before single-use tokens: accepted once, then the chain is
        # tracked. These die with the next rotation of the signing secret.
        return None, None
    row = await db.get(McpRefreshToken, jti)
    if row is None or str(row.api_user_id) != str(payload.get("sub")):
        return None, "refresh token revoked or unknown"
    now = datetime.now(timezone.utc)
    if row.used_at is None:
        # Spend atomically: of two racing requests only one flips used_at;
        # the other falls through to the grace check below.
        spent = await db.execute(
            update(McpRefreshToken)
            .where(McpRefreshToken.jti == jti, McpRefreshToken.used_at.is_(None))
            .values(used_at=now)
            .execution_options(synchronize_session=False)
        )
        await db.commit()
        if spent.rowcount == 1:
            return row.family, None
        await db.refresh(row)
    used_at = row.used_at if row.used_at.tzinfo else row.used_at.replace(tzinfo=timezone.utc)
    if now - used_at <= timedelta(seconds=REFRESH_REUSE_GRACE_SECONDS):
        # A client retrying a refresh whose answer it lost, or two of its
        # own requests racing. Not theft: it gets the same successor again.
        return row.family, None
    await db.execute(delete(McpRefreshToken).where(McpRefreshToken.family == row.family))
    await db.commit()
    logger.warning("MCP refresh token reused after it was spent: revoked family "
                   "for api_user %s (client %s)", row.api_user_id, row.client_id)
    return None, "refresh token already used; sign in again"


async def token(request: Request, db: AsyncSession) -> Response:
    # RFC 6749 §4.1.3: the token endpoint accepts application/x-www-form-urlencoded.
    body: dict = {}
    try:
        form = await request.form()
        body = {k: v for k, v in form.items()}
    except Exception:
        body = {}
    if not body:
        try:
            body = await request.json()
        except Exception:
            body = {}

    grant_type = body.get("grant_type")
    client_id = body.get("client_id") or ""
    if not _is_uuid(client_id):
        return _oauth_error(400, "invalid_request", "client_id missing or invalid")

    # client auth (public clients use 'none' → PKCE only)
    client = (await db.execute(
        select(McpOauthClient).where(McpOauthClient.client_id == _as_uuid(client_id))
    )).scalar_one_or_none()
    if not client:
        return _oauth_error(401, "invalid_client", "unknown client_id")
    if client.token_endpoint_auth_method != "none":
        provided = body.get("client_secret") or ""
        # Constant-time compare of the hashed secret (the digest is already
        # length-fixed, but avoid leaking a match-prefix via `!=` timing).
        provided_hash = hashlib.sha256(provided.encode()).hexdigest() if provided else ""
        if not provided or not hmac.compare_digest(provided_hash, client.client_secret_hash or ""):
            return _oauth_error(401, "invalid_client", "invalid client_secret")

    if grant_type == "authorization_code":
        code = body.get("code") or ""
        verifier = body.get("code_verifier") or ""
        redirect_uri = body.get("redirect_uri") or ""
        # Single-use, atomically: DELETE … RETURNING hands the row to exactly
        # one caller, so two racing redemptions of one code cannot both pass
        # (a SELECT then DELETE let both read it before either deleted it).
        # Deleted regardless of the outcome of the checks below.
        row = (await db.execute(
            delete(McpOauthCode).where(McpOauthCode.code == code).returning(
                McpOauthCode.client_id, McpOauthCode.api_user_id, McpOauthCode.redirect_uri,
                McpOauthCode.code_challenge, McpOauthCode.scope, McpOauthCode.expires_at)
        )).one_or_none()
        await db.commit()
        if not row:
            return _oauth_error(400, "invalid_grant", "authorization code not found")
        expires = row.expires_at if row.expires_at.tzinfo else row.expires_at.replace(tzinfo=timezone.utc)
        if expires < datetime.now(timezone.utc):
            return _oauth_error(400, "invalid_grant", "authorization code expired")
        if str(row.client_id) != client_id:
            return _oauth_error(400, "invalid_grant", "code issued to a different client")
        if row.redirect_uri != redirect_uri:
            return _oauth_error(400, "invalid_grant", "redirect_uri mismatch")
        if len(verifier) < 43 or _s256(verifier) != row.code_challenge:
            return _oauth_error(400, "invalid_grant", "PKCE verification failed")
        return JSONResponse({
            "access_token": _sign_access(request, row.api_user_id, row.client_id),
            "token_type": "Bearer",
            "expires_in": MCP_ACCESS_TOKEN_TTL_SECONDS,
            "refresh_token": await _issue_refresh(db, request, row.api_user_id, row.client_id),
            "scope": row.scope or "mcp",
        })

    if grant_type == "refresh_token":
        try:
            payload = jwt.decode(body.get("refresh_token") or "", mcp_jwt_secret(),
                                 algorithms=["HS256"], audience=MCP_JWT_AUDIENCE)
        except Exception:
            return _oauth_error(400, "invalid_grant", "refresh token invalid or expired")
        if payload.get("typ") != "refresh":
            return _oauth_error(400, "invalid_grant", "not a refresh token")
        if payload.get("cid") != client_id:
            return _oauth_error(400, "invalid_grant", "refresh token bound to a different client")
        user = (await db.execute(
            select(ApiUser).where(ApiUser.id == _as_uuid(payload["sub"]), ApiUser.is_active.is_(True))
        )).scalar_one_or_none()
        if not user:
            return _oauth_error(400, "invalid_grant", "user no longer active")
        family, err = await _spend_refresh(db, payload)
        if err:
            return _oauth_error(400, "invalid_grant", err)
        return JSONResponse({
            "access_token": _sign_access(request, payload["sub"], client_id),
            "token_type": "Bearer",
            "expires_in": MCP_ACCESS_TOKEN_TTL_SECONDS,
            "refresh_token": await _issue_refresh(
                db, request, payload["sub"], client_id, family=family,
                jti=_successor_jti(payload["jti"]) if payload.get("jti") else None),
            "scope": "mcp",
        })

    return _oauth_error(400, "unsupported_grant_type", f"unsupported grant_type: {grant_type}")


# ── small uuid helpers ─────────────────────────────────────────────────────

import uuid as _uuid


def _is_uuid(s: str) -> bool:
    try:
        _uuid.UUID(str(s)); return True
    except (ValueError, TypeError, AttributeError):
        return False


def _as_uuid(s) -> _uuid.UUID:
    return s if isinstance(s, _uuid.UUID) else _uuid.UUID(str(s))
