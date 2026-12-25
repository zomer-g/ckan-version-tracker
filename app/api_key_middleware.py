"""Personal API keys on the REST API (see app/services/api_keys.py).

For a request to /api/* that presents a key (``X-API-Key``, or
``Authorization: Bearer over_…``):

  * a key that is malformed, unknown, revoked or expired → 401, never served
    as anonymous (a caller whose key stopped working must hear about it);
  * a valid key on a route outside its scopes → 403;
  * otherwise the principal goes on ``request.state.api_key`` (the rate
    limiter counts per key from it) and the access log is stamped with the
    key's id and label — never the key.

MCP paths are not handled here: app/mcp/auth.authenticate checks keys there,
so the 401 can carry the MCP discovery challenge. Pure ASGI, so a streamed
response passes through untouched.
"""
from __future__ import annotations

from starlette.datastructures import Headers
from starlette.responses import JSONResponse

from app.services import api_keys


def _refuse(status: int, detail: str, reason: str) -> JSONResponse:
    resp = JSONResponse({"detail": detail, "error": reason}, status_code=status)
    if status == 401:
        resp.headers["WWW-Authenticate"] = f'Bearer realm="over-api", error="invalid_token"'
    return resp


class ApiKeyMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope.get("method") == "OPTIONS":
            return await self.app(scope, receive, send)
        path = scope.get("path", "")
        if not path.startswith("/api/"):
            return await self.app(scope, receive, send)
        key = api_keys.extract_key(Headers(scope=scope))
        if key is None:
            return await self.app(scope, receive, send)

        state = scope.setdefault("state", {})
        try:
            principal = await api_keys.verify(key)
        except api_keys.KeyRefused as e:
            state["api_actor"] = ("bearer_invalid", None, f"api-key:{e.reason}")
            return await _refuse(401, api_keys.REFUSAL_TEXT[e.reason], e.reason)(
                scope, receive, send)

        state["api_actor"] = ("api_key", str(principal.id), principal.label)
        if not principal.allows_path(path, scope.get("method", "")):
            allowed = ", ".join(sorted(principal.scopes))
            return await _refuse(
                403, f"מפתח ה-API הזה אינו מורשה ל-{path.split('/')[2] if path.count('/') > 1 else path}. "
                     f"הרשאות המפתח: {allowed}.", "insufficient_scope")(scope, receive, send)
        state["api_key"] = principal
        return await self.app(scope, receive, send)
