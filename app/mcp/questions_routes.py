"""FastAPI wiring for the dedicated שאלות לעם MCP (``/questions/mcp``).

Mirrors app/mcp/cbs_routes.py: the MCP JSON-RPC endpoint plus this resource's
RFC 9728 protected-resource metadata. No OAuth endpoints here — the questions
resource reuses the main authorization server (/mcp/oauth/*) and its metadata
simply advertises it, so one login and one ``api_users`` invite grant every
resource.
"""
from __future__ import annotations

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from app.database import get_db
from app.mcp import oauth
from app.mcp.auth import McpUser, authenticate
from app.mcp.config import questions_resource_metadata_url
from app.mcp.questions_server import handle_message
from app.mcp.routes import MCP_MAX_BATCH, _batch_refused, _cors, _preflight

questions_mcp_router = APIRouter(prefix="/questions/mcp", tags=["questions-mcp"])
questions_mcp_wellknown_router = APIRouter(tags=["questions-mcp"])


# ── metadata (root path — RFC 9728) ────────────────────────────────────────

@questions_mcp_wellknown_router.get("/.well-known/oauth-protected-resource/questions/mcp")
async def wk_questions_protected_resource(request: Request):
    return _cors(oauth.questions_protected_resource_metadata(request))


# ── metadata (also under /questions/mcp, for clients that append to the resource) ─

@questions_mcp_router.get("/.well-known/oauth-protected-resource")
async def questions_protected_resource(request: Request):
    return _cors(oauth.questions_protected_resource_metadata(request))


# ── the MCP endpoint ────────────────────────────────────────────────────────

async def _handle(request: Request, db: AsyncSession) -> Response:
    auth = await authenticate(request, db, resource_metadata=questions_resource_metadata_url(request))
    if not isinstance(auth, McpUser):
        return _cors(auth)  # 401 challenge → discover THIS resource's metadata
    session_id = request.headers.get("mcp-session-id")
    try:
        payload = await request.json()
    except Exception:
        return _cors(JSONResponse(status_code=400, content={
            "jsonrpc": "2.0", "id": None,
            "error": {"code": -32700, "message": "Parse error"},
        }))

    if isinstance(payload, dict):
        resp = await handle_message(request, db, auth, session_id, payload)
        if resp is None:
            return _cors(Response(status_code=202))
        return _cors(JSONResponse(resp))

    if isinstance(payload, list):
        if len(payload) > MCP_MAX_BATCH:
            return _cors(_batch_refused())
        out = []
        for m in payload:
            if isinstance(m, dict):
                r = await handle_message(request, db, auth, session_id, m)
                if r is not None:
                    out.append(r)
        if not out:
            return _cors(Response(status_code=202))
        return _cors(JSONResponse(out))

    return _cors(JSONResponse(status_code=400, content={
        "jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Invalid Request"},
    }))


@questions_mcp_router.post("")
async def questions_mcp_post(request: Request, db: AsyncSession = Depends(get_db)):
    return await _handle(request, db)


@questions_mcp_router.get("")
async def questions_mcp_get(request: Request, db: AsyncSession = Depends(get_db)):
    # Stateless server: no server-initiated SSE stream. Auth-gate then 405.
    auth = await authenticate(request, db, resource_metadata=questions_resource_metadata_url(request))
    if not isinstance(auth, McpUser):
        return _cors(auth)
    return _cors(Response(status_code=405))


@questions_mcp_router.delete("")
async def questions_mcp_delete(request: Request, db: AsyncSession = Depends(get_db)):
    auth = await authenticate(request, db, resource_metadata=questions_resource_metadata_url(request))
    if not isinstance(auth, McpUser):
        return _cors(auth)
    return _cors(Response(status_code=200))


# ── CORS preflight ──────────────────────────────────────────────────────────

@questions_mcp_router.options("")
@questions_mcp_router.options("/{rest:path}")
async def questions_mcp_options(request: Request, rest: str = ""):
    return _preflight()
