"""Dedicated MCP server for "שאלות לעם" — the cross-source deep search.

Mounted at ``/questions/mcp``. The page at /projects/questions fans one
free-text question out to every corpus OVER reaches (tracked datasets, the SQL
table catalog, the CBS index, Knesset protocols and ממ״מ, officials' calendars,
the State Comptroller, government decisions, מפתח התקציב, מידע לעם, the
engagement reports, the corporate registries) and shows a column per source.
This server is that page as two tools.

**No second engine.** Both tools call ``catalog()`` / ``run_search()`` in
``app/api/deep_search.py`` — the same functions behind ``/api/deep-search`` — so
the API, the page and this server validate filters the same way and return the
same columns. The fan-out itself dispatches into the other MCP servers
in-process (app/services/deep_search.py) under the service principal; those
inner calls are logged as ``deep_search`` traffic, and this server logs one row
per tool call under ``questions`` for the authenticated user.

Protocol: the same hand-rolled Streamable-HTTP JSON-RPC subset the other
servers speak, behind the same OAuth / api_users gate (questions_routes.py).
"""
from __future__ import annotations

import json
import time
import uuid

from sqlalchemy.ext.asyncio import AsyncSession
from starlette.requests import Request

from app.config import settings
from app.mcp.auth import McpUser
from app.mcp.usage import log_usage
from app.services import deep_search_filters, deep_search_sources

SERVER_NAME = "over-questions-mcp"
SERVER_VERSION = "0.1.0"
DEFAULT_PROTOCOL = "2025-06-18"


def _source_lines() -> str:
    """One line per source for the tool description, built from the registry
    so a new source shows up here without anyone editing this file."""
    lines = []
    for s in deep_search_sources.active_sources():
        fs = ", ".join(f.id for f in s.filters) or "ללא מסננים"
        ext = " · מקור חיצוני" if s.external else ""
        lines.append(f"  {s.id} — {s.name}{ext} (מסננים: {fs})")
    return "\n".join(lines)


SERVER_INSTRUCTIONS = (
    "שאלות לעם — חיפוש רוחבי: שאלה אחת בטקסט חופשי נשלחת במקביל לכל המקורות "
    "שגרסאות לעם מגיעה אליהם, ומוחזרת עמודה לכל מקור. השתמש בשרת הזה כשהשאלה "
    "היא 'איפה יש מידע על X' ולא ידוע מראש באיזה מאגר — מאגרים במעקב, טבלאות "
    "SQL, הלמ״ס, פרוטוקולי ועדות הכנסת ומסמכי ממ״מ (מטא-דאטה וטקסט מלא), יומני "
    "בעלי תפקידים, מבקר המדינה, החלטות הממשלה, מפתח התקציב, מידע לעם, דוחות "
    "ההתקשרויות של משרדי הממשלה ומרשמי התאגידים. "
    "סדר עבודה: (1) list_sources כדי לראות את המקורות, המסננים של כל אחד "
    "(סוג, פורמט וערכים מותרים) ואת תחביר השאילתה; (2) search עם המקורות "
    "הרלוונטיים בלבד — חיפוש בכל המקורות איטי (מקורות הטקסט המלא עד דקה). "
    "אחרי שמצאת את המקור הנכון, להעמקה עבור לשרת הייעודי שלו (למשל /knesset/mcp "
    "לפרטי ישיבה, /data/mcp לשאילתת SQL על טבלה, /deals/mcp למחירי נדל\"ן). "
    "כשאתה מציג תוצאות: (1) ציין לכל תוצאה מאיזה מקור היא (name) וקשר ל-url "
    "שלה; (2) מקור עם external=true אינו של גרסאות לעם — אמור זאת, וציין "
    "את הייחוס (attribution); (3) עמודה עם error פירושה שהמקור לא ענה — לא "
    "שאין תוצאות, ואסור להציג אותה כ'לא נמצא'; (4) total=null פירושו שהספירה לא "
    "בוצעה, לא אפס; (5) merged הוא סבב בין המקורות ולא דירוג רלוונטיות."
)

TOOLS: list[dict] = [
    {
        "name": "list_sources",
        "description": (
            "רשימת המקורות שאפשר לחפש בהם בשאלות לעם, ולכל מקור: מזהה (id), שם, "
            "ייחוס, האם הוא חיצוני, האם האופרטורים מפוענחים בו במקור "
            "(native_operators — חיפוש בגוף המסמך), והמסננים שהוא מקבל: מזהה, סוג "
            "(text/date/number/select), פורמט, ולמסנני select גם הערכים המותרים. "
            "מחזיר גם בלוק usage: תחביר השאילתה (\"ביטוי\", -החרגה, OR), גבולות "
            "limit, והסבר על הדגשה ועל total. קרא לכלי הזה לפני search כשאתה לא "
            "בטוח באיזה מקור או מסנן להשתמש. אפשר לבקש מקור אחד דרך source."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "source": {"type": "string",
                           "description": "מזהה מקור אחד (אופציונלי) — מחזיר רק אותו"},
            },
        },
    },
    {
        "name": "search",
        "description": (
            "חיפוש טקסט חופשי במקורות של שאלות לעם. מחזיר עמודה לכל מקור: "
            "results (title, snippet עם ההתאמה מסומנת ב-«…», url, date, badges), "
            "total, error, ו-filters שהמקור קיבל בפועל. "
            "תחביר: \"ביטוי מדויק\", -מילה להחרגה, א OR ב. "
            "מסננים (filters) הם אובייקט: ערך פשוט {\"date_from\": \"2020-01-01\"} "
            "חל על כל מקור שנבחר ומצהיר על המסנן; ערך שהוא אובייקט ממוען למקור "
            "אחד: {\"entities\": {\"dataset\": \"...\"}} — השתמש בזה כשאותו מזהה "
            "מסנן קיים בכמה מקורות במשמעות שונה (dataset). מסנן לא מוכר או ערך לא "
            "חוקי מחזירים שגיאה שמפרטת את הערכים המותרים.\n"
            "המקורות:\n" + _source_lines()
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string",
                          "description": "השאלה/מילות החיפוש (עד 200 תווים), כולל אופרטורים"},
                "sources": {
                    "type": "array", "items": {"type": "string"},
                    "description": "מזהי מקורות (מ-list_sources). ריק ⇒ כל המקורות — איטי; עדיף לבחור",
                },
                "filters": {
                    "type": "object",
                    "description": "מסננים: {filter_id: value} לכל המקורות המצהירים עליו, "
                                   "או {source_id: {filter_id: value}} למקור אחד",
                },
                "limit": {"type": "integer",
                          "description": "תוצאות לכל מקור (1-50, ברירת מחדל 15)"},
                "merge": {"type": "boolean",
                          "description": "true ⇒ גם רשימה אחת merged, בסבב בין המקורות"},
                "highlight": {"type": "boolean",
                              "description": "false ⇒ בלי סימוני «…» סביב ההתאמה (ברירת מחדל true)"},
            },
            "required": ["query"],
        },
    },
]


# ── tools ──────────────────────────────────────────────────────────────────

def _require_enabled() -> None:
    if not settings.deep_search_enabled:
        raise ValueError("החיפוש הרוחבי מושבת בשרת")


async def _tool_list_sources(request, db, user, a) -> tuple[dict, int]:
    from app.api import deep_search as api

    _require_enabled()
    data = await api.catalog()
    want = (a.get("source") or "").strip()
    if want:
        data["sources"] = [s for s in data["sources"] if s["id"] == want]
        if not data["sources"]:
            ids = ", ".join(s.id for s in deep_search_sources.active_sources())
            raise ValueError(f"מקור לא מוכר: {want}. מקורות זמינים: {ids}")
    return data, len(data["sources"])


def _as_list(v) -> list[str]:
    if v is None or v == "":
        return []
    if isinstance(v, str):
        return [x for x in v.split(",") if x.strip()]
    if isinstance(v, (list, tuple)):
        return [str(x) for x in v if str(x).strip()]
    raise ValueError("sources צריך להיות מערך של מזהי מקורות")


def _as_bool(v, default: bool) -> bool:
    if v is None:
        return default
    if isinstance(v, str):
        return v.strip().lower() not in ("false", "0", "no", "")
    return bool(v)


async def _tool_search(request, db, user, a) -> tuple[dict, int]:
    from app.api import deep_search as api

    _require_enabled()
    try:
        flat, scoped = deep_search_filters.split_mcp_filters(a.get("filters"))
        data = await api.run_search(
            request, a.get("query") or "", _as_list(a.get("sources")), a.get("limit"),
            flat, scoped,
            highlight=_as_bool(a.get("highlight"), True),
            merge=_as_bool(a.get("merge"), False))
    except (api.SearchRequestError, deep_search_filters.FilterError) as e:
        raise ValueError(str(e)) from None
    count = sum(len(c.get("results") or []) for c in data["sources"])
    return data, count


_IMPL = {
    "list_sources": _tool_list_sources,
    "search": _tool_search,
}


# ── JSON-RPC dispatch ───────────────────────────────────────────────────────

def _rpc_result(mid, result):
    return {"jsonrpc": "2.0", "id": mid, "result": result}


def _rpc_error(mid, code, message):
    return {"jsonrpc": "2.0", "id": mid, "error": {"code": code, "message": message}}


async def _run_tool(request: Request, db: AsyncSession, user: McpUser, session_id: str | None,
                    name: str, args: dict) -> dict:
    impl = _IMPL.get(name)
    started = time.time()
    if not impl:
        await log_usage(api_user_id=user.id, client_id=_uuid(user.client_id), session_id=session_id,
                        tool_name=str(name), request_params=args, result_count=None,
                        result_bytes=None, latency_ms=int((time.time() - started) * 1000),
                        status="error", error_message="unknown tool")
        return {"content": [{"type": "text", "text": f"Unknown tool: {name}"}], "isError": True}
    try:
        data, count = await impl(request, db, user, args or {})
        out = json.dumps(data, ensure_ascii=False, indent=2, default=str)
        await log_usage(api_user_id=user.id, client_id=_uuid(user.client_id), session_id=session_id,
                        tool_name=name, request_params=args, result_count=count,
                        result_bytes=len(out.encode("utf-8")),
                        latency_ms=int((time.time() - started) * 1000), status="ok", error_message=None)
        return {"content": [{"type": "text", "text": out}]}
    except Exception as e:  # noqa: BLE001
        await log_usage(api_user_id=user.id, client_id=_uuid(user.client_id), session_id=session_id,
                        tool_name=name, request_params=args, result_count=None, result_bytes=None,
                        latency_ms=int((time.time() - started) * 1000), status="error",
                        error_message=str(e)[:1000])
        return {"content": [{"type": "text", "text": f"Error: {e}"}], "isError": True}


async def handle_message(request: Request, db: AsyncSession, user: McpUser,
                         session_id: str | None, msg: dict):
    """Handle one JSON-RPC message. Returns a response dict, or None for notifications."""
    method = msg.get("method")
    mid = msg.get("id")
    is_notification = "id" not in msg

    if method == "initialize":
        client_proto = (msg.get("params") or {}).get("protocolVersion") or DEFAULT_PROTOCOL
        return _rpc_result(mid, {
            "protocolVersion": client_proto,
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
            "instructions": SERVER_INSTRUCTIONS,
        })
    if method in ("notifications/initialized", "notifications/cancelled"):
        return None
    if method == "ping":
        return _rpc_result(mid, {})
    if method == "tools/list":
        return _rpc_result(mid, {"tools": TOOLS})
    if method == "tools/call":
        params = msg.get("params") or {}
        name = params.get("name")
        args = params.get("arguments") or {}
        result = await _run_tool(request, db, user, session_id, name, args)
        return _rpc_result(mid, result)

    if is_notification:
        return None
    return _rpc_error(mid, -32601, f"Method not found: {method}")


def _uuid(s):
    try:
        return uuid.UUID(str(s)) if s else None
    except (ValueError, TypeError):
        return None
