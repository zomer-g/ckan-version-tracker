"""Fan-out engine for "שאלות לעם" — the cross-source deep search.

Takes one free-text query, runs it against each requested source from
``deep_search_sources.SOURCES``, and returns one normalized column per source.

Two transports:

* **local** — the source is an MCP server of THIS process (``/mcp``,
  ``/data/mcp``, ``/cbs/mcp``, ``/knesset/mcp``, ``/ocal/mcp``). All five modules
  expose the same ``_IMPL[tool](request, db, user, args) -> (payload, count)``
  contract, so we call the implementation directly as the fixed service
  principal. No HTTP, no loopback through Cloudflare, no service token, no cold
  start — and we still write an ``mcp_usage_events`` row per call (tagged with
  the ``deep-search`` session id) so this traffic shows up in the admin usage
  view alongside real MCP clients.
* **remote** — a third-party MCP endpoint over stateless JSON-RPC, generalized
  from ``app/services/tagit_mcp.py``. Nothing uses it yet; it exists so adding
  TAG-IT / OCOI / BudgetKey is a registry entry plus one env var.

The contract the page depends on: **run_source never raises.** A dead source
becomes a column carrying an ``error`` string, so one broken corpus can never
blank the whole page.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time

import httpx

from app.config import settings
from app.services import deep_search_query as dsq
from app.services.deep_search_sources import Card, Source

logger = logging.getLogger(__name__)

# The in-process MCP servers, by the registry's ``local`` key.
LOCAL_MODULES: dict[str, str] = {
    "over": "app.mcp.server",
    "sql": "app.mcp.sql_server",
    "cbs": "app.mcp.cbs_server",
    "knesset": "app.mcp.knesset_server",
    "ocal": "app.mcp.ocal_server",
    # "local" here means dispatched in-process, NOT that the data is ours:
    # odata_server is a pass-through to odata.org.il's CKAN. It still belongs
    # on this side because that is where the tool contract lives — and because
    # a column that reaches a sibling site through our own server needs no
    # token and no second cold start.
    "odata": "app.mcp.odata_server",
}

# Marks this traffic in mcp_usage_events.mcp_session_id so the admin usage view
# can separate gateway calls from real MCP clients.
_USAGE_SESSION = "deep-search"

# SECURITY: the only tools this gateway may ever invoke in-process.
#
# In-process dispatch bypasses app/mcp/auth.py, so nothing but this list stands
# between an anonymous visitor and a tool. `/data/mcp` exposes `run_sql` and
# `/knesset/mcp` exposes its own `run_sql`; if a tool name could ever be
# influenced by the request, this page would become an unauthenticated SQL
# console. Tool names come only from the registry — this list is the belt to
# that braces, and tests/test_deep_search.py asserts run_sql is not in it.
ALLOWED_TOOLS = frozenset({
    "search_datasets", "query_dataset_rows", "list_tables",
    "search", "search_protocols", "search_mmm", "search_events",
    "search_engagements",
})

# Remote transport: retry a cold/booting upstream, but on a far shorter leash
# than tagit_mcp's 100s — here seven columns are in flight and the user is
# watching, so a sleeping third party must fail fast rather than hold the page.
_RETRY_STATUS = {502, 503, 504}
_RETRY_RPC_CODES = {-32001, -32603}


class SourceError(RuntimeError):
    """The source was reachable but could not answer."""


# Table names are constants in the registry; this re-validates them anyway, so
# a future edit cannot turn the identifier below into an injection point.
_IDX_TABLE_RE = re.compile(r"^[a-z0-9_]+$")


async def idx_text_search(table: str, columns: tuple[str, ...], search_in: tuple[str, ...],
                          order_sql: str, q: str, limit: int) -> list[dict]:
    """Text-search one table in the NEON index-mirror (`idx` schema).

    Why this exists rather than an MCP tool: the scraper corpora mirrored into
    `idx` have NO ``append_`` table, so ``query_dataset_rows`` resolves a name
    that does not exist and returns zero rows without erroring — a silent empty
    column. The only MCP tool that could reach `idx` is ``run_sql``, which is
    deliberately outside ALLOWED_TOOLS because this page is anonymous.

    So: a server-built statement, on the same read-only role that backs the
    public /data console. The table and column names come from the registry and
    are re-validated here; the search term is a BOUND parameter and is never
    interpolated. There is no path from a request to the shape of this SQL.
    """
    from app.services import append_store

    idents = (table,) + columns + search_in
    bad = [i for i in idents if not _IDX_TABLE_RE.match(i)]
    if bad:
        raise SourceError(f"identifier rejected: {bad}")

    cols = ", ".join(f'"{c}"' for c in columns)
    where = " OR ".join(f'"{c}" ILIKE $1' for c in search_in)
    sql = (f"SELECT {cols} FROM idx.{table} WHERE {where} "
           f"ORDER BY {order_sql} LIMIT {int(limit)}")
    # A leading-wildcard ILIKE on an anonymous page: the 30s backstop bounds it.
    async with append_store.readonly_txn() as conn:
        rows = await conn.fetch(sql, f"%{q}%")
    return [dict(r) for r in rows]


_APPEND_TABLE_RE = re.compile(r"^append_[a-z0-9_]+$")

# How long one name search may run. The page's column ceiling is 25s; a name
# scan of the largest registry (~1M companies) measured 1.3s, so this is a
# backstop for a bad day, not a budget anything is expected to use.
APPEND_NAME_SEARCH_TIMEOUT = "12s"


async def append_name_search(table: str, search_in: tuple[str, ...], q: str,
                             limit: int) -> list[dict]:
    """Rows of one archive table whose NAME columns contain ``q``.

    Why not the ``query_dataset_rows`` tool: it ILIKEs every column cast to
    text, then runs an exact ``count(*)`` and an unindexed ORDER BY over the
    whole match set, so the companies register (~965k rows) cost two full scans
    per query: 17-24s measured on 2026-12-10, a hair under the column's 25s
    ceiling. It also held an app-DB connection for that whole time (the tool
    reads TrackedDataset first), and three registries in flight meant three of
    the app pool's ten connections parked behind an archive scan. The column
    shows the name, so the name is what it searches: one LIMITed scan, no count,
    nothing held on the app side. Measured 1.3s on the companies table.

    The table and column names come from the registry and the catalog; the
    search term is a BOUND parameter. Same safety argument as idx_text_search.
    """
    from app.services import append_store

    if not _APPEND_TABLE_RE.match(table or ""):
        raise SourceError(f"identifier rejected: {table!r}")
    cols, _ = await append_store._columns_for(table, False)
    present = [c for c in search_in if c in cols]
    if not present:
        raise SourceError(f"no searchable name column in {table}")
    where = " OR ".join(f"{append_store._qi(c)} ILIKE $1" for c in present)
    select_cols = ", ".join(append_store._qi(c) for c in cols)
    sql = (f'SELECT {select_cols} FROM "public".{append_store._qi(table)} '
           f"WHERE {where} LIMIT {int(limit)}")
    like = "%" + q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
    try:
        async with append_store.public_read(APPEND_NAME_SEARCH_TIMEOUT) as conn:
            rows = await conn.fetch(sql, like)
    except append_store.PublicReadBusy as e:
        raise SourceError("מסד הנתונים עמוס כרגע — נסו שוב בעוד רגע") from e
    return [dict(r) for r in rows]


# ── token resolution ────────────────────────────────────────────────────────

def resolve_token(source: Source) -> str | None:
    """The service token for a remote source, or None.

    Checked in the environment first and then on ``settings`` (so a source can
    reuse an already-declared setting such as ``TAGIT_MCP_TOKEN``).
    """
    if source.local or source.public or not source.token_env:
        return None
    val = os.environ.get(source.token_env) or getattr(settings, source.token_env.lower(), "")
    return (str(val).strip() or None)


def is_configured(source: Source) -> bool:
    """Can this source be queried at all? Local and public sources always can;
    a remote one needs its token present."""
    if source.local or source.public:
        return True
    return resolve_token(source) is not None


# ── local transport ─────────────────────────────────────────────────────────

def _local_caller(request, source: Source):
    """An async ``call(tool, args) -> payload`` bound to one in-process server.

    Each call opens its OWN AsyncSession rather than reusing the request's. The
    page sends one source per request, but the endpoint accepts ``sources=a,b``
    and gathers them — and a single AsyncSession is not safe for concurrent use,
    so sharing one here would corrupt state exactly when several columns are
    asked for at once.
    """
    import importlib

    from app.database import async_session
    from app.mcp.auth import _service_user
    from app.mcp.usage import current_server, log_usage

    mod_path = LOCAL_MODULES.get(source.local or "")
    if not mod_path:
        raise SourceError(f"מקור לא ידוע: {source.local}")
    mod = importlib.import_module(mod_path)
    user = _service_user()

    def _log(**kw) -> None:
        # Fire-and-forget: the usage row needs an app-DB connection, and when
        # that pool is exhausted the insert waits up to its 30s pool timeout.
        # Awaited here, that wait ran INSIDE the column's 25s ceiling, so a
        # source that had already answered — odata at 11:10:04 on 2026-12-10,
        # its HTTP reply logged in 0.3s — was reported "לא הספיק לענות בזמן"
        # 25s later. Telemetry must never decide whether a column paints.
        _spawn(log_usage(api_user_id=user.id, client_id=None,
                         session_id=_USAGE_SESSION, result_bytes=None, **kw))

    async def call(tool: str, args: dict) -> dict:
        # The tool name always comes from the registry, never from the request.
        # This path bypasses app/mcp/auth.py entirely, and /data/mcp exposes
        # run_sql — a user-controllable tool name would turn a public page into
        # an unauthenticated SQL console. See ALLOWED_TOOLS.
        if tool not in ALLOWED_TOOLS:
            raise SourceError(f"הכלי {tool} אינו מורשה בחיפוש הרוחבי")
        impl = getattr(mod, "_IMPL", {}).get(tool)
        if impl is None:
            raise SourceError(f"הכלי {tool} אינו קיים בשרת {source.local}")
        started = time.time()
        # Gateway rows are the service principal's, tagged deep_search. When
        # the caller is itself an MCP server (/questions/mcp) the request has
        # already stamped current_server — clear it for these inner calls so
        # they are not counted as that server's traffic a second time.
        server_token = current_server.set(None)
        try:
            async with async_session() as db:
                payload, count = await impl(request, db, user, args or {})
            # current_server is still cleared here, so the task spawned by
            # _log copies a context in which these rows are the gateway's.
        except Exception as e:  # noqa: BLE001
            _log(tool_name=tool, request_params=args, result_count=None,
                 latency_ms=int((time.time() - started) * 1000),
                 status="error", error_message=str(e)[:1000])
            raise
        else:
            _log(tool_name=tool, request_params=args, result_count=count,
                 latency_ms=int((time.time() - started) * 1000),
                 status="ok", error_message=None)
        finally:
            current_server.reset(server_token)
        return payload if isinstance(payload, dict) else {}

    return call


# Strong references to in-flight background writes: the event loop keeps only a
# weak one, so an unreferenced task can be collected before it runs.
_BACKGROUND: set[asyncio.Task] = set()


def _spawn(coro) -> None:
    task = asyncio.ensure_future(coro)
    _BACKGROUND.add(task)
    task.add_done_callback(_BACKGROUND.discard)


# ── remote transport ────────────────────────────────────────────────────────

def _extract_json(resp: httpx.Response) -> dict:
    """Streamable-HTTP answers as application/json OR as an SSE frame; both
    carry a single JSON-RPC object."""
    if "text/event-stream" in resp.headers.get("content-type", ""):
        data = "".join(line[5:].strip() for line in resp.text.splitlines()
                       if line.startswith("data:"))
        return json.loads(data) if data else {}
    return resp.json()


def _tool_payload(result: dict) -> dict:
    """A tools/call result wraps the tool's real return as JSON text inside
    ``content[0].text`` (per the MCP spec). Unwrap and parse it.

    ``isError`` first: such a result holds a MESSAGE, not a payload, so it has
    no results key and normalizing it yields []. That is the silent-zero bug in
    its purest form — the remote said "I failed" and the column would say "no
    results". Every remote source runs through here, so the check belongs here
    rather than in each normalizer.
    """
    if result.get("isError"):
        for part in result.get("content") or []:
            if part.get("type") == "text" and part.get("text"):
                raise SourceError(str(part["text"])[:300])
        raise SourceError("המקור החזיר שגיאה")
    if isinstance(result.get("structuredContent"), dict):
        return result["structuredContent"]
    for part in result.get("content") or []:
        if part.get("type") == "text" and part.get("text"):
            try:
                return json.loads(part["text"])
            except (ValueError, TypeError):
                return {"text": part["text"]}
    return {}


def _remote_caller(source: Source, token: str | None, budget_s: float):
    """An async ``call(tool, args) -> payload`` bound to one remote MCP endpoint.

    Returns ``(call, aclose)`` — ONE httpx client is held for the whole source
    run, because a source with a ``run()`` makes several calls and a session
    server would otherwise re-handshake for each.

    Two server flavours are supported, and the difference is not cosmetic:
      * stateless (ours, TAG-IT) — POST tools/call straight in.
      * session (מפתח התקציב) — a bare tools/call is refused with "Missing
        session ID"; it needs initialize → Mcp-Session-Id → notifications/
        initialized first. Declared per source via ``handshake=True``.
    """
    headers = {"Content-Type": "application/json",
               # Streamable-HTTP servers may answer either way; accept both.
               "Accept": "application/json, text/event-stream"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    # A source with a run() fires several calls concurrently. Without this lock
    # each of them would see sid=None and open its OWN session, and the racing
    # initializes leave the server holding sessions the later calls no longer
    # match — which presents as the whole column timing out, not as an error.
    state: dict = {"client": None, "sid": None, "lock": asyncio.Lock()}

    def _client() -> httpx.AsyncClient:
        if state["client"] is None:
            state["client"] = httpx.AsyncClient(
                timeout=httpx.Timeout(budget_s, connect=10.0), follow_redirects=True)
        return state["client"]

    def _headers() -> dict:
        h = dict(headers)
        if state["sid"]:
            h["Mcp-Session-Id"] = state["sid"]
        return h

    async def _handshake() -> None:
        if not source.handshake or state["sid"]:
            return
        async with state["lock"]:
            if state["sid"]:            # another call opened it while we waited
                return
            resp = await _client().post(source.mcp_url, headers=_headers(), json={
                "jsonrpc": "2.0", "id": 0, "method": "initialize",
                "params": {"protocolVersion": "2025-06-18", "capabilities": {},
                           "clientInfo": {"name": "over-deep-search", "version": "1.0"}}})
            if resp.status_code >= 400:
                raise SourceError(f"המקור סירב לפתוח מושב ({resp.status_code})")
            sid = resp.headers.get("mcp-session-id")
            if not sid:
                raise SourceError("המקור לא החזיר מזהה מושב")
            state["sid"] = sid
            # Best-effort: some servers require the notification, none reject it.
            try:
                await _client().post(
                    source.mcp_url, headers=_headers(),
                    json={"jsonrpc": "2.0", "method": "notifications/initialized"})
            except (httpx.TransportError, httpx.TimeoutException):
                pass

    async def call(tool: str, args: dict) -> dict:
        await _handshake()
        payload = {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                   "params": {"name": tool, "arguments": args or {}}}
        start = time.monotonic()
        delay = 1.0
        last: Exception = SourceError("המקור אינו זמין")
        while True:
            try:
                resp = await _client().post(source.mcp_url, headers=_headers(), json=payload)
            except (httpx.TransportError, httpx.TimeoutException) as e:
                last = SourceError(f"המקור אינו זמין: {type(e).__name__}")
            else:
                if resp.status_code == 401:
                    raise SourceError("המקור דחה את טוקן השירות (401)")
                if resp.status_code in _RETRY_STATUS:
                    last = SourceError(f"המקור החזיר {resp.status_code} (מתעורר…)")
                elif resp.status_code >= 400:
                    raise SourceError(f"המקור החזיר {resp.status_code}")
                else:
                    body = _extract_json(resp)
                    if "error" in body:
                        err = body.get("error") or {}
                        msg = str(err.get("message") or "").lower()
                        if err.get("code") in _RETRY_RPC_CODES or "timeout" in msg or "timed out" in msg:
                            last = SourceError("המקור לא הספיק לענות בזמן")
                        else:
                            raise SourceError(str(err.get("message") or err))
                    else:
                        return _tool_payload(body.get("result") or {})
            if time.monotonic() - start + delay >= budget_s:
                break
            await asyncio.sleep(delay)
            delay = min(delay * 1.6, 5.0)
        raise last

    async def aclose() -> None:
        if state["client"] is not None:
            await state["client"].aclose()
            state["client"] = None

    return call, aclose


# ── the fan-out ─────────────────────────────────────────────────────────────

def _apply_operators(source: Source, pq, cards: list, limit: int) -> list:
    """Enforce the operators and give every card a highlighted match snippet.

    Two things happen here, and they are deliberately central rather than
    per-source so the page behaves identically whichever corpus answered.

    FILTERING runs only for sources that could not do it themselves, and only
    when the query actually carries operators — a plain one-word search must be
    left exactly as the backend ranked it. The judgement is made on the text we
    can see (title + snippet), which is the honest limit of the technique: a
    row that matched on a column the card does not display can be dropped. That
    is why it is gated on has_operators, where the user has explicitly asked for
    precision over recall.

    HIGHLIGHTING is applied to everyone. TAG-IT already returns «…» around the
    match, so its cards are left alone; for the rest we build a window around
    the first match and mark it the same way, so the client has one rule.
    """
    from dataclasses import replace

    out = []
    for c in cards:
        if (pq.has_operators and not source.native_operators
                and not dsq.matches(pq, c.title, c.snippet)):
            continue
        if not dsq.already_highlighted(c.snippet):
            # Only ever from the snippet — falling back to the title would
            # produce a "context" line that is just the title again, printed
            # twice on the same card.
            better = dsq.snippet_around(pq, c.snippet)
            title = dsq.mark_all(pq, c.title)
            if better or title != c.title:
                c = replace(c, snippet=better or c.snippet, title=title)
        out.append(c)
        if len(out) >= limit:
            break
    return out


def _timeout_for(source: Source) -> float:
    """This source's ceiling: its own if it declares one, else the global.

    The global is sized for the in-process servers (~1-2s). A remote full-text
    backend is a different animal and says so in its own entry — see
    Source.timeout_s for the measurements that forced this.
    """
    return float(source.timeout_s or settings.deep_search_source_timeout)


def _truthful_total(source: Source, pq, backend_total, cards: list) -> int:
    """How many hits to claim, given who actually applied the operators.

    A source that parsed the operators itself counted the right thing, and its
    total is the whole corpus answer — keep it, or a phrase search would report
    the page size (2 of 234) as if that were all there was.

    A source that could not parse them was asked a LOOSER question than the
    user's, so its count belongs to that looser question. Only what survived
    filtering here is a truthful answer, even though it is bounded by how much
    we fetched — an undercount the page can live with, an overcount it cannot.
    """
    if pq.has_operators and not source.native_operators:
        return len(cards)
    return int(backend_total) if isinstance(backend_total, int) else len(cards)


def _column(source: Source, *, configured: bool = True, error: str | None = None,
            results: list | None = None, total: int | None = None,
            total_unknown: bool = False) -> dict:
    """One column. ``total_unknown`` keeps ``total`` null instead of falling
    back to the page size — the client renders a bare count for null, and a
    count is honest where an invented corpus total would not be."""
    cards = results or []
    if total_unknown:
        resolved = None
    else:
        resolved = total if total is not None else len(cards)
    return {
        "id": source.id, "name": source.name, "color": source.color,
        "attribution": dict(source.attribution), "server": source.server,
        "configured": configured, "error": error,
        "external": source.external,
        "total": resolved,
        "results": [c.as_dict() if isinstance(c, Card) else c for c in cards],
    }


async def _query(request, source: Source, q: str, limit: int, filters: dict) -> dict:
    """Run one source and return its column. Raises — wrapped by run_source."""
    pq = dsq.parse(q)
    # A source that parses operators gets the user's words; one that does not
    # gets a plain anchor it can actually match, and we enforce the operators
    # on the way back. Over-fetch in that case, because post-filtering can only
    # narrow what already came back.
    if source.native_operators:
        send_q, send_limit = dsq.native_query(pq), limit
    else:
        send_q = pq.anchor()
        send_limit = min(limit * 4, 200) if pq.has_operators else limit

    aclose = None
    if source.local:
        call = _local_caller(request, source)
    else:
        call, aclose = _remote_caller(source, resolve_token(source),
                                      _timeout_for(source))
    try:
        if source.run is not None:
            out = await source.run(call, send_q, send_limit, filters)
            cards = [c for c in (out.get("results") or []) if c]
            cards = _apply_operators(source, pq, cards, limit)
            # A source that ran its own calls may know its count is unavailable
            # rather than zero — only it can tell the two apart.
            unknown = bool(out.get("total_unknown")) and not (
                pq.has_operators and not source.native_operators)
            return _column(source, results=cards, total_unknown=unknown,
                           total=_truthful_total(source, pq, out.get("total"), cards))

        payload = await call(source.tool, source.build_args(send_q, send_limit, filters))
        raw = payload.get(source.results_path)
        rows = raw if isinstance(raw, list) else []
        cards = []
        for item in rows:
            if not isinstance(item, dict):
                continue
            try:
                card = source.normalize(item)
            except Exception:  # noqa: BLE001
                # One malformed row must not empty an otherwise fine column.
                logger.debug("deep_search: normalize failed for %s", source.id, exc_info=True)
                continue
            if card and card.title:
                cards.append(card)
        cards = _apply_operators(source, pq, cards, limit)
        return _column(source, results=cards,
                       total=_truthful_total(source, pq, payload.get("total"), cards))
    finally:
        if aclose is not None:
            await aclose()


def _empty_because_it_gave_up(source: Source, column: dict, elapsed: float) -> bool:
    """Was this empty column a real zero, or an upstream timeout in disguise?

    BACKSTOP ONLY, and deliberately last in line. An explicit signal always
    wins: ``isError`` raises in _tool_payload long before this runs, and a
    payload that reports its own ``timed_out`` is believed. This fires only for
    the case nothing explains — a 200, an empty list, and a clock reading past
    the backend's own limit.

    TAG-IT asked for it to be deleted (2026-08-14) on the grounds that it would
    misread slow successes, citing "ועדת הכספים" at 21.1s with 3,720 hits. That
    particular query is safe: the guard requires an EMPTY column and returns
    early on any result at all, so a 3,720-hit answer never reaches the clock.
    Their underlying point stands, though — the certain signals are theirs, not
    ours — hence the ordering above rather than the removal.

    Only asked of a source that declared the cut-off it applies to itself
    (Source.upstream_timeout_s). TAG-IT answered 200-with-zero-rows when its 25s
    statement_timeout tripped, so on the wire a dead query and an honestly empty
    corpus were the same response.

    The clock separates them, and the argument is the declared cut-off rather
    than any reasoning about cost: past its own limit the backend CANNOT have
    finished, so an empty answer that took longer than that did not search the
    corpus and come back with nothing — it was stopped. Measured proof on the
    מבקר scope, 2026-08-14: "מכרז" → 2,103 hits in 1.3s, "ביטחון" → 0 hits in
    26.1s, and the phrase "תקציב הביטחון" → 112 hits while the same two words
    unquoted → 0.

    (An earlier version of this argued that a zero is the cheapest query there
    is — true of an index-backed search, where nothing matches so no candidate
    is ever loaded, but backwards under a sequential scan, where finding nothing
    means having read everything. The cut-off argument holds either way, which
    is why it is the one used.)

    The margin is generous (80%) because the wrong direction here is the costly
    one: calling a real zero a timeout invites someone to re-run a query that
    will never return anything, while calling a timeout a zero tells them the
    documents do not exist.
    """
    if not source.upstream_timeout_s or column.get("results"):
        return False
    return elapsed >= 0.8 * float(source.upstream_timeout_s)


async def run_source(request, source: Source, q: str, limit: int,
                     filters: dict | None = None) -> dict:
    """One source's column. NEVER raises — every failure becomes ``error``."""
    if not is_configured(source):
        return _column(source, configured=False,
                       error=None if source.local else "המקור אינו מוגדר בשרת")
    started = time.monotonic()
    try:
        column = await asyncio.wait_for(
            _query(request, source, q, limit, filters or {}),
            timeout=_timeout_for(source),
        )
        elapsed = time.monotonic() - started
        if _empty_because_it_gave_up(source, column, elapsed):
            logger.info("deep_search: %s returned 0 rows after %.1fs — reporting "
                        "an unfinished search, not an empty corpus",
                        source.id, elapsed)
            return _column(source, error="החיפוש במקור לא הושלם — נסו לצמצם "
                                         "את השאילתה או להוסיף טווח תאריכים")
        return column
    except asyncio.TimeoutError:
        return _column(source, error="המקור לא הספיק לענות בזמן")
    except SourceError as e:
        return _column(source, error=str(e))
    except ValueError as e:
        # The MCP tools raise ValueError with a deliberate, user-facing Hebrew
        # message ("מראה נתוני הכנסת אינו מוגדר בשרת זה"). Showing that beats
        # showing the exception class name.
        logger.info("deep_search: source %s rejected the query: %s", source.id, e)
        return _column(source, error=str(e)[:300] or "המקור דחה את השאילתה")
    except Exception as e:  # noqa: BLE001
        logger.warning("deep_search: source %s failed", source.id, exc_info=True)
        return _column(source, error=f"שגיאה בשליפה מהמקור ({type(e).__name__})")


async def fan_out(request, sources: list[Source], q: str, limit: int,
                  filters: dict | None = None, *,
                  by_source: dict[str, dict] | None = None) -> list[dict]:
    """Every requested source, concurrently, in registry order.

    The page normally asks for ONE source per request (so each column paints as
    soon as it lands), but the endpoint accepts any subset — hence the
    semaphore, which keeps a "search everything in one call" from opening seven
    append-DB queries at once.

    ``by_source`` carries validated per-source filters
    (deep_search_filters.resolve); when given it replaces the flat ``filters``
    dict, so a filter id that means different things on two sources reaches
    each with its own value.
    """
    sem = asyncio.Semaphore(4)

    async def one(s: Source) -> dict:
        f = by_source.get(s.id, {}) if by_source is not None else filters
        async with sem:
            return await run_source(request, s, q, limit, f)

    settled = await asyncio.gather(*(one(s) for s in sources), return_exceptions=True)
    out: list[dict] = []
    for s, r in zip(sources, settled):
        if isinstance(r, BaseException):
            # run_source is not supposed to raise; if it ever does, the column
            # still has to render.
            logger.error("deep_search: run_source raised for %s", s.id, exc_info=r)
            out.append(_column(s, error=f"שגיאה בלתי צפויה ({type(r).__name__})"))
        else:
            out.append(r)
    return out
