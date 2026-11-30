"""API access log: classify a request, buffer the row, write rows in batches.

The middleware (app/api_access_log_middleware.py) calls :func:`enqueue` once a
response has finished. Nothing here touches the database on the request path:
rows go into an in-memory buffer that a background task writes every few
seconds in one INSERT. If the database is down the batch is dropped with a
warning, because this is observability and must never slow or fail a request.

Who, how and what are read from the request itself:
  * who  — ``request.state.api_actor`` when a handler stamped it (the MCP
           authenticate() does), else a cheap look at the bearer / connector key.
  * how  — the channel (our own site, MCP, a script, a browser elsewhere, a bot)
           and the client family, from Sec-Fetch-Site and the User-Agent.
  * what — the route template and the id the route was called with.

Secrets are never stored: not the Authorization header, not a key, and the
query string loses every parameter whose name looks like a credential.
"""
from __future__ import annotations

import asyncio
import hmac
import logging
import re
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qsl, urlencode, urlsplit

from app.config import settings

logger = logging.getLogger(__name__)

FLUSH_SECONDS = 5.0
MAX_BUFFER = 10_000       # rows held if the database is unreachable; oldest dropped first
MAX_BATCH = 2_000

# ── which requests are logged ────────────────────────────────────────────────

# Internal traffic that would drown everything else: the worker fleet polls
# constantly, and the admin panel is the site owner. Only their SUCCESSFUL
# calls are skipped: a 401/403/404 on them is a probe worth seeing (the
# middleware decides once the status is known, via skip_success()).
_QUIET_PREFIXES = ("/api/worker/", "/api/admin/", "/api/health")
_QUIET_EXACT = ("/api/worker", "/api/admin")

# The MCP servers, by their route prefixes (app/mcp/*_routes.py). An exact list,
# so an arbitrary "/whatever/mcp" path is not logged as MCP traffic.
MCP_PREFIXES = ("/mcp", "/cbs/mcp", "/knesset/mcp", "/ocal/mcp", "/ocoi/mcp", "/odata/mcp",
                "/elections/mcp", "/prices/mcp", "/data/mcp", "/nadlan/mcp", "/deals/mcp",
                "/questions/mcp")


def should_log(method: str, path: str) -> bool:
    if method == "OPTIONS":
        return False
    return path.startswith("/api/") or is_mcp_path(path)


def skip_success(path: str, status: int) -> bool:
    """Worker/admin calls are recorded only when they failed."""
    return status < 400 and (path.startswith(_QUIET_PREFIXES) or path in _QUIET_EXACT)


# Timers in our own pages, not someone using the site: every open tab asks for
# these on its own (tabs loaded before a deploy keep the old, chattier timer
# until reloaded). They were ~50% of all logged calls, and drowned the "site"
# channel. Only the site's own successful calls are skipped; a script polling
# the public status endpoint is still recorded.
_SITE_POLL_RE = re.compile(r"^/api/datasets/pending-count$|^/api/v1/datasets/[^/]+/status$")


def skip_site_poll(path: str, status: int, channel: str) -> bool:
    return channel == "site" and status < 400 and bool(_SITE_POLL_RE.match(path))


def is_mcp_path(path: str) -> bool:
    return any(path == p or path.startswith(p + "/") for p in MCP_PREFIXES)


def area_of(path: str) -> str:
    """'/api/v1/datasets/x' -> 'v1'; '/deals/mcp' -> 'mcp:deals'; '/mcp' -> 'mcp:over'."""
    if is_mcp_path(path) and not path.startswith("/api/"):
        head = path.split("/mcp", 1)[0].strip("/")
        return f"mcp:{(head.rsplit('/', 1)[-1] or 'over')}"[:60]
    parts = path.split("/")
    return (parts[2] if len(parts) > 2 and parts[2] else "api")[:60]


# ── how: channel + client family ─────────────────────────────────────────────

_BOT_RE = re.compile(r"bot\b|crawler|spider|slurp|facebookexternalhit|embedly|preview", re.I)

# Ordered: the first match names the client. AI agents first, since their UAs
# often also carry "Mozilla" or a library name.
_CLIENTS: tuple[tuple[str, str], ...] = (
    (r"Claude-User|Claude-SearchBot|ClaudeBot|anthropic", "Claude"),
    (r"ChatGPT|OAI-SearchBot|GPTBot|openai", "ChatGPT/OpenAI"),
    (r"PerplexityBot|Perplexity", "Perplexity"),
    (r"Google-Apps-Script", "Google Apps Script"),
    (r"Googlebot|Google-InspectionTool|GoogleOther", "Googlebot"),
    (r"bingbot", "Bingbot"),
    (r"^curl/", "curl"),
    (r"^Wget", "wget"),
    (r"python-requests", "python-requests"),
    (r"python-httpx", "python-httpx"),
    (r"aiohttp", "aiohttp"),
    (r"Python-urllib", "python-urllib"),
    (r"^python|pandas", "python"),
    (r"axios", "axios"),
    (r"node-fetch|undici|^node|Node\.js", "node"),
    (r"Go-http-client", "go"),
    (r"okhttp|^Java", "java"),
    (r"PostmanRuntime", "postman"),
    (r"insomnia", "insomnia"),
    (r"libcurl|httr|^R ", "R"),
    (r"WindowsPowerShell|PowerShell", "powershell"),
    (r"Excel|Microsoft Office|PowerBI|Power Query", "Excel/PowerBI"),
    (r"QGIS", "QGIS"),
    (r"Edg/", "Edge"),
    (r"OPR/|Opera", "Opera"),
    (r"Firefox/", "Firefox"),
    (r"Chrome/|CriOS/", "Chrome"),
    (r"Safari/", "Safari"),
)
_CLIENTS_RE = tuple((re.compile(p, re.I), name) for p, name in _CLIENTS)
_SCRIPT_CLIENTS = frozenset({
    "curl", "wget", "python-requests", "python-httpx", "aiohttp", "python-urllib", "python",
    "axios", "node", "go", "java", "postman", "insomnia", "R", "powershell",
    "Excel/PowerBI", "QGIS",
})
_BOT_CLIENTS = frozenset({"Googlebot", "Bingbot", "Perplexity"})


def client_family(ua: str) -> str | None:
    ua = (ua or "").strip()
    if not ua:
        return None
    for rx, name in _CLIENTS_RE:
        if rx.search(ua):
            return name
    return ua.split("/", 1)[0].split(" ", 1)[0][:60] or None


def _host(url: str | None) -> str | None:
    if not url:
        return None
    try:
        return (urlsplit(url).hostname or None) and urlsplit(url).hostname[:200]
    except ValueError:
        return None


def _is_own_host(host: str | None) -> bool:
    if not host:
        return False
    return host == "over.org.il" or host.endswith(".over.org.il") or host in ("localhost", "127.0.0.1")


def channel_of(area: str, headers, client: str | None) -> str:
    """site | mcp | apps_script | bot | script | browser | other."""
    if area.startswith("mcp:"):
        return "mcp"
    fetch_site = (headers.get("sec-fetch-site") or "").lower()
    origin_host = _host(headers.get("origin")) or _host(headers.get("referer"))
    if fetch_site == "same-origin" or (fetch_site in ("", "same-site") and _is_own_host(origin_host)):
        return "site"
    ua = headers.get("user-agent") or ""
    if client == "Google Apps Script":
        return "apps_script"
    if client in ("Claude", "ChatGPT/OpenAI"):
        return "bot" if _BOT_RE.search(ua) else "script"
    if client in _BOT_CLIENTS or _BOT_RE.search(ua):
        return "bot"
    if client in _SCRIPT_CLIENTS or not ua:
        return "script"
    if ua.startswith("Mozilla"):
        return "browser"
    return "other"


# ── who ──────────────────────────────────────────────────────────────────────

def stamp_actor(request, kind: str, actor_id: str | None = None, label: str | None = None) -> None:
    """Called by a handler that knows who is asking (e.g. MCP authenticate())."""
    try:
        request.state.api_actor = (kind, actor_id, label)
    except Exception:  # noqa: BLE001 — never let attribution break a request
        pass


def resolve_actor(state: dict, headers, path: str, ip: str) -> tuple[str, str | None, str | None]:
    """(kind, id, label). Never returns or stores a token."""
    stamped = (state or {}).get("api_actor")
    if stamped:
        kind, aid, label = stamped
        return kind, (str(aid)[:100] if aid else None), (label[:200] if label else None)

    auth = headers.get("authorization") or ""
    if auth.lower().startswith("bearer "):
        token = auth[7:].strip()
        svc = settings.sql_service_token or ""
        if svc and token and hmac.compare_digest(token.encode(), svc.encode()):
            return "sql_service", None, "sql-service"
        from app.auth.security import decode_access_token
        uid = decode_access_token(token) if token else None
        if uid:
            return "user", str(uid)[:100], None
        return "bearer_invalid", None, None

    if path.startswith("/api/connector"):
        key = (getattr(settings, "connector_api_key", "") or "").strip()
        supplied = (headers.get("x-connector-key") or "").strip()
        if key and supplied and hmac.compare_digest(supplied.encode(), key.encode()):
            return "connector", None, "connector-key"
        try:
            from app.services import google_ips
            if key and google_ips.is_google_ip(ip):
                return "connector", None, "google-ip"
        except Exception:  # noqa: BLE001
            pass
    return "anonymous", None, None


# ── what ─────────────────────────────────────────────────────────────────────

# Whole names only: "keyword" and "settlement_code" are search terms worth
# keeping; "api_key", "sso_token" and an OAuth "code"/"state" are not.
_SECRET_PARAM = re.compile(
    r"^(?:.*[_-])?(?:token|secret|password|passwd|pwd|pass|api_?key|apikey|key|sig|signature|jwt"
    r"|auth|bearer|session|sid|otp|nonce|credential|credentials|auth_code|login_code)$"
    r"|^(?:code|state|code_verifier|authorization)$|^x-amz-", re.I)
_TARGET_KEYS = ("dataset_id", "dataset", "table", "table_name", "name", "ckan_id", "id", "slug")


def scrub_query(qs: str) -> str | None:
    if not qs:
        return None
    try:
        pairs = parse_qsl(qs, keep_blank_values=True)
    except ValueError:
        return None
    clean = [(k, "***" if _SECRET_PARAM.search(k) else v) for k, v in pairs]
    return urlencode(clean)[:500] or None


def target_of(path_params: dict | None) -> str | None:
    if not path_params:
        return None
    for k in _TARGET_KEYS:
        if path_params.get(k):
            return str(path_params[k])[:200]
    k, v = next(iter(path_params.items()))
    return f"{k}={v}"[:200] if v else None


# ── buffer + writer ──────────────────────────────────────────────────────────

_buffer: deque = deque(maxlen=MAX_BUFFER)
_flusher: asyncio.Task | None = None
_last_warn = 0.0


def enabled() -> bool:
    return bool(settings.api_access_log_enabled) and not settings.maintenance_mode


# Per-IP cap on DETAILED rows per minute, so a flood (a 404 scan, a sweep over
# ids) cannot fill the table with one row per call. Past the cap nothing is
# lost: the IP's further calls that minute are folded into one row per
# (route, status, method, channel, client, actor) whose ``hits`` says how many
# calls it stands for, written once the minute is over. Every reader sums
# ``hits``, so totals, errors and per-route counts stay exact.
#
# (Until 26.11 the overflow became ONE "(suppressed)" row with status 0 and no
# route, so a flood's errors vanished from the error and per-route counts: on
# 25.11 the admin page showed 46,231 nadlan errors of the 54,317 served.)
PER_IP_PER_MINUTE = 300
_ip_minute: dict[str, list] = {}   # ip -> [minute, count]
_overflow: dict[tuple, dict] = {}  # (minute, ip, group...) -> aggregate row
_GROUP_KEYS = ("method", "route", "status", "area", "channel", "client",
               "actor_kind", "actor_id")
MAX_OVERFLOW_GROUPS = 50_000
_last_drop_report = 0.0
_dropped = 0                       # rows lost (buffer full / overflow full / DB down)


def _minute_now() -> int:
    return int(time.time() // 60)


def _admit(row: dict) -> bool:
    """True: buffer ``row`` as its own row. False: it was folded into an aggregate."""
    global _dropped
    ip = row.get("ip") or "?"
    minute = _minute_now()
    slot = _ip_minute.get(ip)
    if slot is None or slot[0] != minute:
        if len(_ip_minute) > 20_000:
            _ip_minute.clear()
        _ip_minute[ip] = [minute, 1]
        return True
    slot[1] += 1
    if slot[1] <= PER_IP_PER_MINUTE:
        return True
    # An unmatched path (a scan) has no route: group it under one name so a
    # scanner's random paths cannot make one group each.
    key = (minute, ip) + tuple(row.get(k) for k in _GROUP_KEYS)
    agg = _overflow.get(key)
    if agg is None:
        if len(_overflow) >= MAX_OVERFLOW_GROUPS:
            _dropped += 1
            return False
        agg = _overflow[key] = {
            **row, "ts": datetime.fromtimestamp(minute * 60 + 59, timezone.utc),
            "path": row.get("route") or "(unmatched)", "query": None, "target": None,
            "hits": 0, "bytes_out": 0, "duration_ms": 0, "_ms_total": 0,
        }
    agg["hits"] += 1
    agg["bytes_out"] += int(row.get("bytes_out") or 0)
    agg["_ms_total"] += int(row.get("duration_ms") or 0)
    return False


def _drain_overflow(before_minute: int | None = None) -> int:
    """Move finished minutes' aggregates into the write buffer (all of them
    when ``before_minute`` is None, e.g. at shutdown)."""
    done = [k for k in _overflow if before_minute is None or k[0] < before_minute]
    for k in done:
        agg = _overflow.pop(k)
        ms_total = agg.pop("_ms_total", 0)
        agg["duration_ms"] = int(ms_total / agg["hits"]) if agg["hits"] else 0
        _append(agg)
    return len(done)


def _append(row: dict) -> None:
    global _dropped
    if len(_buffer) >= MAX_BUFFER:
        _dropped += 1          # the deque drops the oldest row to make room
    _buffer.append(row)


def enqueue(row: dict) -> None:
    global _flusher
    if not enabled():
        return
    row.setdefault("hits", 1)
    if not _admit(row):
        return
    _append(row)
    if _flusher is None or _flusher.done():
        try:
            _flusher = asyncio.get_running_loop().create_task(_flush_loop())
        except RuntimeError:
            pass  # no loop (sync context); the next request starts it


async def _flush_loop() -> None:
    while True:
        await asyncio.sleep(FLUSH_SECONDS)
        await flush()


MAX_ATTEMPTS = 3   # a batch the database refused is retried on the next flushes


async def flush(final: bool = False) -> int:
    """Write everything buffered (and every finished minute's aggregates; all
    of them when ``final``). Returns rows written."""
    global _last_warn, _dropped, _last_drop_report
    _drain_overflow(None if final else _minute_now())
    written = 0
    while _buffer:
        batch = []
        while _buffer and len(batch) < MAX_BATCH:
            batch.append(_buffer.popleft())
        try:
            from sqlalchemy import insert

            from app.database import async_session
            from app.models.api_access_log import ApiAccessLog
            rows = [{k: v for k, v in r.items() if not k.startswith("_")} for r in batch]
            async with async_session() as s:
                await s.execute(insert(ApiAccessLog), rows)
                await s.commit()
            written += len(batch)
        except Exception as e:  # noqa: BLE001
            # Put the batch back (oldest first) for the next flush, unless it
            # has already failed MAX_ATTEMPTS times — then it is dropped, so
            # one bad batch cannot block the log forever.
            lost = 0
            for r in reversed(batch):
                r["_attempts"] = r.get("_attempts", 0) + 1
                if r["_attempts"] < MAX_ATTEMPTS and len(_buffer) < MAX_BUFFER:
                    _buffer.appendleft(r)
                else:
                    lost += 1
            _dropped += lost
            now = time.monotonic()
            if now - _last_warn > 60:
                _last_warn = now
                # The exception's text is NOT logged: SQLAlchemy puts the bound
                # parameters (IPs, user agents, emails) into it, and platform
                # logs are not where those may go.
                logger.warning("API access log: write failed for %d rows, %d dropped (%s)",
                               len(batch), lost, type(e).__name__)
            break
    if _dropped and time.monotonic() - _last_drop_report > 60:
        _last_drop_report = time.monotonic()
        logger.warning("API access log: %d rows were lost since the last report", _dropped)
        _dropped = 0
    return written


async def purge_old() -> int:
    """Delete rows past the retention. Run daily by the scheduler."""
    days = int(settings.api_access_log_retention_days or 0)
    if days <= 0:
        return 0
    from sqlalchemy import delete

    from app.database import async_session
    from app.models.api_access_log import ApiAccessLog
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)
    from sqlalchemy import update
    query_cutoff = datetime.now(timezone.utc) - timedelta(
        days=min(days, int(settings.api_access_log_query_retention_days or days)))
    async with async_session() as s:
        res = await s.execute(delete(ApiAccessLog).where(ApiAccessLog.ts < cutoff))
        # What people searched for, next to their IP, is kept for less time
        # than the rest of the row.
        await s.execute(update(ApiAccessLog)
                        .where(ApiAccessLog.ts < query_cutoff, ApiAccessLog.query.is_not(None))
                        .values(query=None))
        await s.commit()
    n = res.rowcount or 0
    if n:
        logger.info("API access log: purged %d rows older than %d days", n, days)
    await pseudonymize_old_ips()
    return n


PSEUDONYM_PREFIX = "h:"


def ip_pseudonym(ip: str) -> str:
    """A stable stand-in for ``ip``: HMAC-SHA256 under the site secret, so the
    same address maps to the same value (the admin tab's per-IP counts keep
    working) but cannot be turned back into it by hashing the address space."""
    import hashlib
    import hmac

    digest = hmac.new(settings.get_jwt_secret().encode(), ip.encode(), hashlib.sha256)
    return PSEUDONYM_PREFIX + digest.hexdigest()[:32]


async def pseudonymize_old_ips(batch: int = 2000) -> int:
    """Replace the client IP of rows older than ``api_access_log_ip_retention_days``
    with :func:`ip_pseudonym`. Returns how many distinct addresses were replaced.

    An address is needed while it can still be acted on (an abuse report, a
    block). After that a whole row's worth of what one address did, kept for
    180 days, is more than the site needs to hold.
    """
    days = int(getattr(settings, "api_access_log_ip_retention_days", 0) or 0)
    if days <= 0:
        return 0
    from sqlalchemy import text

    from app.database import async_session
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)
    done = 0
    async with async_session() as s:
        while True:
            ips = [r[0] for r in (await s.execute(text(
                "SELECT DISTINCT ip FROM api_access_log WHERE ts < :cutoff "
                "AND ip IS NOT NULL AND ip NOT LIKE 'h:%' LIMIT :n"),
                {"cutoff": cutoff, "n": batch})).all()]
            if not ips:
                break
            for ip in ips:
                await s.execute(text(
                    "UPDATE api_access_log SET ip = :p WHERE ip = :ip AND ts < :cutoff"),
                    {"p": ip_pseudonym(ip), "ip": ip, "cutoff": cutoff})
            await s.commit()
            done += len(ips)
            if len(ips) < batch:
                break
    if done:
        logger.info("API access log: pseudonymized %d addresses older than %d days", done, days)
    return done
