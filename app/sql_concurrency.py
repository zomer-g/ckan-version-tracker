"""How many free-SQL queries one client may have RUNNING at once.

The per-minute limit (``@limiter.limit``) counts requests, not load: a client
can send its whole minute's allowance in one second, and each statement may
run up to the statement timeout, so a burst of N requests is N heavy queries
on the database together. This gate caps that per client IP. A request over
the cap waits in a short queue for a slot rather than being refused outright,
so a browser that fires a few queries together is slowed, not failed; only a
client that keeps the queue full, or waits too long, gets a 429.

State is in process memory: OVER runs as a single uvicorn process (launch.sh,
no --workers), the same assumption slowapi's in-memory storage already makes.
Keyed by ``sql_client_key``: the real client IP (as the rate limiter uses),
except for a trusted proxy (SQL_PROXY_TOKEN), whose visitors all arrive from
one address — there the key is the visitor id the proxy sends in
``X-Over-Client``, so each visitor gets their own allowance and slots.
"""
from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass

from fastapi import HTTPException, Request

from app.auth.sql_access import proxy_token_matches
from app.client_ip import client_ip_key

# The per-minute allowance of each free-SQL endpoint (was 20/minute). Safe to
# raise because the running-query cap below, not the count, bounds the load.
SQL_RATE = "120/minute"
MAX_RUNNING_PER_IP = 4
MAX_WAITING_PER_IP = 16
WAIT_SECONDS = 20.0
RETRY_AFTER_SECONDS = 5


@dataclass
class _Slot:
    running: int = MAX_RUNNING_PER_IP
    sem: asyncio.Semaphore = None  # type: ignore[assignment]
    users: int = 0  # running + waiting; the entry is dropped when it reaches 0

    def __post_init__(self):
        if self.sem is None:
            self.sem = asyncio.Semaphore(self.running)


_slots: dict[str, _Slot] = {}

_CLIENT_ID = re.compile(r"^[A-Za-z0-9_-]{8,64}$")


def sql_client_key(request: Request) -> str:
    """Who a free-SQL request counts against: its IP, or — for a request
    carrying SQL_PROXY_TOKEN — the visitor id the proxy forwards. A proxy
    request without a valid id counts against one shared proxy bucket.

    A request with a personal API key (verified by app/api_key_middleware.py)
    counts against the KEY (``k:<tier>:<id>``): the per-minute limit is then
    scaled by the key's tier (app/rate_limit.TieredLimiter) and the key has
    its own running-query slots (``_running_for``)."""
    principal = getattr(request.state, "api_key", None)
    if principal is not None:
        return principal.rate_key
    auth = request.headers.get("authorization") or ""
    token = auth[7:] if auth[:7].lower() == "bearer " else None
    if token and proxy_token_matches(token):
        cid = request.headers.get("x-over-client") or ""
        return f"proxy:{cid}" if _CLIENT_ID.match(cid) else "proxy"
    return client_ip_key(request)


def _busy(detail: str) -> HTTPException:
    return HTTPException(status_code=429, detail=detail,
                         headers={"Retry-After": str(RETRY_AFTER_SECONDS)})


def _running_for(client_key: str) -> int:
    """Running-query slots for a client key: an API key's tier decides
    (``k:<tier>:<id>``); everyone else gets MAX_RUNNING_PER_IP."""
    if client_key.startswith("k:"):
        from app.services.api_keys import sql_running
        return sql_running(client_key.split(":", 2)[1], MAX_RUNNING_PER_IP)
    return MAX_RUNNING_PER_IP


async def sql_slot(request: Request):
    """FastAPI dependency: hold one of the client's running-query slots for
    the duration of the endpoint."""
    ip = sql_client_key(request)
    slot = _slots.get(ip)
    if slot is None:
        slot = _slots[ip] = _Slot(running=_running_for(ip))
    who = "ממפתח ה-API שלכם" if ip.startswith("k:") else "מכתובת ה-IP שלכם"
    if slot.users >= slot.running + MAX_WAITING_PER_IP:
        raise _busy(f"יותר מדי שאילתות SQL ממתינות {who} (עד {slot.running} "
                    f"רצות במקביל). המתינו שהקודמות יסתיימו ונסו שוב.")
    slot.users += 1
    try:
        try:
            await asyncio.wait_for(slot.sem.acquire(), WAIT_SECONDS)
        except TimeoutError:
            raise _busy(f"כבר רצות {slot.running} שאילתות SQL {who}, "
                        f"ולא התפנה מקום תוך {int(WAIT_SECONDS)} שניות. נסו שוב בעוד כמה שניות.") from None
        try:
            yield
        finally:
            slot.sem.release()
    finally:
        slot.users -= 1
        if slot.users == 0 and _slots.get(ip) is slot:
            del _slots[ip]
