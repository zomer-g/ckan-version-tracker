"""The heavy boot warm-ups, run late and one at a time.

They used to start together, the moment the app booted (app/main.py lifespan):
the map-layer list (the whole /api/tables catalog), the crime index, the union
and current views, the subdivided analysis copies, the /registers list, the
cold-table list. That is exactly when the old container still holds its
connections (a deploy runs both for ~15 s), the GOVSCRAPER workers reconnect,
the overdue polls fire and the first visitors arrive. Together they took the
archive pool, and the requests and warm-ups waiting on it held APP pool
connections meanwhile, until the APP pool ran out ("QueuePool limit of size 5
overflow 5 reached") and the site answered 500 for a while after each deploy.

Here they wait ``delay_s`` and then run in order, each on its own: one that
fails is logged and the next one runs. They are not cut off on a timer (a
build cancelled half way is worse than a late one), so put the long ones last. A
request that needs one of these caches before then builds it itself, as it
always could.
"""
from __future__ import annotations

import asyncio
import logging
from typing import Awaitable, Callable, Iterable

logger = logging.getLogger(__name__)

Step = tuple[str, Callable[[], Awaitable[object]]]


async def run_staggered(steps: Iterable[Step], *, delay_s: float) -> list[str]:
    """Run each step's coroutine, one after another, after ``delay_s``.

    Steps are zero-argument callables, so no coroutine is created (and left
    unawaited at shutdown) before its turn. Returns the names that finished
    without an error. Never raises, except CancelledError at shutdown."""
    if delay_s > 0:
        await asyncio.sleep(delay_s)
    done = []
    for name, make in steps:
        try:
            await make()
            done.append(name)
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 — one warm-up must not stop the rest
            logger.warning("boot warm-up %s failed", name, exc_info=True)
    return done
