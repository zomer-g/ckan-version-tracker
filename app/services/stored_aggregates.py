"""Keep the last result of an expensive aggregate across restarts.

A process-local cache starts empty, so after every deploy the first visitor ran
the whole-table read again, at the moment the database is busiest. One small row
per value in the app database (``app.stored_aggregates``) lets a new process
answer with what the previous one computed.

Both calls are best-effort and bounded in time: a failure means "nothing
stored", never an error for the caller.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone

from fastapi.encoders import jsonable_encoder

from app.config import settings
from app.services import append_store

logger = logging.getLogger(__name__)

_DB_WAIT_S = 5.0


async def load(key: str) -> tuple[object, object] | None:
    """``(value, mark)`` as last saved under ``key``, or None."""
    if not append_store.is_configured():
        return None  # no archive here, so nothing was ever computed

    async def read():
        from app.database import async_session
        from app.models.stored_aggregate import StoredAggregate

        async with async_session() as db:
            row = await db.get(StoredAggregate, key)
            return None if row is None else (row.value, row.mark)

    try:
        return await asyncio.wait_for(read(), _DB_WAIT_S)
    except Exception:  # noqa: BLE001 — computed as if nothing was stored
        logger.warning("stored aggregate %s: not readable", key, exc_info=True)
        return None


async def save(key: str, value, mark) -> None:
    """Only on the instance that may write (settings.writers_enabled)."""
    if not append_store.is_configured() or not settings.writers_enabled:
        return

    async def write():
        from app.database import async_session
        from app.models.stored_aggregate import StoredAggregate

        async with async_session() as db:
            await db.merge(StoredAggregate(
                key=key, value=jsonable_encoder(value), mark=jsonable_encoder(mark),
                computed_at=datetime.now(timezone.utc)))
            await db.commit()

    try:
        await asyncio.wait_for(write(), _DB_WAIT_S)
    except Exception:  # noqa: BLE001 — the next process computes it again
        logger.warning("stored aggregate %s: not saved", key, exc_info=True)
