"""Give autovacuum back the counters a crash took away.

Postgres keeps its per-table activity counters (live and dead tuples, changes
since the last analyze) in memory and writes them out only on a clean shutdown.
After a crash, or a host that stopped answering (2026-12-19), it starts with
every counter at zero. The planner's statistics survive (they are in
pg_statistic), but autovacuum decides what to visit from those counters, so a
table that was already full of dead rows looks clean until it gathers another
threshold's worth of changes. Measured on 2026-12-20: n_live_tup = 0 on
over_re_parcels (1.1M rows), the deals register (3.2M) and tracked_datasets,
and no autovacuum on any of them since the restart.

``ANALYZE`` refills n_live_tup / n_dead_tup from a sample, which is all
autovacuum needs to take over again. Only tables that lost their counters AND
were read since the restart: a crash also zeroed the 2,000-odd archive tables
nobody queries, and sampling all of them would itself be the disk storm this
exists to avoid.
"""
from __future__ import annotations

import asyncio
import logging
import time

logger = logging.getLogger(__name__)

#: Tables at least this large (estimated rows) are worth repairing; below it a
#: table fits in a few pages and autovacuum's thresholds are reached anyway.
MIN_ROWS = 10_000
#: At most this many tables a run, most-read first, and stop after this long.
#: Measured 2026-12-20: 411 read tables had lost their counters (30 GB); the
#: few dozen most read are where autovacuum matters, and ANALYZE reads up to
#: 30k pages of each, so the rest are left to gather counters on their own.
MAX_TABLES = 60
BUDGET_S = 15 * 60
#: Pause between tables, so this never competes with requests for long.
PAUSE_S = 1.0

_CANDIDATES_SQL = f"""
    SELECT s.schemaname, s.relname
    FROM pg_stat_all_tables s
    JOIN pg_class c ON c.oid = s.relid
    WHERE s.schemaname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
      AND c.relkind = 'r'
      AND c.reltuples >= {MIN_ROWS}
      AND s.n_live_tup = 0 AND s.n_dead_tup = 0
      AND s.last_analyze IS NULL AND s.last_autoanalyze IS NULL
      AND coalesce(s.seq_scan, 0) + coalesce(s.idx_scan, 0) > 0
    ORDER BY coalesce(s.seq_tup_read, 0) + coalesce(s.idx_tup_fetch, 0) DESC
    LIMIT {MAX_TABLES}
"""


def _qi(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


async def run() -> dict:
    """ANALYZE the read tables whose counters a crash reset. Never raises."""
    from app.services import append_store
    started = time.monotonic()
    done, failed = 0, 0
    try:
        pool = await append_store.get_pool()
        async with pool.acquire() as conn:
            rows = await conn.fetch(_CANDIDATES_SQL)
        for r in rows:
            if time.monotonic() - started > BUDGET_S:
                break
            name = f"{_qi(r['schemaname'])}.{_qi(r['relname'])}"
            try:
                async with pool.acquire() as conn:
                    # A table this role does not own is skipped by Postgres
                    # with a WARNING, not an error.
                    await conn.execute(f"ANALYZE {name}", timeout=300)
                done += 1
            except Exception as e:  # noqa: BLE001 — one table, not the run
                failed += 1
                logger.info("stats_recovery: ANALYZE %s failed: %s", name, e)
            await asyncio.sleep(PAUSE_S)
        out = {"candidates": len(rows), "analyzed": done, "failed": failed,
               "seconds": round(time.monotonic() - started)}
    except Exception as e:  # noqa: BLE001
        logger.warning("stats_recovery: skipped: %s", e)
        return {"error": str(e)}
    if rows:
        logger.info("stats_recovery: %s", out)
    return out
