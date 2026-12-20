"""Where the database's reads go, measured continuously (docs/db-hot-set-plan.md, stage 0).

Postgres counts, per table and per statement, how many 8 KB blocks it found in
its buffer cache and how many it had to fetch from below (the OS page cache or
the disk). Those counters only ever grow, and they restart from zero when
Postgres does, so a single reading says nothing about "today". This module
takes an hourly snapshot of them into ``app.db_io_snapshots`` and reports the
difference between two snapshots: which tables and which statements read the
most in the last day or week, and how the cache-hit ratio moved.

It exists because, until it, finding the cause of a slow site meant a manual
investigation: the public console blocks ``pg_stat_statements`` by design
(append_store's denylist) and the platform's health view shows five truncated
statements. Here the app role reads them itself and only admins see the result.

Read-only towards the data: every query here reads ``pg_stat*`` / ``pg_class``
views, never a table's rows. ``column_sizes`` reads stored sizes, which
``pg_column_size`` takes from the TOAST pointer without fetching the value, except
the per-key breakdown of ``scraper_config``, which reads it (an admin's click).
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

from sqlalchemy import text

logger = logging.getLogger(__name__)

BLOCK = 8192
TABLE = "app.db_io_snapshots"
#: How many tables and statements a snapshot keeps: the most read so far. The
#: tail beyond them is, by construction, small next to what is kept.
TOP_TABLES = 300
TOP_STATEMENTS = 100
QUERY_CHARS = 600
#: Hourly snapshots are kept this long; after it, the first of each UTC day.
HOURLY_DAYS = 7
KEEP_DAYS = 120

# Thresholds for the health check (health_checks.check_db_io).
HIT_WARN_PCT = 97.0
HIT_FAIL_PCT = 93.0
READ_WARN_GB_DAY = 200.0
STATEMENT_WARN_GB_DAY = 10.0

_TOTALS_SQL = """
    SELECT now() AS taken_at, pg_postmaster_start_time() AS pg_start,
           d.blks_read, d.blks_hit, d.tup_returned, d.tup_fetched,
           d.temp_files, d.temp_bytes, d.xact_commit, d.deadlocks,
           pg_database_size(current_database()) AS db_bytes,
           current_setting('shared_buffers') AS shared_buffers
    FROM pg_stat_database d WHERE d.datname = current_database()
"""

# relpages, not pg_total_relation_size(): the latter stats every file of every
# relation, and over 4,000 tables that alone outlives a 10 s timeout.
_TABLES_SQL = f"""
    SELECT s.schemaname AS schema, s.relname AS rel,
           coalesce(s.seq_scan, 0) AS seq_scan, coalesce(s.seq_tup_read, 0) AS seq_tup_read,
           coalesce(s.idx_scan, 0) AS idx_scan,
           coalesce(s.n_live_tup, 0) AS n_live_tup, coalesce(s.n_dead_tup, 0) AS n_dead_tup,
           coalesce(io.heap_blks_read, 0) AS heap_rd, coalesce(io.heap_blks_hit, 0) AS heap_hit,
           coalesce(io.toast_blks_read, 0) + coalesce(io.tidx_blks_read, 0) AS toast_rd,
           coalesce(io.toast_blks_hit, 0) + coalesce(io.tidx_blks_hit, 0) AS toast_hit,
           coalesce(io.idx_blks_read, 0) AS idx_rd, coalesce(io.idx_blks_hit, 0) AS idx_hit,
           c.relpages::bigint * {BLOCK} AS heap_bytes, c.reltuples::bigint AS est_rows
    FROM pg_stat_all_tables s
    JOIN pg_statio_all_tables io USING (relid)
    JOIN pg_class c ON c.oid = s.relid
    WHERE s.schemaname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
    ORDER BY coalesce(io.heap_blks_read, 0) + coalesce(io.toast_blks_read, 0)
             + coalesce(io.tidx_blks_read, 0) + coalesce(io.idx_blks_read, 0) DESC
    LIMIT {TOP_TABLES}
"""

_TABLE_COUNTERS = ("seq_scan", "seq_tup_read", "idx_scan", "heap_rd", "heap_hit",
                   "toast_rd", "toast_hit", "idx_rd", "idx_hit")
_STATEMENT_COUNTERS = ("calls", "total_ms", "rows", "blks_read", "blks_hit", "temp_written")


def _statements_sql(schema: str) -> str:
    return f"""
        SELECT s.queryid::text AS queryid, r.rolname AS role,
               s.calls, s.total_exec_time AS total_ms, s.rows,
               s.shared_blks_read AS blks_read, s.shared_blks_hit AS blks_hit,
               s.temp_blks_written AS temp_written,
               left(s.query, {QUERY_CHARS}) AS query
        FROM "{schema}".pg_stat_statements s
        LEFT JOIN pg_roles r ON r.oid = s.userid
        WHERE s.dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
        ORDER BY s.shared_blks_read DESC
        LIMIT {TOP_STATEMENTS}
    """


def _jsonable(row) -> dict:
    out = {}
    for k, v in dict(row).items():
        if isinstance(v, datetime):
            v = v.isoformat()
        elif hasattr(v, "__float__") and not isinstance(v, (int, float, bool)):
            v = float(v)
        out[k] = v
    return out


async def _statements(db) -> tuple[list[dict], str | None]:
    schema = (await db.execute(text(
        "SELECT n.nspname FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace "
        "WHERE e.extname = 'pg_stat_statements'"))).scalar()
    if not schema:
        return [], "התוסף pg_stat_statements לא מותקן במסד"
    try:
        async with db.begin_nested():
            rows = (await db.execute(text(_statements_sql(schema)))).mappings().all()
    except Exception as e:  # noqa: BLE001 — a permission problem is a reason, not a failure
        return [], f"קריאת pg_stat_statements נכשלה: {e}"
    return [_jsonable(r) for r in rows], None


async def collect(db) -> dict:
    """One reading of every counter this module reports, as plain JSON."""
    totals = _jsonable((await db.execute(text(_TOTALS_SQL))).mappings().one())
    tables = [_jsonable(r) for r in (await db.execute(text(_TABLES_SQL))).mappings().all()]
    statements, reason = await _statements(db)
    return {"totals": totals, "tables": tables, "statements": statements,
            "statements_reason": reason}


async def snapshot(db) -> dict:
    """Store one snapshot and prune old ones. Returns a short summary."""
    import json
    snap = await collect(db)
    t = snap["totals"]
    await db.execute(text(
        f"INSERT INTO {TABLE} (taken_at, pg_start, totals, tables, statements, note) "
        "VALUES (now(), :pg_start, CAST(:totals AS jsonb), "
        "CAST(:tables AS jsonb), CAST(:statements AS jsonb), :note)"),
        {"pg_start": datetime.fromisoformat(t["pg_start"]) if t.get("pg_start") else None,
         "totals": json.dumps(t),
         "tables": json.dumps(snap["tables"]), "statements": json.dumps(snap["statements"]),
         "note": snap["statements_reason"]})
    await prune(db)
    await db.commit()
    return {"tables": len(snap["tables"]), "statements": len(snap["statements"]),
            "statements_reason": snap["statements_reason"]}


async def prune(db) -> None:
    now = datetime.now(timezone.utc)
    await db.execute(text(
        f"DELETE FROM {TABLE} WHERE taken_at < :old"), {"old": now - timedelta(days=KEEP_DAYS)})
    # Older than a week: keep the first snapshot of each UTC day only.
    await db.execute(text(f"""
        DELETE FROM {TABLE} s
        WHERE s.taken_at < :hourly
          AND s.id <> (SELECT min(f.id) FROM {TABLE} f
                       WHERE date_trunc('day', f.taken_at) = date_trunc('day', s.taken_at))
    """), {"hourly": now - timedelta(days=HOURLY_DAYS)})


# ── deltas ───────────────────────────────────────────────────────────────────
def _same_run(a: dict, b: dict) -> bool:
    """Whether two snapshots were taken in one Postgres lifetime (no reset between)."""
    return (a["totals"].get("pg_start") == b["totals"].get("pg_start")
            and int(b["totals"]["blks_read"]) >= int(a["totals"]["blks_read"]))


def _hit_pct(read: float, hit: float) -> float | None:
    return round(100.0 * hit / (hit + read), 2) if (hit + read) > 0 else None


def diff(base: dict | None, last: dict) -> dict:
    """What happened between two snapshots.

    When Postgres restarted between them every counter began again from zero, so
    the honest delta is the later snapshot alone (everything since that restart);
    ``since_restart`` says so and the window is reported from the restart."""
    reset = base is None or not _same_run(base, last)
    lt, bt = last["totals"], (base or {}).get("totals", {})
    start = lt.get("pg_start") if reset else bt.get("taken_at")

    def d(cur: dict, old: dict | None, k: str) -> float:
        c = float(cur.get(k) or 0)
        if reset or old is None:
            return c
        return max(c - float(old.get(k) or 0), 0.0)

    totals = {k: d(lt, bt, k) for k in ("blks_read", "blks_hit", "tup_returned",
                                         "tup_fetched", "temp_bytes", "xact_commit")}
    old_tables = {} if reset else {(r["schema"], r["rel"]): r for r in base["tables"]}
    tables = []
    for r in last["tables"]:
        o = old_tables.get((r["schema"], r["rel"]))
        row = {k: d(r, o, k) for k in _TABLE_COUNTERS}
        row["read_blocks"] = row["heap_rd"] + row["toast_rd"] + row["idx_rd"]
        row["hit_blocks"] = row["heap_hit"] + row["toast_hit"] + row["idx_hit"]
        if row["read_blocks"] == 0 and row["seq_scan"] == 0 and row["idx_scan"] == 0:
            continue
        tables.append({
            "schema": r["schema"], "table": r["rel"],
            "heap_bytes": r.get("heap_bytes"), "est_rows": r.get("est_rows"),
            "read_bytes": row["read_blocks"] * BLOCK,
            "toast_read_bytes": row["toast_rd"] * BLOCK,
            "hit_pct": _hit_pct(row["read_blocks"], row["hit_blocks"]),
            "seq_scan": int(row["seq_scan"]), "idx_scan": int(row["idx_scan"]),
            "seq_tup_read": int(row["seq_tup_read"]),
            # Whole-table reads: how many times the table's own size was read.
            "full_reads": (round(row["heap_rd"] * BLOCK / r["heap_bytes"], 1)
                           if r.get("heap_bytes") else None),
            "n_dead_tup": r.get("n_dead_tup"),
            "baseline_missing": (not reset) and o is None,
        })
    tables.sort(key=lambda x: -x["read_bytes"])

    old_st = {} if reset else {s["queryid"]: s for s in (base.get("statements") or [])}
    statements = []
    for s in last.get("statements") or []:
        o = old_st.get(s["queryid"])
        row = {k: d(s, o, k) for k in _STATEMENT_COUNTERS}
        if row["calls"] == 0:
            continue
        statements.append({
            "queryid": s["queryid"], "role": s.get("role"), "query": s.get("query"),
            "calls": int(row["calls"]), "total_s": round(row["total_ms"] / 1000, 1),
            "mean_ms": round(row["total_ms"] / row["calls"], 1),
            "rows": int(row["rows"]),
            "read_bytes": row["blks_read"] * BLOCK,
            "hit_pct": _hit_pct(row["blks_read"], row["blks_hit"]),
            "temp_bytes": row["temp_written"] * BLOCK,
            "baseline_missing": (not reset) and o is None,
        })
    statements.sort(key=lambda x: -x["read_bytes"])

    return {
        "from": start, "to": lt.get("taken_at"), "since_restart": reset,
        "read_bytes": totals["blks_read"] * BLOCK,
        "hit_pct": _hit_pct(totals["blks_read"], totals["blks_hit"]),
        "temp_bytes": totals["temp_bytes"], "commits": int(totals["xact_commit"]),
        "db_bytes": lt.get("db_bytes"), "shared_buffers": lt.get("shared_buffers"),
        "tables": tables, "statements": statements,
        "statements_reason": last.get("note"),
    }


def series(snaps: list[dict]) -> list[dict]:
    """Per consecutive pair: GB read per hour and the hit ratio, oldest first."""
    out = []
    for a, b in zip(snaps, snaps[1:]):
        if not _same_run(a, b):
            out.append({"at": b["totals"]["taken_at"], "restart": True})
            continue
        rd = float(b["totals"]["blks_read"]) - float(a["totals"]["blks_read"])
        ht = float(b["totals"]["blks_hit"]) - float(a["totals"]["blks_hit"])
        hours = max((datetime.fromisoformat(b["totals"]["taken_at"])
                     - datetime.fromisoformat(a["totals"]["taken_at"])).total_seconds() / 3600, 1e-6)
        out.append({"at": b["totals"]["taken_at"], "hours": round(hours, 2),
                    "read_gb_per_hour": round(rd * BLOCK / 1e9 / hours, 2),
                    "hit_pct": _hit_pct(rd, ht)})
    return out


async def _load(db, where: str, params: dict, order: str = "taken_at DESC", limit: int = 1):
    rows = (await db.execute(text(
        f"SELECT taken_at, totals, tables, statements, note FROM {TABLE} "
        f"WHERE {where} ORDER BY {order} LIMIT {int(limit)}"), params)).mappings().all()
    import json

    def j(v):  # asyncpg decodes jsonb itself under SQLAlchemy; a raw driver gives text
        return json.loads(v) if isinstance(v, str) else v
    return [{"totals": j(r["totals"]), "tables": j(r["tables"]) or [],
             "statements": j(r["statements"]) or [], "note": r["note"]} for r in rows]


async def report(db, hours: int = 24, live: bool = True) -> dict:
    """The last ``hours``: a live reading against the snapshot nearest to
    ``hours`` ago (or against the latest stored snapshot with ``live=False``)."""
    since = datetime.now(timezone.utc) - timedelta(hours=hours)
    if live:
        last = await collect(db)
        last = {**last, "note": last.pop("statements_reason")}
    else:
        got = await _load(db, "true", {})
        if not got:
            return {"empty": True}
        last = got[0]
    base = (await _load(db, "taken_at <= :since", {"since": since})
            or await _load(db, "true", {}, order="taken_at ASC"))
    base = base[0] if base else None
    out = diff(base, last)
    snaps = await _load(db, "taken_at >= :since", {"since": since - timedelta(hours=1)},
                        order="taken_at ASC", limit=24 * 8 + 2)
    out["series"] = series(snaps)
    out["hours"] = hours
    out["snapshots"] = len(snaps)
    return out


# ── what the heavy JSONB columns weigh ───────────────────────────────────────
_COLUMN_TABLES = {
    "tracked_datasets": ("scraper_config", "resource_probes", "new_resources_at_source",
                         "resource_ids", "field_flags", "file_formats", "file_names"),
    "version_index": ("resource_mappings",),
    "dataset_checkpoints": ("checkpoint",),
}


async def column_sizes(db) -> list[dict]:
    """Stored bytes per JSONB column of the app tables that carry the most TOAST
    (sum, mean, max, and the row with the largest value)."""
    out = []
    for table, cols in _COLUMN_TABLES.items():
        for col in cols:
            r = (await db.execute(text(f"""
                SELECT count(*) AS n, coalesce(sum(pg_column_size({col})), 0) AS total,
                       coalesce(avg(pg_column_size({col})), 0) AS mean,
                       coalesce(max(pg_column_size({col})), 0) AS max
                FROM app.{table}"""))).mappings().one()
            top = (await db.execute(text(f"""
                SELECT {"dataset_id" if table == "dataset_checkpoints" else "id"}::text AS id,
                       pg_column_size({col}) AS bytes FROM app.{table}
                WHERE {col} IS NOT NULL ORDER BY pg_column_size({col}) DESC LIMIT 5"""))
                   ).mappings().all()
            keys = []
            if table == "tracked_datasets" and col == "scraper_config":
                # Which keys make the config large, over the rows under 4 MB.
                keys = [dict(x) for x in (await db.execute(text("""
                    SELECT k.key, count(*) AS rows, sum(pg_column_size(k.value)) AS bytes
                    FROM (SELECT scraper_config FROM app.tracked_datasets
                          WHERE pg_column_size(scraper_config) <= 4194304 OFFSET 0) t,
                         jsonb_each(t.scraper_config) k
                    WHERE jsonb_typeof(t.scraper_config) = 'object'
                    GROUP BY 1 ORDER BY 3 DESC LIMIT 10"""))).mappings().all()]
                # Never opened here: decompressing one of these took Postgres
                # down on 2026-12-20 (dataset_checkpoint.MOVE_MAX_BYTES).
            out.append({"table": table, "column": col, "rows": int(r["n"]),
                        "bytes": int(r["total"]), "mean": int(r["mean"]), "max": int(r["max"]),
                        "largest": [dict(x) for x in top], "keys": keys})
    out.sort(key=lambda x: -x["bytes"])
    return out
