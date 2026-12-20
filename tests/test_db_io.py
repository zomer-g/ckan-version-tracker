"""db_io deltas and the db.io verdict (app/services/db_io.py, health_checks.io_verdict)."""
from app.services import db_io
from app.services.health_checks import FAIL, OK, SKIP, WARN, io_verdict


def _snap(at, start, read, hit, tables=(), statements=()):
    return {"totals": {"taken_at": at, "pg_start": start, "blks_read": read, "blks_hit": hit,
                       "temp_bytes": 0, "xact_commit": 0, "tup_returned": 0, "tup_fetched": 0},
            "tables": list(tables), "statements": list(statements), "note": None}


def _t(rel, heap_rd, seq=1, heap_bytes=8192 * 10):
    return {"schema": "public", "rel": rel, "seq_scan": seq, "seq_tup_read": 0, "idx_scan": 0,
            "heap_rd": heap_rd, "heap_hit": 0, "toast_rd": 0, "toast_hit": 0,
            "idx_rd": 0, "idx_hit": 0, "heap_bytes": heap_bytes, "est_rows": 1, "n_dead_tup": 0}


def _s(qid, calls, read):
    return {"queryid": qid, "role": "r", "query": "select", "calls": calls, "total_ms": 1000.0 * calls,
            "rows": 0, "blks_read": read, "blks_hit": 0, "temp_written": 0}


A = "2026-12-20T08:00:00+00:00"
B = "2026-12-20T09:00:00+00:00"
START = "2026-12-19T21:10:27+00:00"


def test_diff_subtracts_within_one_postgres_lifetime():
    base = _snap(A, START, 100, 900, [_t("x", 50, seq=2)], [_s("1", 5, 10)])
    last = _snap(B, START, 300, 1700, [_t("x", 150, seq=5), _t("new", 7)], [_s("1", 8, 40)])
    d = db_io.diff(base, last)
    assert not d["since_restart"]
    assert d["read_bytes"] == 200 * db_io.BLOCK
    assert d["hit_pct"] == 80.0
    x = next(t for t in d["tables"] if t["table"] == "x")
    assert x["read_bytes"] == 100 * db_io.BLOCK and x["seq_scan"] == 3 and x["full_reads"] == 10.0
    assert next(t for t in d["tables"] if t["table"] == "new")["baseline_missing"]
    st = d["statements"][0]
    assert st["calls"] == 3 and st["read_bytes"] == 30 * db_io.BLOCK


def test_diff_after_restart_reports_since_restart():
    base = _snap(A, START, 1000, 1000)
    last = _snap(B, "2026-12-20T08:30:00+00:00", 50, 50)
    d = db_io.diff(base, last)
    assert d["since_restart"] and d["read_bytes"] == 50 * db_io.BLOCK
    assert d["from"] == "2026-12-20T08:30:00+00:00"


def test_series_rate_and_restart_marker():
    s = db_io.series([_snap(A, START, 0, 0),
                      _snap(B, START, 1_000_000_000 // db_io.BLOCK, 0),
                      _snap("2026-12-20T10:00:00+00:00", "other", 1, 1)])
    assert s[0]["read_gb_per_hour"] == 1.0
    assert s[1]["restart"]


def _rep(read_gb, hit, statements=()):
    return {"hours": 24, "read_bytes": read_gb * 1e9, "hit_pct": hit, "tables": [],
            "statements": list(statements), "since_restart": False}


def test_verdict_thresholds():
    assert io_verdict({"empty": True}).status == SKIP
    assert io_verdict(_rep(50, 99.5)).status == OK
    assert io_verdict(_rep(50, 95)).status == WARN
    assert io_verdict(_rep(500, 99.5)).status == WARN
    assert io_verdict(_rep(50, 90)).status == FAIL
    heavy = {"queryid": "1", "query": "q", "read_bytes": 20e9, "calls": 3, "mean_ms": 5.0}
    v = io_verdict(_rep(50, 99.5, [heavy]))
    assert v.status == WARN and any(i["status"] == WARN for i in v.items)
