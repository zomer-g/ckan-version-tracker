"""idx mirror tables keep every state they have appended; ``_last_seen`` marks
the rows the latest snapshot no longer carries, and ``current.<table>`` shows
the rest. The bus-stop layer (govmap_20_42de706b_41734d96) is the case that
found it: GovMap renumbers objectId on every load, so 8 loads stacked 173,755
rows over ~35,000 stops, and every count on it came out about five times too
large. No DB needed."""
import asyncio
import os
import sys

_ROOT = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)
os.environ.setdefault("JWT_SECRET_KEY", "test")

from app.services import current_views as V  # noqa: E402
from app.services import data_catalog as C  # noqa: E402
from app.services import index_mirror as M  # noqa: E402

BUS = ["objectId", "stop_name", "stop_desc", "stop_code", "geometry_wkt",
       "_row_hash", "_first_seen", "geom", "_last_seen"]


# ── the sync closes what the snapshot dropped ─────────────────────────────────

def test_sync_inserts_reopens_and_closes_against_the_staged_hash():
    q = M.append_sync_sql("t", "t__stg", ["a", "b"])
    assert set(q) == {"insert", "reopen", "close"}
    assert 'INSERT INTO "idx"."t" ("a", "b", "_row_hash")' in q["insert"]
    assert "NOT EXISTS" in q["insert"] and "s._idx_h" in q["insert"]
    # reopen: a closed row the snapshot carries again is current again
    assert 'SET "_last_seen" = NULL' in q["reopen"]
    assert '"_last_seen" IS NOT NULL' in q["reopen"] and "EXISTS (" in q["reopen"]
    # close: an open row the snapshot lacks is stamped, never deleted
    assert 'SET "_last_seen" = now()' in q["close"]
    assert '"_last_seen" IS NULL' in q["close"] and "NOT EXISTS" in q["close"]
    assert not any("DELETE" in s for s in q.values())


def test_last_seen_is_bookkeeping_not_a_source_column():
    assert "_last_seen" in M.SYSTEM_COLUMNS
    assert M._source_columns(BUS) == ["objectId", "stop_name", "stop_desc",
                                      "stop_code", "geometry_wkt"]


def test_a_broken_snapshot_closes_nothing():
    assert M.close_refusal(open_rows=35_000, snapshot=0) == "empty snapshot"
    assert M.close_refusal(open_rows=35_000, snapshot=10_000)      # under half
    assert M.close_refusal(open_rows=35_000, snapshot=34_000) is None
    assert M.close_refusal(open_rows=0, snapshot=5) is None


def test_the_first_stamping_closes_a_stacked_table_down_to_its_snapshot():
    """173,755 open rows are 8 loads stacked, not the source's size: a 35k
    snapshot must close the rest, not be refused as "under half"."""
    assert M.close_refusal(open_rows=173_755, snapshot=35_390, first=True) is None
    assert M.close_refusal(open_rows=173_755, snapshot=35_390)       # later syncs
    assert M.close_refusal(open_rows=173_755, snapshot=0, first=True) == "empty snapshot"


class _Conn:
    def __init__(self, *, stamped: bool, open_rows: int, closed: int):
        self.executed: list[str] = []
        self.stamped, self.open_rows, self.closed = stamped, open_rows, closed

    async def execute(self, sql, *a):
        self.executed.append(sql)
        if sql.startswith("INSERT INTO"):
            return "INSERT 0 7"
        if 'SET "_last_seen" = now()' in sql:
            return f"UPDATE {self.closed}"
        if 'SET "_last_seen" = NULL' in sql:
            return "UPDATE 2"
        return "OK"

    async def fetchval(self, sql, *a):
        if "information_schema.columns" in sql:
            return self.stamped
        if "count(*)" in sql:
            return self.open_rows
        return None

    async def fetch(self, *a):
        return []

    async def copy_records_to_table(self, *a, **k):
        pass

    def transaction(self):
        conn = self

        class _Tx:
            async def __aenter__(s):
                conn.executed.append("BEGIN")
                return s

            async def __aexit__(s, *e):
                conn.executed.append("COMMIT")
                return False
        return _Tx()


def _append(tmp_path, conn, rows: int):
    p = tmp_path / "idx.csv"
    p.write_text("a\n" + "".join(f"{i}\n" for i in range(rows)), encoding="utf-8")
    return asyncio.run(M._append(conn, str(p), "t", ["a"], ["a"], [0]))


def test_append_reports_what_it_closed_and_reopened(tmp_path, monkeypatch):
    monkeypatch.setattr(M.settings, "index_mirror_postgis_enabled", False)
    conn = _Conn(stamped=True, open_rows=10, closed=3)
    out = _append(tmp_path, conn, 9)
    assert (out["new_rows"], out["closed_rows"], out["reopened_rows"]) == (7, 3, 2)
    assert out["close_refused"] is None
    # insert, reopen and close land together
    i = conn.executed.index("BEGIN")
    j = conn.executed.index("COMMIT")
    body = conn.executed[i + 1:j]
    assert body[0].startswith("INSERT INTO") and len(body) == 3
    # an unstamped table gets the column before anything is counted
    assert any('ADD COLUMN IF NOT EXISTS "_last_seen" timestamptz' in s
               for s in conn.executed)


def test_append_leaves_rows_open_when_the_snapshot_looks_broken(tmp_path, monkeypatch):
    monkeypatch.setattr(M.settings, "index_mirror_postgis_enabled", False)
    conn = _Conn(stamped=True, open_rows=100, closed=99)
    out = _append(tmp_path, conn, 10)
    assert out["closed_rows"] == 0 and "under 50%" in out["close_refused"]
    assert not any('SET "_last_seen" = now()' in s for s in conn.executed)


def test_append_closes_a_stacked_table_on_its_first_stamping(tmp_path, monkeypatch):
    monkeypatch.setattr(M.settings, "index_mirror_postgis_enabled", False)
    conn = _Conn(stamped=False, open_rows=100, closed=90)
    out = _append(tmp_path, conn, 10)
    assert out["close_refused"] is None and out["closed_rows"] == 90


# ── current.<idx table> ──────────────────────────────────────────────────────

def test_idx_view_reads_the_idx_table_and_its_own_validity_column():
    sql = V.view_sql("govmap_20_x", BUS, "idx")
    assert 'FROM "idx"."govmap_20_x"' in sql
    assert sql.endswith('WHERE "_last_seen" IS NULL')
    assert '"_row_hash"' not in sql
    assert '"_last_seen",' not in sql and '"_first_seen"' in sql


def test_an_idx_table_not_yet_stamped_gets_no_view():
    assert V.view_sql("govmap_20_x", BUS[:-1], "idx") is None


def test_a_source_column_called_last_seen_is_not_the_idx_stamp():
    """idx columns are the source's verbatim; only _last_seen is ours."""
    assert V.view_sql("t", ["a", "last_seen", "_row_hash"], "idx") is None


def test_public_views_are_unchanged():
    assert V.view_sql("append_x", ["a", "first_seen", "row_hash", "last_seen"]) == (
        'SELECT "a", "first_seen"\nFROM public."append_x"\nWHERE "last_seen" IS NULL')


# ── the town, from stop_desc ─────────────────────────────────────────────────

def test_the_bus_stop_view_adds_a_city_column_from_stop_desc():
    sql = V.view_sql("govmap_20_x", BUS, "idx")
    assert 'AS "city"' in sql
    assert "substring(\"stop_desc\" from 'עיר:(.*)$')" in sql
    assert "(רציף|קומה):" in sql
    assert V.view_columns(BUS)[-1] == "city"


def test_city_is_added_once_and_never_over_a_real_column():
    assert V.view_columns(["stop_desc", "city"]) == ["stop_desc", "city"]
    assert V.view_columns(V.view_columns(BUS)).count("city") == 1
    assert V.derived(["stop_desc", "city"]) == []
    assert V.derived(["stop_name"]) == []


def test_changing_a_derived_expression_rebuilds_the_views(monkeypatch):
    before = V.signature(BUS)
    monkeypatch.setattr(V, "DERIVED", [("city", "stop_desc", "upper({c})", "x")])
    assert V.signature(BUS) != before


# ── catalogue ────────────────────────────────────────────────────────────────

def _cols(names):
    return [{"name": n, "type": "text"} for n in names]


def test_catalog_names_the_view_and_its_derived_column(monkeypatch):
    monkeypatch.setitem(V._state, "views", frozenset({"govmap_20_x"}))
    got = C._current("govmap_20_x", _cols(BUS))
    assert got["current_table"] == "current.govmap_20_x"
    city = got["columns"][-1]
    assert city["name"] == "city" and city["derived"] is True and city["alias"]


def test_catalog_adds_nothing_without_a_view(monkeypatch):
    monkeypatch.setitem(V._state, "views", frozenset())
    assert C._current("govmap_20_x", _cols(BUS)) == {}


def test_catalog_without_derived_columns_keeps_its_list(monkeypatch):
    monkeypatch.setitem(V._state, "views", frozenset({"append_x"}))
    assert C._current("append_x", _cols(["a", "last_seen"])) == {
        "current_table": "current.append_x"}


def test_last_seen_is_hidden_from_maps_and_analysis():
    from app.api import geo_layers
    assert "_last_seen" in geo_layers.HIDDEN
