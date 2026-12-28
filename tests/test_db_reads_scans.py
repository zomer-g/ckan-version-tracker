"""Three sources of whole-table reads found on 2026-12-21 (see PR text):
the rows page's filters, the גוש/חלקה registers with no index, and the
geocode ledger rewritten on every tick."""
import asyncio
import inspect

from app.services import append_repair, append_store, geocode_queue


# ── the rows page: a number on an indexed column is an equality ───────────────

def test_number_on_key_column_is_equality():
    where, params = append_store._build_where(
        ["gush", "chelka", "settlement"], None,
        {"gush": "6186", "chelka": "0676", "settlement": "תל"}, 1,
        key_cols=frozenset({"gush", "chelka"}))
    assert '"gush" = ANY($1::text[])' in where
    assert '"chelka" = ANY($2::text[])' in where
    assert '"settlement"::text ILIKE $3' in where
    assert params[0] == ["6186"]
    assert set(params[1]) == {"0676", "676"}
    assert params[2] == "%תל%"


def test_sub_parcel_spellings():
    assert append_store._number_variants("7") == ["7", "007"]
    assert append_store._number_variants("007") == ["007", "7"]
    assert append_store._number_variants("0") == ["0", "000"]


def test_text_on_key_column_stays_substring():
    where, params = append_store._build_where(
        ["settlement"], None, {"settlement": "תל אביב"}, 1,
        key_cols=frozenset({"settlement"}))
    assert where == ' WHERE "settlement"::text ILIKE $1'
    assert params == ["%תל אביב%"]


def test_without_key_columns_nothing_changes():
    where, params = append_store._build_where(["gush"], None, {"gush": "6186"}, 1)
    assert where == ' WHERE "gush"::text ILIKE $1'
    assert params == ["%6186%"]


def test_query_and_csv_pass_the_key_columns():
    for fn in (append_store.query, append_store.iter_csv):
        src = inspect.getsource(fn)
        assert "key_cols=await _key_columns(table)" in src, fn.__name__


def test_key_columns_failure_means_no_key_columns(monkeypatch):
    append_store._key_cols_cache.clear()

    async def boom():
        raise RuntimeError("no db")

    monkeypatch.setattr(append_store, "get_pool", boom)
    assert asyncio.run(append_store._key_columns("append_x")) == frozenset()


# ── גוש/חלקה registers get their index ────────────────────────────────────────

class _Conn:
    def __init__(self, todo, invalid=False):
        self.todo, self.invalid, self.sql = todo, invalid, []

    async def fetch(self, sql, *a):
        self.sql.append(sql)
        return self.todo

    async def fetchval(self, sql, *a):
        self.sql.append(sql)
        return 1 if self.invalid else None

    async def execute(self, sql, *a, **k):
        self.sql.append(sql)


class _Pool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        conn = self.conn

        class _Ctx:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *exc):
                return False
        return _Ctx()


def _run(monkeypatch, conn, **kw):
    async def pool():
        return _Pool(conn)
    monkeypatch.setattr(append_store, "is_configured", lambda: True)
    monkeypatch.setattr(append_store, "get_pool", pool)
    return asyncio.run(append_repair.ensure_cadastral_indexes(**kw))


def test_cadastral_index_is_built_concurrently(monkeypatch):
    conn = _Conn([{"table": "append_nadlan_gov_full_x", "helka": "chelka"}])
    res = _run(monkeypatch, conn)
    assert len(res["made"]) == 1 and not res["failed"]
    create = [s for s in conn.sql if s.startswith("CREATE INDEX")][0]
    assert "CONCURRENTLY IF NOT EXISTS" in create
    assert 'ON public."append_nadlan_gov_full_x" (gush, "chelka")' in create
    assert not any(s.startswith("DROP") for s in conn.sql)


def test_invalid_leftover_is_dropped_first(monkeypatch):
    conn = _Conn([{"table": "append_t", "helka": "helka"}], invalid=True)
    _run(monkeypatch, conn)
    kinds = [s.split()[0] for s in conn.sql if s.split()[0] in ("DROP", "CREATE")]
    assert kinds == ["DROP", "CREATE"]


def test_dry_run_builds_nothing(monkeypatch):
    conn = _Conn([{"table": "append_t", "helka": "chelka"}])
    res = _run(monkeypatch, conn, apply=False)
    assert res["todo"] and not res["made"]
    assert not any(s.startswith("CREATE") for s in conn.sql)


def test_cadastral_query_targets_large_append_tables_without_gush_index():
    sql = append_repair._CADASTRAL_SQL
    assert "c.reltuples >= $1" in sql
    assert r"LIKE 'append\_%'" in sql
    assert "i.indkey[0] = g.attnum" in sql


def test_scheduler_runs_the_cadastral_check():
    from app.worker import scheduler
    assert "ensure_cadastral_indexes()" in inspect.getsource(scheduler)


# ── the geocode ledger is not rewritten every tick ───────────────────────────

def test_merge_marks_only_unmerged_hits():
    src = inspect.getsource(geocode_queue.merge_into_addresses)
    tail = src[src.index("SET merged = true,"):]
    stmt = tail[:tail.index('""")')]
    assert "AND g.status = 'hit' AND NOT g.merged" in stmt
