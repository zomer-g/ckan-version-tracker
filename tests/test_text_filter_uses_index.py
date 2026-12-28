"""A text filter on an indexed column finds the names first, then the rows."""
import asyncio
from contextlib import asynccontextmanager

import pytest

from app.services import append_store as store

COLS = ["settlement", "note", "first_seen"]


class _Conn:
    def __init__(self, seen=3, found=("חדרה",), fail=None):
        self.seen, self.found, self.fail, self.calls = seen, found, fail, []

    @asynccontextmanager
    async def read(self, *_a):
        yield self

    async def fetchrow(self, sql, *a):
        self.calls.append((sql, a))
        if self.fail:
            raise self.fail
        return {"seen": self.seen, "found": list(self.found) if self.found else None}


@pytest.fixture
def use(monkeypatch):
    store._many_values.clear()

    async def keys(table):
        return frozenset({"settlement"})

    def go(conn):
        monkeypatch.setattr(store, "public_read", conn.read)
        monkeypatch.setattr(store, "_key_columns", keys)
        return conn
    yield go
    store._many_values.clear()


def where(filters):
    exact = asyncio.run(store._exact_filters("t", filters))
    return store._build_where(COLS, None, filters, 1, key_cols={"settlement"}, exact=exact)


def test_a_name_becomes_an_equality_on_every_value_containing_it(use):
    conn = use(_Conn(found=("אשדוד", "חצור-אשדוד")))
    sql, params = where({"settlement": "אשדוד"})
    assert sql == ' WHERE "settlement" = ANY($1::text[])'
    assert params == [["אשדוד", "חצור-אשדוד"]]
    assert conn.calls[0][1] == ("%אשדוד%",)      # bound, never interpolated
    assert "אשדוד" not in conn.calls[0][0]


def test_no_such_name_is_no_rows_not_every_row(use):
    use(_Conn(found=None))
    sql, params = where({"settlement": "אין כזה"})
    assert "= ANY(" in sql and params == [[]]


def test_a_column_with_too_many_values_keeps_ilike_and_is_not_scanned_again(use):
    conn = use(_Conn(seen=store._MAX_DISTINCT + 1))
    for _ in range(2):
        sql, params = where({"settlement": "חדרה"})
        assert "ILIKE" in sql and params == ["%חדרה%"]
    assert len(conn.calls) == 1


def test_a_failed_lookup_keeps_ilike(use):
    use(_Conn(fail=RuntimeError("timeout")))
    assert "ILIKE" in where({"settlement": "חדרה"})[0]


def test_a_busy_site_is_reported_not_made_busier(use):
    use(_Conn(fail=store.PublicReadBusy("busy")))
    with pytest.raises(store.PublicReadBusy):
        where({"settlement": "חדרה"})


def test_other_columns_and_numbers_are_untouched(use):
    conn = use(_Conn())
    sql, params = where({"note": "חדרה", "settlement": "70"})
    assert conn.calls == []
    assert '"note"::text ILIKE $1' in sql and '"settlement" = ANY($2::text[])' in sql
