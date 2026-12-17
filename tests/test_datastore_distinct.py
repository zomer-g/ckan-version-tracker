"""distinct=true with ``fields`` used to 500: the default ORDER BY "first_seen"
is outside the projected columns, which Postgres refuses under SELECT DISTINCT."""
import asyncio

from app.services import append_store
from tests.test_sql_geometry_output import _FakeConn, _patch


def _run(monkeypatch, **kw):
    conn = _FakeConn()
    _patch(monkeypatch, conn)
    asyncio.run(append_store.datastore_search("t", **kw))
    return conn.sql


def test_distinct_never_orders_by_a_column_outside_the_projection(monkeypatch):
    count_sql, rows_sql = _run(monkeypatch, fields=["name"], distinct=True)
    assert rows_sql.startswith('SELECT DISTINCT "name" FROM')
    assert "first_seen" not in rows_sql
    assert " ORDER BY 1 " in rows_sql
    # the total counts distinct values, not raw rows
    assert count_sql.startswith('SELECT count(*) FROM (SELECT DISTINCT "name"')


def test_distinct_sort_on_an_unprojected_column_is_dropped(monkeypatch):
    _, rows_sql = _run(monkeypatch, fields=["name"], distinct=True, sort="first_seen desc")
    assert "first_seen" not in rows_sql


def test_non_distinct_keeps_the_newest_first_default(monkeypatch):
    _, rows_sql = _run(monkeypatch, fields=["name"])
    assert 'ORDER BY "first_seen" DESC' in rows_sql
