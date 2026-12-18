"""The console guard must not be reachable around: SQL run from a string, and
names spelled with Unicode escapes.

`validate_readonly_sql` reads a skeleton of the statement with literals blanked,
so a function that executes a string (query_to_xml, ts_stat) ran whatever was
inside it unchecked: set_config, pg_terminate_backend against the shared console
role (every map tile and partner read included), advisory locks shared with the
job queue, other visitors' SQL from pg_stat_activity. A U&"…" identifier spelled
the same names without their letters.
"""
import pytest

from app.services import append_store
from app.services.append_store import validate_readonly_sql

BYPASSES = [
    "SELECT query_to_xml('select set_config(''work_mem'',''8GB'',true)', true, false, '')",
    "SELECT query_to_xml('select pg_' || 'terminate_backend(1)', true, false, '')",
    "SELECT pg_catalog.query_to_xml('select 1', true, false, '')",
    "SELECT query_to_xml_and_xmlschema('select 1', true, false, '')",
    "SELECT query_to_xmlschema('select 1', true, false, '')",
    "SELECT * FROM ts_stat('select to_tsvector(x) from t')",
    "SELECT database_to_xml(true, false, '')",
    "SELECT schema_to_xml('public', true, false, '')",
    "SELECT table_to_xml('t', true, false, '')",
    "SELECT cursor_to_xml('c', 10, true, false, '')",
    'SELECT U&"\\0073et_config"(\'work_mem\', \'8GB\', true)',
    'SELECT u&"\\0070g_terminate_backend"(1)',
    "SELECT pg_stat_get_backend_activity(s) FROM pg_stat_get_backend_idset() s",
    "SELECT query FROM pg_stat_statements",
    "SELECT pg_read_file('postgresql.conf')",
    "SELECT * FROM pg_ls_dir('.')",
    "SELECT lo_get(1)",
    # Still refused, as before.
    "SELECT set_config('work_mem', '8GB', true)",
    'SELECT pg_catalog."pg_terminate_backend"(1)',
    "SELECT pg_advisory_lock(1)",
]


@pytest.mark.parametrize("sql", BYPASSES)
def test_dynamic_sql_and_escaped_names_are_refused(sql):
    with pytest.raises(ValueError):
        validate_readonly_sql(sql)


@pytest.mark.parametrize("sql", BYPASSES)
def test_knesset_console_shares_the_deny_list(sql):
    # knesset_db.run_sql / iter_sql_csv check append_store._SQL_DENY on the raw text.
    assert append_store._SQL_DENY.search(sql)


ORDINARY = [
    "SELECT * FROM append_x WHERE \"שם\" = 'query_to_xml'",   # a value, not a call
    "SELECT lower(name), local_id, lot_number FROM t",       # lo* / ts* columns
    "SELECT ts_start, stat_code, xml_payload FROM t",
    "SELECT * FROM t WHERE note = 'U&\"x\"'",
    "WITH a AS (SELECT 1 AS n) SELECT n FROM a",
    "SELECT ST_AsText(geom) FROM append_y LIMIT 5",
]


@pytest.mark.parametrize("sql", ORDINARY)
def test_ordinary_queries_still_pass(sql):
    assert validate_readonly_sql(sql) == sql
