"""JSONB tests written with the key inline, so an index can answer them.

SQLAlchemy renders ``col["kind"].astext`` and ``col.has_key("kind")`` with the
key as a bound parameter: ``scraper_config ->> $1``. Postgres can match an
expression index on ``(scraper_config ->> 'kind')``, or prove a partial index's
``WHERE resource_mappings ? 'append_table'``, only when the key is a constant in
the statement. Under a generic plan the key is ``$1`` and neither applies, so
the query falls back to detoasting the column of every row.

Measured 2026-12-20 on production: ``tracked_datasets`` is 11 MB of rows and
347 MB of TOAST, and a ``WHERE scraper_config ->> $1 = ...`` read the whole
TOAST each time (25 s a call, ~106 GB from disk in nine hours). These helpers
render the key with ``literal_execute``: the statement text carries
``->> 'kind'`` and the planner sees a constant. Only fixed keys from our own
code go through here, never user input.
"""
from __future__ import annotations

from sqlalchemy import Boolean, Text, literal


def json_text(col, key: str):
    """``col ->> 'key'`` with the key inline."""
    return col.op("->>", return_type=Text)(literal(key, Text, literal_execute=True))


def json_has(col, key: str):
    """``col ? 'key'`` with the key inline."""
    return col.op("?", return_type=Boolean)(literal(key, Text, literal_execute=True))
