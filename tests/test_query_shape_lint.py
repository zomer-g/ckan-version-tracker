"""Query shapes that made the database read from disk (docs/db-hot-set-plan.md, stage 0).

Each rule here is a pattern that was found in production reading gigabytes:
  * a JSON key compared through SQLAlchemy's ``col["k"].astext`` or
    ``col.has_key("k")``: the key is sent as a bound parameter, so the
    expression / partial indexes on that key never match, and every row's JSONB
    is detoasted. Use app.sql_literal.json_text / json_has.
  * ``ST_DWithin(x::geography, ...)`` with no ``&&`` box first: geography
    cannot use the GiST index on geometry, so the whole layer is read.
A new hit fails the test; a reviewed exception goes in the allow-list with why.
"""
import ast
import re
from pathlib import Path

APP = Path(__file__).resolve().parents[1] / "app"

# file -> why the pattern is harmless there
ASTEXT_ALLOWED = {
    "api/admin.py": "a CASE in the SELECT list of the admin table, not a filter",
}
# Help text that shows the console's users the pattern (with its prefilter).
GEOGRAPHY_TEXT_ONLY = {"mcp/sql_server.py", "services/append_store.py",
                       "services/data_catalog.py"}

_ASTEXT = re.compile(r"""\[\s*["'][\w-]+["']\s*\]\.astext\s*(==|!=|\.in_\(|\.is_\()""")
_HAS_KEY = re.compile(r"\.has_key\(")
_GEOG_DWITHIN = re.compile(r"ST_DWithin\(", re.I)
_PREFILTER = re.compile(r"&&|near_prefilter|ST_Expand", re.I)


def _sources():
    for p in sorted(APP.rglob("*.py")):
        yield p.relative_to(APP).as_posix(), p.read_text(encoding="utf-8")


def _docstring_lines(text) -> set[int]:
    out: set[int] = set()
    for node in ast.walk(ast.parse(text)):
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            body = node.body
            if body and isinstance(body[0], ast.Expr) and isinstance(
                    getattr(body[0], "value", None), ast.Constant) and isinstance(body[0].value.value, str):
                out.update(range(body[0].lineno, body[0].end_lineno + 1))
    return out


def _code_lines(text):
    """Lines with their number, without comments and docstrings."""
    docs = _docstring_lines(text)
    for i, line in enumerate(text.splitlines(), 1):
        if i in docs or line.strip().startswith("#"):
            continue
        yield i, line


def test_no_json_key_compared_through_astext():
    hits = [f"{rel}:{i}: {line.strip()}"
            for rel, text in _sources() if rel not in ASTEXT_ALLOWED
            for i, line in _code_lines(text) if _ASTEXT.search(line)]
    assert not hits, "use app.sql_literal.json_text:\n" + "\n".join(hits)


def test_no_has_key():
    hits = [f"{rel}:{i}: {line.strip()}" for rel, text in _sources()
            for i, line in _code_lines(text) if _HAS_KEY.search(line)]
    assert not hits, "use app.sql_literal.json_has:\n" + "\n".join(hits)


def test_geography_distance_has_a_box_prefilter():
    hits = []
    for rel, text in _sources():
        if rel in GEOGRAPHY_TEXT_ONLY:
            continue
        lines = text.splitlines()
        for i, line in _code_lines(text):
            if not _GEOG_DWITHIN.search(line):
                continue
            window = "\n".join(lines[max(0, i - 16): i + 4])
            if "geography" in "\n".join(lines[i - 1: i + 2]) or "geog" in line:
                if not _PREFILTER.search(window):
                    hits.append(f"{rel}:{i}: {line.strip()}")
    assert not hits, ("add `geom && ST_Expand(point, m/90000.0)` before the geography "
                      "ST_DWithin (nadlan_index.near_prefilter):\n" + "\n".join(hits))


def test_the_lint_sees_what_it_should():
    assert _ASTEXT.search('q.where(T.c["kind"].astext == "x")')
    assert not _ASTEXT.search('json_text(T.c, "kind") == "x"')
    assert _HAS_KEY.search("rm.has_key('append_table')")
