"""Per-source filter resolution and validation for "שאלות לעם".

Shared by the public API (``app/api/deep_search.py``) and the שאלות לעם MCP
server (``app/mcp/questions_server.py``), so both reject the same mistakes the
same way.

Two spellings, because a request can name several sources:

* **flat** — ``f_<filter>=…`` (API) or ``{"<filter>": …}`` (MCP). Goes to EVERY
  chosen source that declares that filter id. This is what the page sends: it
  asks for one source per request, so flat is unambiguous there.
* **scoped** — ``f_<source>.<filter>=…`` (API) or ``{"<source>": {"<filter>": …}}``
  (MCP). Goes to that one source only, and wins over a flat value of the same
  id. Needed because filter ids are reused with different meanings: ``dataset``
  is a registry on תאגידים, a report type on מבקר and a dataset on מפתח התקציב.

Before this module the API silently dropped a filter no source declared, and
passed any string through as a value. A caller who misspelled ``f_date_form``
got unfiltered results and no way to know. Now every mistake is a 400 that
names the allowed values.
"""
from __future__ import annotations

import datetime as _dt
import re
from typing import Any, Iterable, Mapping

from app.services.deep_search_sources import Filter, Source

MAX_TEXT = 100
# Years outside this are typos, not research questions.
_YEAR_MIN, _YEAR_MAX = 1900, 2100
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


class FilterError(ValueError):
    """A filter the caller sent cannot be honoured. The message is user-facing."""


def _as_str(v: Any) -> str | None:
    """Normalise a raw value. ``None``/blank/False mean "not set"."""
    if v is None or v is False:
        return None
    if v is True:
        return "1"
    s = str(v).strip()
    return s or None


def validate_value(source: Source, f: Filter, raw: Any) -> str | None:
    """The value as the source's build_args expects it (a string), or None when
    the caller left it blank. Raises FilterError on anything malformed."""
    v = _as_str(raw)
    if v is None:
        return None
    where = f"{source.id}.{f.id}"
    if f.type == "date":
        if not _DATE_RE.match(v):
            raise FilterError(f"{where}: תאריך בפורמט YYYY-MM-DD (התקבל {v!r})")
        try:
            _dt.date.fromisoformat(v)
        except ValueError:
            raise FilterError(f"{where}: תאריך לא קיים ({v!r})") from None
        return v
    if f.type == "number":
        try:
            n = int(v)
        except ValueError:
            raise FilterError(f"{where}: מספר שלם (התקבל {v!r})") from None
        if f.id.startswith("year_") and not (_YEAR_MIN <= n <= _YEAR_MAX):
            raise FilterError(f"{where}: שנה בין {_YEAR_MIN} ל-{_YEAR_MAX}")
        if n < 0:
            raise FilterError(f"{where}: מספר אי-שלילי")
        return str(n)
    if f.type == "select":
        allowed = [str(o.get("value")) for o in f.options if str(o.get("value") or "")]
        if v in allowed:
            return v
        if f.strict:
            raise FilterError(f"{where}: ערך לא חוקי {v!r}. ערכים מותרים: {', '.join(allowed)}")
        if len(v) > MAX_TEXT:
            raise FilterError(f"{where}: עד {MAX_TEXT} תווים")
        return v
    if len(v) > MAX_TEXT:
        raise FilterError(f"{where}: עד {MAX_TEXT} תווים")
    return v


def _check_ranges(source: Source, out: dict) -> None:
    for lo, hi in (("date_from", "date_to"), ("year_from", "year_to")):
        a, b = out.get(lo), out.get(hi)
        if a and b:
            if (int(a) > int(b)) if lo.startswith("year") else (a > b):
                raise FilterError(f"{source.id}: {lo} ({a}) מאוחר מ-{hi} ({b})")


def resolve(sources: Iterable[Source], flat: Mapping[str, Any] | None,
            scoped: Mapping[str, Mapping[str, Any]] | None) -> dict[str, dict]:
    """``{source_id: {filter_id: value}}`` for the chosen sources.

    Every flat id must be declared by at least one chosen source, and every
    scoped entry must name a chosen source and a filter it declares — otherwise
    FilterError, naming what IS available.
    """
    sources = list(sources)
    by_id = {s.id: s for s in sources}
    flat = {k: v for k, v in (flat or {}).items() if _as_str(v) is not None}
    scoped = scoped or {}

    declared_anywhere = {f.id for s in sources for f in s.filters}
    unknown = sorted(k for k in flat if k not in declared_anywhere)
    if unknown:
        avail = ", ".join(sorted(declared_anywhere)) or "אין"
        raise FilterError(
            f"מסנן לא מוכר במקורות שנבחרו: {', '.join(unknown)}. "
            f"מסננים זמינים: {avail}")

    for sid, fs in scoped.items():
        s = by_id.get(sid)
        if s is None:
            raise FilterError(f"מסנן ממוען למקור {sid!r} שלא נבחר בבקשה")
        if not isinstance(fs, Mapping):
            raise FilterError(f"המסננים של {sid} צריכים להיות אובייקט {{מזהה: ערך}}")
        own = {f.id for f in s.filters}
        bad = sorted(k for k in fs if k not in own)
        if bad:
            raise FilterError(
                f"{sid}: מסנן לא מוכר {', '.join(bad)}. "
                f"מסננים זמינים: {', '.join(sorted(own)) or 'אין'}")

    out: dict[str, dict] = {}
    for s in sources:
        mine: dict = {}
        for f in s.filters:
            raw = scoped.get(s.id, {}).get(f.id) if s.id in scoped else None
            if _as_str(raw) is None:
                raw = flat.get(f.id)
            val = validate_value(s, f, raw)
            if val is not None:
                mine[f.id] = val
        _check_ranges(s, mine)
        out[s.id] = mine
    return out


def split_query_params(params: Iterable[tuple[str, str]]) -> tuple[dict, dict]:
    """``f_x=…`` → flat, ``f_src.x=…`` → scoped, from raw query-string pairs."""
    flat: dict = {}
    scoped: dict[str, dict] = {}
    for k, v in params:
        if not k.startswith("f_"):
            continue
        key = k[2:]
        if "." in key:
            sid, fid = key.split(".", 1)
            scoped.setdefault(sid, {})[fid] = v
        else:
            flat[key] = v
    return flat, {k: v for k, v in scoped.items()
                  if any(_as_str(x) is not None for x in v.values())}


def split_mcp_filters(filters: Any) -> tuple[dict, dict]:
    """The MCP spelling: a scalar value is flat, an object value is scoped to
    the source named by its key. Filter ids and source ids never collide (a
    test pins that), so the shape alone decides."""
    if filters in (None, ""):
        return {}, {}
    if not isinstance(filters, Mapping):
        raise FilterError("filters צריך להיות אובייקט")
    flat: dict = {}
    scoped: dict[str, dict] = {}
    for k, v in filters.items():
        if isinstance(v, Mapping):
            scoped[str(k)] = dict(v)
        elif isinstance(v, (list, tuple)):
            raise FilterError(f"{k}: כל מסנן מקבל ערך יחיד")
        else:
            flat[str(k)] = v
    return flat, scoped
