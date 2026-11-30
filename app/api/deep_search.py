"""Public API for "שאלות לעם" — the cross-source deep search (חיפוש רוחבי).

Two endpoints:

* ``GET /api/deep-search/sources`` — the registry: what can be searched, which
  filters each corpus offers (with type, format and allowed values), whether it
  is configured, and a ``usage`` block (operators, limits, highlighting). The
  page calls this first to draw its source chips.
* ``GET /api/deep-search/search`` — run one query. The page issues ONE request
  per source (so each column paints the moment it lands, without SSE, which
  this app has nowhere), but the endpoint accepts any subset via ``sources``.

Per-source filters arrive with an ``f_`` prefix. ``?f_source_type=ckan`` goes to
every chosen source that declares ``source_type`` (what the page sends: one
source per request). ``?f_entities.dataset=…`` is the scoped spelling, for a
request naming several sources whose filters share an id. Both are validated
(deep_search_filters): an undeclared filter or a malformed value is a 400 that
names what is allowed, never a silently unfiltered answer.

The MCP server at /questions/mcp (app/mcp/questions_server.py) calls
``catalog()`` and ``run_search()`` below, so the API and the MCP cannot drift.

NOTE: no ``from __future__ import annotations`` — with the slowapi
``@limiter.limit`` wrapper it stringifies the endpoint hints and FastAPI then
mis-reads parameters. Same trap as nl_query.py / cbs_ask.py.
"""
import logging

from fastapi import APIRouter, HTTPException, Query, Request

from app.config import settings
from app.rate_limit import limiter
from app.services import deep_search, deep_search_filters, deep_search_sources
from app.services import deep_search_query as dsq

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/deep-search", tags=["deep-search"])

MAX_QUERY_CHARS = 200
DEFAULT_LIMIT = 15


class SearchRequestError(ValueError):
    """The request itself is wrong (blank query, unknown source, bad filter).
    The message is user-facing Hebrew; the API maps it to 400, the MCP to an
    error result."""


def _require_enabled() -> None:
    if not settings.deep_search_enabled:
        raise HTTPException(status_code=503, detail="החיפוש הרוחבי מושבת בשרת")


def usage_notes() -> dict:
    """How to call the search — published by /sources and by the MCP's
    list_sources, so a client can discover every knob without the docs."""
    return {
        "query": {
            "max_chars": MAX_QUERY_CHARS,
            "operators": {
                '"ביטוי מדויק"': "מירכאות: הביטוי כרצף",
                "-מילה": "מינוס בתחילת מילה: החרגה",
                "א OR ב": "OR באותיות גדולות: אחת מהשתיים",
                "כמה מילים": "בלי אופרטור: כל המילים (AND)",
            },
            "operators_note": (
                "מקור עם native_operators=true מפרסר את האופרטורים בעצמו ומחפש "
                "בגוף המסמך. בשאר המקורות האופרטורים נאכפים על הכותרת והקטע "
                "שמוצגים בתוצאה, ולכן total שם הוא מספר התוצאות ששרדו את הסינון."),
        },
        "limit": {"default": DEFAULT_LIMIT, "max": int(settings.deep_search_max_limit),
                  "per": "source"},
        "paging": ("אין עימוד: כל מקור מחזיר עד limit תוצאות מדורגות. "
                   "לחיפוש ממוקד יותר צמצמו את השאילתה או הוסיפו מסננים."),
        "filters": {
            "flat": "f_<filter_id>=value: לכל מקור שנבחר ומצהיר על המסנן",
            "scoped": "f_<source_id>.<filter_id>=value: למקור אחד בלבד, גובר על flat",
            "validation": ("מסנן שאף מקור שנבחר אינו מצהיר עליו, או ערך שאינו "
                           "בפורמט של המסנן (format / options), מחזיר 400."),
        },
        "highlight": {
            "markers": [dsq.MARK_OPEN, dsq.MARK_CLOSE],
            "note": "ההתאמה בכותרת ובקטע מוקפת ב-«…». highlight=false מסיר את הסימון.",
        },
        "merge": ("merge=true מוסיף רשימה אחת merged: סבב לפי סדר המקורות "
                  "(תוצאה 1 מכל מקור, אחר כך 2...). זה אינו דירוג רלוונטיות בין מקורות."),
        "total": ("total=null אינו אפס: הספירה לא בוצעה. מספר התוצאות שהוחזרו "
                  "הוא אורך results."),
    }


async def catalog() -> dict:
    """The /sources payload. Only a ``configured`` boolean is exposed — never a
    token value."""
    out = [s.as_dict(configured=deep_search.is_configured(s))
           for s in deep_search_sources.active_sources()]
    await _describe_full_text_sources(out)
    await _list_odata_publishers(out)
    return {"sources": out, "usage": usage_notes()}


@router.get("/sources")
@limiter.limit("60/minute")
async def list_sources(request: Request):
    """The registry the page renders its chips and filter boxes from."""
    _require_enabled()
    return await catalog()


async def _list_odata_publishers(sources: list[dict]) -> None:
    """Fill the מידע לעם publisher filter from the catalog, not from memory.

    The filter shipped with eight organizations read off one facet query. There
    are 44, so the other 36 were unreachable through the UI — a filter that
    quietly cannot express most of its own domain. Same failure as every
    hardcoded coverage label here, and wrong the day it was written.

    Bounded like the coverage fetch: this is the request that draws the search
    UI, so an unreachable odata costs the long menu (falling back to the seeded
    shortlist), never the page.
    """
    from app.services import odata_meta

    entry = next((e for e in sources if e["id"] == "odata"), None)
    if not entry or not entry.get("filters"):
        return
    orgs = await odata_meta.organizations()
    opts = odata_meta.options(orgs, deep_search_sources.ODATA_ORGS)
    for f in entry["filters"]:
        if f["id"] == "organization":
            f["options"] = opts


async def _describe_full_text_sources(sources: list[dict]) -> None:
    """Let each TAG-IT column state its own coverage, and warm it.

    Two hand-written claims about these corpora have already been wrong — a
    coverage note taken from the first page of one query, and a date filter over
    a corpus that was 4/22,036 dated. The service reports doc_count, date range
    and has_dates per scope, so the label comes from the number and the date
    filter is withdrawn when the corpus cannot honour it.

    Warming happens here because this is the request that precedes a search: it
    is the only moment we know a query is coming. Best-effort throughout — if
    TAG-IT is unreachable the static hints stand and the page is unchanged.
    """
    from app.config import settings
    from app.services import tagit_meta

    by_scope: dict[int, dict] = {}
    for s, entry in zip(deep_search_sources.active_sources(), sources):
        if not s.scope_setting:
            continue
        try:
            by_scope[int(getattr(settings, s.scope_setting))] = entry
        except (TypeError, ValueError):
            continue
    if not by_scope:
        return

    tagit_meta.warm_in_background(by_scope)
    # Bounded: this request gates the search button, so it must return whether
    # or not TAG-IT is awake. A cold upstream costs the labels on this load, not
    # the page.
    meta = await tagit_meta.scopes(max_wait=tagit_meta.DEFAULT_MAX_WAIT_S)
    for scope_id, entry in by_scope.items():
        m = meta.get(scope_id)
        label = tagit_meta.coverage_label(m)
        if label:
            entry["hint"] = f"{entry['hint']} · {label}" if entry.get("hint") else label
        if tagit_meta.dates_usable(m) is False and entry.get("filters"):
            entry["filters"] = [f for f in entry["filters"]
                                if f["id"] not in ("date_from", "date_to")] or None


def _strip_marks(text):
    if not isinstance(text, str):
        return text
    return text.replace(dsq.MARK_OPEN, "").replace(dsq.MARK_CLOSE, "")


def merge_interleaved(columns: list[dict]) -> list[dict]:
    """The page's לאורך view: round-robin across columns in request order. The
    same rule as mergeInterleaved in DeepSearchResults.tsx — NOT a relevance
    score across sources (none exists)."""
    lists = [(c["id"], c.get("results") or []) for c in columns]
    longest = max((len(r) for _, r in lists), default=0)
    out = []
    for i in range(longest):
        for sid, rows in lists:
            if i < len(rows):
                out.append({"source": sid, **rows[i]})
    return out


async def run_search(request, q: str, source_ids: list[str] | None, limit,
                     flat: dict | None = None, scoped: dict | None = None, *,
                     highlight: bool = True, merge: bool = False) -> dict:
    """One validated search — the single path behind the API and the MCP.

    Raises SearchRequestError for anything the caller got wrong; source
    failures never raise (they become that column's ``error``).
    """
    query = (q or "").strip()
    if not query:
        raise SearchRequestError("חסר טקסט לחיפוש")
    if len(query) > MAX_QUERY_CHARS:
        raise SearchRequestError(f"השאילתה ארוכה מדי (עד {MAX_QUERY_CHARS} תווים)")
    try:
        n = int(limit) if limit is not None else DEFAULT_LIMIT
    except (TypeError, ValueError):
        raise SearchRequestError("limit חייב להיות מספר שלם") from None
    n = max(1, min(n, int(settings.deep_search_max_limit)))

    wanted = [s.strip() for s in (source_ids or []) if s and s.strip()]
    known = {s.id for s in deep_search_sources.active_sources()}
    unknown = [s for s in wanted if s not in known]
    if unknown:
        raise SearchRequestError(
            f"מקורות לא מוכרים: {', '.join(unknown)}. "
            f"מקורות זמינים: {', '.join(sorted(known))}")
    chosen = deep_search_sources.resolve(wanted)
    if not chosen:
        raise SearchRequestError("לא נמצאו מקורות תואמים")
    try:
        by_source = deep_search_filters.resolve(chosen, flat, scoped)
    except deep_search_filters.FilterError as e:
        raise SearchRequestError(str(e)) from None

    columns = await deep_search.fan_out(request, chosen, query, n, by_source=by_source)
    for col in columns:
        # Echo what each source actually received, so a caller can see that a
        # flat filter reached the sources it meant (and only those).
        col["filters"] = by_source.get(col["id"], {})
        if not highlight:
            for card in col.get("results") or []:
                card["title"] = _strip_marks(card.get("title"))
                card["snippet"] = _strip_marks(card.get("snippet"))
    out = {"query": query, "limit": n, "sources": columns}
    if merge:
        out["merged"] = merge_interleaved(columns)
    return out


@router.get("/search")
@limiter.limit("60/minute")
async def search(
    request: Request,
    q: str = Query(..., description="טקסט חופשי לחיפוש בכל המקורות, כולל אופרטורים"),
    sources: str = Query("", description="רשימת מזהי מקורות מופרדת בפסיקים; ריק ⇒ הכול"),
    limit: int = Query(DEFAULT_LIMIT, ge=1, le=50, description="תוצאות לכל מקור"),
    highlight: bool = Query(True, description="false ⇒ בלי סימוני «…» סביב ההתאמה"),
    merge: bool = Query(False, description="true ⇒ גם רשימה מאוחדת merged (סבב בין המקורות)"),
):
    # No `db` dependency on purpose: each local source opens its own session in
    # deep_search._local_caller, because several may run concurrently and an
    # AsyncSession is not safe to share across a gather.
    _require_enabled()
    flat, scoped = deep_search_filters.split_query_params(request.query_params.multi_items())
    try:
        return await run_search(request, q, (sources or "").split(","), limit,
                                flat, scoped, highlight=highlight, merge=merge)
    except SearchRequestError as e:
        raise HTTPException(status_code=400, detail=str(e)) from None
