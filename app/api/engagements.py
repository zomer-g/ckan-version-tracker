"""Public read API for דוחות התקשרויות — the government's engagement reports,
unified into one table (see app/services/engagements.py).

Endpoints (public, rate-limited):
    GET /api/engagements/stats            what is loaded, from which version
    GET /api/engagements/search?…         engagements, each from its latest report
                                          (history=true: every report it appears in)
    GET /api/engagements/row/{id}         one row, every field with the header it came
                                          from, and the engagement's history
    GET /api/engagements/payments?…       payments to lawyers (הסנגוריה / הסיוע המשפטי)
    GET /api/engagements/publishers       publishers with files/rows/years
    GET /api/engagements/files?…          the source files and how each was mapped
    GET /api/engagements/unmapped         headers no synonym maps, by file count
    GET /api/engagements/schema           the unified schema and the synonym table

Admin:
    POST /api/engagements/admin/load      (re)load from the dataset's latest version
    GET  /api/engagements/admin/state     the last load's report

Each row links back to its source: ``version_url`` (the version on OVER it was
loaded from) and ``source_url`` (the Excel file on gov.il), plus the file name,
sheet and original row number.
"""
from __future__ import annotations

import logging

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Path, Query, Request

from app.auth.dependencies import get_admin_user
from app.models.user import User
from app.rate_limit import limiter
from app.services import append_store, engagements

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/engagements", tags=["engagements"])

SOURCE = {
    "source": "דוחות התקשרויות של משרדי הממשלה — מאגר התשובות ב-gov.il, דרך גרסאות לעם",
    "source_url": engagements.SOURCE_URL,
    "dataset_url": engagements.VERSIONS_URL,
    "page_url": engagements.PAGE_URL,
    "processed": True,
    "tables": {"rows": engagements.ROWS_TABLE, "files": engagements.FILES_TABLE,
               "payments": engagements.PAYMENTS_TABLE},
}


async def _require_ready() -> None:
    if not append_store.is_configured() or not await engagements.is_ready():
        raise HTTPException(status_code=503, detail="דוחות ההתקשרויות עדיין לא נטענו.")


class Filters:
    """The filter, declared once (search page, API and MCP tool share it)."""

    def __init__(
        self,
        q: str | None = Query(None, max_length=200,
                              description='טקסט חופשי — כל מילה חייבת להופיע; "ביטוי במירכאות"'),
        supplier: str | None = Query(None, max_length=120, description="שם הספק (חלקי)"),
        supplier_id: str | None = Query(None, max_length=20, description='ח"פ / ת"ז של הספק (מדויק)'),
        publisher: str | None = Query(None, max_length=120, description="המשרד / הגוף המפרסם (חלקי)"),
        procurement_method: str | None = Query(None, max_length=80, description="אופן הרכישה (חלקי)"),
        exempt: bool | None = Query(None, description="רק התקשרויות בפטור ממכרז"),
        year_from: int | None = Query(None, ge=2000, le=2100, description="שנת הדוח, מ-"),
        year_to: int | None = Query(None, ge=2000, le=2100, description="שנת הדוח, עד"),
        quarter: int | None = Query(None, ge=1, le=4, description="רבעון הדוח"),
        min_value: float | None = Query(None, ge=0, description="ערך הזמנה מינימלי"),
        max_value: float | None = Query(None, ge=0, description="ערך הזמנה מקסימלי"),
        date_from: str | None = Query(None, pattern=r"^\d{4}-\d{2}-\d{2}$", description="תאריך הזמנה, מ-"),
        date_to: str | None = Query(None, pattern=r"^\d{4}-\d{2}-\d{2}$", description="תאריך הזמנה, עד"),
        currency: str | None = Query(None, pattern=r"^[A-Za-z]{3}$", description="מטבע (ILS, USD…)"),
        file: str | None = Query(None, pattern=r"^[0-9a-f]{64}$", description="רק שורות מקובץ אחד (sha256)"),
        history: bool = Query(False, description="כל ההופעות של כל התקשרות, לא רק מהדוח האחרון"),
        key: str | None = Query(None, max_length=300, description="רק ההופעות של התקשרות אחת (engagement_key)"),
    ):
        self.values = {
            "q": q, "supplier": supplier, "supplier_id": supplier_id, "publisher": publisher,
            "procurement_method": procurement_method, "exempt": exempt or None,
            "year_from": year_from, "year_to": year_to, "quarter": quarter,
            "min_value": min_value, "max_value": max_value,
            "date_from": date_from, "date_to": date_to, "currency": currency, "file": file,
            "history": history or None, "key": key,
        }

    def as_dict(self) -> dict:
        return {k: v for k, v in self.values.items()
                if v is not None and (not isinstance(v, str) or v.strip())}


@router.get("/stats")
@limiter.limit("60/minute")
async def engagements_stats(request: Request):
    await _require_ready()
    return {**SOURCE, **await engagements.stats(), "caveats": engagements.CAVEATS}


@router.get("/search")
@limiter.limit("60/minute")
async def engagements_search(
    request: Request,
    f: Filters = Depends(),
    sort: str = Query("value_desc", pattern=r"^(" + "|".join(engagements.SORTS) + r")$"),
    limit: int = Query(50, ge=1, le=engagements.MAX_LIMIT),
    offset: int = Query(0, ge=0, le=100_000),
):
    await _require_ready()
    q = f.as_dict()
    try:
        res = await engagements.search(q, limit=limit, offset=offset, sort=sort)
    except ValueError as e:
        raise HTTPException(status_code=422, detail=str(e))
    return {**SOURCE, "query": q, **res, "caveats": engagements.CAVEATS}


@router.get("/row/{row_id}")
@limiter.limit("120/minute")
async def engagements_row(request: Request, row_id: int = Path(..., ge=1, le=10**12)):
    await _require_ready()
    r = await engagements.get_row(row_id)
    if not r:
        raise HTTPException(status_code=404, detail="לא נמצאה שורה כזו")
    return {**SOURCE, "row": r}


@router.get("/publishers")
@limiter.limit("30/minute")
async def engagements_publishers(request: Request):
    await _require_ready()
    rows = await engagements.publishers()
    return {**SOURCE, "data": rows, "count": len(rows)}


@router.get("/files")
@limiter.limit("30/minute")
async def engagements_files(
    request: Request,
    status: str | None = Query(None, pattern=r"^(loaded|no_header|empty|not_excel|error)$"),
    q: str | None = Query(None, max_length=120),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0, le=100_000),
):
    await _require_ready()
    return {**SOURCE, **await engagements.files(status=status, q=q, limit=limit, offset=offset)}


@router.get("/unmapped")
@limiter.limit("30/minute")
async def engagements_unmapped(request: Request):
    await _require_ready()
    return {**SOURCE, "headers": await engagements.unmapped_headers()}


@router.get("/payments")
@limiter.limit("60/minute")
async def engagements_payments(
    request: Request,
    q: str | None = Query(None, max_length=200, description="שם עורך הדין או מספר החשבון"),
    publisher: str | None = Query(None, max_length=60, description="הסנגוריה הציבורית / הסיוע המשפטי"),
    payee_code: str | None = Query(None, max_length=20),
    year_from: int | None = Query(None, ge=2000, le=2100),
    year_to: int | None = Query(None, ge=2000, le=2100),
    quarter: int | None = Query(None, ge=1, le=4),
    min_amount: float | None = Query(None, ge=0),
    sort: str = Query("amount_desc", pattern=r"^(" + "|".join(engagements.PAYMENT_SORTS) + r")$"),
    limit: int = Query(50, ge=1, le=engagements.MAX_LIMIT),
    offset: int = Query(0, ge=0, le=100_000),
):
    """Payments to lawyers, one row per payee per quarterly report."""
    await _require_ready()
    f = {k: v for k, v in {"q": q, "publisher": publisher, "payee_code": payee_code,
                            "year_from": year_from, "year_to": year_to, "quarter": quarter,
                            "min_amount": min_amount}.items() if v not in (None, "")}
    res = await engagements.search_payments(f, limit=limit, offset=offset, sort=sort)
    return {**SOURCE, "query": f, **res, "caveats": engagements.PAYMENT_CAVEATS}


@router.get("/schema")
@limiter.limit("60/minute")
async def engagements_schema(request: Request):
    return {**SOURCE, "columns": engagements.schema_doc(), "synonyms": engagements.mapping_table(),
            "payment_columns": engagements.payment_schema_doc(),
            "payment_synonyms": engagements.payment_mapping_table(),
            "parser_version": engagements.PARSER_VERSION}


# ── admin ───────────────────────────────────────────────────────────────────

async def _load_bg(force: bool, limit: int | None) -> None:
    from app.database import async_session
    try:
        async with async_session() as db:
            out = await engagements.load(db, force=force, limit=limit)
        logger.info("engagements load: %s", {k: v for k, v in out.items() if k != "unmatched_members"})
    except Exception:  # noqa: BLE001
        logger.exception("engagements load failed")


@router.post("/admin/load")
@limiter.limit("6/minute")
async def engagements_load(
    request: Request,
    background_tasks: BackgroundTasks,
    force: bool = False,
    limit: int | None = Query(None, ge=1, le=100_000),
    user: User = Depends(get_admin_user),
):
    """Load the reports from the dataset's latest version. Only new or changed
    files are parsed unless ``force``. Progress: GET /api/engagements/admin/state."""
    if not append_store.is_configured():
        raise HTTPException(status_code=409, detail="Append DB is not configured")
    if engagements.load_state()["running"]:
        raise HTTPException(status_code=409, detail="a load is already running")
    background_tasks.add_task(_load_bg, force, limit)
    logger.info("engagements load started by %s (force=%s limit=%s)", user.email, force, limit)
    return {"status": "started", "force": force, "limit": limit}


@router.get("/admin/state")
@limiter.limit("30/minute")
async def engagements_load_state(request: Request, user: User = Depends(get_admin_user)):
    return engagements.load_state()
