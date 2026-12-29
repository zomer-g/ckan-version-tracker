"""Stage 4, the library of sources.

    GET  /api/crime/sources        search and filter, a page at a time, with facets
    GET  /api/crime/sources.csv    the same filters, every match, copies included
    POST /api/crime/sources/load   admin: replace the table with the checked-in list
"""
import asyncio
import csv
import io

from fastapi import APIRouter, Depends, Query, Request, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.dependencies import get_admin_user
from app.database import get_db
from app.models.user import User
from app.rate_limit import limiter
from app.services.crime import sources as lib

router = APIRouter()

CSV_HEADERS = {
    "source_id": "מזהה", "kind": "סוג", "tier": "ליבה / משיק", "title": "שם", "file": "קובץ",
    "sheet": "גיליון", "link": "קישור", "body": "הגוף שענה", "uploader": "מי העלה",
    "years": "שנים", "rows": "שורות", "units": "יחידת ספירה", "areas": "רמה גאוגרפית",
    "grain": "רמת זמן", "classification": "סיווג עבירות", "format": "פורמט",
    "coverage": "כיסוי שנמדד", "preference": "מועדף", "preference_reason": "הסבר להעדפה",
    "copy_of": "עותק של", "notes": "הערות", "checked": "איך נבדק", "sql_table": "טבלת SQL",
}
_LABELS = {"kind": lib.KINDS, "tier": lib.TIERS, "preference": lib.PREFERENCES,
           "checked": lib.CHECKED}


class Filters:
    def __init__(
        self,
        q: str | None = Query(None, max_length=200),
        body: str | None = Query(None, max_length=100),
        year_from: int | None = Query(None, ge=1948, le=2100),
        year_to: int | None = Query(None, ge=1948, le=2100),
        unit: str | None = Query(None, max_length=60),
        area: str | None = Query(None, max_length=60),
        tier: str | None = Query(None, max_length=16),
        format: str | None = Query(None, max_length=30),
        kind: str | None = Query(None, max_length=16),
        preference: str | None = Query(None, max_length=16),
        checked: str | None = Query(None, max_length=8),
        source: str | None = Query(None, max_length=80, description="source_id"),
        used: bool = Query(False, description="רק מקורות שהמפות והגרפים נשענים עליהם"),
    ):
        self.args = {k: v for k, v in locals().items() if k not in ("self", "used")}
        self.used = used

    async def search(self, rows: list[dict]):
        # The first call reads files, so it goes to a thread.
        only = await asyncio.to_thread(lib.used_ids) if self.used else None
        return lib.search(rows, only=only, **self.args)


def _cell(col: str, value):
    if value is None:
        return ""
    if col in _LABELS:
        return _LABELS[col].get(value, value)
    # File names come from outside; a spreadsheet must not run one as a formula.
    if isinstance(value, str) and value[:1] in "=+-@\t\r":
        return "'" + value
    return value


@router.get("/sources")
@limiter.limit("60/minute")
async def list_sources(
    request: Request,
    f: Filters = Depends(),
    page: int = Query(1, ge=1, le=10_000),
    per_page: int = Query(50, ge=1, le=200),
    db: AsyncSession = Depends(get_db),
):
    rows = await lib.all_rows(db)
    found, facets = await f.search(rows)
    start = (page - 1) * per_page
    return {
        "loaded": bool(rows),
        "total": len(found),
        "copies": sum(len(r["copies"]) for r in found),
        "page": page,
        "pages": max(1, -(-len(found) // per_page)),
        "reviewed": lib.REVIEWED[:10],
        "facets": facets,
        "rows": found[start:start + per_page],
    }


@router.get("/sources.csv")
@limiter.limit("10/minute")
async def sources_csv(request: Request, f: Filters = Depends(),
                      db: AsyncSession = Depends(get_db)):
    found, _ = await f.search(await lib.all_rows(db))
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(CSV_HEADERS.values())
    for main in found:
        for r in (main, *main["copies"]):
            w.writerow([_cell(c, r[c]) for c in CSV_HEADERS])
    return Response(
        content="\ufeff" + buf.getvalue(), media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": 'attachment; filename="crime_sources.csv"'},
    )


@router.post("/sources/load")
@limiter.limit("6/minute")
async def load_sources(request: Request, user: User = Depends(get_admin_user),
                       db: AsyncSession = Depends(get_db)):
    return {"loaded": await lib.load(db)}
