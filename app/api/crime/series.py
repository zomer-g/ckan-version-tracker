"""Stage 2, settlement series 2010 onwards.

    GET /api/crime/series                       places, groups, years, source files
    GET /api/crime/series?place=70&group=…      one place, year by year
    GET /api/crime/compare?places=70,8300&group=…   up to five places
    GET /api/crime/compare?places=70&type=701       one offence type, from 2021
    GET /api/crime/compare?places=70&peers=true     a place against similar ones

Counts of 1-4 are hidden and rates need 1,000 residents (services/crime/model.py).
Places come back in the order asked for or by name: there is no ranking.
"""
from fastapi import APIRouter, HTTPException, Query, Request

from app.rate_limit import limiter
from app.services.crime import series as svc

router = APIRouter()


def _check(d: dict, codes: list[str], group: str) -> None:
    unknown = [c for c in codes if c not in d["info"]]
    if unknown:
        raise HTTPException(404, f"אין סדרה ליישוב {', '.join(unknown)[:80]}")
    if not svc.known_group(d, group):
        raise HTTPException(400, "קבוצת עבירות לא מוכרת")


# Plain functions: the first call reads files, so it runs in the thread pool.
@router.get("/series")
@limiter.limit("60/minute")
def get_series(request: Request, place: str = Query("", max_length=8),
               group: str = Query("", max_length=60)):
    d = svc.data()
    if not place:
        return svc.catalogue(d)
    _check(d, [place], group)
    return {**svc.meta(d), "group": group, "series": svc.series(d, place, group)}


@router.get("/compare")
@limiter.limit("60/minute")
def get_compare(request: Request, places: str = Query(..., max_length=60),
                group: str = Query("", max_length=60), peers: bool = False,
                offence_type: int | None = Query(None, alias="type", description="קוד סוג עבירה, מ-2021")):
    codes = list(dict.fromkeys(c.strip() for c in places.split(",") if c.strip()))
    if not codes:
        raise HTTPException(400, "חסר יישוב")
    if len(codes) > svc.MAX_PLACES or (peers and len(codes) > 1):
        raise HTTPException(400, f"עד {svc.MAX_PLACES} יישובים, או יישוב אחד מול דומים לו")
    d = svc.data()
    _check(d, codes, group)
    if offence_type is not None and offence_type not in {t["code"] for t in svc.offence_types()}:
        raise HTTPException(400, "אין פילוח לסוג העבירה הזה")
    return svc.compare(d, codes, group, peers, offence_type)
