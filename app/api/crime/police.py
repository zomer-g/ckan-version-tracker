"""Stage 1, the police files: /map, /trend, /search, /breakdown.

One filter (``PoliceFilter``) for all of them and for the downloads. The figures
are in memory (services/crime/police*.py); until they are, 503.
"""
import csv
import io
import os

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import FileResponse, Response, StreamingResponse

from app.rate_limit import limiter
from app.services.crime import police, police_geo, police_query, police_refresh, timeline

router = APIRouter()
_CACHE = {"Cache-Control": "public, max-age=3600"}


def _ready() -> None:
    police_refresh.check_soon()
    if not police.is_ready():
        raise HTTPException(status_code=503, headers={"Retry-After": "60"},
                            detail="נתוני המשטרה נטענים. נסו שוב בעוד כמה דקות.")


def police_filter(
    settlement: int | None = Query(None, description="סמל יישוב (למ\"ס) או סמל מועצה אזורית"),
    area: int | None = Query(None, description="אזור סטטיסטי, חלוקת 2011, 8 ספרות"),
    station: str | None = Query(None, max_length=80, description="שם אזור התחנה"),
    group: int | None = Query(None, description="קוד קבוצת עבירות"),
    offence_type: int | None = Query(None, alias="type", description="קוד סוג עבירה"),
    year_from: int | None = Query(None, ge=2000, le=2100),
    year_to: int | None = Query(None, ge=2000, le=2100),
) -> police_query.Filter:
    _ready()
    return police_query.Filter(settlement=settlement, area=area, station=station, group=group,
                               type=offence_type, year_from=year_from, year_to=year_to)


def _answer(fn, *args, **kw):
    try:
        return fn(*args, **kw)
    except police_query.Refused as e:
        raise HTTPException(status_code=422, detail=str(e))


def _csv(name: str, header: list[str], rows) -> Response:
    buf = io.StringIO()
    buf.write("\ufeff")
    w = csv.writer(buf)
    w.writerow(header)
    w.writerows(rows)
    return Response(buf.getvalue(), media_type="text/csv; charset=utf-8",
                    headers={"Content-Disposition": f'attachment; filename="{name}.csv"'})


# Plain ``def`` routes: they read memory and files, on the thread pool.

@router.get("/police")
@limiter.limit("60/minute")
def police_options(request: Request, response: Response):
    """What the filter can be set to: years, offence groups and types, places."""
    _ready()
    response.headers.update(_CACHE)
    return police_query.options()


@router.get("/map")
@limiter.limit("60/minute")
def police_map(request: Request, response: Response, level: str = Query("settlement"),
               format: str = Query("json", pattern="^(json|csv)$"),
               f: police_query.Filter = Depends(police_filter)):
    """Cases per statistical area, settlement or station area."""
    out = _answer(police_query.map_view, level, f)
    if format == "csv":
        return _csv(f"crime-map-{level}", ["code", "name", "cases", "population", "cases_per_1000"],
                    ([i["code"], i["name"], i["label"] if i["small"] else i["count"],
                      i["population"], i["rate"]] for i in out["items"]))
    response.headers.update(_CACHE)
    return out


@router.get("/map/timeline")
@limiter.limit("60/minute")
def police_timeline(request: Request, response: Response, level: str = Query("settlement"),
                    grain: str = Query("year"), format: str = Query("json", pattern="^(json|csv)$"),
                    f: police_query.Filter = Depends(police_filter)):
    """Every place in every period: by settlement and year from 2010, else from 2021."""
    out = _answer(timeline.view, level, f, grain)
    if format == "csv":
        return _csv(f"crime-timeline-{level}",
                    ["code", "name", "year", "quarter", "cases", "cases_per_1000", "source"],
                    timeline.csv_rows(out))
    response.headers.update(_CACHE)
    return out


@router.get("/map/shapes")
@limiter.limit("30/minute")
def police_shapes(request: Request, level: str = Query("settlement")):
    """The shapes of one level, as GeoJSON."""
    _ready()
    path = os.path.join(police.directory(), f"geo_{level}.json")
    if level not in police_geo.LEVELS or not os.path.exists(path):
        raise HTTPException(status_code=404, detail="אין שכבת גבולות לרמה הזאת.")
    return FileResponse(path, media_type="application/geo+json",
                        headers={"Cache-Control": "public, max-age=86400"})


@router.get("/trend")
@limiter.limit("60/minute")
def police_trend(request: Request, response: Response, grain: str = Query("quarter"),
                 format: str = Query("json", pattern="^(json|csv)$"),
                 f: police_query.Filter = Depends(police_filter)):
    """Cases per quarter or per year."""
    out = _answer(police_query.trend_view, f, grain)
    if format == "csv":
        return _csv("crime-trend", ["year", "quarter", "cases"],
                    ([d["year"], d["quarter"] or "", d["label"] if d["small"] else d["count"]]
                     for d in out["data"]))
    response.headers.update(_CACHE)
    return out


@router.get("/breakdown")
@limiter.limit("60/minute")
def police_breakdown(request: Request, response: Response,
                     f: police_query.Filter = Depends(police_filter)):
    """Cases per offence group, or per type inside the chosen group."""
    response.headers.update(_CACHE)
    return _answer(police_query.breakdown_view, f)


@router.get("/search")
@limiter.limit("60/minute")
def police_search(request: Request, limit: int = Query(50, ge=1, le=police_query.PAGE_MAX),
                  offset: int = Query(0, ge=0, le=100_000),
                  f: police_query.Filter = Depends(police_filter)):
    """The published rows, one per offence."""
    return _answer(police_query.search_view, f, limit, offset)


@router.get("/search.csv")
@limiter.limit("6/minute")
def police_search_csv(request: Request, f: police_query.Filter = Depends(police_filter)):
    """The published rows under the filter, as published, up to 50,000."""
    return StreamingResponse(police_query.csv_rows(f), media_type="text/csv; charset=utf-8",
                             headers={"Content-Disposition": 'attachment; filename="crime-records.csv"'})
