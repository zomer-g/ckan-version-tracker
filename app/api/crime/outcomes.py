"""Stage 3, what happens after the case: /outcomes/...."""
from urllib.parse import quote

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import StreamingResponse

from app.services.crime import outcomes

router = APIRouter()


@router.get("/outcomes/topics")
def list_topics() -> dict:
    """Topics with their measures, places, years, notes and sources."""
    return {"topics": outcomes.topics()}


@router.get("/outcomes/series")
def get_series(
    topic: str, measure: str,
    place: str = Query("", max_length=100),
    group: str = Query("", max_length=200),
    kind: str = Query("", max_length=300),
    grain: str = "year",
    first: int | None = Query(None, alias="from", ge=2000, le=2100),
    last: int | None = Query(None, alias="to", ge=2000, le=2100),
) -> dict:
    """One measure over time, and the table beside it. Counts of 1-4 are not given."""
    try:
        return outcomes.series(topic, measure, place, group, kind, grain, first, last)
    except outcomes.BadRequest as e:
        raise HTTPException(400, str(e)) from e


@router.get("/outcomes/download.csv")
def download(topic: str, place: str = Query("", max_length=100), grain: str = "year"):
    """The topic's computed rows, for one place or for all. The source files are linked in /topics."""
    try:
        lines = outcomes.download(topic, place, grain)
        first = next(lines)             # a bad request fails here, before the headers are sent
    except outcomes.BadRequest as e:
        raise HTTPException(400, str(e)) from e

    def body():
        yield first
        yield from lines

    name = quote(f"{outcomes.TOPICS[topic]['title']}.csv")
    return StreamingResponse(body(), media_type="text/csv; charset=utf-8",
                             headers={"Content-Disposition": f"attachment; filename=\"crime-{topic}.csv\"; "
                                                             f"filename*=UTF-8''{name}"})
