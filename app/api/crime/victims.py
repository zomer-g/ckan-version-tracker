"""Crime that does not depend on a police case: /victims (the CBS survey) and /severe."""
from urllib.parse import quote

from fastapi import APIRouter
from fastapi.responses import Response

from app.api.crime.police import _ready
from app.services.crime import severe, victims

router = APIRouter()


@router.get("/victims")
def get_victims(response: Response) -> dict:
    """Every figure of the survey, each with the publisher's mark of its reliability."""
    response.headers["Cache-Control"] = "public, max-age=3600"
    return victims.view()


@router.get("/victims/police")
def get_beside_police() -> dict:
    """Three household offences beside the police cases of the same months. 503 until the cases are loaded."""
    _ready()
    return victims.beside_police()


@router.get("/severe")
def get_severe(response: Response) -> dict:
    """Hospital admissions after violence, and homicide victims."""
    response.headers["Cache-Control"] = "public, max-age=3600"
    return severe.view()


def _csv(text: str, ascii_name: str, name: str) -> Response:
    return Response(text, media_type="text/csv; charset=utf-8", headers={
        "Content-Disposition": f"attachment; filename=\"{ascii_name}.csv\"; filename*=UTF-8''{quote(name)}.csv"})


@router.get("/victims/download.csv")
def download_victims() -> Response:
    return _csv(victims.download(), "crime-victims", "נפגעי עבירה")


@router.get("/severe/download.csv")
def download_severe() -> Response:
    return _csv(severe.download(), "crime-severe", "אלימות קשה")
