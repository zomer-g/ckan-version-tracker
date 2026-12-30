"""/api/aviation: NOTAMs, the AIP documents and the airspace layers."""
from fastapi import APIRouter, HTTPException, Request, Response
from fastapi.responses import FileResponse, JSONResponse

from app.rate_limit import limiter
from app.services import aviation

router = APIRouter(prefix="/api/aviation", tags=["aviation"])
_LIVE = {"Cache-Control": "public, max-age=300"}
_FILE = {"Cache-Control": "public, max-age=3600"}


@router.get("/notams")
@limiter.limit("60/minute")
async def notams(request: Request, response: Response):
    """The NOTAMs the source listed last, each with its state at this moment (UTC)."""
    out = await aviation.notams()
    response.headers.update(_LIVE)
    return out


@router.get("/notams.geojson")
@limiter.limit("60/minute")
async def notams_geojson(request: Request):
    """The NOTAMs in force now that have a shape, as GeoJSON (WGS-84). Not for navigation."""
    return JSONResponse(aviation.notams_geojson(await aviation.notams()),
                        media_type="application/geo+json", headers=_LIVE)


@router.get("/documents")
@limiter.limit("60/minute")
async def documents(request: Request, response: Response):
    """The files of the domestic AIP, as the Authority's page lists them."""
    out = await aviation.documents()
    response.headers.update(_LIVE)
    return out


@router.get("/layers")
@limiter.limit("60/minute")
def layers(request: Request, response: Response):
    """The airspace layers, with how many records of each were checked."""
    response.headers.update(_FILE)
    return aviation.layer_index()


@router.get("/layers/{key}.geojson")
@limiter.limit("120/minute")
def layer(request: Request, key: str):
    """One layer as GeoJSON (WGS-84). Not for navigation.

    An area's limits are text (``lower``, ``upper``) and, for drawing in 3D,
    metres (``lower_m``, ``upper_m``) with what they are measured from
    (``lower_ref``, ``upper_ref``): ``amsl``, ``ground``, ``surface`` (ground or
    sea), ``pressure`` (a flight level, so not a fixed height) or ``unlimited``
    (no number). A record whose source gave no limit has no such fields.

    The planning layers (those with a ``dataset_id`` in the list) have ``base_m``
    and ``edge_m`` instead: the height of a sloping surface at its two ends. A
    surface with no single height at its start has ``edge_m`` alone.
    """
    path = aviation.layer_path(key)
    if path is None:
        raise HTTPException(status_code=404, detail="אין שכבה כזאת.")
    return FileResponse(path, media_type="application/geo+json",
                        filename=f"aviation-{key}.geojson", content_disposition_type="inline",
                        headers=_FILE)


@router.get("/sources/{key}.json")
@limiter.limit("60/minute")
def sources(request: Request, response: Response, key: str):
    """The passages of the AIP a layer was read from, cut out as pictures.

    ``areas`` lists the pictures of each record, with the page of the document each
    was cut from. A record is listed by its ``designator``, by its ``name`` when it has
    none, and by "designator|name" when two share one.
    """
    out = aviation.sources(key)
    if out is None:
        raise HTTPException(status_code=404, detail="אין קטעי מקור לשכבה הזאת.")
    response.headers.update(_FILE)
    return out


@router.get("/sources/{key}/{file}")
@limiter.limit("120/minute")
def source_picture(request: Request, key: str, file: str):
    """One passage as a WebP picture, as the document prints it."""
    path = aviation.source_path(key, file)
    if path is None:
        raise HTTPException(status_code=404, detail="אין קטע מקור כזה.")
    return FileResponse(path, media_type="image/webp", content_disposition_type="inline", headers=_FILE)
