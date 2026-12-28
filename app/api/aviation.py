"""/api/aviation: NOTAMs, the AIP documents and the airspace layers."""
from fastapi import APIRouter, HTTPException, Request, Response
from fastapi.responses import FileResponse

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
    """One layer as GeoJSON (WGS-84). Not for navigation."""
    path = aviation.layer_path(key)
    if path is None:
        raise HTTPException(status_code=404, detail="אין שכבה כזאת.")
    return FileResponse(path, media_type="application/geo+json",
                        filename=f"aviation-{key}.geojson", content_disposition_type="inline",
                        headers=_FILE)
