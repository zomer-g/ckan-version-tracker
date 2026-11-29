import logging

import httpx
from fastapi import APIRouter, HTTPException, Query, Request

from app.rate_limit import limiter
from app.services.ckan_client import ckan_client

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/ckan", tags=["ckan-proxy"])


async def _upstream(call):
    """Run a data.gov.il call; its failures are ITS failures, not ours.

    Every upstream error used to surface as a 500, which reads as a bug here and
    tells a client nothing. A missing package is a 404, a slow upstream a 504,
    anything else from upstream a 502.
    """
    try:
        return await call
    except httpx.HTTPStatusError as e:
        if e.response is not None and e.response.status_code == 404:
            raise HTTPException(status_code=404, detail="Not found on data.gov.il")
        logger.warning("ckan proxy: upstream answered %s",
                       e.response.status_code if e.response is not None else "?")
        raise HTTPException(status_code=502, detail="data.gov.il returned an error")
    except httpx.TimeoutException:
        raise HTTPException(status_code=504, detail="data.gov.il did not answer in time")
    except RuntimeError:  # ckan_client: the API answered success=false
        raise HTTPException(status_code=502, detail="data.gov.il returned an error")
    except httpx.HTTPError as e:
        logger.warning("ckan proxy: upstream unreachable: %s", type(e).__name__)
        raise HTTPException(status_code=502, detail="data.gov.il is unreachable")


@router.get("/search")
@limiter.limit("30/minute")
async def search_datasets(
    request: Request,
    q: str = Query("", description="Search query"),
    rows: int = Query(20, ge=1, le=100),
    start: int = Query(0, ge=0),
):
    return await _upstream(ckan_client.package_search(query=q, rows=rows, start=start))


@router.get("/dataset/{id_or_name}")
@limiter.limit("60/minute")
async def get_dataset(
    request: Request,
    id_or_name: str,
):
    return await _upstream(ckan_client.package_show(id_or_name))


@router.get("/organizations")
@limiter.limit("10/minute")
async def list_organizations(
    request: Request,
):
    return await _upstream(ckan_client.organization_list(all_fields=True))
