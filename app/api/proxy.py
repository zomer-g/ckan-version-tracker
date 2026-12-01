import logging

import httpx
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.rate_limit import limiter
from app.services import hebrew_search, home_catalog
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
    db: AsyncSession = Depends(get_db),
):
    """data.gov.il's answer, re-ranked by OVER's relevance score.

    Each result also says whether OVER already tracks it (``over_tracked``),
    so the home page can list it with the site's own results instead of
    offering to request it again."""
    data = await _upstream(ckan_client.package_search(query=q, rows=rows, start=start))
    results = data.get("results") or []
    if q.strip() and not q.lstrip().lower().startswith(("http://", "https://")):
        results = hebrew_search.rank_ckan_results(q, results)
    tracked = await _tracked_ckan_ids(db)
    results = [{**r, "over_tracked": bool({r.get("id"), r.get("name")} & tracked)} for r in results]
    return {**data, "results": results}


async def _tracked_ckan_ids(db: AsyncSession) -> set[str]:
    """CKAN ids and names of the datasets on the home catalog (cached, see
    home_catalog). Both, because some tracked datasets hold the CKAN *name* in
    ``ckan_id`` (e.g. "shape"), so an id-only match missed them and the home
    page offered an already-tracked dataset for tracking again."""
    try:
        catalog = await home_catalog.get_catalog(db)
    except Exception:  # noqa: BLE001 — a flag, never a reason to fail the search
        logger.warning("ckan proxy: home catalog unavailable", exc_info=True)
        return set()
    keys = set()
    for e in catalog["entries"]:
        keys.update(k for k in (e["card"].get("ckan_id"), e["card"].get("ckan_name")) if k)
    return keys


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
