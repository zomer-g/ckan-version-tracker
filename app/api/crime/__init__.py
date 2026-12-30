"""/api/crime: one router per stage, so parallel work never edits one file."""
from fastapi import APIRouter

from app.api.crime import outcomes, police, series, sources, victims

router = APIRouter(prefix="/api/crime", tags=["crime"])
for _part in (police, series, outcomes, sources, victims):
    # An empty router would add nothing; each stage adds its own routes.
    router.include_router(_part.router)
