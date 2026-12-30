"""Building models read from permit plans, and the plans themselves.

Read side (public). מפה לעם (omap.org.il) draws the models from ``/export``:

* ``GET /api/building-models``                        a page of the published models, with the filters
* ``GET /api/building-models/export``                 every published model, whole (ETag)
* ``GET /api/building-models/{id}``                   one model with its plans and parcels
* ``GET /api/building-models/{id}/geojson``           its floors as a WGS84 file
* ``GET /api/building-models/plans/{id}/download``    302 to the plan file
* ``GET /api/building-models/files``                  building files whose plans are kept, still with no model

Write side, only with an API key of scope ``models``:

* ``POST /api/building-models/plans``                 register a file; answers a PUT address
* ``POST /api/building-models/plans/{id}/complete``   check the stored bytes (size, sha256)
* ``POST /api/building-models/files``                 publish a building file for its plans, model or not
* ``DELETE /api/building-models/files``               take it off the site
* ``PUT  /api/building-models/{id}``                  add or replace a model and its plans
* ``DELETE /api/building-models/{id}``                take a model off the site

Two rules: a model is published only with a plan file anyone can download
(may_miss_plan names the exceptions), and there is one copy of each model, so PUT
replaces it for good and checks it first. Contract: docs/building-models-api.md.
"""
import asyncio
import hashlib
import json
import logging
import math
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from fastapi.responses import RedirectResponse
from pydantic import BaseModel, Field, field_validator
from sqlalchemy import and_, delete, false, func, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import defer

from app.database import get_db, release_connection
from app.models.building_model import (BuildingFile, BuildingModel, BuildingModelParcel,
                                       BuildingModelPlan, BuildingPlan)
from app.rate_limit import limiter
from app.services import building_model_catalog as catalog
from app.services import building_model_filters as filters
from app.services import building_model_links as links
from app.services import building_models as B
from app.services.storage_client import storage_client

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/building-models", tags=["building-models"])

SCOPE = "models"
NO_MODEL = "אין כאן מודל בכתובת הזו."
MAX_BODY = 1_500_000          # characters; app/main.py refuses bodies over 2 MB
_hashing = asyncio.Semaphore(2)
_export: dict = {"version": None, "body": b""}
_export_lock = asyncio.Lock()


def require_models_key(request: Request):
    """403 unless the request carries a verified key of scope ``models``."""
    p = getattr(request.state, "api_key", None)
    if p is None or SCOPE not in p.scopes:
        raise HTTPException(403, "נקודת הקצה הזו פתוחה רק למפתח API עם הרשאת models.")
    return p


class PlanIn(BaseModel):
    city: str
    tik: str = Field(..., min_length=1, max_length=40)
    doc_no: str | None = Field(None, max_length=40)
    source_id: str | None = Field(None, max_length=80)
    source_url: str = Field(..., max_length=600)
    name: str | None = Field(None, max_length=400)
    doc_date: str | None = Field(None, max_length=20)
    ext: str
    pages: int | None = Field(None, ge=1, le=5000)
    size: int = Field(..., ge=100, le=B.MAX_PLAN_BYTES)
    sha256: str

    @field_validator("city")
    @classmethod
    def _city(cls, v: str) -> str:
        if v not in B.CITIES:
            raise ValueError(f"city must be one of {', '.join(B.CITIES)}")
        return v

    @field_validator("ext")
    @classmethod
    def _ext(cls, v: str) -> str:
        v = v.lower().lstrip(".")
        if v not in B.FILE_TYPES:
            raise ValueError(f"ext must be one of {', '.join(B.FILE_TYPES)}")
        return v

    @field_validator("sha256")
    @classmethod
    def _sha(cls, v: str) -> str:
        if not B.valid_sha(v.lower()):
            raise ValueError("sha256 must be 64 hex digits")
        return v.lower()

    @field_validator("source_url")
    @classmethod
    def _url(cls, v: str) -> str:
        if not B.https(v):
            raise ValueError("source_url must be an https address")
        return v


class PlanLink(BaseModel):
    plan_id: uuid.UUID
    pages: list[int] | None = Field(None, max_length=500)
    role: str | None = Field(None, max_length=200)

    @field_validator("pages")
    @classmethod
    def _pages(cls, v: list[int] | None) -> list[int] | None:
        if v and any(p < 1 for p in v):
            raise ValueError("pages are numbered from 1")
        return sorted(set(v)) if v else None


class ModelIn(BaseModel):
    city: str
    model: dict
    plans: list[PlanLink] = Field(default_factory=list, max_length=200)
    status: str = "published"
    missing_plan: str | None = Field(None, max_length=300)
    # What the uploader knows of its categories; the rest is derived (services/building_model_catalog).
    catalog: dict | None = None


class FileIn(BaseModel):
    city: str
    tik: str = Field(..., min_length=1, max_length=40)
    name: str = Field(..., min_length=1, max_length=300, pattern=r"^[^<>]*$")
    place: str | None = None
    at: tuple[float, float] | None = None
    gush: int | None = Field(None, ge=1, le=99_999_999)
    helka: int | None = Field(None, ge=0, le=99_999_999)
    source_url: str = Field(..., max_length=600)


def _row_view(m: BuildingModel) -> dict:
    return {
        "id": m.id, "city": m.city, "city_name": B.CITIES[m.city].name,
        "place": B.place_of(m.city, m.id)[0], "place_name": B.place_of(m.city, m.id)[1], "name": m.name,
        "no_plan": not m.tik, "tik": m.tik, "year": m.year, "lng": m.lng, "lat": m.lat,
        "updated_at": m.updated_at.isoformat() if m.updated_at else None,
        "tags": filters.tags(m),
    }


# ── reading ──────────────────────────────────────────────────────────────────

@router.get("")
@limiter.limit("60/minute")
async def list_models(
    request: Request,
    city: str | None = Query(None, description="a city, or a settlement of ``places``"),
    q: str | None = Query(None, max_length=100),
    basis: str | None = Query(None, max_length=200, description="a value of ``facets``, or several: a,b"),
    place: str | None = Query(None, max_length=300),
    committee: str | None = Query(None, max_length=300),
    system: str | None = Query(None, max_length=200),
    use: str | None = Query(None, max_length=300),
    permit: str | None = Query(None, max_length=200),
    period: str | None = Query(None, max_length=200),
    storeys: str | None = Query(None, max_length=200),
    plan_file: str | None = Query(None, max_length=200),
    gush: int | None = Query(None, ge=1, le=99_999_999),
    helka: int | None = Query(None, ge=0, le=99_999_999, description="with gush"),
    lat: float | None = Query(None, ge=29.0, le=34.0),
    lon: float | None = Query(None, ge=33.0, le=36.5),
    radius_m: float = Query(100, gt=0, le=5000, description="with lat and lon"),
    sketch: bool = Query(False, description="add to each item a small shape of the building, to draw a picture from"),
    limit: int = Query(60, ge=1, le=200),
    offset: int = Query(0, ge=0, le=100_000),
    db: AsyncSession = Depends(get_db),
) -> dict:
    """Published models by name, with the filters and the count behind each value.

    ``facets`` are the categories. Values of one category are alternatives, categories
    narrow each other, and a count is what the list would hold with that value chosen too.
    ``q`` looks in the name, the building file, the place, the committee, the archive's
    system and the parcel.

    ``places`` is ``cities`` with a planning committee's area split into its
    settlements. Narrowed by city or settlement, by words of the name or the building file, by the parcel
    (``gush``, ``helka``) a building stands on, or by distance from a point."""
    if (lat is None) != (lon is None):
        raise HTTPException(422, "lat and lon go together")
    if helka is not None and gush is None:
        raise HTTPException(422, "helka needs gush")
    try:
        chosen = {f: filters.split(f, v) for f, v in (
            ("basis", basis), ("place", place), ("committee", committee), ("system", system), ("use", use),
            ("permit", permit), ("period", period), ("storeys", storeys), ("plan_file", plan_file))}
    except ValueError as e:
        raise HTTPException(422, str(e)) from None
    where = [BuildingModel.status == "published"]
    counts = (await db.execute(
        select(BuildingModel.city, func.count(),
               *(func.count().filter(BuildingModel.id.startswith(p.prefix, autoescape=True))
                 for p in B.PLACES.values()))
        .where(*where).group_by(BuildingModel.city))).all()
    # ``city`` came before the filters and stays: a settlement, or a committee's whole area.
    if city in B.PLACES:
        chosen["place"] = [city]
    elif city in B.CITIES:
        chosen["committee"] = [city]
    elif city:
        where.append(false())
    where += filters.matches(q or "")
    if gush is not None:
        on = select(BuildingModelParcel.model_id).where(BuildingModelParcel.gush == gush)
        where.append(BuildingModel.id.in_(on if helka is None else on.where(BuildingModelParcel.helka == helka)))
    if lat is not None:
        # Flat metres: exact enough within five kilometres.
        dy = (BuildingModel.lat - lat) * 110_900
        dx = (BuildingModel.lng - lon) * (111_320 * math.cos(math.radians(lat)))
        where.append(dx * dx + dy * dy <= radius_m * radius_m)
    facets = await filters.facets(db, where, chosen)
    where += filters.where(chosen)
    total = (await db.execute(select(func.count()).select_from(BuildingModel).where(*where))).scalar_one()
    plans = (select(func.count()).select_from(BuildingModelPlan)
             .where(BuildingModelPlan.model_id == BuildingModel.id).scalar_subquery())
    rows = (await db.execute(
        select(BuildingModel, plans).options(defer(BuildingModel.body), defer(BuildingModel.facts), defer(BuildingModel.outline_wkt), *([] if sketch else [defer(BuildingModel.sketch)])).where(*where)
        .order_by(BuildingModel.name, BuildingModel.id).limit(limit).offset(offset))).all()
    by = {c: n for c, n, *_ in counts}
    at = dict(by)
    for c, _, *inside in counts:
        for (k, p), n in zip(B.PLACES.items(), inside):
            if p.city == c:
                at[k] = n
                at[c] -= n
    names = {**B.CITIES, **B.PLACES}
    return {
        "total": total,
        "cities": [{"id": k, "name": c.name, "n": by[k]} for k, c in B.CITIES.items() if by.get(k)],
        "places": [{"id": k, "name": p.name, "n": at[k]} for k, p in names.items() if at.get(k)],
        "facets": facets, "chosen": {f: v for f, v in chosen.items() if v},
        "items": [{**_row_view(m), "plans": n, **({"sketch": m.sketch} if sketch else {})} for m, n in rows],
    }


async def _version(db: AsyncSession) -> str:
    n, last = (await db.execute(
        select(func.count(), func.max(BuildingModel.updated_at))
        .where(BuildingModel.status == "published"))).one()
    return hashlib.sha256(f"{n}|{last}".encode()).hexdigest()[:20]


@router.get("/export")
@limiter.limit("20/minute")
async def export_models(request: Request, db: AsyncSession = Depends(get_db)) -> Response:
    """Every published model as the map draws it, with ``plans``: how many plan
    files each has. Ask again with If-None-Match: 304 while nothing changed."""
    version = await _version(db)
    head = {"ETag": f'"{version}"', "Cache-Control": "public, max-age=60"}
    if version in (request.headers.get("if-none-match") or ""):
        return Response(status_code=304, headers=head)
    async with _export_lock:
        if _export["version"] != version:
            rows = (await db.execute(
                select(BuildingModel.city, BuildingModel.body)
                .where(BuildingModel.status == "published").order_by(BuildingModel.id))).all()
            n = dict((await db.execute(
                select(BuildingModelPlan.model_id, func.count())
                .group_by(BuildingModelPlan.model_id))).all())
            _export["body"] = json.dumps({
                "version": version,
                "cities": {k: {"name": c.name, "archive": c.archive} for k, c in B.CITIES.items()},
                "m": [{**body, "city_id": city, "plans": n.get(body["id"], 0)} for city, body in rows],
            }, ensure_ascii=False, separators=(",", ":")).encode()
            _export["version"] = version
        body = _export["body"]
    return Response(body, media_type="application/json", headers=head)


def _uuid(v: str) -> uuid.UUID:
    try:
        return uuid.UUID(v)
    except ValueError:
        raise HTTPException(404, "not found") from None


#: A plan that a published model was read from.
_MODELLED = (select(BuildingModelPlan.model_id)
             .join(BuildingModel, BuildingModel.id == BuildingModelPlan.model_id)
             .where(BuildingModelPlan.plan_id == BuildingPlan.id,
                    BuildingModel.status == "published").exists())
#: The ready plans of a building file that no published model was read from.
_WAITING = (BuildingPlan.city == BuildingFile.city, BuildingPlan.tik == BuildingFile.tik,
            BuildingPlan.ready.is_(True), ~_MODELLED)


@router.get("/files")
@limiter.limit("60/minute")
async def list_files(
    request: Request,
    city: str | None = Query(None, description="a city, or a settlement of ``places``"),
    q: str | None = Query(None, max_length=100),
    gush: int | None = Query(None, ge=1, le=99_999_999),
    helka: int | None = Query(None, ge=0, le=99_999_999, description="with gush"),
    limit: int = Query(60, ge=1, le=200),
    offset: int = Query(0, ge=0, le=100_000),
    db: AsyncSession = Depends(get_db),
) -> dict:
    """Building files with plans to download that no model was made of yet."""
    if helka is not None and gush is None:
        raise HTTPException(422, "helka needs gush")
    where = [select(BuildingPlan.id).where(*_WAITING).exists()]
    counts = (await db.execute(select(BuildingFile.place, func.count()).where(*where)
                               .group_by(BuildingFile.place))).all()
    if city:
        where.append(or_(BuildingFile.place == city, BuildingFile.city == city))
    for word in (q or "").split()[:6]:
        w = "%" + word.replace("\\", "\\\\").replace("%", r"\%").replace("_", r"\_") + "%"
        where.append(or_(BuildingFile.name.ilike(w, escape="\\"),
                         BuildingFile.tik.ilike(w, escape="\\")))
    if gush is not None:
        where.append(BuildingFile.gush == gush)
    if helka is not None:
        where.append(BuildingFile.helka == helka)
    total = (await db.execute(select(func.count()).select_from(BuildingFile).where(*where))).scalar_one()
    page = (select(BuildingFile.city, BuildingFile.tik).where(*where)
            .order_by(BuildingFile.name, BuildingFile.city, BuildingFile.tik)
            .limit(limit).offset(offset).subquery())
    rows = (await db.execute(
        select(BuildingFile, BuildingPlan)
        .join(page, (page.c.city == BuildingFile.city) & (page.c.tik == BuildingFile.tik))
        .join(BuildingPlan, and_(*_WAITING))
        .order_by(BuildingFile.name, BuildingFile.city, BuildingFile.tik,
                  BuildingPlan.doc_no, BuildingPlan.id))).all()
    names, by, items = {**B.CITIES, **B.PLACES}, dict(counts), {}
    for f, p in rows:
        items.setdefault((f.city, f.tik), {
            "city": f.city, "city_name": B.CITIES[f.city].name, "place": f.place,
            "place_name": names[f.place].name, "tik": f.tik, "name": f.name, "lng": f.lng, "lat": f.lat,
            "gush": f.gush, "helka": f.helka, "archive": B.CITIES[f.city].archive,
            "source_url": f.source_url, "plans": []})["plans"].append(B.plan_view(p, None))
    return {"total": total,
            "places": [{"id": k, "name": v.name, "n": by[k]} for k, v in names.items() if by.get(k)],
            "items": list(items.values())}


@router.get("/plans/{plan_id}/download")
@limiter.limit("60/minute")
async def download_plan(request: Request, plan_id: str, db: AsyncSession = Depends(get_db)):
    """The plan file, straight from storage. Only of a published model or building file."""
    p = (await db.execute(
        select(BuildingPlan).where(
            BuildingPlan.id == _uuid(plan_id), BuildingPlan.ready.is_(True),
            or_(_MODELLED, select(BuildingFile.tik).where(
                BuildingFile.city == BuildingPlan.city,
                BuildingFile.tik == BuildingPlan.tik).exists())))).scalar_one_or_none()
    if p is None:
        raise HTTPException(404, "not found")
    url = await storage_client.presign_download(
        B.object_key(p.sha256, p.ext), filename=B.plan_filename(p.tik, p.doc_no, p.ext))
    if not url:
        raise HTTPException(503, "האחסון לא זמין כרגע. נסו שוב בעוד כמה דקות.")
    return RedirectResponse(url, status_code=302, headers={"Cache-Control": "no-store"})


@router.get("/{model_id}/geojson")
@limiter.limit("60/minute")
async def model_geojson(request: Request, model_id: str, db: AsyncSession = Depends(get_db)) -> Response:
    """The model as a file for GIS and 3D tools: a polygon per floor, its base and
    top in metres from the plan's 0.00, and that 0.00 above sea level."""
    m = await db.get(BuildingModel, model_id)
    if m is None or m.status != "published":
        raise HTTPException(404, NO_MODEL)
    body = json.dumps(B.geojson(m.body, m.source_url), ensure_ascii=False, separators=(",", ":"))
    return Response(body, media_type="application/geo+json", headers={
        "Content-Disposition": f'attachment; filename="{m.id}.geojson"', "Cache-Control": "public, max-age=300"})


@router.get("/{model_id}")
@limiter.limit("120/minute")
async def get_model(request: Request, model_id: str, db: AsyncSession = Depends(get_db)) -> dict:
    m = await db.get(BuildingModel, model_id)
    if m is None or m.status != "published":
        raise HTTPException(404, NO_MODEL)
    rows = (await db.execute(
        select(BuildingPlan, BuildingModelPlan)
        .join(BuildingModelPlan, BuildingModelPlan.plan_id == BuildingPlan.id)
        .where(BuildingModelPlan.model_id == m.id, BuildingPlan.ready.is_(True))
        .order_by(BuildingModelPlan.position))).all()
    return {**_row_view(m), "archive": B.CITIES[m.city].archive, "source_url": m.source_url,
            "missing_plan": m.missing_plan, "note": B.PLAN_NOTE if m.tik else m.missing_plan, "model": m.body,
            "parcels": await links.parcels_of(db, m.id),
            "geojson_url": f"/api/building-models/{m.id}/geojson",
            "plans": [B.plan_view(p, link) for p, link in rows]}


# ── writing ──────────────────────────────────────────────────────────────────

@router.post("/plans")
@limiter.limit("60/minute")
async def add_plan(request: Request, body: PlanIn, key=Depends(require_models_key),
                   db: AsyncSession = Depends(get_db)) -> dict:
    """Register one file. ``upload`` is null when its bytes are already stored,
    else PUT the file to ``upload.url`` with ``upload.headers`` and call complete."""
    return await register_plan(db, body)


async def register_plan(db: AsyncSession, body: PlanIn) -> dict:
    row = (await db.execute(select(BuildingPlan).where(
        BuildingPlan.city == body.city, BuildingPlan.tik == body.tik,
        BuildingPlan.sha256 == body.sha256))).scalar_one_or_none()
    stored = (await db.execute(select(BuildingPlan.id).where(
        BuildingPlan.sha256 == body.sha256, BuildingPlan.ext == body.ext,
        BuildingPlan.size == body.size, BuildingPlan.ready.is_(True)).limit(1))).first()
    if row is None:
        row = BuildingPlan(id=uuid.uuid4(), ready=False)
        db.add(row)
    elif row.ready and (row.ext, row.size) != (body.ext, body.size):
        raise HTTPException(409, "the same sha256 is stored with another size or type")
    for k, v in body.model_dump().items():
        setattr(row, k, v)
    row.ready = bool(stored)
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise HTTPException(409, "this file is being registered by another request") from None
    out = {"id": str(row.id), "ready": row.ready, "upload": None}
    if not row.ready:
        if not storage_client.is_configured():
            raise HTTPException(503, "object storage is not configured")
        kind = B.FILE_TYPES[row.ext][0]
        url = await storage_client.presign_upload(
            B.object_key(row.sha256, row.ext), content_type=kind, size=row.size)
        out["upload"] = {"url": url, "headers": {"Content-Type": kind, "Content-Length": str(row.size)}}
    return out


@router.post("/plans/{plan_id}/complete")
@limiter.limit("60/minute")
async def complete_plan(request: Request, plan_id: str, key=Depends(require_models_key),
                        db: AsyncSession = Depends(get_db)) -> dict:
    """Read the stored file back and mark it ready only when it is the one registered."""
    return await verify_plan(db, _uuid(plan_id))


async def verify_plan(db: AsyncSession, pid: uuid.UUID) -> dict:
    plan_id = str(pid)
    p = await db.get(BuildingPlan, pid)
    if p is None:
        raise HTTPException(404, "not found")
    if p.ready:
        return {"id": plan_id, "ready": True}
    obj, size, sha, magic = B.object_key(p.sha256, p.ext), p.size, p.sha256, B.FILE_TYPES[p.ext][1]
    await release_connection(db)
    have = await storage_client.object_size(obj)
    if have is None:
        raise HTTPException(409, "the file has not arrived in storage")
    h, n, first = hashlib.sha256(), 0, b""
    if have == size:
        async with _hashing:
            try:
                async for chunk in storage_client.iter_object_chunks(obj, 4 * 1024 * 1024):
                    first = first or chunk[:1024]
                    n += len(chunk)
                    await asyncio.to_thread(h.update, chunk)
            except FileNotFoundError:
                raise HTTPException(503, "storage did not answer; call complete again") from None
    if n != size or h.hexdigest() != sha:
        raise HTTPException(422, "the stored file is not the one registered; upload it again")
    if magic not in first:
        raise HTTPException(422, f"not a {p.ext} file")
    p = await db.get(BuildingPlan, pid, populate_existing=True)
    if p is None:
        raise HTTPException(404, "not found")
    p.ready = True
    await db.commit()
    return {"id": plan_id, "ready": True}


@router.post("/files")
@limiter.limit("60/minute")
async def put_file(request: Request, body: FileIn, key=Depends(require_models_key),
                   db: AsyncSession = Depends(get_db)) -> dict:
    """Publish a building file, or replace what is said about it. Its plans come first."""
    c = B.CITIES.get(body.city)
    if c is None:
        raise HTTPException(422, f"city must be one of {', '.join(B.CITIES)}")
    place = body.place or body.city
    if place != body.city and (place not in B.PLACES or B.PLACES[place].city != body.city):
        raise HTTPException(422, "place is not a settlement of this city")
    if body.at and not (c.box[0] <= body.at[0] <= c.box[2] and c.box[1] <= body.at[1] <= c.box[3]):
        raise HTTPException(422, f"at: not a [lng, lat] point in {c.name}")
    if not B.https(body.source_url):
        raise HTTPException(422, "source_url must be an https address")
    n = (await db.execute(select(func.count()).select_from(BuildingPlan).where(
        BuildingPlan.city == body.city, BuildingPlan.tik == body.tik,
        BuildingPlan.ready.is_(True)))).scalar_one()
    if not n:
        raise HTTPException(422, "upload a plan of this building file first")
    f = await db.get(BuildingFile, (body.city, body.tik), with_for_update=True)
    created = f is None
    if f is None:
        f = BuildingFile(city=body.city, tik=body.tik)
        db.add(f)
    f.name, f.place, f.gush, f.helka = body.name.strip(), place, body.gush, body.helka
    f.lng, f.lat = body.at or (None, None)
    f.source_url, f.updated_at = body.source_url, datetime.now(timezone.utc)
    f.updated_by = f"api-key:{key.label}"[:255]
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise HTTPException(409, "another request is writing this building file; try again") from None
    return {"city": body.city, "tik": body.tik, "created": created, "plans": n}


@router.delete("/files")
@limiter.limit("30/minute")
async def remove_file(request: Request, city: str = Query(...), tik: str = Query(...),
                      key=Depends(require_models_key), db: AsyncSession = Depends(get_db)) -> dict:
    """Off the site. The stored plans stay, open only through a model read from them."""
    f = await db.get(BuildingFile, (city, tik))
    if f is None:
        raise HTTPException(404, "not found")
    await db.delete(f)
    await db.commit()
    logger.info("building file %s %s removed by %s", city, tik, key.label)
    return {"city": city, "tik": tik, "status": "removed"}


@router.put("/{model_id}")
@limiter.limit("60/minute")
async def put_model(request: Request, model_id: str, body: ModelIn,
                    key=Depends(require_models_key), db: AsyncSession = Depends(get_db)) -> dict:
    """Add a model, or replace the one there. Nothing changes when a check fails."""
    if body.status not in ("draft", "published"):
        raise HTTPException(422, "status must be draft or published")
    if len(json.dumps(body.model)) > MAX_BODY:
        raise HTTPException(413, "the model is too large")
    try:
        B.check_model(body.city, body.model)
        stated = None if body.catalog is None else catalog.check_stated(body.model, body.catalog)
    except B.BadModel as e:
        raise HTTPException(422, str(e)) from None
    if body.model["id"] != model_id:
        raise HTTPException(422, "the model's id is not the one in the address")
    source = B.source_url(body.city, body.model)
    if not source:
        raise HTTPException(422, "url: the building file's https page in the archive is missing")

    ids = [p.plan_id for p in body.plans]
    if len(set(ids)) != len(ids):
        raise HTTPException(422, "a plan appears twice")
    ready = set((await db.execute(select(BuildingPlan.id).where(
        BuildingPlan.id.in_(ids), BuildingPlan.city == body.city,
        BuildingPlan.ready.is_(True)))).scalars()) if ids else set()
    if ready != set(ids):
        raise HTTPException(422, "a plan is unknown, of another city, or not fully uploaded")
    missing = (body.missing_plan or "").strip() or None
    if B.no_plan(body.model):
        missing = B.model_note(body.model)
    if ids and missing:
        raise HTTPException(422, "missing_plan does not go with plans")
    if body.status == "published" and not ids and not B.may_miss_plan(body.city, body.model, missing):
        raise HTTPException(422, "a model is published only with a plan file to download")

    m = await db.get(BuildingModel, model_id, with_for_update=True)
    created = m is None
    now = datetime.now(timezone.utc)
    if m is None:
        m = BuildingModel(id=model_id, created_at=now)
        db.add(m)
    elif m.city != body.city:
        raise HTTPException(409, "this id belongs to another city")
    b = body.model
    m.city, m.name, m.tik, m.year = body.city, b["name"], b["tik"], b.get("year")
    m.lng, m.lat, m.source_url = b["at"][0], b["at"][1], source
    m.status, m.missing_plan, m.body = body.status, missing, b
    m.updated_at, m.updated_by = now, f"api-key:{key.label}"[:255]
    # Its parcels are looked up again by the scheduler (services/building_model_links).
    m.footprint, m.outline_wkt, m.parcels_at = B.footprint(b), None, None
    # An upload with no ``catalog`` leaves what was stated before; {} takes it back.
    if stated is None:
        stated = m.stated
        if stated:
            try:
                catalog.check_stated(b, stated)
            except B.BadModel:                       # it was said of another kind of model
                stated = None
    for k, v in catalog.values(body.city, b, len(ids), stated).items():
        setattr(m, k, v)
    try:
        await db.flush()
        await db.execute(delete(BuildingModelPlan).where(BuildingModelPlan.model_id == model_id))
        for i, p in enumerate(body.plans):
            db.add(BuildingModelPlan(model_id=model_id, plan_id=p.plan_id, position=i,
                                     pages=p.pages, role=(p.role or "").strip() or None))
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise HTTPException(409, "another request is writing this model; try again") from None
    logger.info("building model %s %s by %s", model_id, "created" if created else "replaced", key.label)
    known = {t["facet"] for t in filters.tags(m)}
    return {"id": model_id, "created": created, "status": m.status, "plans": len(ids),
            "tags": filters.tags(m), "unknown": [f for f in catalog.FACETS if f not in known],
            "page_url": f"/projects/models/{model_id}"}


@router.delete("/{model_id}")
@limiter.limit("30/minute")
async def remove_model(request: Request, model_id: str, city: str = Query(...),
                       key=Depends(require_models_key), db: AsyncSession = Depends(get_db)) -> dict:
    """Off the site and the map. The row and its files stay; a PUT brings it back."""
    m = await db.get(BuildingModel, model_id)
    if m is None or m.city != city:
        raise HTTPException(404, "not found")
    m.status = "removed"
    m.updated_at, m.updated_by = datetime.now(timezone.utc), f"api-key:{key.label}"[:255]
    await db.commit()
    logger.info("building model %s removed by %s", model_id, key.label)
    return {"id": model_id, "status": "removed"}
