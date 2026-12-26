"""Making a new building model from a permit drawing: the queue between the map
site מפה לעם (omap.org.il), which takes the requests, and the worker in
GOVSCRAPER (``omap_models.py`` there), which reads the municipal archive.

A job has two steps, with a person between them:

  read   the worker finds the drawing in the building file and sends small pictures of
         its sheets, too coarse to read (state: wait, busy, then mark)
  model  a person marked on them what may leave the worker's machine; it stores the plan
         file here, cuts only the marked parts, asks the language model and sends its
         numbers (state: wait, busy, then answer)

The map site makes the model from the numbers (it knows the ground and the building's
outline), and publishes it with PUT /api/building-models/{id} and the job's plan ids.

* site side, ``/api/building-jobs``, an API key of scope ``models``
* worker side, ``/api/worker/building-jobs``, the fleet's worker key

Money: the worker reserves every call here at its highest possible price before making
it, and settles after. A refusal means no call. A call that broke off stays at that
price, and a paid step is never repeated by itself. Contract: docs/building-models-api.md.
"""
import json
import logging
import re
import secrets
import time
import uuid
from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel, Field
from sqlalchemy import delete, func, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import undefer

from app.api import building_models as M
from app.api.worker import _verify_worker_key
from app.database import get_db
from app.models.building_job import BuildingModelJob as Job
from app.models.building_job import BuildingModelSpend as Spend
from app.rate_limit import limiter
from app.services import building_jobs as J
from app.services import building_models as B

logger = logging.getLogger(__name__)

site = APIRouter(prefix="/api/building-jobs", tags=["building-models"],
                 dependencies=[Depends(M.require_models_key)])
worker = APIRouter(prefix="/api/worker/building-jobs", tags=["worker"],
                   dependencies=[Depends(_verify_worker_key)])

ID = r"^[0-9a-f]{16}$"
SILENT = "ה-worker הפסיק לענות באמצע."
PAID = " ייתכן שקריאה למודל השפה חויבה, ולכן היא נרשמה במחיר המרבי."
_seen: float | None = None           # when a worker last asked for work, in this process


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _utc(t: datetime) -> datetime:
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def _expire(j: Job) -> None:
    """A worker that went silent: reading is free, so it is done again; a paid step is not."""
    if j.state != "busy" or _now() - _utc(j.beat_at) < timedelta(seconds=J.LEASE_S):
        return
    j.lease = None
    if j.step == "read" and j.tries < J.TRIES:
        j.state = "wait"
    else:
        j.state, j.err = "failed", SILENT + (PAID if j.step == "model" else "")


async def _job(db: AsyncSession, job_id: str, *more, lock: bool = True) -> Job | None:
    q = select(Job).where(Job.id == job_id).options(*more)
    return (await db.execute(q.with_for_update() if lock else q)).scalar_one_or_none()


async def _have(db: AsyncSession, job_id: str, *more) -> Job:
    j = await _job(db, job_id, *more)
    if j is None:
        raise HTTPException(404, "אין עבודה כזו.")
    _expire(j)
    return j


def _checked(fn, *a):
    try:
        return fn(*a)
    except J.BadJob as e:
        raise HTTPException(422, str(e)) from None


# ── the map site ─────────────────────────────────────────────────────────────

class JobIn(BaseModel):
    city: str
    tik: str = Field(..., max_length=40)
    context: dict = Field(default_factory=dict)      # the site's own; the worker never sees it


class MarksIn(BaseModel):
    marks: dict
    scale: int = Field(..., ge=20, le=500)
    ask: dict                                        # the language model, its prompt and its schema


class RefuseIn(BaseModel):
    err: str = Field(..., max_length=300)


async def _spent(db: AsyncSession, ref: str | None = None) -> dict[str, float]:
    now = _now()
    day = now.replace(hour=0, minute=0, second=0, microsecond=0)

    async def total(*where) -> float:
        return round(float((await db.execute(
            select(func.coalesce(func.sum(Spend.usd), 0)).where(*where))).scalar_one()), 4)
    return {"building": await total(Spend.ref == ref) if ref else 0.0,
            "day": await total(Spend.created_at >= day),
            "month": await total(Spend.created_at >= day.replace(day=1))}


@site.get("/budget")
@limiter.limit("60/minute")
async def budget(request: Request, db: AsyncSession = Depends(get_db)) -> dict:
    return {"cap": J.caps(), "spent": await _spent(db),
            "seen": round(time.time() - _seen) if _seen else None}


@site.put("/{job_id}")
@limiter.limit("60/minute")
async def ask_for(request: Request, body: JobIn, job_id: str, db: AsyncSession = Depends(get_db)) -> dict:
    """Send a building file to the worker; a job of the same id that is not running is replaced."""
    if not re.match(ID, job_id):
        raise HTTPException(422, "id: 16 hex digits")
    if body.city not in J.TIK:
        raise HTTPException(422, "העיר הזו לא מוכרת.")
    if not J.TIK[body.city].match(body.tik):
        raise HTTPException(422, "צריך את מספר תיק הבניין" + (", למשל 2016/0223.00." if body.city == "jerusalem" else "."))
    if len(json.dumps(body.context)) > 60_000:
        raise HTTPException(413, "context is too large")
    old = await _job(db, job_id)
    if old is not None:
        _expire(old)
        if old.state == "busy":
            raise HTTPException(409, "ה-worker עובד עכשיו על הבניין הזה.")
        await db.delete(old)
        await db.flush()
    db.add(Job(id=job_id, city=body.city, tik=body.tik, state="wait", step="read", tries=0,
               context=body.context, usd=0, plans=[], created_at=_now(), updated_at=_now()))
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise HTTPException(409, "this job is being made by another request") from None
    return {"id": job_id, "st": "wait"}


@site.get("/{job_id}")
@limiter.limit("120/minute")
async def view(request: Request, job_id: str, db: AsyncSession = Depends(get_db)) -> dict:
    seen = round(time.time() - _seen) if _seen else None
    j = await _job(db, job_id)
    if j is None:
        return {"st": "none", "seen": seen}
    _expire(j)
    out = {"st": j.state, "step": j.step, "city": j.city, "tik": j.tik, "note": j.note, "err": j.err,
           "doc": j.doc, "usd": j.usd, "plans": j.plans, "seen": seen}
    if j.state == "answer":
        out |= {"answer": j.answer, "crops": j.crops, "context": j.context}
    await db.commit()
    return out


@site.get("/{job_id}/sheets")
@limiter.limit("30/minute")
async def sheets_of(request: Request, job_id: str, db: AsyncSession = Depends(get_db)) -> dict:
    j = await _job(db, job_id, undefer(Job.sheets), lock=False)
    return {"sheets": (j.sheets if j else None) or []}


@site.post("/{job_id}/marks")
@limiter.limit("60/minute")
async def mark(request: Request, body: MarksIn, job_id: str, db: AsyncSession = Depends(get_db)) -> dict:
    """What may leave the worker's machine, and what is asked about it. Starts the paid step."""
    j = await _have(db, job_id, undefer(Job.sheets))
    if j.state not in ("mark", "failed") or not j.sheets:
        raise HTTPException(409, "אין גיליון שמחכה לסימון.")
    j.marks = _checked(J.check_marks, body.marks, {s["key"] for s in j.sheets})
    j.state, j.step, j.scale, j.ask, j.tries = "wait", "model", body.scale, body.ask, 0
    j.err = j.note = None
    j.updated_at = _now()
    await db.commit()
    return {"id": job_id, "st": "wait"}


@site.post("/{job_id}/refuse")
@limiter.limit("60/minute")
async def refuse(request: Request, body: RefuseIn, job_id: str, db: AsyncSession = Depends(get_db)) -> dict:
    """No model could be made from the answer; the sheets can be marked again."""
    j = await _have(db, job_id)
    if j.state != "answer":
        raise HTTPException(409, "there is no answer to refuse")
    j.state, j.err, j.answer, j.crops, j.updated_at = "failed", body.err, None, None, _now()
    await db.commit()
    return {"id": job_id, "st": "failed"}


@site.delete("/{job_id}")
@limiter.limit("60/minute")
async def drop(request: Request, job_id: str, db: AsyncSession = Depends(get_db)) -> dict:
    """The job and its pictures. What was spent, and a plan file that was stored, stay."""
    await db.execute(delete(Job).where(Job.id == job_id))
    await db.commit()
    return {"id": job_id, "st": "none"}


# ── the worker ───────────────────────────────────────────────────────────────

@worker.get("/waiting")
async def waiting(db: AsyncSession = Depends(get_db)) -> dict:
    global _seen
    _seen = time.time()
    await db.execute(delete(Job).where(Job.updated_at < _now() - timedelta(days=J.KEEP_DAYS)))
    for j in (await db.execute(select(Job).where(Job.state == "busy").with_for_update())).scalars():
        _expire(j)
    await db.commit()
    return {"waiting": (await db.execute(
        select(func.count()).select_from(Job).where(Job.state == "wait"))).scalar_one()}


@worker.post("/claim")
async def claim(db: AsyncSession = Depends(get_db)) -> dict:
    """The oldest waiting job, for this worker alone while it keeps in touch."""
    global _seen
    _seen = time.time()
    j = (await db.execute(select(Job).where(Job.state == "wait").order_by(Job.created_at)
                          .limit(1).with_for_update(skip_locked=True))).scalar_one_or_none()
    if j is None:
        return {"job": None}
    j.state, j.lease, j.tries, j.note = "busy", secrets.token_urlsafe(18), j.tries + 1, None
    j.beat_at = j.updated_at = _now()
    out = {"id": j.id, "lease": j.lease, "step": j.step, "city": j.city, "tik": j.tik}
    if j.step == "model":
        out |= {"marks": j.marks, "scale": j.scale, "doc": j.doc, "ask": j.ask}
    await db.commit()
    return {"job": out}


class Leased(BaseModel):
    lease: str = Field(..., max_length=60)


class Beat(Leased):
    note: str = ""


class Fail(Leased):
    err: str = ""


class Sheets(Leased):
    sheets: list
    doc: list


class Usd(Leased):
    usd: float = Field(..., ge=0, le=J.MAX_CALL_USD, allow_inf_nan=False)


class Settle(Usd):
    row: uuid.UUID


class Result(Leased):
    answer: dict
    crops: list


class PlanFile(Leased):
    doc: int = Field(..., ge=0, le=11)               # which of the job's documents it is
    ext: str
    size: int
    sha256: str
    pages: int | None = None


async def _mine(db: AsyncSession, job_id: str, body: Leased, step: str | None = None) -> Job:
    """The job, while it is still this worker's."""
    j = await _job(db, job_id)
    if j is None or j.state != "busy" or not secrets.compare_digest(body.lease.encode(), (j.lease or "").encode()):
        raise HTTPException(409, "the job is not yours any more")
    if step and j.step != step:
        raise HTTPException(422, f"this belongs to the {step} step")
    j.beat_at = j.updated_at = _now()
    return j


@worker.post("/{job_id}/beat")
async def beat(job_id: str, body: Beat, db: AsyncSession = Depends(get_db)) -> dict:
    j = await _mine(db, job_id, body)
    j.note = body.note[:120]
    await db.commit()
    return {"ok": True}


@worker.post("/{job_id}/fail")
async def fail(job_id: str, body: Fail, db: AsyncSession = Depends(get_db)) -> dict:
    j = await _mine(db, job_id, body)
    j.state, j.lease, j.err = "failed", None, body.err[:300] or "ה-worker נכשל."
    await db.commit()
    return {"ok": True}


@worker.post("/{job_id}/sheets")
async def sheets(job_id: str, body: Sheets, db: AsyncSession = Depends(get_db)) -> dict:
    j = await _mine(db, job_id, body, "read")
    j.sheets, j.doc = _checked(J.check_sheets, body.sheets), _checked(J.check_docs, j.city, body.doc)
    j.state, j.lease, j.note = "mark", None, None
    await db.commit()
    return {"ok": True}


@worker.post("/{job_id}/plans")
async def plan(job_id: str, body: PlanFile, db: AsyncSession = Depends(get_db)) -> dict:
    """Store the drawing itself. The answer is that of POST /api/building-models/plans."""
    j = await _mine(db, job_id, body, "model")
    if body.doc >= len(j.doc or []):
        raise HTTPException(422, "bad document")
    d = j.doc[body.doc]
    try:
        p = M.PlanIn(city=j.city, tik=j.tik, source_id=J.source_id(j.city, d["url"]),
                     source_url=B.source_url(j.city, {"tik": j.tik}) or d["url"], name=d["name"] or None,
                     doc_date=d["date"][:20] or None, ext=body.ext, pages=body.pages,
                     size=body.size, sha256=body.sha256)
    except ValueError as e:
        raise HTTPException(422, f"bad plan file: {str(e)[:200]}") from None
    await db.commit()                                # the lock is not held over the storage's answer
    return await M.register_plan(db, p)


@worker.post("/{job_id}/plans/{plan_id}/complete")
async def plan_done(job_id: str, plan_id: uuid.UUID, body: Leased, db: AsyncSession = Depends(get_db)) -> dict:
    """Checked byte for byte, and then the job's: the model can be published only with it."""
    j = await _mine(db, job_id, body, "model")
    city, tik = j.city, j.tik
    await db.commit()
    p = await db.get(M.BuildingPlan, plan_id)
    if p is None or (p.city, p.tik) != (city, tik):
        raise HTTPException(404, "not found")
    out = await M.verify_plan(db, plan_id)
    j = await _mine(db, job_id, body, "model")
    if str(plan_id) not in j.plans:
        j.plans = [*j.plans, str(plan_id)]
    await db.commit()
    return out


@worker.post("/{job_id}/reserve")
async def reserve(job_id: str, body: Usd, db: AsyncSession = Depends(get_db)) -> dict:
    """The call's highest price, written down before it is made."""
    if db.bind.dialect.name == "postgresql":         # two workers must not pass one cap together
        await db.execute(text("SELECT pg_advisory_xact_lock(88081)"))
    j = await _mine(db, job_id, body, "model")
    if not j.plans:
        raise HTTPException(422, "קובץ התוכנית עוד לא נשמר, ולכן לא נשלחה קריאה בתשלום.")
    if not body.usd:
        raise HTTPException(422, "usd: a price is needed")
    cap, spent = J.caps(), await _spent(db, job_id)
    for k, he in (("building", "לבניין אחד"), ("day", "ליום"), ("month", "לחודש")):
        if spent[k] + body.usd > cap[k]:
            raise HTTPException(429, f"הקריאה עלולה לעבור את התקרה {he}: ${cap[k]:g}. כבר נרשמו "
                                     f"${spent[k]:.2f}, והקריאה יכולה לעלות עד ${body.usd:.2f}.")
    row = Spend(id=uuid.uuid4(), ref=job_id, usd=body.usd, open=True, created_at=_now())
    db.add(row)
    j.usd = round(j.usd + body.usd, 5)
    await db.commit()
    return {"row": str(row.id)}


@worker.post("/{job_id}/settle")
async def settle(job_id: str, body: Settle, db: AsyncSession = Depends(get_db)) -> dict:
    j = await _mine(db, job_id, body, "model")
    row = await db.get(Spend, body.row)
    if row is None or row.ref != job_id or not row.open:
        raise HTTPException(422, "unknown row")
    j.usd = round(j.usd - row.usd + body.usd, 5)
    row.usd, row.open = body.usd, False
    await db.commit()
    return {"ok": True}


@worker.post("/{job_id}/result")
async def result(job_id: str, body: Result, db: AsyncSession = Depends(get_db)) -> dict:
    j = await _mine(db, job_id, body, "model")
    if not j.plans:
        raise HTTPException(422, "the plan file was not stored")
    if len(json.dumps(body.answer)) > 1_000_000:
        raise HTTPException(413, "the answer is too large")
    j.crops, j.answer = _checked(J.check_crops, body.crops), body.answer
    j.state, j.lease, j.note = "answer", None, None
    await db.commit()
    logger.info("building job %s answered, $%.3f", job_id, j.usd)
    return {"ok": True}
