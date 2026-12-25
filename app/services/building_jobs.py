"""Rules of the building modelling jobs: what the archive's documents look like, what a
sheet's preview may be, and the ceilings on what the language model may cost.
See app/api/building_jobs.py."""
import base64
import binascii
import re

from app.config import settings
from app.services.building_models import _num

LEASE_S = 900          # without a word from the worker, its job is given up
TRIES = 3              # times a drawing is read before giving up
KEEP_DAYS = 90         # a job nobody touched
MAX_SHEETS, MAX_PIC, MAX_MARKS, MAX_CALL_USD, MAX_CROPS = 24, 700_000, 24, .3, 14

#: Cities whose archive the worker can read: how their file numbers and documents look.
TIK = {"jerusalem": re.compile(r"^\d{4}/\d{4,5}\.\d{2}$", re.ASCII)}
DOC = {"jerusalem": re.compile(
    r"^https://jerarchivews\.jerusalem\.muni\.il/api/items/([A-Za-z0-9{}-]{8,60})$", re.ASCII)}


class BadJob(ValueError):
    """The reason is shown to whoever asked."""


def caps() -> dict[str, float]:
    return {"building": settings.modelgen_usd_building, "day": settings.modelgen_usd_day,
            "month": settings.modelgen_usd_month}


def check_docs(city: str, docs) -> list[dict]:
    """Which documents of the building file the drawing is, so the second step reads the same ones."""
    if not isinstance(docs, list) or not 1 <= len(docs) <= 12:
        raise BadJob("bad document")
    for d in docs:
        if not isinstance(d, dict) or not DOC[city].match(str(d.get("url") or "")):
            raise BadJob("bad document")
    return [{k: str(d.get(k) or "")[:120] for k in ("url", "name", "date", "fmt")} for d in docs]


def check_sheets(sheets) -> list[dict]:
    if not isinstance(sheets, list) or not 1 <= len(sheets) <= MAX_SHEETS:
        raise BadJob("bad sheets")
    out = []
    for s in sheets:
        try:
            key, size = str(s["key"]), [s["w_cm"], s["h_cm"]]
            raw = base64.b64decode(s["jpg"], validate=True)
        except (KeyError, TypeError, ValueError, binascii.Error):
            raise BadJob("bad sheet") from None
        if (not re.fullmatch(r"[a-z0-9_]{1,20}", key, re.ASCII) or raw[:3] != b"\xff\xd8\xff"
                or len(raw) > MAX_PIC or not all(_num(v, 1, 2000) for v in size)):
            raise BadJob("bad sheet")
        out.append({"key": key, "cm": size, "jpg": s["jpg"]})
    return out


def check_marks(marks, known: set[str]) -> dict[str, list]:
    """``{sheet: [[x0, y0, x1, y1]]}``, shares of the sheet: what may go to the language model."""
    if (not isinstance(marks, dict) or not marks or not set(marks) <= known
            or any(not isinstance(v, list) or not v for v in marks.values())
            or sum(map(len, marks.values())) > MAX_MARKS):
        raise BadJob("סמנו על הגיליון את החלק עם תוכניות הקומות והחתך.")
    out: dict[str, list] = {}
    for k, boxes in marks.items():
        for b in boxes:
            if not isinstance(b, list) or len(b) != 4 or not all(_num(v, 0, 1) for v in b):
                raise BadJob("סימון לא תקין.")
            b = [round(v, 5) for v in b]
            if b[2] - b[0] < .005 or b[3] - b[1] < .005:
                raise BadJob("סימון קטן מדי.")
            out.setdefault(k, []).append(b)
    return out


def check_crops(crops) -> list[dict]:
    if not isinstance(crops, list) or not 1 <= len(crops) <= MAX_CROPS:
        raise BadJob("bad crops")
    out = []
    for c in crops:
        m = c.get("m") if isinstance(c, dict) else None
        if not isinstance(m, list) or len(m) != 2 or not all(_num(v, .5, 1500) for v in m):
            raise BadJob("bad crops")
        out.append({"name": str(c.get("name"))[:30], "m": m})
    return out
