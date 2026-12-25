"""Rules of the building models: cities, what a valid model is, where a plan is stored.

There are no versions of a model, so a bad upload would replace a good model for
good. That is why the checks here are strict and run before anything is written.
"""
import math
import re
from dataclasses import dataclass


@dataclass(frozen=True)
class City:
    name: str
    prefixes: tuple[str, ...]                 # of its model ids
    box: tuple[float, float, float, float]    # west, south, east, north
    archive: str


CITIES: dict[str, City] = {
    "jerusalem": City("ירושלים", ("p-", "r-"), (35.08, 31.70, 35.28, 31.89),
                      "ארכיון תיקי הבניין של עיריית ירושלים"),
    "telaviv": City("תל אביב", ("tlv-",), (34.73, 32.02, 34.86, 32.15),
                    "הארכיון ההנדסי של עיריית תל אביב-יפו"),
    "haifa": City("חיפה", ("hfa-",), (34.93, 32.74, 35.10, 32.88),
                  "הארכיון ההנדסי של עיריית חיפה"),
    "beersheva": City("באר שבע", ("b7-",), (34.70, 31.18, 34.88, 31.32),
                      "הארכיון ההנדסי של עיריית באר שבע"),
}
#: Cities whose models may be published without a plan file, with the reason said.
MAY_MISS_PLAN = {"jerusalem"}

STATUSES = ("draft", "published", "removed")
KINDS = {"basement", "ground", "upper", "roof_room", "balcony"}
#: ext -> (content type, the bytes such a file starts with)
FILE_TYPES = {
    "pdf": ("application/pdf", b"%PDF"),
    "dwfx": ("model/vnd.dwfx+xps", b"PK\x03\x04"),
    "tif": ("image/tiff", b""),
    "jpg": ("image/jpeg", b"\xff\xd8\xff"),
}
MAX_PLAN_BYTES = 1024 ** 3
MAX_FLOORS = 2000
MAX_POINTS = 60_000
_ID = re.compile(r"^[a-z0-9]+-[a-z0-9.-]{1,56}$")
_SHA = re.compile(r"^[0-9a-f]{64}$")


class BadModel(ValueError):
    """The reason is shown to the uploader."""


def _num(v, lo: float, hi: float) -> bool:
    return (isinstance(v, (int, float)) and not isinstance(v, bool)
            and math.isfinite(v) and lo <= v <= hi)


def _text(v, what: str, limit: int, required: bool = True) -> None:
    if v is None and not required:
        return
    if not isinstance(v, str) or (required and not v.strip()):
        raise BadModel(f"{what}: missing")
    if len(v) > limit or re.search(r"[<>\x00-\x08]", v):
        raise BadModel(f"{what}: too long, or has < or >")


def valid_id(city: str, model_id: str) -> bool:
    c = CITIES.get(city)
    return bool(c and isinstance(model_id, str) and _ID.match(model_id)
                and ".." not in model_id and model_id.startswith(c.prefixes))


def valid_sha(v: str) -> bool:
    return bool(_SHA.match(v or ""))


def check_model(city: str, m: dict) -> None:
    """Raise BadModel unless ``m`` is a model the map can draw, inside its city."""
    c = CITIES.get(city)
    if c is None:
        raise BadModel(f"city must be one of {', '.join(CITIES)}")
    if not isinstance(m, dict):
        raise BadModel("model: not an object")
    if not valid_id(city, m.get("id")):
        raise BadModel(f"id: must start with {' or '.join(c.prefixes)}")
    _text(m.get("name"), "name", 300)
    _text(m.get("tik"), "tik", 40)
    for k in ("more", "tag", "st"):
        _text(m.get(k), k, 4000, required=False)
    at = m.get("at")
    if (not isinstance(at, list) or len(at) != 2
            or not _num(at[0], c.box[0], c.box[2]) or not _num(at[1], c.box[1], c.box[3])):
        raise BadModel(f"at: not a [lng, lat] point in {c.name}")
    if not _num(m.get("zero"), -450, 1300):
        raise BadModel("zero: not a height above sea level")
    if m.get("year") is not None and not (isinstance(m["year"], int) and 1800 <= m["year"] <= 2100):
        raise BadModel("year: not a year")
    floors = m.get("f")
    if not isinstance(floors, list) or not 1 <= len(floors) <= MAX_FLOORS:
        raise BadModel("f: no floors, or too many")
    points = 0
    for i, f in enumerate(floors):
        if not isinstance(f, dict) or f.get("k") not in KINDS:
            raise BadModel(f"f[{i}]: unknown kind")
        if not _num(f.get("b"), -100, 400) or not _num(f.get("t"), -100, 400):
            raise BadModel(f"f[{i}]: heights out of range")
        if f["t"] <= f["b"]:
            raise BadModel(f"f[{i}]: its top ({f['t']}) is not above its base ({f['b']})")
        rings = f.get("r")
        if not isinstance(rings, list) or not rings:
            raise BadModel(f"f[{i}]: no outline")
        for r in rings:
            if not isinstance(r, list) or len(r) < 3:
                raise BadModel(f"f[{i}]: an outline needs 3 points")
            points += len(r)
            for p in r:
                if not isinstance(p, list) or len(p) != 2 or not all(_num(v, -1000, 1000) for v in p):
                    raise BadModel(f"f[{i}]: a point is not [x, y] in metres")
    if points > MAX_POINTS:
        raise BadModel("f: too many points")
    if all(f["k"] in ("balcony", "basement") for f in floors):
        raise BadModel("f: only basements and balconies")


def https(url: str | None) -> bool:
    return bool(url and re.match(r"^https://[^\s<>\"']+$", url) and len(url) <= 600)


def source_url(city: str, m: dict) -> str | None:
    """The building file's page in the official archive."""
    if m.get("url"):
        return m["url"] if https(m["url"]) else None
    if city == "jerusalem":
        return ("https://ykpubdata.jerusalem.muni.il/#/Details?TikNum="
                f"{m['tik']}&SystemCode=26400046&Page=ArchivInfo")
    return None


def object_key(sha256: str, ext: str) -> str:
    """By content, so the same file is stored once. Never under ``datasets/``:
    the workers' upload routes can write only there."""
    return f"building-plans/{sha256[:2]}/{sha256}.{ext}"


def plan_filename(tik: str, doc_no: str | None, ext: str) -> str:
    return re.sub(r"[^\w.\-]+", "-", f"{tik}{'_' + doc_no if doc_no else ''}").strip("-") + f".{ext}"
