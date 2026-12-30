"""תעופה לעם (/projects/aviation): what the page reads.

Two live tables, the NOTAMs and the AIP documents, each the rows of one tracked
dataset as they stand now, and the airspace layers of data/aviation, which
scripts/aviation_layers.py builds from the AIP. The layers were extracted by a
program and no record was approved by a person; every one says how it was checked.
The planning limits around airfields (plans.json) are layers of the same form,
each from one tracked dataset, which its ``dataset_id`` names.
"""
import json
import math
import re
import time
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path

from app.services import append_store

LAYERS = Path(__file__).resolve().parents[2] / "data" / "aviation"
NOTAMS = {"dataset_id": "73b2e5e2-4823-45a7-a878-30a52c11438d",
          "table": "append_aeroinfo_notams_849a1db2_73b2e5e2"}
DOCUMENTS = {"dataset_id": "bab7cb18-46cc-4ad0-bb4e-821f764b27ca",
             "table": "append_aip_main_97dedb97_bab7cb18"}
TTL_S = 300
STATES = {"in_force": ("active", "overdue"), "future": ("future",),
          "ended": ("ended", "replaced"), "all": ()}
_NOTAM_COLS = ("notam_id", "series", "notam_type", "refers_to", "created", "location",
               "location_name", "valid_from", "valid_to", "permanent", "estimated_end",
               "schedule", "lower_limit", "upper_limit", "mentions_drones", "text",
               "geometry_note", "geometry_wkt")
_DOC_COLS = {"לשונית": "chapter", "מדור": "section", "סימול": "code", "כותרת": "title",
             "תאריך כניסה לתוקף": "effective", "סוג קובץ": "format",
             "גודל בבתים": "bytes", "זמין באתר": "available", "כתובת הקובץ": "url"}
_cache: dict[str, tuple[float, list[dict]]] = {}


@lru_cache(1)
def layer_index() -> dict:
    index, plans = (json.loads((LAYERS / f).read_text(encoding="utf-8"))
                    for f in ("index.json", "plans.json"))
    return {**index, "layers": index["layers"] + plans["layers"]}


def layer_path(key: str) -> Path | None:
    """The file of a listed layer. The key is matched, never joined as given."""
    return next((LAYERS / f"{x['key']}.geojson" for x in layer_index()["layers"]
                 if x["key"] == key), None)


@lru_cache(32)
def sources(key: str) -> dict | None:
    """The pictures of the passages a layer's records were read from, or None when
    the layer has none. Written by scripts/aviation_source_cuts.py."""
    if layer_path(key) is None:
        return None
    path = LAYERS / "source" / f"{key}.json"
    if not path.exists():
        return None
    out = json.loads(path.read_text(encoding="utf-8"))
    for pictures in out["areas"].values():
        for p in pictures:
            p["url"] = f"/api/aviation/sources/{key}/{p['file']}"
    return out


def source_path(key: str, file: str) -> Path | None:
    """One picture of ``sources``. The name is matched, never joined as given."""
    found = sources(key)
    return next((LAYERS / "source" / key / p["file"] for v in found["areas"].values()
                 for p in v if p["file"] == file), None) if found else None


def shape(wkt: str | None) -> dict | None:
    """GeoJSON of the two shapes the collector writes, POLYGON and MULTIPOINT."""
    m = re.fullmatch(r"(POLYGON|MULTIPOINT) \(\((.*)\)\)", (wkt or "").strip(), re.S)
    if not m or (m[1] == "POLYGON" and "(" in m[2]):
        return None
    try:
        pts = [[float(v) for v in p.strip(" ()").split()] for p in m[2].split(",")]
    except ValueError:
        return None
    if any(len(p) != 2 for p in pts):
        return None
    return ({"type": "Polygon", "coordinates": [pts]} if m[1] == "POLYGON"
            else {"type": "MultiPoint", "coordinates": pts})


def status(row: dict, replaced: set[str], now: str) -> str:
    """``now`` and the row's times are the same UTC text form, so they compare.

    An estimated end that has passed does not end a NOTAM: it stays until it is
    replaced or cancelled, so it gets a state of its own.
    """
    if row["notam_id"] in replaced or row["notam_type"] == "C":
        return "replaced"
    if row["valid_from"] > now:
        return "future"
    if row["valid_to"] and row["valid_to"] <= now:
        return "overdue" if row["estimated_end"] == "כן" else "ended"
    return "active"


def with_status(rows: list[dict], now: str | None = None) -> list[dict]:
    now = now or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%MZ")
    # A replacement counts once it has started; until then the old one holds.
    replaced = {r["refers_to"] for r in rows if r["refers_to"] and r["valid_from"] <= now}
    return [{**r, "status": status(r, replaced, now)} for r in rows]


async def _rows(source: dict, cols) -> list[dict]:
    hit = _cache.get(source["table"])
    if hit and time.monotonic() - hit[0] < TTL_S:
        return hit[1]
    names = ", ".join('"' + c.replace('"', '""') + '"' for c in [*cols, "first_seen"])
    async with append_store.public_read("10s") as conn:
        found = await conn.fetch(f'SELECT {names} FROM current."{source["table"]}"')
    rows = [{**{c: r[c] or "" for c in cols}, "first_seen": str(r["first_seen"] or "")}
            for r in found]
    _cache[source["table"]] = (time.monotonic(), rows)
    return rows


async def notams() -> dict:
    rows = await _rows(NOTAMS, _NOTAM_COLS)
    out = []
    for r in with_status(rows):
        geometry = shape(r.pop("geometry_wkt"))
        out.append({**r, "geometry": geometry})
    out.sort(key=lambda r: (r["created"], r["notam_id"]), reverse=True)
    return {"dataset_id": NOTAMS["dataset_id"], "table": NOTAMS["table"],
            "changed": max((r["first_seen"] for r in rows), default=""), "rows": out}


def _km_to(geometry: dict, lat: float, lon: float) -> float:
    """Kilometres from a point to a shape, 0 inside it. Flat around the point,
    which is exact enough at the size of the country."""
    kx, ky = 111.32 * math.cos(math.radians(lat)), 110.95
    many = geometry["type"] == "Polygon"
    pts = [((x - lon) * kx, (y - lat) * ky)
           for x, y in (geometry["coordinates"][0] if many else geometry["coordinates"])]
    if not many:
        return min(math.hypot(x, y) for x, y in pts)
    inside, best = False, math.inf
    for (x1, y1), (x2, y2) in zip(pts, pts[1:] + pts[:1]):
        if (y1 > 0) != (y2 > 0) and x1 - y1 * (x2 - x1) / (y2 - y1) > 0:
            inside = not inside
        dx, dy = x2 - x1, y2 - y1
        t = max(0.0, min(1.0, -(x1 * dx + y1 * dy) / (dx * dx + dy * dy))) if dx or dy else 0.0
        best = min(best, math.hypot(x1 + t * dx, y1 + t * dy))
    return 0.0 if inside else best


def utc_minute(text: str) -> str:
    """A date or time as the source writes its own, YYYY-MM-DDTHH:MMZ. No zone is UTC."""
    try:
        t = datetime.fromisoformat(text.strip().replace("Z", "+00:00"))
    except ValueError:
        raise ValueError(f"at: '{text}' אינו תאריך ISO, למשל 2026-12-31T08:00Z") from None
    t = t.replace(tzinfo=timezone.utc) if t.tzinfo is None else t.astimezone(timezone.utc)
    return t.strftime("%Y-%m-%dT%H:%MZ")


async def search_notams(*, state: str = "in_force", at: str | None = None, q: str = "",
                        notam_id: str = "", location: str = "", drones: bool = False,
                        near: tuple[float, float, float] | None = None) -> dict:
    """The NOTAMs the source listed last that match, as they stand at ``at``.

    ``near`` is (lat, lon, km) and can only find a NOTAM with a shape, so the
    answer says how many others matched everything else and have none.
    """
    if state not in STATES:
        raise ValueError(f"state: אחד מ-{', '.join(STATES)}")
    at = utc_minute(at) if at else datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%MZ")
    listed = await _rows(NOTAMS, _NOTAM_COLS)
    words, place = q.lower().split(), location.strip().lower()
    out, without_shape = [], 0
    for r in with_status(listed, at):
        hay = " ".join((r["notam_id"], r["location"], r["location_name"], r["text"])).lower()
        if ((STATES[state] and r["status"] not in STATES[state])
                or (notam_id and r["notam_id"].lower() != notam_id.strip().lower())
                or (place and place != r["location"].lower() and place not in r["location_name"].lower())
                or (drones and r["mentions_drones"] != "כן")
                or not all(w in hay for w in words)):
            continue
        r["geometry"] = shape(r.pop("geometry_wkt"))
        if near:
            if not r["geometry"]:
                without_shape += 1
                continue
            r["distance_km"] = round(_km_to(r["geometry"], near[0], near[1]), 2)
            if r["distance_km"] > near[2]:
                continue
        out.append(r)
    out.sort(key=lambda r: (r["created"], r["notam_id"]), reverse=True)
    if near:
        out.sort(key=lambda r: r["distance_km"])
    return {"at": at, "data_as_of": _as_of(max((r["first_seen"] for r in listed), default="")),
            "listed": len(listed), "without_shape": without_shape, "rows": out}


def _as_of(changed: str) -> str:
    m = re.match(r"(\d{4}-\d\d-\d\d)[ T](\d\d:\d\d)", changed)
    return f"{m[1]}T{m[2]}Z" if m else ""


def notams_geojson(found: dict) -> dict:
    """The NOTAMs in force that have a shape, for a map to load as one file.

    In force is what the page calls it: "overdue" ones are in, since only a
    replacement or a cancellation ends them. ``data_as_of`` is when the newest row
    was stored. The dataset's last_polled_at is not used: the scheduler moves it
    every interval even when the collector is down. It is on every feature too,
    because a map's popup sees only the feature.
    """
    as_of = _as_of(found["changed"])
    now = [r for r in found["rows"] if r["status"] in STATES["in_force"]]
    drawn = [{"type": "Feature", "id": r["notam_id"], "geometry": r["geometry"],
              "properties": {**{k: v for k, v in r.items() if k not in ("geometry", "first_seen")},
                             "data_as_of": as_of}}
             for r in now if r["geometry"]]
    return {"type": "FeatureCollection", "data_as_of": as_of, "in_force": len(now),
            "without_shape": len(now) - len(drawn),
            "source": "רשות שדות התעופה, אתר Aeroinfo",
            "notice": "לא לניווט ולא לתכנון טיסה", "features": drawn}


async def documents() -> dict:
    rows = await _rows(DOCUMENTS, _DOC_COLS)
    return {"dataset_id": DOCUMENTS["dataset_id"], "table": DOCUMENTS["table"],
            "rows": [{new: r[old] for old, new in _DOC_COLS.items()} for r in rows]}
