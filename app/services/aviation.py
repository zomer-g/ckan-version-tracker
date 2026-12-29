"""תעופה לעם (/projects/aviation): what the page reads.

Two live tables, the NOTAMs and the AIP documents, each the rows of one tracked
dataset as they stand now, and the airspace layers of data/aviation, which
scripts/aviation_layers.py builds from the AIP. The layers were extracted by a
program and no record was approved by a person; every one says how it was checked.
"""
import json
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
    return json.loads((LAYERS / "index.json").read_text(encoding="utf-8"))


def layer_path(key: str) -> Path | None:
    """The file of a listed layer. The key is matched, never joined as given."""
    return next((LAYERS / f"{x['key']}.geojson" for x in layer_index()["layers"]
                 if x["key"] == key), None)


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


def notams_geojson(found: dict) -> dict:
    """The NOTAMs in force that have a shape, for a map to load as one file.

    In force is what the page calls it: "overdue" ones are in, since only a
    replacement or a cancellation ends them. ``data_as_of`` is when the newest row
    was stored. The dataset's last_polled_at is not used: the scheduler moves it
    every interval even when the collector is down. It is on every feature too,
    because a map's popup sees only the feature.
    """
    m = re.match(r"(\d{4}-\d\d-\d\d)[ T](\d\d:\d\d)", found["changed"])
    as_of = f"{m[1]}T{m[2]}Z" if m else ""
    now = [r for r in found["rows"] if r["status"] in ("active", "overdue")]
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
