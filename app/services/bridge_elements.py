"""The elements of a bridge as its approved plan gives them: public.over_bridge_plan_elements.

A row per value read: along the axis of the bridge (role `deck`) and of every road or railway that passes under it (role `under`).

  element      value
  surface      level of the road or the rail top on the axis, metres above sea level
  underside    level of the deck's underside (deck only; `side` metres from the axis when it was read across the deck)
  depth        from the road's surface to the underside, metres (deck only)
  fall_left    crossfall in %, from the axis outwards: minus goes down. Left and right as one goes up the stations
  fall_right
  edge_left    metres from the axis to the edge of the deck, or of the carriageway below
  edge_right
  pier         a support (deck only; no value)
  abutment     an end support (deck only; no value)
  clearance    a clear height the plan itself writes, metres (under only)

`how` says `read` (stands in the sheet), `calculated` (worked out by us from the sheet: `note` says how) or `missing` (looked for
and not found: no value). Nothing is filled in by an assumption. מפה לעם works the clear heights out of these rows
(server/bridgefull.py there); how a bridge is read is in its docs/bridge-full-model.md.

The rows live in data/roads/bridge_elements.geojson, and the table is made from it as in road_plans.py. Until the first bridge
is read the file is empty and there is no table.
"""
import json
import logging
import math
from pathlib import Path

from app.services import road_plans

logger = logging.getLogger(__name__)

TABLE = "over_bridge_plan_elements"
FILE = Path(__file__).resolve().parents[2] / "data" / "roads" / "bridge_elements.geojson"
SOURCE_URL, OWNER, CREDIT = road_plans.SOURCE_URL, road_plans.OWNER, road_plans.CREDIT
TITLE = "גשרים לפי תוכניות מפורטות: פני הכביש, תחתית הגשר, עמודים ומה שעובר מתחת (מבא״ת)"
DESCRIPTION = (
    "שורה לכל נתון שנקרא מתוכנית של גשר: גובה הכביש שעליו, תחתית הגשר או עוביו, שיפועים לרוחב, קצוות, עמודים ונציבים, "
    "וגובה הכבישים והמסילות שעוברים מתחתיו. לכל נתון רשום הגיליון, ואם נקרא, חושב על ידינו או חסר. "
    "מידע מעובד של גרסאות לעם, נקרא מהתוכניות בעזרת מודל שפה (AI). אלה נתונים מתוכננים ולא מדידה של מה שנבנה: "
    "אין להשתמש בהם לתכנון מעבר של רכב גבוה.")
CAPTIONS = {
    "plan": "מספר התוכנית", "plan_name": "שם התוכנית", "approved": "תאריך אישור התוכנית",
    "url": "קישור לתוכנית במבא״ת", "sheet": "הגיליון שממנו נקרא הנתון", "bridge": "הגשר",
    "osm_way": "הגשר ב-OpenStreetMap (מספרי way)", "role": "הגשר עצמו (deck) או מה שעובר מתחתיו (under)",
    "line": "הציר, כפי שהוא מסומן בתוכנית", "road": "הכביש או המסילה", "kind": "כביש (road), מסילה (rail) או פני הקרקע (ground)",
    "element": "סוג הנתון", "how": "נקרא (read), חושב (calculated) או חסר (missing)", "note": "הערה",
    "station": "המרחק לאורך הציר, במטרים (חתך)", "side": "המרחק מהציר, במטרים (ימינה חיובי)", "value": "הערך (מטרים או אחוזים)",
}
_MUST = ("plan", "plan_name", "url", "bridge", "osm_way", "role", "line", "road", "kind", "element", "how")
_TEXT = ("plan", "plan_name", "approved", "url", "sheet", "bridge", "osm_way", "role", "line", "road", "kind", "element", "how", "note")
#: the ground along the bridge, where the plan draws it, is a line under it like any other
KINDS = {"deck": ("road", "rail"), "under": ("road", "rail", "ground")}
#: element -> (roles, lowest, highest); no range: an element without a value
ELEMENTS = {
    "surface": ("deck under", -450, 2300), "underside": ("deck", -450, 2300), "depth": ("deck", .1, 20),
    "fall_left": ("deck under", -12, 12), "fall_right": ("deck under", -12, 12),
    "edge_left": ("deck under", -40, 40), "edge_right": ("deck under", -40, 40),
    "pier": ("deck",), "abutment": ("deck",), "clearance": ("under", 1, 100),
}


def rows(raw: bytes | None = None) -> list[tuple]:
    """The file as rows (text columns, station, side, value, lon, lat), checked. Raises ValueError."""
    out = []
    for f in json.loads(raw if raw is not None else FILE.read_bytes())["features"]:
        p, (lon, lat) = f["properties"], f["geometry"]["coordinates"]
        role, *span = ELEMENTS.get(p.get("element"), ("",))
        v, how = p.get("value"), p.get("how")
        good = (all(isinstance(p.get(c), str) and p[c] for c in _MUST) and all(isinstance(p.get(c, ""), str) for c in _TEXT)
                and p["url"].startswith(SOURCE_URL) and p["role"] in role.split() and p["kind"] in KINDS[p["role"]]
                and how in ("read", "calculated", "missing") and all(w.strip().isdigit() for w in p["osm_way"].split(";"))
                and (v is None if how == "missing" or not span else v is not None and span[0] <= float(v) <= span[1])
                and (how == "missing" or p.get("sheet")) and (how != "calculated" or p.get("note"))
                and 34 < lon < 36.5 and 29 < lat < 34)
        s, side = float(p["station"]), float(p.get("side") or 0)
        if not good or not (math.isfinite(s) and abs(side) <= 40):
            raise ValueError(f"bridge elements: {p}")
        out.append((*(p.get(c, "") for c in _TEXT), s, side, None if v is None else float(v), float(lon), float(lat)))
    at = {c: i for i, c in enumerate((*_TEXT, "station", "side"))}
    if len({tuple(r[at[c]] for c in ("plan", "bridge", "line", "element", "station", "side")) for r in out}) != len(out):
        raise ValueError("bridge elements: the same value twice")
    return out


async def load(conn, *, ext: str, role: str | None = None) -> int | None:
    """Make the table from the file; None when there is nothing in it, or it was already made from this very file."""
    raw = FILE.read_bytes()
    data = rows(raw)
    if not data:
        return None
    columns = [*(f"{c} text NOT NULL" for c in _TEXT), "station double precision NOT NULL", "side double precision NOT NULL", "value double precision"]
    return await road_plans.make(conn, TABLE, raw, data, columns, "plan, bridge, line, element, station, side", ext=ext, role=role)


async def boot_load() -> None:
    await road_plans.boot(load, "bridge elements")
