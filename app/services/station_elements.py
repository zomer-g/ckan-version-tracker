"""Underground railway stations as approved plans give them: public.over_station_elements.

A row per piece of a station: a hall, a passage, a flight of escalators, a platform. Its geometry is its outline on the ground;
`floor_a` and `top_a` are its heights above sea level at the end where the outline starts (its first two corners), `floor_b` and
`top_b` at the other end, so a piece may slope.

  kind        what it is
  vault, box  a hall or a tunnel: arched, or with a flat roof
  shaft       an upright shaft
  block       the floors of a building under the street, as one mass
  floor, platform, escalator, stairs, track      a surface that people or trains stand on
  lift        the shaft of a lift, from its lowest stop to above its highest
  opening     where one goes down from the street: its floor is the street, its top the parapet, and its outline starts with the side one walks in through

`how` says `read` (stands in the sheet or measured on it), `calculated` (from values of the sheet: `note` says how) or `assumed`
(`note` says what we assumed). Only what passengers use, and outer shapes: no technical rooms.

The rows live in data/roads/station_elements.geojson (written by scripts/station_navon.py, scripts/station_telaviv_lrt.py and scripts/station_redline_east.py); the table is made from it as in
road_plans.py. The map מפה לעם draws the station from here.
"""
import json
import math
from pathlib import Path

from app.services import road_plans

TABLE = "over_station_elements"
FILE = Path(__file__).resolve().parents[2] / "data" / "roads" / "station_elements.geojson"
SOURCES = ("https://mavat.iplan.gov.il/", "https://ykpubdata.jerusalem.muni.il/", "https://handasa.tel-aviv.gov.il/")
SOURCE_URL = SOURCES[0]
OWNER = "מינהל התכנון, עיריית ירושלים ועיריית תל אביב-יפו"
CREDIT = "מינהל התכנון (מבא״ת), ארכיון תיקי הבניין של עיריית ירושלים והארכיון ההנדסי של עיריית תל אביב-יפו, מידע מעובד של גרסאות לעם"
TITLE = "תחנות רכבת תת-קרקעיות לפי תוכניות: רציפים, אולמות, פירים ומדרגות נעות"
DESCRIPTION = (
    "שורה לכל חלק של תחנה תת-קרקעית: המתאר שלו והגובה מעל פני הים בשני קצותיו, לפי היתר הבנייה ותוכנית התשתית הלאומית. "
    "לכל חלק רשום הגיליון, ואם הנתון נקרא, חושב או הונח. מידע מעובד של גרסאות לעם, נקרא מהתוכניות בעזרת מודל שפה (AI), "
    "ולא מדידה של מה שנבנה. בלי חדרים טכניים. ברכבת: תחנת ירושלים - יצחק נבון, ושתי התחנות המתוכננות בהמשך הקו, מרכז העיר והחאן, שבהן רק הרציפים והמקום של מבני הכניסה ידועים. "
    "ברכבת הקלה בתל אביב: תחנות הקו הירוק שבבנייה, לוינסקי עד ארלוזורוב, לפי תת״ל 71/ב, עם פתחי הכניסה ברחוב, המדרגות, המדרגות הנעות והמעליות; תחנות הקו האדום אלנבי, יהודית, שאול המלך וארלוזורוב, לפי תוכניות הבקשה לבניית קופסת התחנה מ-2015, עם הכניסות, ולא לפי מדידה של מה שנבנה; ותחנת קרליבך של הקו האדום, ואבא הלל, ביאליק ובן גוריון, שבהן חלק גדול מהגבהים והמדרגות הוא הנחה, כי לא מצאנו תוכנית פתוחה של מה שנבנה.")
CAPTIONS = {
    "station": "התחנה", "plan": "מספר ההיתר או התוכנית", "plan_name": "שם התוכנית", "approved": "תאריך האישור",
    "url": "קישור למקור", "status": "מצב: בנוי (built) או מתוכנן (planned)", "sheet": "הגיליון שממנו נקרא הנתון", "part": "החלק (קוד)", "name": "החלק", "kind": "הצורה",
    "how": "נקרא (read), חושב (calculated) או הונח (assumed)", "note": "הערה", "seq": "מספר הקטע בחלק",
    "floor_a": "גובה הרצפה בקצה הראשון, מטרים מעל פני הים", "floor_b": "גובה הרצפה בקצה השני",
    "top_a": "גובה התקרה בקצה הראשון", "top_b": "גובה התקרה בקצה השני",
}
_MUST = ("station", "plan", "plan_name", "url", "sheet", "part", "name", "kind", "how", "status")
_TEXT = ("station", "plan", "plan_name", "approved", "url", "sheet", "part", "name", "kind", "how", "status", "note")
_NUM = ("seq", "floor_a", "floor_b", "top_a", "top_b")
KINDS = ("vault", "box", "shaft", "block", "floor", "platform", "escalator", "track", "stairs", "lift", "opening")


def rows(raw: bytes | None = None) -> list[tuple]:
    """The file as rows (text columns, numbers, the outline as GeoJSON), checked. Raises ValueError."""
    out = []
    for f in json.loads(raw if raw is not None else FILE.read_bytes())["features"]:
        p, g = f["properties"], f["geometry"]
        ring = g["coordinates"][0] if g.get("type") == "Polygon" and len(g["coordinates"]) == 1 else []
        n = [p.get(c) for c in _NUM]
        good = (all(isinstance(p.get(c), str) and p[c] for c in _MUST) and all(isinstance(p.get(c, ""), str) for c in _TEXT)
                and p["url"].startswith(SOURCES) and p["kind"] in KINDS and p["how"] in ("read", "calculated", "assumed") and p["status"] in ("built", "planned")
                and (p["how"] == "read" or p.get("note")) and all(isinstance(v, (int, float)) and math.isfinite(v) for v in n)
                and all(-450 < v < 2300 for v in n[1:]) and n[3] >= n[1] and n[4] >= n[2]
                and len(ring) >= (4 if p["kind"] == "floor" else 5) and ring[0] == ring[-1] and all(34 < x < 36.5 and 29 < y < 34 for x, y in ring))
        if not good:
            raise ValueError(f"station elements: {p}")
        out.append((*(p.get(c, "") for c in _TEXT), int(n[0]), *(float(v) for v in n[1:]), json.dumps(g)))
    at = {c: i for i, c in enumerate((*_TEXT, *_NUM))}
    if len({tuple(r[at[c]] for c in ("station", "part", "seq")) for r in out}) != len(out):
        raise ValueError("station elements: the same piece twice")
    return out


async def load(conn, *, ext: str, role: str | None = None) -> int | None:
    """Make the table from the file; None when it was already made from this very file."""
    raw = FILE.read_bytes()
    columns = [*(f"{c} text NOT NULL" for c in _TEXT), "seq integer NOT NULL", *(f"{c} double precision NOT NULL" for c in _NUM[1:])]
    return await road_plans.make(conn, TABLE, raw, rows(raw), columns, "station, part, seq", ext=ext, role=role, shape="Polygon")


async def boot_load() -> None:
    await road_plans.boot(load, "station elements")
