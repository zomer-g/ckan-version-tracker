"""Railway and light rail tracks under the ground as approved plans lay them: public.over_rail_plan_tracks.

Most are not built yet (`status` planned). Those of the Red Line are (`built`): their heights are largely assumed, and `note` says from what.

A row per track: its line on the ground, and in `heights` the height of the rail above sea level at every vertex of it, in
metres, in the same order, with a space between. `kind`: passenger, light (light rail) or storage (tracks where trains stand between journeys).

`note` says how the heights came about. The line was read from the vector drawing of the plan's general arrangement, on its
grid of the new Israeli network, and the heights reckoned from the points, grades and curves its long section writes.
Short links between tracks are left out.

The rows live in data/roads/rail_plan_tracks.geojson; the table is made from it as in road_plans.py. The map מפה לעם draws
the planned ones as tunnels. Jerusalem was written by hand, Tel Aviv by scripts/station_telaviv_lrt.py, the Red Line east of it by scripts/station_redline_east.py.
"""
import json
import math
from pathlib import Path

from app.services import road_plans

TABLE = "over_rail_plan_tracks"
SOURCE_URL, OWNER, CREDIT = road_plans.SOURCE_URL, road_plans.OWNER, road_plans.MAVAT
FILE = Path(__file__).resolve().parents[2] / "data" / "roads" / "rail_plan_tracks.geojson"
TITLE = "מסילות רכבת ורכבת קלה תת-קרקעיות עם גבהים, מתוכניות מפורטות (מבא״ת)"
DESCRIPTION = (
    "שורה לכל מסילה תת-קרקעית שתוכנית מאושרת קובעת: התוואי שלה, וגובה המסילה מעל פני הים בכל נקודה שלו, לפי התנוחה "
    "והחתך לאורך שבנספחי התוכנית. מידע מעובד של גרסאות לעם, נקרא מהתוכניות בעזרת מודל שפה (AI). זה מה שתוכנן, ולא מה שנבנה. "
    "בינתיים: המשך קו הרכבת לירושלים, מתחנת יצחק נבון ועד אחרי תחנת החאן (תת״ל 108); מנהרות הקו הירוק של הרכבת הקלה בתל אביב, שבבנייה (תת״ל 71/ב); "
    "ומנהרות הקו האדום מיפו ועד היציאה לקרקע בפתח תקווה, שכבר נבנו: הגובה בתחנות אלנבי, יהודית, שאול המלך וארלוזורוב הוא מתוכניות התחנות מ-2015, וביניהן ובשאר הקו חלק גדול מהגבהים הוא הנחה, כי לא מצאנו תוכנית פתוחה של מה שנבנה.")
CAPTIONS = {
    "plan": "מספר התוכנית", "plan_name": "שם התוכנית", "approved": "תאריך אישור התוכנית", "url": "קישור לתוכנית במבא״ת",
    "sheet": "הנספחים שמהם נקראו הנתונים", "track": "המסילה (קוד)", "name": "המסילה", "kind": "נוסעים (passenger), רכבת קלה (light) או דיור רכבות (storage)",
    "status": "מצב: מתוכנן (planned) או בנוי (built)", "how": "נקרא (read), חושב (calculated) או הונח (assumed)", "note": "הערה",
    "heights": "גובה המסילה בכל נקודה של הקו, לפי הסדר, במטרים מעל פני הים", "width": "רוחב המנהרה לפי החתך לרוחב, במטרים",
}
_MUST = ("plan", "plan_name", "approved", "url", "sheet", "track", "name", "kind", "status", "how")
_TEXT = (*_MUST, "note", "heights")


def rows(raw: bytes | None = None) -> list[tuple]:
    """The file as rows (text columns, width, the line as GeoJSON), checked. Raises ValueError."""
    out = []
    for f in json.loads(raw if raw is not None else FILE.read_bytes())["features"]:
        p, g = f["properties"], f["geometry"]
        line = g["coordinates"] if g.get("type") == "LineString" else []
        try:
            h = [float(v) for v in p["heights"].split()]
            width = float(p["width"])
        except (KeyError, AttributeError, TypeError, ValueError) as e:
            raise ValueError(f"rail plan tracks: {p}") from e
        good = (all(isinstance(p.get(c), str) and p[c] for c in _MUST) and all(isinstance(p.get(c, ""), str) for c in _TEXT)
                and p["url"].startswith(SOURCE_URL) and p["kind"] in ("passenger", "storage", "light") and p["status"] in ("planned", "built")
                and p["how"] in ("read", "calculated", "assumed") and (p["how"] == "read" or p.get("note")) and 2 < width < 40
                and len(line) >= 2 and len(h) == len(line) and all(math.isfinite(v) and -450 < v < 2300 for v in h)
                and all(34 < x < 36.5 and 29 < y < 34 for x, y in line))
        if not good:
            raise ValueError(f"rail plan tracks: {p}")
        out.append((*(p.get(c, "") for c in _TEXT), width, json.dumps(g)))
    if len({(r[0], r[5]) for r in out}) != len(out):
        raise ValueError("rail plan tracks: the same track twice")
    return out


async def load(conn, *, ext: str, role: str | None = None) -> int | None:
    """Make the table from the file; None when it was already made from this very file."""
    raw = FILE.read_bytes()
    columns = [*(f"{c} text NOT NULL" for c in _TEXT), "width double precision NOT NULL"]
    return await road_plans.make(conn, TABLE, raw, rows(raw), columns, "plan, track", ext=ext, role=role, shape="LineString")


async def boot_load() -> None:
    await road_plans.boot(load, "rail plan tracks")
