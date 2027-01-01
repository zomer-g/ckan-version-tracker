"""Levels of roads and bridges as approved plans give them: public.over_road_plan_levels.

A row is one point on the axis of a road: its station, its height above sea level and the
plan it was read from. The long sections of a detailed plan (an annex in mavat) give a height every
20 to 40 metres, and its general arrangement the place, in the new Israeli grid. They were read with
a language model, plan by plan, and only for roads that the aerial photo shows built. Some sheets give the level
of what already stood (the bridges over the Ayalon railway, Hativat HaNegev): `sheet` says so.

מפה לעם draws bridges by them (server/bridges.py there). The height a plan states, not a survey of what was built.

The rows live in data/roads/plan_levels.geojson. The table is made from that file after a start whose
file differs from the one it was last made from.
"""
import hashlib
import json
import logging
import math
from pathlib import Path

logger = logging.getLogger(__name__)

TABLE = "over_road_plan_levels"
FILE = Path(__file__).resolve().parents[2] / "data" / "roads" / "plan_levels.geojson"
SOURCE_URL = "https://mavat.iplan.gov.il/"
SOURCES = (SOURCE_URL, "https://ykpubdata.jerusalem.muni.il/",      # what was built by a building permit: the city's archive
           "https://handasa.tel-aviv.gov.il/")
OWNER = "מינהל התכנון"
MAVAT = "מינהל התכנון (מבא״ת), מידע מעובד של גרסאות לעם"               # the credit of a table whose plans are all from mavat
CREDIT = "מינהל התכנון (מבא״ת) וארכיוני תיקי הבניין של ירושלים ושל תל אביב-יפו, מידע מעובד של גרסאות לעם"
TITLE = "גבהים של כבישים וגשרים מתוכניות מפורטות (מבא״ת)"
DESCRIPTION = (
    "שורה לכל נקודה על ציר של כביש או רמפה: הגובה מעל פני הים, לפי חתכי האורך שבנספחי התוכנית "
    "במבא״ת. מידע מעובד של גרסאות לעם, נקרא מהתוכניות בעזרת מודל שפה (AI). זה הגובה שרשום בתוכנית: מתוכנן, ובחלק מהגיליונות קיים בזמן התכנון (מצוין בעמודת הנספחים), ולא מדידה של מה שנבנה. "
    "בינתיים רק מחלפים בודדים, וגשר המיתרים ורחוב עוזי חיטמן ליד מידטאון לפי היתרי הבנייה.")
CAPTIONS = {
    "plan": "מספר התוכנית", "plan_name": "שם התוכנית", "approved": "תאריך אישור התוכנית",
    "url": "קישור לתוכנית (מבא״ת או ארכיון ההיתרים)", "sheet": "הנספחים שמהם נקראו הנתונים", "axis": "הציר, כפי שהוא מסומן בתוכנית",
    "road": "הכביש או הרמפה", "station": "המרחק לאורך הציר, במטרים (חתך)",
    "height": "הגובה מעל פני הים לפי התוכנית, במטרים",
}
_TEXT = ("plan", "plan_name", "approved", "url", "sheet", "axis", "road")


def rows(raw: bytes | None = None) -> list[tuple]:
    """The file as rows (text columns, station, height, lon, lat), checked. Raises ValueError."""
    out = []
    for f in json.loads(raw if raw is not None else FILE.read_bytes())["features"]:
        p, (lon, lat) = f["properties"], f["geometry"]["coordinates"]
        if not all(isinstance(p.get(c), str) and p[c] for c in _TEXT) or not p["url"].startswith(SOURCES):
            raise ValueError(f"road plan levels: {p}")
        s, h = float(p["station"]), float(p["height"])
        if not (math.isfinite(s) and -450 < h < 2300 and 34 < lon < 36.5 and 29 < lat < 34):
            raise ValueError(f"road plan levels: {p}")
        out.append((*(p[c] for c in _TEXT), s, h, float(lon), float(lat)))
    if len({(r[0], r[5], r[7]) for r in out}) != len(out):
        raise ValueError("road plan levels: the same station twice on one axis")
    return out


async def make(conn, table: str, raw: bytes, data: list[tuple], columns: list[str], key: str, *, ext: str, role: str | None,
               shape: str = "Point") -> int | None:
    """Make a table of points from a file (the last two values of a row: lon, lat), or of another shape (the last value: GeoJSON); None when it was already made from this very file."""
    mark = "file:" + hashlib.sha256(raw).hexdigest()[:16]
    if await conn.fetchval("SELECT obj_description(to_regclass($1), 'pg_class')", f"public.{table}") == mark:
        return None
    n = len(columns)
    geom = f"{ext}.ST_MakePoint(${n + 1}, ${n + 2})" if shape == "Point" else f"{ext}.ST_GeomFromGeoJSON(${n + 1}::text)"
    async with conn.transaction():
        await conn.execute("SET LOCAL lock_timeout = '60s'")
        await conn.execute(f"DROP TABLE IF EXISTS public.{table}")
        await conn.execute(f"CREATE TABLE public.{table} ({', '.join(columns)}, geom {ext}.geometry({shape}, 4326) NOT NULL, PRIMARY KEY ({key}))")
        marks = ", ".join(f"${i + 1}" for i in range(n))
        await conn.executemany(
            f"INSERT INTO public.{table} VALUES ({marks}, {ext}.ST_SetSRID({geom}, 4326))", data)
        await conn.execute(f"CREATE INDEX {table}_geom ON public.{table} USING gist (geom)")
        await conn.execute(f"COMMENT ON TABLE public.{table} IS '{mark}'")
        if role:
            await conn.execute(f'GRANT SELECT ON public.{table} TO "{role}"')
    return len(data)


async def load(conn, *, ext: str, role: str | None = None) -> int | None:
    """Make the table from the file; None when it was already made from this very file."""
    raw = FILE.read_bytes()
    columns = [*(c + " text NOT NULL" for c in _TEXT), "station double precision NOT NULL", "height double precision NOT NULL"]
    return await make(conn, TABLE, raw, rows(raw), columns, "plan, axis, station", ext=ext, role=role)


async def boot(load, what: str) -> None:
    from app.services import append_store, data_catalog, postgis_schema
    from app.services.index_mirror import _readonly_role
    if not append_store.is_configured():
        return
    try:
        await postgis_schema.ensure_resolved()
        pool = await append_store.get_pool()
        async with pool.acquire() as conn:
            n = await load(conn, ext=postgis_schema.qschema(), role=_readonly_role())
    except Exception:  # noqa: BLE001 — the table of the last start stays
        logger.exception("%s: load failed", what)
        return
    if n is not None:
        logger.info("%s: %d rows", what, n)
        data_catalog.invalidate_catalog_cache()
        from app.api import geo_layers
        geo_layers.clear_caches()


async def boot_load() -> None:
    await boot(load, "road plan levels")
