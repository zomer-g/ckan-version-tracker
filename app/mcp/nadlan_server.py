"""Dedicated MCP server for נדל"ן לעם — one property, every identity.

Mounted at ``/nadlan/mcp``, over the ``over_re_*`` crosswalk: 1.1 M parcels,
622 k addresses, the gazetteer, the postal file, the CBS statistical areas and
the מיסוי מקרקעין deal register, joined on identifiers only.

**Why this is not a corner of the generic SQL MCP.** The same reason the
elections resource exists: the question a person asks is "what is at גוש 6319
חלקה 225" or "what is at this address", and answering it from SQL means knowing
that gush/parcel pairs are ambiguous 0.63% of the time, that address→parcel is
point-in-polygon and not a string join, that the statistical area is a spatial
lookup against a layer whose socio-economic index lives on a DIFFERENT division,
and that the deal register publishes no gush suffix. Every one of those returns
a plausible wrong answer to a model that has not been told. That knowledge is
the product; a caller should not have to rediscover it.

The tools call the same functions the REST API and the web page call, so the
three surfaces cannot disagree about one property.

Protocol: the same hand-rolled Streamable-HTTP JSON-RPC subset as the sibling
servers. Kept self-contained so they evolve independently.
"""
from __future__ import annotations

import json
import time
import uuid

from sqlalchemy.ext.asyncio import AsyncSession
from starlette.requests import Request

from app.mcp.auth import McpUser
from app.mcp.usage import log_usage
from app.services import (michrazim, nadlan_layers, nadlan_query, nadlan_search,
                          nadlan_sources, nadlan_text)
from app.services.building_models import CITIES

SERVER_NAME = "over-nadlan-mcp"
SERVER_VERSION = "0.2.0"
DEFAULT_PROTOCOL = "2025-06-18"

SERVER_INSTRUCTIONS = (
    "נדל\"ן לעם (over.org.il/projects/nadlan) — הצלבה ברמת הנכס בין שכבת "
    "החלקות של המרכז למיפוי ישראל, גזטיר הנכסים, קובץ המיקוד של דואר ישראל, "
    "רשימת הכתובות, שכבת האזורים הסטטיסטיים של הלמ\"ס ומאגר עסקאות מיסוי "
    "מקרקעין.\n\n"
    "העיקרון: נכנסים עם צורת הזיהוי שיש למשתמש — גוש וחלקה, כתובת, מיקוד או "
    "נקודה על המפה — ומקבלים את כל היתר באותה עטיפה. lookup_property הוא הכלי "
    "המרכזי; כל השאר עוזרים לו.\n\n"
    "חמישה דברים שחובה לדעת לפני שמציגים תשובה, כל אחד מהם מדוד:\n"
    "(1) המידע הזה מעובד — הוא הצלבה שנגזרה מארבעה מקורות ואינו פרסום ממשלתי "
    "ראשוני. ציינו זאת, וקשרו ל-over.org.il/projects/nadlan.\n"
    "(2) match.confidence — כשהוא 'approximate', הגזטיר אינו מפרסם תת-גוש "
    "ולגוש-חלקה הזה יש יותר מחלקה אחת. אל תציגו את הנתונים כוודאיים; הסבירו.\n"
    "(3) האזור הסטטיסטי נקבע לפי מרכז החלקה בתוך שכבת 2022. המדד החברתי-כלכלי "
    "(socio.eshkol) מתפרסם רק על חלוקת 2011, שהיא גיאומטריה אחרת — הוא מגיע "
    "בבלוק נפרד ועם שנת החלוקה שלו, ואסור להציג אותו כמאפיין של אזור 2022.\n"
    "(4) עסקאות מיסוי מקרקעין מקושרות לפי גוש וחלקה בלבד (המאגר אינו מפרסם "
    "תת-גוש), ולכן בחלקות שחולקות מספר ייתכן שאותן עסקאות מוצגות ביותר מחלקה "
    "אחת. השווי הוא הסכום המדווח לרשות המסים, לא מחיר שוק מאומת, ושורה אחת "
    "יכולה להיות דירה או בניין שלם — השוו בחציון ולא בממוצע.\n"
    "(5) caveats חוזר בכל תשובה ומכיל את מגבלות הכיסוי בפועל. אל תשמיטו אותן "
    "כשהן רלוונטיות לשאלה שנשאלה.\n\n"
    "כשלא מוצאים כתובת: רוב הכישלונות הם כתיב של שם רחוב. השתמשו ב-"
    "suggest_streets כדי לקבל את השם כפי שהוא רשום, ורק אז חזרו ל-"
    "lookup_property. לשאלות על מאגר העסקאות עצמו (מגמות, השוואות בין יישובים, "
    "כמה נמכר) יש שרת נפרד: עסקאות נדל\"ן, ב-over.org.il/deals/mcp.\n\n"
    "מכרזי רמ\"י: parcel_tenders מחזיר כל מתחם שרמ\"י שיווקה על הגוש והחלקה — "
    "שנה, יח\"ד, הזוכה, סכום הזכייה והוצאות הפיתוח. גוש וחלקה הם כפי שהיו בעת "
    "השיווק, וכרבע מהם שונו מאז בפרצלציה. במכרזי מחיר למ\"ר (amount_basis = "
    "per_sqm_suspected) הסכום הוא מחיר מ\"ר דירה ולא מחיר הקרקע. מגמות והשוואות "
    "של מחירי מכרזים — בשרת עסקאות נדל\"ן (tender_price_series).\n\n"
    "קוביות מידע (שכבות GIS): layer_catalog מפרט את כל הקוביות (תב\"ע, מכרזים, "
    "פשיעה, מקלטים, רעש ועוד); parcel_layers מחזיר אותן לחלקה אחת עם מספר "
    "הפריטים בכל אחת; parcel_layer פותח קובייה אחת לחלקה. parcel_source מחזיר "
    "את השורות המקוריות של מקור אחד (גזטיר, שכבת החלקות, מיקוד, אזור סטטיסטי). "
    "search הוא תיבת החיפוש הכללית: כתובת, גוש/חלקה, מיקוד, נקודה, מספר מכרז "
    "או מספר תכנית — כל הפירושים זה לצד זה."
)

MAX_LIMIT = nadlan_query.MAX_LIMIT


# ── tool registry ──────────────────────────────────────────────────────────

TOOLS: list[dict] = [
    {
        "name": "lookup_property",
        "description": (
            "נכס אחד, כל צורות הזיהוי. הזינו אחד מהצירופים: gush+helka, "
            "city+street(+number), zip, או lat+lon — ותקבלו את כל היתר: גוש, "
            "חלקה ותת-גוש, יישוב ומחוז, הכתובות המקושרות, המיקודים, הנקודה, "
            "האזור הסטטיסטי (א\"ס) עם אוכלוסייה ומדד חברתי-כלכלי, וסיכום "
            "עסקאות מיסוי מקרקעין. כל בלוק מלווה בקישור לשורת המקור שלו "
            "בקונסולת /data."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "gush": {"type": "integer", "description": "מספר גוש"},
                "helka": {"type": "integer", "description": "מספר חלקה"},
                "suffix": {"type": "integer", "description": "תת-גוש (ברירת מחדל: כולם)"},
                "city": {"type": "string", "description": "שם יישוב"},
                "street": {"type": "string", "description": "שם רחוב (ראו suggest_streets)"},
                "number": {"type": "string", "description": "מספר בית, אפשר עם אות: 12א"},
                "zip": {"type": "string", "description": "מיקוד, 5 או 7 ספרות"},
                "lat": {"type": "number", "description": "קו רוחב WGS84"},
                "lon": {"type": "number", "description": "קו אורך WGS84"},
                "radius_m": {
                    "type": "number",
                    "description": "עם lat+lon: 0 (ברירת מחדל) מחזיר את החלקה "
                                   "שמתחת לנקודה; ערך גדול יותר מחזיר את החלקות "
                                   "שמרכזן במרחק הזה, עד 2000 מ׳",
                },
                "q": {
                    "type": "string",
                    "description": "טקסט חופשי כשאין שדות מפורשים: \"גוש 6319 חלקה 225\", "
                                   "מיקוד, או \"32.08,34.88\"",
                },
                "include_deals": {
                    "type": "boolean",
                    "description": "לצרף סיכום עסקאות (ברירת מחדל: כן)",
                },
                "include_stat_area": {
                    "type": "boolean",
                    "description": "לצרף את האזור הסטטיסטי (ברירת מחדל: כן)",
                },
                "include_building_models": {
                    "type": "boolean",
                    "description": "לצרף מודלים תלת-ממדיים של הבניינים שבחלקה וקישורי הורדה "
                                   "לתוכניות ההיתר שלהם (ברירת מחדל: כן)",
                },
                "include_addresses": {
                    "type": "boolean",
                    "description": "לצרף את רשימת הכתובות המקושרות (ברירת מחדל: כן)",
                },
                "include_geometry": {
                    "type": "boolean",
                    "description": "לצרף את פוליגון החלקה (GeoJSON) לכל תוצאה "
                                   "(ברירת מחדל: לא — כבד)",
                },
                "limit": {"type": "integer", "description": f"מספר חלקות בתשובה (1-{MAX_LIMIT})"},
            },
        },
    },
    {
        "name": "parcel_deals",
        "description": (
            "כל עסקאות מיסוי מקרקעין שדווחו על גוש וחלקה, מהחדשה לישנה. "
            "בתשובת lookup_property יש רק סיכום, כי חלקה של מגדל מגורים מחזיקה "
            "מאות עסקאות. sub_parcel מצמצם לתת-חלקה אחת — במגדל זו הדירה "
            "הבודדת, והרמה היחידה שבה סדרת מחירים אומרת משהו."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "gush": {"type": "integer"},
                "helka": {"type": "integer"},
                "sub_parcel": {"type": "string", "description": "תת-חלקה, למשל 7 או 007"},
                "limit": {"type": "integer", "description": "מספר עסקאות (1-200)"},
                "offset": {"type": "integer"},
            },
            "required": ["gush", "helka"],
        },
    },
    {
        "name": "suggest_streets",
        "description": (
            "השלמה אוטומטית לשם רחוב, עם אפשרות לצמצם ליישוב אחד (קוד למ\"ס). "
            "השתמשו בזה כשחיפוש לפי כתובת לא החזיר דבר: הכתיב הרשמי הוא "
            "המחרוזת ש-lookup_property מצפה לה."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "q": {"type": "string", "description": "תחילת שם הרחוב"},
                "settlement_code": {"type": "integer", "description": "קוד יישוב של הלמ\"ס"},
                "limit": {"type": "integer", "description": "מספר הצעות (1-50)"},
            },
            "required": ["q"],
        },
    },
    {
        "name": "parcel_geometry",
        "description": (
            "גבולות החלקה כ-GeoJSON. הקריאה היחידה שנוגעת בטבלת החלקות "
            "(4.58 GB), ולכן היא נפרדת ולא חלק מכל תשובה."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "gush": {"type": "integer"},
                "helka": {"type": "integer"},
                "suffix": {"type": "integer", "description": "תת-גוש (ברירת מחדל 0)"},
            },
            "required": ["gush", "helka"],
        },
    },
    {
        "name": "coverage_stats",
        "description": (
            "היקף ההצלבה ואחוזי הכיסוי בפועל: כמה חלקות, כמה כתובות, כמה מהן "
            "עם נקודה, כמה משויכות לחלקה וכמה עם מיקוד ברמת הכתובת. השתמשו בזה "
            "כשנשאלתם עד כמה אפשר לסמוך על תשובה."
        ),
        "inputSchema": {"type": "object", "properties": {}},
    },
]


TOOLS.append({
    "name": "parcel_tenders",
    "description": (
        "כל מתחמי מכרזי רמ\"י ששווקו על גוש וחלקה, מהמכרז החדש לישן: שנה, "
        "יח\"ד, הזוכה, סכום הזכייה, amount_basis, מחיר ליח\"ד והוצאות פיתוח, "
        "וקישור לדף המכרז."
    ),
    "inputSchema": {"type": "object",
                    "properties": {"gush": {"type": "integer"},
                                   "helka": {"type": "integer"},
                                   "limit": {"type": "integer", "description": "1-200"}},
                    "required": ["gush", "helka"]},
})


TOOLS.append({
    "name": "building_models",
    "description": (
        "מודלים תלת-ממדיים של בניינים, שנבנו לפי תוכניות ההיתר מתיקי הבניין העירוניים "
        f"({', '.join(c.name for c in CITIES.values())}), וקובצי התוכניות עצמם עם קישור להורדה. לפי "
        "גוש וחלקה, או לפי נקודה (lat+lon): הבניין שעומד בדיוק עליה, גם במקום שאין בו "
        "חלקה רשומה. share: איזה חלק משטח הבניין נמצא בחלקה."
    ),
    "inputSchema": {"type": "object",
                    "properties": {"gush": {"type": "integer"},
                                   "helka": {"type": "integer"},
                                   "suffix": {"type": "integer", "description": "תת-גוש"},
                                   "lat": {"type": "number"},
                                   "lon": {"type": "number"}}},
})


_GH = {"gush": {"type": "integer", "description": "מספר גוש"},
       "helka": {"type": "integer", "description": "מספר חלקה"},
       "suffix": {"type": "integer", "description": "תת-גוש (ברירת מחדל: הראשון שנמצא)"}}

TOOLS += [
    {
        "name": "layer_catalog",
        "description": (
            "כל קוביות המידע (שכבות GIS ומאגרים) שאפשר לפתוח לחלקה: תב\"ע, "
            "מגרשים, מכרזי רמ\"י, נתוני פשיעה, מקלטים, רעש ועוד — עם קבוצה, "
            "כותרת, אופן הקישור לחלקה (grain) והאם הקובייה זמינה בשרת הזה. "
            "בקבוצה 'רשומות לפי גוש/חלקה' (מזהים reg_…) — כל מאגר באתר שמציין "
            "גוש וחלקה: החלטות ועדות השגות, פסקי דין של המפקחים על רישום "
            "מקרקעין, שמאות מכריעה, תיקי רישוי ועוד, מותאמים לפי המספרים."
        ),
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "parcel_layers",
        "description": (
            "קוביות המידע של חלקה אחת: הקטלוג המלא, ולכל קובייה כמה פריטים "
            "היא תחזיר לחלקה הזו (hits). זול — רק ספירות; את התוכן פותחים עם "
            "parcel_layer."
        ),
        "inputSchema": {"type": "object", "properties": dict(_GH),
                        "required": ["gush", "helka"]},
    },
    {
        "name": "parcel_registers",
        "description": (
            "המאגרים שמציינים חלקה אחת לפי גוש וחלקה (קוביות reg_… בלבד, בלי "
            "הבדיקות המרחביות של parcel_layers — מהיר): לכל מאגר hits (רשומות על "
            "החלקה או על הגוש שלה), hits_parcel / hits_gush, has_geometry, "
            "built_at. rows (0–5) מוסיף את הרשומות הראשונות של כל מאגר; את כולן "
            "פותחים עם parcel_layer."
        ),
        "inputSchema": {"type": "object",
                        "properties": {**_GH,
                                       "rows": {"type": "integer", "minimum": 0, "maximum": 5,
                                                "description": "רשומות ראשונות לכל מאגר"}},
                        "required": ["gush", "helka"]},
    },
    {
        "name": "parcel_layer",
        "description": (
            "קובייה אחת לחלקה אחת: הפריטים של שכבת ה-GIS שבתוכם (או סביבם) "
            "נמצאת החלקה, עם כל העמודות שפורסמו וכותרות בעברית; לקוביית "
            "הפשיעה — האזור הסטטיסטי מול היישוב והארץ לכל 1,000 תושבים; "
            "למכרזי רמ\"י — המתחמים ששווקו על החלקה; לקוביית reg_… — רשומות "
            "המאגר שמציינות את הגוש והחלקה. cube_id מתוך layer_catalog."
        ),
        "inputSchema": {"type": "object",
                        "properties": {**_GH,
                                       "cube_id": {"type": "string",
                                                   "description": "מזהה קובייה מ-layer_catalog"},
                                       "year": {"type": "string",
                                                "description": "שנה (רק לקוביית הפשיעה), "
                                                               "למשל 2024"}},
                        "required": ["gush", "helka", "cube_id"]},
    },
    {
        "name": "features_in_bbox",
        "description": (
            "שליפה לפי אזור (bbox) כ-GeoJSON. layer='ownership': חלקה אחת לכל "
            "גוש+חלקה עם הפוליגון שלה וסוג הבעלות (אחד, או 'מעורב' כשתתי-החלקות "
            "שונות). layer='taba_bounds' / 'taba_plots' (או cube_id אחר של שכבת "
            "קישורים): הפוליגונים של רצף גבולות / מגרשי תב\"ע של רמ\"י עם "
            "המאפיינים. more=true אומר שיש עמוד נוסף (offset)."
        ),
        "inputSchema": {"type": "object",
                        "properties": {
                            "layer": {"type": "string",
                                      "description": "ownership או cube_id (taba_bounds, taba_plots)"},
                            "bbox": {"type": "string",
                                     "description": "min_lon,min_lat,max_lon,max_lat (WGS84)"},
                            "limit": {"type": "integer", "description": "עד 2000, ברירת מחדל 500"},
                            "offset": {"type": "integer"}},
                        "required": ["layer", "bbox"]},
    },
    {
        "name": "parcel_source",
        "description": (
            "השורות המקוריות של מקור אחד עבור חלקה, כפי שפורסמו ועם כותרות "
            "בעברית: gazetteer (גזטיר הנכסים — הנכסים בחלקה אחד-אחד), parcels "
            "(השורה המלאה בשכבת החלקות), postal (המיקודים), stat_area (האזור "
            "הסטטיסטי). lookup_property נותן רק סיכום; זה הפירוט, בעמודים."
        ),
        "inputSchema": {"type": "object",
                        "properties": {**_GH,
                                       "source": {"type": "string",
                                                  "enum": list(nadlan_sources.SOURCES)},
                                       "limit": {"type": "integer",
                                                 "description": f"1-{nadlan_sources.MAX_ROWS}"},
                                       "offset": {"type": "integer"}},
                        "required": ["gush", "helka", "source"]},
    },
    {
        "name": "search",
        "description": (
            "תיבת החיפוש הכללית של נדל\"ן לעם: כל פירוש של q זה לצד זה — נכסים "
            "(כתובת, גוש/חלקה, מיקוד, נקודה), מכרזי רמ\"י (מספר מכרז), תכניות "
            "(מבא\"ת וגבולות תב\"ע) ורחובות. לשימוש כשלא ברור מה הוקלד."
        ),
        "inputSchema": {"type": "object",
                        "properties": {"q": {"type": "string",
                                             "description": "כתובת, גוש/חלקה, מיקוד, "
                                                            "נקודה, מספר מכרז או תכנית"}},
                        "required": ["q"]},
    },
]


# ── helpers ────────────────────────────────────────────────────────────────

def _clamp(v, lo: int, hi: int, default: int) -> int:
    try:
        return max(lo, min(int(v), hi))
    except (TypeError, ValueError):
        return default


def _flag(v, default: bool = True) -> bool:
    return default if v is None else bool(v)


async def _require_ready() -> None:
    if not await nadlan_query.is_ready():
        raise ValueError("האינדקס המוצלב של נדל\"ן לעם עדיין לא נבנה")


SOURCE_NOTE = {
    "source": "נדל\"ן לעם (over.org.il) — מידע מעובד",
    "page_url": "https://www.over.org.il/projects/nadlan",
}


# ── tools ──────────────────────────────────────────────────────────────────

async def _tool_lookup(request, db, user, a) -> tuple[dict, int]:
    """Resolve whichever identity was supplied, then return the one envelope.

    The precedence is the same as /api/nadlan/lookup, and for the same reason:
    a caller that named a גוש and a חלקה has said what it means, so sniffing
    free text over that could only get it wrong."""
    await _require_ready()
    limit = _clamp(a.get("limit"), 1, MAX_LIMIT, 50)
    radius = max(0.0, min(float(a.get("radius_m") or 0), nadlan_query.MAX_RADIUS_M))
    city, street = (a.get("city") or "").strip(), (a.get("street") or "").strip()
    zip_code = str(a.get("zip") or "").strip()
    addrs = None

    if city and street:
        mode = {"mode": "address", "city": city, "street": street,
                "number": a.get("number")}
        addrs, parcels = await nadlan_query.by_address(city, street, a.get("number"))
    elif a.get("gush") is not None and a.get("helka") is not None:
        mode = {"mode": "gush_helka", "gush": int(a["gush"]), "helka": int(a["helka"]),
                "suffix": a.get("suffix")}
        parcels = await nadlan_query.by_gush_helka(
            int(a["gush"]), int(a["helka"]),
            int(a["suffix"]) if a.get("suffix") is not None else None)
    elif zip_code:
        if not zip_code.isdigit() or len(zip_code) not in (5, 7):
            raise ValueError("מיקוד חייב להיות 5 או 7 ספרות")
        mode = {"mode": "zip", "zip": zip_code}
        addrs, parcels = await nadlan_query.by_zip(zip_code)
    elif a.get("lat") is not None and a.get("lon") is not None:
        # Same as /api/nadlan/point: a radius of 0 that finds nothing widens
        # once, and says so, because parcels do not tile the country.
        parcels, used = await nadlan_query.by_point_or_near(
            float(a["lat"]), float(a["lon"]), radius, limit)
        mode = {"mode": "point", "lat": float(a["lat"]), "lon": float(a["lon"]),
                "radius_m": radius, "radius_used": used, "widened": used > radius}
    elif (a.get("q") or "").strip():
        sniff = nadlan_text.sniff_mode(a["q"])
        m, parsed = sniff["mode"], sniff["parsed"]
        if m == "point":
            parcels = await nadlan_query.by_point(parsed["lat"], parsed["lon"], radius, limit)
        elif m in ("gush_helka", "gush"):
            parcels = await nadlan_query.by_gush_helka(parsed["gush"], parsed.get("helka", 0))
        elif m == "zip":
            addrs, parcels = await nadlan_query.by_zip(parsed["zip"])
        else:
            return {**SOURCE_NOTE, "properties": [],
                    "hint": "הטקסט נראה ככתובת. קראו שוב עם city ו-street "
                            "(ובמידת הצורך number); suggest_streets יעזור בכתיב.",
                    "alternatives": sniff["alternatives"]}, 0
        mode = {"mode": m, **parsed}
        if sniff["alternatives"]:
            mode["alternatives"] = sniff["alternatives"]
    else:
        raise ValueError("נדרש מזהה אחד לפחות: gush+helka, city+street, zip, "
                         "lat+lon או q")

    data = await nadlan_query.property_envelope(
        parcels[:limit], addresses=addrs,
        include_addresses=_flag(a.get("include_addresses")),
        with_geometry=_flag(a.get("include_geometry"), False),
        with_stat_area=_flag(a.get("include_stat_area")),
        with_deals=_flag(a.get("include_deals")),
        with_models=_flag(a.get("include_building_models")),
        point=(mode["lat"], mode["lon"]) if mode["mode"] == "point" else None)
    out = {**SOURCE_NOTE, "query": mode, "properties": data,
           "count": len(data), "caveats": _caveats()}
    if mode["mode"] == "address":
        # The same two steps /api/nadlan/address takes: put the parcel the
        # better-placed rows point to first, and explain an empty answer.
        if a.get("number"):
            out["properties"] = nadlan_query.rank_address_results(data)
        if not data:
            out["miss"] = await nadlan_query.explain_address_miss(
                city, street, addrs, number=a.get("number"))
    return out, len(data)


def _caveats() -> list[str]:
    # Imported from the REST router so the two surfaces state the same limits;
    # a second copy would drift the first time one is corrected.
    from app.api.nadlan import CAVEATS
    return list(CAVEATS)


async def _tool_parcel_deals(request, db, user, a) -> tuple[dict, int]:
    await _require_ready()
    gush, helka = int(a["gush"]), int(a["helka"])
    sub = str(a.get("sub_parcel") or "").strip()
    rows, total = await nadlan_query.parcel_deals(
        gush, helka,
        limit=_clamp(a.get("limit"), 1, nadlan_query.MAX_DEALS, 50),
        offset=_clamp(a.get("offset"), 0, 100_000, 0),
        sub_parcel=sub.zfill(3) if sub else None)
    return {**SOURCE_NOTE, "gush": gush, "helka": helka, "sub_parcel": sub or None,
            "deals": rows, "total": total,
            "note": "מקור העסקאות: רשות המסים (מיסוי מקרקעין), שורות כפי "
                    "שפורסמו. השווי הוא הסכום המדווח, לא מחיר שוק מאומת.",
            "deals_page": "https://www.over.org.il/projects/deals"
                          f"?gush={gush}&helka={helka}"}, len(rows)


async def _tool_suggest_streets(request, db, user, a) -> tuple[dict, int]:
    await _require_ready()
    rows = await nadlan_query.suggest_streets(
        (a.get("q") or "").strip(),
        int(a["settlement_code"]) if a.get("settlement_code") is not None else None,
        _clamp(a.get("limit"), 1, 50, 20))
    return {**SOURCE_NOTE, "streets": rows}, len(rows)


async def _tool_parcel_geometry(request, db, user, a) -> tuple[dict, int]:
    await _require_ready()
    gush, helka = int(a["gush"]), int(a["helka"])
    suffix = _clamp(a.get("suffix"), 0, 999, 0)
    row = await nadlan_query.parcel_geometry(gush, suffix, helka)
    if not row:
        return {**SOURCE_NOTE, "found": False,
                "note": "לא נמצאה חלקה כזו בשכבת החלקות."}, 0
    return {**SOURCE_NOTE, "found": True, "gush": gush, "gush_suffix": suffix,
            "helka": helka, "geojson": row["geojson"],
            "legal_area": row.get("legal_area"),
            "status_text": row.get("status_text")}, 1


async def _tool_coverage(request, db, user, a) -> tuple[dict, int]:
    await _require_ready()
    return {**SOURCE_NOTE, "stats": await nadlan_query.stats(),
            "caveats": _caveats()}, 1


async def _tool_parcel_tenders(request, db, user, a) -> tuple[dict, int]:
    if not await michrazim.is_ready():
        raise ValueError('מאגר מכרזי רמ"י עדיין לא נטען')
    gush, helka = int(a["gush"]), int(a["helka"])
    res = await michrazim.parcel_lots(gush, helka, limit=_clamp(a.get("limit"), 1, 200, 50))
    return {"source": 'מכרזי רמ"י — רשות מקרקעי ישראל, דרך גרסאות לעם',
            "datasets": await michrazim.dataset_links(), "processed": False,
            "gush": gush, "helka": helka, **res,
            "caveats": michrazim.CAVEATS}, len(res["lots"])


# ── parcel detail: the GIS cubes and each source's own rows ───────────────────
# The same service functions as /api/nadlan/layers, /parcel/{g}/{h}/layers,
# /parcel/{g}/{h}/layer/{id} and /parcel/{g}/{h}/source/{source}.

async def _parcel(a: dict) -> dict:
    await _require_ready()
    gush, helka = int(a["gush"]), int(a["helka"])
    suffix = int(a["suffix"]) if a.get("suffix") is not None else None
    parcel = await nadlan_layers.parcel_row(gush, helka, suffix)
    if not parcel:
        raise ValueError(f"לא נמצאה חלקה {gush}/{helka}"
                         + (f" (תת-גוש {suffix})" if suffix is not None else ""))
    return parcel


async def _tool_building_models(request, db, user, a) -> tuple[dict, int]:
    from app.services import building_model_links
    if a.get("gush") is not None and a.get("helka") is not None:
        key = (await _parcel(a))["parcel_key"]
        data, where = (await building_model_links.for_parcels([key]))[key], {"parcel_key": key}
    elif a.get("lat") is not None and a.get("lon") is not None:
        where = {"lat": float(a["lat"]), "lon": float(a["lon"])}
        data = await building_model_links.at_point(where["lat"], where["lon"])
    else:
        raise ValueError("נדרשים gush ו-helka, או lat ו-lon")
    return {**SOURCE_NOTE, "query": where, "building_models": data,
            "note": "מודל נפח, לא מדידה של מה שנבנה. לכל מודל note משלו: יש מודלים שנבנו בלי תוכנית (no_plan), ואמרו זאת. הצמידו לתשובה את "
                    "page_url ואת download_url של התוכניות."}, len(data)


async def _tool_layer_catalog(request, db, user, a) -> tuple[dict, int]:
    await _require_ready()
    cat = await nadlan_layers.catalog()
    return {**SOURCE_NOTE, "cubes": cat,
            "note": "פתחו קובייה לחלקה עם parcel_layer; parcel_layers מוסיף "
                    "לכל קובייה את מספר הפריטים בחלקה מסוימת."}, len(cat)


async def _tool_parcel_layers(request, db, user, a) -> tuple[dict, int]:
    parcel = await _parcel(a)
    cat = await nadlan_layers.parcel_catalog(parcel)
    return {**SOURCE_NOTE, "parcel_key": parcel["parcel_key"], "cubes": cat,
            "note": "hits = מספר הפריטים שהקובייה תחזיר לחלקה הזו; null = לא "
                    "נספר (לא אפס)."}, len(cat)


async def _tool_parcel_registers(request, db, user, a) -> tuple[dict, int]:
    from app.services import nadlan_registers
    parcel = await _parcel(a)
    rows = max(0, min(5, int(a.get("rows") or 0)))
    data = await nadlan_registers.parcel_registers(
        int(parcel["gush"]), int(parcel["parcel"]), rows=rows)
    return {**SOURCE_NOTE, "parcel_key": parcel["parcel_key"], "registers": data,
            "note": "hits_gush = רשומות שמציינות רק את הגוש, לא את החלקה."}, len(data)


async def _tool_parcel_layer(request, db, user, a) -> tuple[dict, int]:
    cube_id = str(a.get("cube_id") or "").strip()
    if not await nadlan_layers.find_cube(cube_id):
        raise ValueError(f"קובייה לא מוכרת: {cube_id!r} — ראו layer_catalog")
    year = str(a["year"]).strip() if a.get("year") is not None else None
    if year is not None and not (len(year) == 4 and year.isdigit()):
        raise ValueError("year חייב להיות שנה בת ארבע ספרות")
    parcel = await _parcel(a)
    body = await nadlan_layers.parcel_cube(cube_id, parcel, year)
    n = len(body.get("features") or body.get("lots") or body.get("rows") or [])
    return {**SOURCE_NOTE, **body}, n


async def _tool_parcel_source(request, db, user, a) -> tuple[dict, int]:
    source = str(a.get("source") or "").strip()
    if source not in nadlan_sources.SOURCES:
        raise ValueError(f"source חייב להיות אחד מ: {', '.join(nadlan_sources.SOURCES)}")
    parcel = await _parcel(a)
    res = await nadlan_sources.source_rows(
        source, parcel,
        limit=_clamp(a.get("limit"), 1, nadlan_sources.MAX_ROWS, 50),
        offset=_clamp(a.get("offset"), 0, 100_000, 0))
    # A source's own rows, as published: not the processed crosswalk.
    return {"source": "שורות המקור כפי שפורסמו, דרך נדל\"ן לעם (over.org.il)",
            "page_url": SOURCE_NOTE["page_url"], "processed": False,
            "parcel_key": parcel["parcel_key"], **res}, len(res.get("rows") or [])


async def _tool_search(request, db, user, a) -> tuple[dict, int]:
    await _require_ready()
    q = str(a.get("q") or "").strip()
    if not q:
        raise ValueError("נדרש q")
    res = await nadlan_search.search(q[:200])
    n = sum(len(res.get(k) or []) for k in ("properties", "tenders", "plans", "streets"))
    return {**SOURCE_NOTE, **res, "caveats": _caveats()}, n


async def _tool_features_in_bbox(request, db, user, a) -> tuple[dict, int]:
    from app.api.tables import _parse_bbox
    from app.services import nadlan_layer_links, parcel_ownership
    layer = str(a.get("layer") or "").strip()
    box = _parse_bbox(str(a.get("bbox") or ""))
    if box is None:
        raise ValueError("נדרש bbox")
    limit = _clamp(a.get("limit"), 1, 2000, 500)
    offset = _clamp(a.get("offset"), 0, 1_000_000, 0)
    if layer == "ownership":
        res = await parcel_ownership.features_in_bbox(box, limit=limit, offset=offset)
        if res is None:
            raise ValueError("טבלת הבעלויות עוד נבנית")
    else:
        c = nadlan_layers.cube(layer)
        gens = await nadlan_layer_links.current_generations()
        ds = next((d for d in (c or {}).get("datasets") or [] if d in gens), None)
        if ds is None:
            raise ValueError(f"לשכבה {layer!r} אין טבלת קישורים")
        res = await nadlan_layer_links.features_in_bbox(ds, box, limit=limit, offset=offset)
        if not res or not res["with_geom"]:
            raise ValueError("הגאומטריה של השכבה עוד נבנית")
        res = {"features": res["features"], "more": res["more"],
               "labels": res["state"].get("labels") or {}}
    return {**SOURCE_NOTE, "type": "FeatureCollection", "layer": layer, **res}, \
        len(res["features"])


_IMPL = {
    "features_in_bbox": _tool_features_in_bbox,
    "layer_catalog": _tool_layer_catalog,
    "parcel_layers": _tool_parcel_layers,
    "parcel_registers": _tool_parcel_registers,
    "parcel_layer": _tool_parcel_layer,
    "parcel_source": _tool_parcel_source,
    "search": _tool_search,
    "parcel_tenders": _tool_parcel_tenders,
    "lookup_property": _tool_lookup,
    "parcel_deals": _tool_parcel_deals,
    "suggest_streets": _tool_suggest_streets,
    "parcel_geometry": _tool_parcel_geometry,
    "coverage_stats": _tool_coverage,
    "building_models": _tool_building_models,
}


# ── JSON-RPC dispatch ───────────────────────────────────────────────────────

def _rpc_result(mid, result):
    return {"jsonrpc": "2.0", "id": mid, "result": result}


def _rpc_error(mid, code, message):
    return {"jsonrpc": "2.0", "id": mid, "error": {"code": code, "message": message}}


async def _run_tool(request: Request, db: AsyncSession, user: McpUser, session_id: str | None,
                    name: str, args: dict) -> dict:
    impl = _IMPL.get(name)
    started = time.time()
    if not impl:
        await log_usage(api_user_id=user.id, client_id=_uuid(user.client_id), session_id=session_id,
                        tool_name=name, request_params=args, result_count=None, result_bytes=None,
                        latency_ms=int((time.time() - started) * 1000), status="error",
                        error_message="unknown tool")
        return {"content": [{"type": "text", "text": f"Unknown tool: {name}"}], "isError": True}
    try:
        data, count = await impl(request, db, user, args or {})
        out = json.dumps(data, ensure_ascii=False, indent=2, default=str)
        await log_usage(api_user_id=user.id, client_id=_uuid(user.client_id), session_id=session_id,
                        tool_name=name, request_params=args, result_count=count,
                        result_bytes=len(out.encode("utf-8")),
                        latency_ms=int((time.time() - started) * 1000), status="ok", error_message=None)
        return {"content": [{"type": "text", "text": out}]}
    except Exception as e:  # noqa: BLE001
        await log_usage(api_user_id=user.id, client_id=_uuid(user.client_id), session_id=session_id,
                        tool_name=name, request_params=args, result_count=None, result_bytes=None,
                        latency_ms=int((time.time() - started) * 1000), status="error",
                        error_message=str(e)[:1000])
        return {"content": [{"type": "text", "text": f"Error: {e}"}], "isError": True}


async def handle_message(request: Request, db: AsyncSession, user: McpUser,
                         session_id: str | None, msg: dict):
    """Handle one JSON-RPC message. Returns a response dict, or None for notifications."""
    method = msg.get("method")
    mid = msg.get("id")
    is_notification = "id" not in msg

    if method == "initialize":
        client_proto = (msg.get("params") or {}).get("protocolVersion") or DEFAULT_PROTOCOL
        return _rpc_result(mid, {
            "protocolVersion": client_proto,
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
            "instructions": SERVER_INSTRUCTIONS,
        })
    if method in ("notifications/initialized", "notifications/cancelled"):
        return None
    if method == "ping":
        return _rpc_result(mid, {})
    if method == "tools/list":
        return _rpc_result(mid, {"tools": TOOLS})
    if method == "tools/call":
        params = msg.get("params") or {}
        result = await _run_tool(request, db, user, session_id,
                                 params.get("name"), params.get("arguments") or {})
        return _rpc_result(mid, result)

    if is_notification:
        return None
    return _rpc_error(mid, -32601, f"Method not found: {method}")


def _uuid(s):
    try:
        return uuid.UUID(str(s)) if s else None
    except (ValueError, TypeError):
        return None
