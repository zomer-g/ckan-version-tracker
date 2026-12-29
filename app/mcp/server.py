"""MCP server: JSON-RPC dispatch + the OVER data tools.

Implements the Streamable-HTTP MCP protocol subset Claude.ai uses (initialize,
tools/list, tools/call, ping) directly over FastAPI — no SDK needed. Each tool
queries OVER's existing models and returns processed data plus verification
links. Every call is timed + logged to mcp_usage_events.
"""
from __future__ import annotations

import json
import time
import uuid

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.requests import Request

from app.mcp.auth import McpUser
from app.mcp.config import base_url
from app.mcp.usage import log_usage
from app.models.organization import Organization
from app.models.tag import Tag, dataset_tags
from app.models.tracked_dataset import TrackedDataset
from app.models.version_index import VersionIndex
from app.services import aviation, dataset_facets, hebrew_search

# OFFSET reads and throws away every row before it; past this, page with a
# narrower filter instead.
MAX_OFFSET = 100_000

SERVER_NAME = "over-mcp"
SERVER_VERSION = "0.1.0"
DEFAULT_PROTOCOL = "2025-06-18"

SERVER_INSTRUCTIONS = (
    "גרסאות לעם (OVER, over.org.il) עוקב אחר היסטוריית הגרסאות של מאגרי מידע "
    "ממשלתיים בישראל. הכלים מחזירים מטא-דאטה מעובדת + קישורי אימות. כשאתה מציג "
    "נתונים למשתמש, ציין שהמקור הוא 'גרסאות לעם' וכלול את קישור ה-page_url / "
    "versions_url כדי שניתן יהיה לאמת. הנתונים הטבלאיים (query_dataset_rows) "
    "מגיעים ממאגרי data.gov.il שנשמרים ב-OVER. "
    "כשהמשתמש רוצה את כל המאגר (או את רובו), אל תאסוף אותו בעימוד של "
    "query_dataset_rows: לכל גרסה יש קבצים מלאים להורדה (get_dataset / "
    "versions_url, ושדה bulk_download בתשובת query_dataset_rows). קשר את המשתמש "
    "לקובץ או הורד אותו בבקשה אחת. "
    "כשתשובה כוללת import_warning, זו אזהרת איכות על הגרסה (למשל מידע חלקי): "
    "העבר אותה למשתמש לצד הנתונים, ואל תציג את הנתונים כשלמים."
)


# ── tool registry ──────────────────────────────────────────────────────────

TOOLS: list[dict] = [
    {
        "name": "search_datasets",
        "description": "חיפוש מאגרים שבמעקב גרסאות לעם לפי טקסט חופשי / סוג מקור / תגית / סוג שדות התוכן / סוג הקבצים. מחזיר רשימה עם קישורים, תגיות, content_fields (סוגי השדות שבטבלה) ו-file_formats (סוגי הקבצים בגרסאות). לסינון קבוצתי (למשל כל ועדות הכנסת ה-25, או כל מופעי ועדת הכספים) השתמש ב-tag; הרץ list_tags כדי לגלות שמות תגיות. כדי למצוא מאגרים שאפשר להצליב לפי יישוב/רשות, לנתח לאורך זמן או להציג על מפה — השתמש ב-content_fields, ואז query_dataset_rows / get_table_profile.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "טקסט חופשי לחיפוש בכותרת המאגר"},
                "source_type": {"type": "string", "enum": ["ckan", "scraper", "govmap"], "description": "סינון לפי סוג מקור"},
                "tag": {"type": "string", "description": "סינון למאגרים הנושאים תגית בשם זה (התאמה מדויקת, ללא תלות ברישיות). למשל 'כנסת 25', 'ועדות כנסת', או שם ועדה כמו 'ועדת הכספים'."},
                "content_fields": {
                    "type": "array",
                    "items": {"type": "string", "enum": list(dataset_facets.CONTENT_FIELDS)},
                    "description": "רק מאגרים שהטבלה שלהם כוללת שדה מכל הסוגים האלה (וגם): locality = שם יישוב, authority = רשות מקומית, stat_area = אזור סטטיסטי (א״ס), ministry = משרד ממשלתי, date = תאריך, geometry = מידע מרחבי (גאומטריה/קואורדינטות), parcel = גוש/חלקה, address = כתובת. הסיווג לפי שמות העמודות, כמו בקונסולת /data.",
                },
                "file_formats": {
                    "type": "array",
                    "items": {"type": "string", "enum": list(dataset_facets.FILE_FORMATS)},
                    "description": "רק מאגרים שבגרסאות שלהם יש קובץ מאחד הסוגים האלה (או): csv, xlsx (כולל xls), json, geojson, shp, gpkg, parquet, kml, pdf, docx, xml, txt, zip.",
                },
                "limit": {"type": "integer", "minimum": 1, "maximum": 50, "default": 20},
                "offset": {"type": "integer", "minimum": 0, "default": 0},
            },
        },
    },
    {
        "name": "list_tags",
        "description": "רשימת כל התגיות (קטגוריות רוחביות של מאגרים) עם מספר המאגרים לכל תגית. השתמש כדי לגלות תגיות זמינות (למשל 'כנסת 25', 'ועדות כנסת', שמות ועדות) ואז סנן דרך search_datasets עם הפרמטר tag.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "סינון שמות תגיות המכילים מחרוזת זו (אופציונלי)"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 500, "default": 200},
            },
        },
    },
    {
        "name": "get_dataset",
        "description": "פרטי מאגר בודד לפי id, כולל סיכום הגרסאות האחרונות, אזהרת איכות (import_warning) אם יש, וקישורים לעמוד ולמקור.",
        "inputSchema": {
            "type": "object",
            "properties": {"dataset_id": {"type": "string", "description": "UUID של המאגר"}},
            "required": ["dataset_id"],
        },
    },
    {
        "name": "query_dataset_rows",
        "description": "תשאול תוכן (שורות) של מאגר טבלאי שנשמר כטבלת SQL. פילטרים/חיפוש/עימוד. רק למאגרים עם נתונים טבלאיים. הכלי מיועד לשליפה של שורות בודדות או מעטות. כשהמשתמש צריך את כל המאגר או חלק גדול ממנו, אל תעבור עליו עמוד אחר עמוד: התשובה כוללת bulk_download עם קובצי הגרסה האחרונה (files[].download_url, בקשה אחת לטבלה המלאה) ו-csv_export. הצע למשתמש להוריד את הקובץ. שים לב: למאגר אחד יכולות להיות כמה טבלאות (טבלה לכל משאב) — התשובה מחזירה אז את השדה tables, וכל קריאה מחזירה טבלה אחת בלבד. בחר טבלה אחרת עם table.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "dataset_id": {"type": "string", "description": "UUID של המאגר"},
                "q": {"type": "string", "description": "חיפוש מחרוזת בכל העמודות"},
                "table": {"type": "string", "description": "לאיזו טבלה של המאגר לפנות — שם הטבלה, מזהה המשאב או שם המשאב, כפי שמופיעים בשדה tables. ברירת המחדל היא הטבלה הראשונה."},
                "limit": {"type": "integer", "minimum": 1, "maximum": 200, "default": 25},
                "offset": {"type": "integer", "minimum": 0, "default": 0},
                "as_of": {"type": "string", "description": "המאגר כפי שהיה ברגע מסוים: תאריך ISO (2026-10-01, נקרא כסוף אותו יום UTC) או חותמת זמן. מחזיר רק שורות שהיו בתוקף אז (first_seen עד הרגע, ו-last_seen ריק או מאוחר ממנו). בלי הפרמטר: כל ההיסטוריה. כשחלק מהשורות של אותו רגע הועברו לקבצי היסטוריה (Parquet), השאילתה עוברת לבד למנוע ההיסטוריה (engine: duckdb, איטי יותר); אם המנוע כבוי, מוחזר מה שב-SQL עם history_note."},
                "current": {"type": "boolean", "description": "true = רק השורות שבתוקף עכשיו (last_seen ריק). לא יחד עם as_of."},
            },
            "required": ["dataset_id"],
        },
    },
    {
        "name": "list_organizations",
        "description": "רשימת הארגונים הציבוריים שמתחזקים מאגרים, כולל מספר המאגרים לכל ארגון.",
        "inputSchema": {"type": "object", "properties": {"limit": {"type": "integer", "minimum": 1, "maximum": 200, "default": 100}}},
    },
    {
        "name": "get_stats",
        "description": "סטטיסטיקה כללית: מספר מאגרים פעילים, ארגונים, וסך גרסאות.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "get_table_profile",
        "description": "פרופיל/מטא-דאטה שחושב אוטומטית על טבלה: לכל שדה — הסוג שזוהה (מספר/תאריך/טקסט), טווח min/max למספרים ותאריכים, פורמט התאריך, שיעור מילוי, מונה ערכים ייחודיים, ערכים שכיחים, וזיהוי ישות חוזרת (יישוב/רשות מקומית/תאגיד/אדם). כולל תקציר טקסטואלי של המאגר ומילות מפתח. השתמש כדי להבין מה מכיל שדה לפני תשאול. שם הטבלה מגיע מ-query_dataset_rows / search_datasets או מקונסולת /data.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "table": {"type": "string", "description": "שם הטבלה הפיזי (למשל append_policies_96dcbeac_03c59ca7, kns_bill)"},
                "schema": {"type": "string", "enum": ["public", "knesset", "idx", "odata"], "default": "public",
                           "description": "הסכימה של הטבלה (ברירת מחדל public)"},
            },
            "required": ["table"],
        },
    },
    {
        "name": "search_engagements",
        "description": (
            "חיפוש בדוחות ההתקשרויות של משרדי הממשלה (דוחות רבעוניים מתוך 'מאגר התשובות' ב-gov.il), "
            "מאוחדים לטבלה אחת public.over_engagements. כל שורה = שורת התקשרות בדוח: הספק ומספר ה-ח\"פ שלו, "
            "מטרת ההתקשרות, ערך ההזמנה והמטבע, אופן הרכישה וסיבת הפטור, המשרד המפרסם ותקופת הדוח — "
            "ולכל שורה קישור לקובץ האקסל המקורי ב-gov.il ולגרסה ב-גרסאות לעם, ומספר השורה בגיליון. "
            "הדוחות מצטברים — אותה התקשרות חוזרת בכל רבעון עד שנסגרה — ולכן כברירת מחדל כל התקשרות "
            "מוחזרת פעם אחת, מהדוח האחרון שבו היא מופיעה (appearances = בכמה דוחות הופיעה). "
            "history=true מחזיר את כל ההופעות. "
            "תשלומים לעורכי דין של הסנגוריה הציבורית והסיוע המשפטי נמצאים בטבלה public.over_lawyer_payments. "
            "לשאילתות SQL חופשיות: הטבלה זמינה גם בקונסולת /data."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "q": {"type": "string", "description": "טקסט חופשי (ספק, מטרה, משרד…); כל מילה חייבת להופיע"},
                "supplier": {"type": "string", "description": "שם ספק (חלקי)"},
                "supplier_id": {"type": "string", "description": "ח\"פ / ת\"ז של הספק (מדויק)"},
                "publisher": {"type": "string", "description": "המשרד / הגוף המפרסם (חלקי)"},
                "exempt": {"type": "boolean", "description": "רק התקשרויות בפטור ממכרז"},
                "year_from": {"type": "integer", "description": "שנת הדוח, מ-"},
                "year_to": {"type": "integer", "description": "שנת הדוח, עד"},
                "min_value": {"type": "number", "description": "ערך הזמנה מינימלי"},
                "history": {"type": "boolean", "default": False,
                            "description": "כל ההופעות בכל הדוחות, לא רק מהדוח האחרון"},
                "sort": {"type": "string", "enum": ["value_desc", "value_asc", "date_desc", "date_asc", "period_desc"],
                         "default": "value_desc"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 50, "default": 20},
                "offset": {"type": "integer", "minimum": 0, "default": 0},
            },
        },
    },
    {
        "name": "search_notams",
        "description": (
            "הודעות NOTAM (נוטאם) של רשות שדות התעופה לפי מצב, מקום, זמן ואזכור רחפנים. "
            "ברירת המחדל: מה שבתוקף עכשיו. עדיף על query_dataset_rows לשאלות כמו 'מה בתוקף עכשיו' או "
            "'מה יש ליד נקודה', כי הוא מביא בחשבון הודעות שהוחלפו או בוטלו ומועד סיום משוער. "
            "הטקסט באנגלית מקוצרת כפי שפרסם המקור, וכל הזמנים UTC. "
            "status: active = בתוקף, overdue = מועד הסיום המשוער עבר אך ההודעה לא הוחלפה ולא בוטלה, "
            "future = עוד לא התחילה, ended = הסתיימה, replaced = הוחלפה או בוטלה. "
            "schedule = שעות הפעילות בתוך התקופה: הודעה בתוקף יכולה להיות לא פעילה בשעה מסוימת. "
            "lower_limit / upper_limit ריקים כשהגובה כתוב רק ב-text. "
            "ציין למשתמש את data_as_of, ושהמידע אינו לניווט ולא לתכנון טיסה."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "state": {"type": "string", "enum": list(aviation.STATES), "default": "in_force",
                          "description": "in_force = active ו-overdue; ended = ended ו-replaced"},
                "at": {"type": "string", "description": "המצב ברגע אחר: תאריך או זמן ISO, בלי אזור זמן נקרא כ-UTC. "
                       "החישוב נעשה על הרשימה האחרונה שפרסם המקור, ולכן לגבי העבר חסרות הודעות שכבר ירדו ממנה"},
                "notam_id": {"type": "string", "description": "מספר ההודעה, למשל C2769/26. להודעה שאינה בתוקף הוסף state=all"},
                "location": {"type": "string", "description": "קוד ICAO או חלק משם המקום באנגלית: LLBG נתב\"ג, LLHA חיפה, "
                             "LLER רמון, LLHZ הרצליה, LLIB ראש פינה, LLMG מגידו. רוב ההודעות רשומות תחת LLLL, "
                             "כל המרחב האווירי, ולכן לשאלה על אזור השתמש ב-lat/lon"},
                "q": {"type": "string", "description": "מילים באנגלית בטקסט, במספר או במקום; כל מילה חייבת להופיע"},
                "drones": {"type": "boolean", "description": "true = רק הודעות שמזכירות רחפנים או כטב\"מים"},
                "lat": {"type": "number", "description": "קו רוחב (WGS-84), יחד עם lon"},
                "lon": {"type": "number", "description": "קו אורך (WGS-84), יחד עם lat"},
                "radius_km": {"type": "number", "minimum": 0, "default": 5,
                              "description": "מרחק מרבי מהנקודה לצורה; 0 = רק צורות שמכילות את הנקודה"},
                "include_geometry": {"type": "boolean", "default": False, "description": "לצרף את הצורה כ-GeoJSON"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 100, "default": 25},
                "offset": {"type": "integer", "minimum": 0, "default": 0},
            },
        },
    },
]


# ── tool implementations ────────────────────────────────────────────────────

def _as_list(v) -> list:
    """A tool argument a model may send as a list, a string, or not at all.

    Some clients send an array argument as its JSON text ('["locality", "date"]'),
    measured on a client holding the schema from before the field existed —
    split on commas, that read as the field '["locality"'."""
    if v is None:
        return []
    if isinstance(v, str) and v.strip().startswith("["):
        try:
            parsed = json.loads(v)
        except ValueError:
            parsed = None
        if isinstance(parsed, list):
            return parsed
    return v if isinstance(v, list) else [v]


async def _tool_search_datasets(request, db, user, a) -> tuple[dict, int]:
    limit = min(int(a.get("limit") or 20), 50)
    offset = min(max(int(a.get("offset") or 0), 0), MAX_OFFSET)
    stmt = select(TrackedDataset).where(TrackedDataset.status == "active")
    if a.get("source_type"):
        stmt = stmt.where(TrackedDataset.source_type == a["source_type"])
    if a.get("query"):
        stmt = stmt.where(or_(*(TrackedDataset.title.ilike(f"%{s}%")
                                for s in hebrew_search.spellings(a["query"].strip()))))
    if a.get("tag"):
        # Exact (case-insensitive) tag-name match via the dataset_tags join —
        # this is how a user pulls a whole group (e.g. "כנסת 25", "ועדות כנסת",
        # or a committee name to see all its instances across Knessets).
        tag_name = a["tag"].strip()
        stmt = (
            stmt.join(dataset_tags, dataset_tags.c.dataset_id == TrackedDataset.id)
            .join(Tag, Tag.id == dataset_tags.c.tag_id)
            .where(func.lower(Tag.name) == tag_name.lower())
        )
    fields = dataset_facets.parse_content_fields(_as_list(a.get("content_fields")))
    formats = dataset_facets.parse_file_formats(_as_list(a.get("file_formats")))
    stmt = dataset_facets.apply_filters(stmt, fields, formats, db.get_bind().dialect.name)
    total = (await db.execute(select(func.count()).select_from(stmt.subquery()))).scalar() or 0
    rows = (await db.execute(stmt.order_by(TrackedDataset.title).limit(limit).offset(offset))).scalars().all()
    b = base_url(request)
    items = [{
        "id": str(d.id), "title": d.title, "organization": d.organization,
        "source_type": d.source_type, "source_url": d.source_url,
        "version_count": 0,  # filled below
        "tags": [],          # filled below
        "content_fields": dataset_facets.content_fields_of(d.field_flags),
        "file_formats": dataset_facets.ordered_formats(d.file_formats),
        "page_url": f"{b}/versions/{d.id}",
        "versions_url": f"{b}/api/v1/datasets/{d.id}/versions",
        **({"import_warning": d.import_warning} if d.import_warning else {}),
    } for d in rows]
    if rows:
        ids = [d.id for d in rows]
        counts = dict((await db.execute(
            select(VersionIndex.tracked_dataset_id, func.count(VersionIndex.id))
            .where(VersionIndex.tracked_dataset_id.in_(ids))
            .group_by(VersionIndex.tracked_dataset_id)
        )).all())
        # tag names per dataset (so the client sees the groups a dataset belongs to)
        tag_rows = (await db.execute(
            select(dataset_tags.c.dataset_id, Tag.name)
            .join(Tag, Tag.id == dataset_tags.c.tag_id)
            .where(dataset_tags.c.dataset_id.in_(ids))
            .order_by(Tag.name)
        )).all()
        tags_by_ds: dict = {}
        for ds_id, tname in tag_rows:
            tags_by_ds.setdefault(ds_id, []).append(tname)
        for it, d in zip(items, rows):
            it["version_count"] = int(counts.get(d.id, 0))
            it["tags"] = tags_by_ds.get(d.id, [])
    return {"total": int(total), "limit": limit, "offset": offset, "items": items}, len(items)


async def _tool_get_dataset(request, db, user, a) -> tuple[dict, int]:
    did = _uuid(a.get("dataset_id"))
    if not did:
        raise ValueError("dataset_id חייב להיות UUID תקין")
    d = (await db.execute(select(TrackedDataset).where(TrackedDataset.id == did))).scalar_one_or_none()
    if not d:
        raise ValueError("מאגר לא נמצא")
    versions = (await db.execute(
        select(VersionIndex).where(VersionIndex.tracked_dataset_id == did)
        .order_by(VersionIndex.version_number.desc()).limit(10)
    )).scalars().all()
    b = base_url(request)
    return {
        "id": str(d.id), "title": d.title, "organization": d.organization,
        "source_type": d.source_type, "source_url": d.source_url,
        "storage_mode": d.storage_mode, "version_count": len(versions),
        # The site's quality banner. Without it a model presents a partial
        # version (e.g. a GovMap layer short in dense areas) as complete.
        "import_warning": d.import_warning,
        "import_warning_at": d.import_warning_at.isoformat() if d.import_warning_at else None,
        "recent_versions": [{
            "version_number": v.version_number,
            "detected_at": v.detected_at.isoformat() if v.detected_at else None,
            "change_summary": v.change_summary,
        } for v in versions],
        "page_url": f"{b}/versions/{d.id}",
        "versions_url": f"{b}/api/v1/datasets/{d.id}/versions",
    }, len(versions)


async def _tool_query_dataset_rows(request, db, user, a) -> tuple[dict, int]:
    from app.services import append_store
    did = _uuid(a.get("dataset_id"))
    if not did:
        raise ValueError("dataset_id חייב להיות UUID תקין")
    d = (await db.execute(select(TrackedDataset).where(TrackedDataset.id == did))).scalar_one_or_none()
    if not d:
        raise ValueError("מאגר לא נמצא")
    if not append_store.is_configured():
        raise ValueError("מסד ה-SQL לא מוגדר בשרת")
    # Via the shared resolver, NOT table_name(d). This used to guess the
    # deterministic single-table name and never read resource_mappings at all, so
    # every multi-resource dataset answered `total: 0` — and a model reading that
    # concludes "the dataset is empty", which is a wrong answer, not an error.
    from app.services import append_tables
    tables = await append_tables.resolve_tables(d, db)
    sel = (a.get("table") or "").strip()
    if sel:
        chosen = next((t for t in tables if sel in (t["table"], t.get("resource_id"),
                                                    t.get("resource_name"))), None)
        if not chosen:
            raise ValueError(
                "לא נמצאה טבלה בשם הזה במאגר. הטבלאות הזמינות: "
                + ", ".join(f"{t['table']} ({t.get('resource_name') or '—'})" for t in tables))
    else:
        chosen = tables[0]
    limit = min(int(a.get("limit") or 25), 200)
    validity: dict = {}
    if a.get("as_of") and a.get("current"):
        raise ValueError("as_of ו-current לא יחד: בחר רגע בעבר או את המצב הנוכחי")
    if a.get("as_of"):
        try:
            validity["as_of"] = append_store.parse_as_of(str(a["as_of"]))
        except ValueError:
            raise ValueError("as_of חייב להיות תאריך ISO (2026-10-01) או חותמת זמן")
    elif a.get("current"):
        validity["current"] = True
    from app.services import history_query
    offset = min(max(int(a.get("offset") or 0), 0), MAX_OFFSET)
    at = validity.get("as_of")
    parts = await history_query.cold_parts_for(chosen["table"]) if at is not None else []
    history_note = None
    if history_query.should_use_history(at, parts) and history_query.engine_ready():
        res = await history_query.rows_page(chosen["table"], parts=parts, as_of=at,
                                            limit=limit, offset=offset, q=a.get("q"),
                                            filters={})
    else:
        if at is not None and history_query.should_use_history(at, parts, enabled=True):
            history_note = history_query.NOTE_AS_OF
        res = await append_store.query(chosen["table"], limit=limit, offset=offset,
                                       q=a.get("q"), filters={}, **validity)
    rows = res.get("rows") if isinstance(res, dict) else res
    b = base_url(request)
    out = {
        "dataset_id": str(d.id), "title": d.title,
        "table": chosen["table"], "resource_name": chosen.get("resource_name"),
        "rows": rows, "total": res.get("total") if isinstance(res, dict) else None,
        "query_url": f"{b}/api/append/{d.id}/datastore_search",
        "page_url": f"{b}/versions/{d.id}",
    }
    from app.services import bulk_hint
    hint = await bulk_hint.bulk_download_hint(d, db, b)
    if hint:
        out["bulk_download"] = hint
    if d.import_warning:
        out["import_warning"] = d.import_warning
    if isinstance(res, dict) and res.get("engine"):
        out["engine"] = res["engine"]
    if history_note:
        out["history_note"] = history_note
    if len(tables) > 1:
        # Without this the caller cannot tell it is holding one table out of
        # several, and will present a partial answer as the whole dataset.
        out["tables"] = [
            {k: t.get(k) for k in ("table", "resource_id", "resource_name")}
            for t in tables
        ]
        out["note"] = (f"למאגר {len(tables)} טבלאות; התשובה הזו מכסה את "
                       f"'{chosen.get('resource_name') or chosen['table']}' בלבד. "
                       f"השתמש בפרמטר table כדי לתשאול טבלה אחרת.")
    return out, len(rows or [])


async def _tool_list_organizations(request, db, user, a) -> tuple[dict, int]:
    limit = min(int(a.get("limit") or 100), 200)
    counts = dict((await db.execute(
        select(TrackedDataset.organization_id, func.count(TrackedDataset.id))
        .where(TrackedDataset.status == "active").group_by(TrackedDataset.organization_id)
    )).all())
    orgs = (await db.execute(select(Organization).order_by(Organization.title).limit(limit))).scalars().all()
    b = base_url(request)
    return {"organizations": [{
        "id": str(o.id), "title": o.title, "name": o.name,
        "dataset_count": int(counts.get(o.id, 0)),
        "page_url": f"{b}/organizations",
    } for o in orgs]}, len(orgs)


async def _tool_list_tags(request, db, user, a) -> tuple[dict, int]:
    limit = min(int(a.get("limit") or 200), 500)
    # dataset count per tag (active/pending only — mirrors the public /api/tags).
    count_subq = (
        select(
            dataset_tags.c.tag_id.label("tag_id"),
            func.count(dataset_tags.c.dataset_id).label("cnt"),
        )
        .join(TrackedDataset, TrackedDataset.id == dataset_tags.c.dataset_id)
        .where(TrackedDataset.status.in_(["active", "pending"]))
        .group_by(dataset_tags.c.tag_id)
        .subquery()
    )
    stmt = (
        select(Tag, count_subq.c.cnt)
        .outerjoin(count_subq, Tag.id == count_subq.c.tag_id)
        .order_by(func.coalesce(count_subq.c.cnt, 0).desc(), Tag.name.asc())
    )
    if a.get("query"):
        stmt = stmt.where(Tag.name.ilike(f"%{a['query'].strip()}%"))
    rows = (await db.execute(stmt.limit(limit))).all()
    tags = [{"name": t.name, "description": t.description, "dataset_count": int(cnt or 0)}
            for t, cnt in rows]
    return {"total": len(tags), "tags": tags}, len(tags)


async def _tool_get_stats(request, db, user, a) -> tuple[dict, int]:
    datasets = (await db.execute(select(func.count()).select_from(TrackedDataset).where(TrackedDataset.status == "active"))).scalar() or 0
    orgs = (await db.execute(select(func.count()).select_from(Organization))).scalar() or 0
    versions = (await db.execute(select(func.count()).select_from(VersionIndex))).scalar() or 0
    return {"active_datasets": int(datasets), "organizations": int(orgs), "total_versions": int(versions),
            "source": "over.org.il"}, 0


async def _tool_get_table_profile(request, db, user, a) -> tuple[dict, int]:
    from app.services import table_profiler
    table = (a.get("table") or "").strip()
    schema = (a.get("schema") or "public").strip()
    if not table:
        return {"error": "table is required"}, 0
    if schema not in table_profiler.PROFILABLE_SCHEMAS:
        return {"error": f"unsupported schema: {schema}"}, 0
    prof = await table_profiler.get_profile(schema, table)
    if not prof:
        return {"error": "table has not been profiled yet", "table": table, "schema": schema}, 0
    return prof, 1


async def _tool_search_engagements(request, db, user, a) -> tuple[dict, int]:
    from app.services import append_store, engagements
    if not append_store.is_configured() or not await engagements.is_ready():
        return {"error": "דוחות ההתקשרויות עדיין לא נטענו", "items": []}, 0
    f = {k: a.get(k) for k in ("q", "supplier", "supplier_id", "publisher", "exempt",
                                "year_from", "year_to", "min_value", "history")
         if a.get(k) not in (None, "")}
    if f.get("history") is not True:
        f.pop("history", None)
    for k in ("year_from", "year_to"):
        if k in f:
            try:
                f[k] = int(f[k])
            except (TypeError, ValueError):
                f.pop(k)
    if f.get("exempt") is not True:
        f.pop("exempt", None)
    res = await engagements.search(
        f, limit=min(int(a.get("limit") or 20), 50),
        offset=min(max(int(a.get("offset") or 0), 0), MAX_OFFSET),
        sort=a.get("sort") or "value_desc")
    items = [{**r, "page_url": f"{engagements.PAGE_URL}?row={r['id']}"} for r in res["rows"]]
    return {"items": items, "total": res["total"], "total_capped": res["total_capped"],
            "table": f"public.{engagements.ROWS_TABLE}", "dataset_url": engagements.VERSIONS_URL,
            "caveats": engagements.CAVEATS, "source": "over.org.il"}, len(items)


async def _tool_search_notams(request, db, user, a) -> tuple[dict, int]:
    lat, lon = a.get("lat"), a.get("lon")
    if (lat is None) != (lon is None):
        raise ValueError("lat ו-lon נשלחים יחד")
    near = None
    if lat is not None:
        radius = a.get("radius_km")
        near = (float(lat), float(lon), 5.0 if radius is None else float(radius))
    found = await aviation.search_notams(
        state=a.get("state") or "in_force", at=a.get("at"), q=a.get("q") or "",
        notam_id=a.get("notam_id") or "", location=a.get("location") or "",
        drones=a.get("drones") is True, near=near)
    limit = min(max(int(a.get("limit") or 25), 1), 100)
    offset = max(int(a.get("offset") or 0), 0)
    items = []
    for r in found["rows"][offset:offset + limit]:
        geometry = r.pop("geometry")
        r.pop("first_seen")
        items.append({**r, "has_shape": bool(geometry),
                      **({"geometry": geometry} if a.get("include_geometry") is True else {})})
    b = base_url(request)
    out = {"at": found["at"], "data_as_of": found["data_as_of"], "total": len(found["rows"]),
           "limit": limit, "offset": offset, "items": items}
    if near:
        out["matching_without_shape"] = found["without_shape"]
        out["note"] = ("matching_without_shape הודעות מתאימות לשאר הסינון אך אין להן צורה, "
                       "ולכן לא ידוע אם הן נוגעות לאזור. בדוק אותן בלי lat/lon.")
    return {**out, "source": "רשות שדות התעופה, אתר Aeroinfo, דרך גרסאות לעם",
            "notice": "לא לניווט ולא לתכנון טיסה",
            "page_url": f"{b}/projects/aviation",
            "versions_url": f"{b}/versions/{aviation.NOTAMS['dataset_id']}"}, len(items)


_IMPL = {
    "search_notams": _tool_search_notams,
    "search_datasets": _tool_search_datasets,
    "get_dataset": _tool_get_dataset,
    "query_dataset_rows": _tool_query_dataset_rows,
    "list_organizations": _tool_list_organizations,
    "list_tags": _tool_list_tags,
    "get_stats": _tool_get_stats,
    "get_table_profile": _tool_get_table_profile,
    "search_engagements": _tool_search_engagements,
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
        text = json.dumps(data, ensure_ascii=False, indent=2, default=str)
        await log_usage(api_user_id=user.id, client_id=_uuid(user.client_id), session_id=session_id,
                        tool_name=name, request_params=args, result_count=count,
                        result_bytes=len(text.encode("utf-8")),
                        latency_ms=int((time.time() - started) * 1000), status="ok", error_message=None)
        return {"content": [{"type": "text", "text": text}]}
    except Exception as e:  # noqa: BLE001
        await log_usage(api_user_id=user.id, client_id=_uuid(user.client_id), session_id=session_id,
                        tool_name=name, request_params=args, result_count=None, result_bytes=None,
                        latency_ms=int((time.time() - started) * 1000), status="error",
                        error_message=str(e)[:1000])
        return {"content": [{"type": "text", "text": f"Error: {e}"}], "isError": True}


async def handle_message(request: Request, db: AsyncSession, user: McpUser, session_id: str | None, msg: dict):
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
        return None  # notification — no response
    if method == "ping":
        return _rpc_result(mid, {})
    if method == "tools/list":
        return _rpc_result(mid, {"tools": TOOLS})
    if method == "tools/call":
        params = msg.get("params") or {}
        name = params.get("name")
        args = params.get("arguments") or {}
        result = await _run_tool(request, db, user, session_id, name, args)
        return _rpc_result(mid, result)

    if is_notification:
        return None
    return _rpc_error(mid, -32601, f"Method not found: {method}")


def _uuid(s):
    try:
        return uuid.UUID(str(s)) if s else None
    except (ValueError, TypeError):
        return None
