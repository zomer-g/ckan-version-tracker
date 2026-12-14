"""דוחות התקשרויות — the government's quarterly engagement reports as ONE table.

Source: gov.il's "מאגר התשובות" collector, tracked by OVER as the scraper
dataset 50e48bde… ("מאגר התשובות — דו"ח התקשרויות"). Each version carries the
item list (CSV) and every attachment in a ZIP. The attachments are Excel files
whose layouts differ (see engagements_parse.py); this module reads every one of
them into two processed tables of OVER's own, in the append DB, next to the
other ``public.over_*`` indexes:

    over_engagement_files   one row per source file: where it came from (item,
                            version, ZIP member, sha256, gov.il link), the
                            report period, and how its headers were mapped —
                            including every header that could NOT be mapped
                            and every sheet that held no report
    over_engagements        one row per engagement row of a report, in the
                            canonical schema, with its provenance (file, sheet,
                            original row number) and the unmapped cells in
                            ``extra`` (jsonb, keyed by their original header)
    over_lawyer_payments    one row per payment line of the quarterly reports
                            of הסנגוריה הציבורית / הסיוע המשפטי (what each
                            private lawyer was paid) — a different report, so
                            a table of its own, with the same provenance

Latest report, with history. A report is cumulative, so one engagement — a
line of an order: (office, order number, budget item), ``engagement_key`` —
appears in every quarter's report of its office until it closes. Every
appearance is kept; ``is_latest`` marks the rows of the latest report that
holds it (by report year, quarter and publication date) and ``appearances``
counts the reports. Surfaces show the latest by default and the history on
request. A row without an order number has no key and stands alone.

Re-runnable. A file is identified by its content hash. When a new version of
the dataset arrives, only files whose hash has not been loaded (or was loaded
by an older PARSER_VERSION) are parsed; files that are no longer in the latest
version keep their rows and are marked ``in_latest = false``. The collector's
versions are cumulative snapshots, so the latest version holds every report
still published, and nothing a publisher withdrew is lost.

Two facts every surface states (measured on version 11, 2026-11-24):

* **A report is cumulative.** An open contract appears again in every quarter's
  report of its office until it closes, with its running totals. Summing
  ``order_value`` across reports counts the same contract many times; count a
  contract once by (publisher, order_number), from its latest report.
* **Amounts are in the order's currency.** ``currency`` is mostly ILS, but the
  missions abroad report USD/EUR; nothing is converted.
"""
from __future__ import annotations

import asyncio
import csv
import hashlib
import io
import json
import logging
import os
import re
import tempfile
import time
import uuid
import zipfile
from collections import Counter
from datetime import date, datetime, timezone
from decimal import Decimal

from app.services import append_store
from app.services import engagements_parse as ep
from app.services.append_store import _qi

logger = logging.getLogger(__name__)

SITE = "https://www.over.org.il"
#: "מאגר התשובות — דו"ח התקשרויות" (scraper dataset of gov.il's collector).
DATASET_ID = "50e48bde-f4db-4f0d-a724-754143791734"
VERSIONS_URL = f"{SITE}/versions/{DATASET_ID}"
SOURCE_URL = ("https://www.gov.il/he/Departments/DynamicCollectors/"
              "repository-of-answers?skip=0&Info=1")
PAGE_URL = f"{SITE}/projects/engagements"

ROWS_TABLE = "over_engagements"
FILES_TABLE = "over_engagement_files"
PAYMENTS_TABLE = "over_lawyer_payments"
ALL_TABLES = (FILES_TABLE, ROWS_TABLE, PAYMENTS_TABLE)

#: Bump when parsing changes in a way that alters rows: every file is then
#: re-read on the next load, not only the new ones.
PARSER_VERSION = 2

EXCEL_EXT = {"xlsx", "xls", "xlsm"}
MAX_MEMBER_BYTES = 60 * 1024 * 1024
_TIMEOUT_MS = 15_000
MAX_LIMIT = 200

CAVEATS = [
    "דוח התקשרויות הוא מצטבר: התקשרות פתוחה מופיעה שוב בכל דוח רבעוני של המשרד עד "
    "שהיא נסגרת, עם הסכומים המצטברים שלה. לכן כל התקשרות (משרד + מספר הזמנה + תקנה) "
    "מוצגת פעם אחת, מהדוח האחרון שבו היא מופיעה, וההופעות הקודמות זמינות כהיסטוריה. "
    "בטבלה ב-SQL: is_latest מסמן את ההופעה האחרונה; סכימה בלי הסינון הזה סופרת את אותה "
    "התקשרות כמה פעמים.",
    "הסכומים במטבע ההזמנה (בעמודת המטבע). רובם בשקלים, אבל נציגויות בחו\"ל מדווחות "
    "בדולרים וביורו, ושום סכום לא הומר.",
    "הנתונים מאוחדים מקובצי האקסל שהמשרדים פרסמו, לפי טבלת מיפוי כותרות מפורשת. עמודה "
    "שלא מופתה לא נמחקה — היא שמורה בשדה extra עם הכותרת המקורית שלה.",
]

# ── DDL ──────────────────────────────────────────────────────────────────────

_PG_TYPE = {"text": "text", "num": "numeric", "date": "date", "flag": "text"}

#: Columns, in order, that sit before the canonical fields.
PROVENANCE_COLS: list[tuple[str, str, str]] = [
    ("file_sha256", "text", "מזהה קובץ המקור (sha256) — מפתח ל-over_engagement_files"),
    ("dataset_id", "uuid", "מאגר המקור ב-over.org.il"),
    ("version_id", "uuid", "הגרסה שממנה נטען הקובץ"),
    ("version_number", "integer", "מספר הגרסה שממנה נטען הקובץ"),
    ("file_name", "text", "שם קובץ האקסל"),
    ("sheet", "text", "הגיליון בקובץ"),
    ("source_row", "integer", "מספר השורה בגיליון (1 = השורה הראשונה)"),
    ("publisher", "text", "הגוף המפרסם (לפי הדוח)"),
    ("office_slug", "text", "מזהה המשרד ב-gov.il"),
    ("report_year", "integer", "שנת הדוח"),
    ("report_quarter", "integer", "רבעון הדוח (1-4; ריק = שנתי/לא צוין)"),
    ("item_url_name", "text", "מזהה הפריט במאגר התשובות"),
    ("attachment_url", "text", "הקובץ באתר gov.il"),
    ("report_date", "date", "תאריך פרסום הדוח במאגר התשובות"),
]

#: Engagements only: the latest-report bookkeeping (see the module docstring).
LATEST_COLS: list[tuple[str, str, str]] = [
    ("engagement_key", "text", "מזהה ההתקשרות בין דוחות: משרד | מספר הזמנה | תקנה"),
    ("is_latest", "boolean", "האם זו ההופעה בדוח האחרון שבו ההתקשרות מופיעה"),
    ("appearances", "integer", "בכמה דוחות ההתקשרות מופיעה"),
]


def _ddl() -> list[str]:
    canon = ",\n".join(f"    {_qi(k)} {_PG_TYPE[kind]}" for k, kind, _ in ep.FIELDS)
    prov = ",\n".join(f"    {_qi(k)} {t}" for k, t, _ in PROVENANCE_COLS)
    pay = ",\n".join(f"    {_qi(k)} {_PG_TYPE[kind]}" for k, kind, _ in ep.PAYMENT_FIELDS)
    return [
        f"""
        CREATE TABLE IF NOT EXISTS public.{_qi(FILES_TABLE)} (
            file_sha256          text PRIMARY KEY,
            file_name            text NOT NULL,
            member_path          text,
            kind                 text,
            size_bytes           bigint,
            dataset_id           uuid NOT NULL,
            first_version_id     uuid,
            first_version_number integer,
            version_id           uuid,
            version_number       integer,
            in_latest            boolean NOT NULL DEFAULT true,
            zip_key              text,
            item_url_name        text,
            item_title           text,
            item_date            date,
            office_code          text,
            office_slug          text,
            attachment_url       text,
            publisher            text,
            report_year          integer,
            report_quarter       integer,
            report_type          text,
            status               text NOT NULL,
            error                text,
            rows_loaded          integer NOT NULL DEFAULT 0,
            sheets               jsonb,
            header_map           jsonb,
            unmapped_headers     text[],
            parser_version       integer NOT NULL,
            loaded_at            timestamptz NOT NULL DEFAULT now(),
            seen_at              timestamptz NOT NULL DEFAULT now()
        )
        """,
        f"""
        CREATE TABLE IF NOT EXISTS public.{_qi(ROWS_TABLE)} (
            id bigserial PRIMARY KEY,
{prov},
{canon},
            extra jsonb,
            engagement_key text,
            is_latest boolean NOT NULL DEFAULT true,
            appearances integer NOT NULL DEFAULT 1
        )
        """,
        f"""
        CREATE TABLE IF NOT EXISTS public.{_qi(PAYMENTS_TABLE)} (
            id bigserial PRIMARY KEY,
{prov},
{pay},
            extra jsonb
        )
        """,
        f"CREATE INDEX IF NOT EXISTS over_engagements_key_idx ON public.{_qi(ROWS_TABLE)} (engagement_key)",
        f"CREATE INDEX IF NOT EXISTS over_lawyer_payments_file_idx ON public.{_qi(PAYMENTS_TABLE)} (file_sha256)",
        f"CREATE INDEX IF NOT EXISTS over_lawyer_payments_period_idx ON public.{_qi(PAYMENTS_TABLE)} (report_year, report_quarter)",
        f"CREATE INDEX IF NOT EXISTS over_lawyer_payments_payee_idx ON public.{_qi(PAYMENTS_TABLE)} (payee_code)",
        f"CREATE INDEX IF NOT EXISTS over_engagements_file_idx ON public.{_qi(ROWS_TABLE)} (file_sha256)",
        f"CREATE INDEX IF NOT EXISTS over_engagements_period_idx ON public.{_qi(ROWS_TABLE)} (report_year, report_quarter)",
        f"CREATE INDEX IF NOT EXISTS over_engagements_publisher_idx ON public.{_qi(ROWS_TABLE)} (publisher)",
        f"CREATE INDEX IF NOT EXISTS over_engagements_supplier_id_idx ON public.{_qi(ROWS_TABLE)} (supplier_id)",
        f"CREATE INDEX IF NOT EXISTS over_engagements_order_idx ON public.{_qi(ROWS_TABLE)} (order_number)",
        f"CREATE INDEX IF NOT EXISTS over_engagements_value_idx ON public.{_qi(ROWS_TABLE)} (order_value)",
        f"CREATE INDEX IF NOT EXISTS over_engagements_date_idx ON public.{_qi(ROWS_TABLE)} (order_date)",
    ]


_trgm: dict = {"ok": None, "running": False}

TRGM_INDEX = "over_engagements_search_trgm"
# This index did not exist in production until 2026-12-10. It used to be built
# in-line in ensure_tables with an UNQUALIFIED gin_trgm_ops, but pg_trgm is
# installed in the ``ocal`` schema, off this role's search_path, so every
# attempt failed at once with "operator class does not exist"; the except then
# logged "no pg_trgm" (wrong: it is installed) and every search fell back to a
# sequential scan of ~4M rows, 10-24s per query. Even qualified, an in-line
# build would run into the pool's 180s command_timeout on a table this size.
# Now: the schema is looked up, the build is CONCURRENTLY (no write lock against
# the loader), with its own long ceiling, in the background.
TRGM_BUILD_TIMEOUT_S = 3 * 3600


async def ensure_search_index() -> None:
    """Build the trigram index if it is missing or INVALID. Never raises.

    Substring search over ~4M rows needs it. It is an EXPRESSION index over
    SEARCH_EXPR rather than a stored text column: the column would add ~280
    bytes to every row (~1.2 GB) to say what the row already says. Without it
    search still works, by sequential scan.

    Idempotent and cheap when the index is there (one catalog read), so it runs
    at boot on the scheduler leader and after every load.
    """
    if _trgm["running"] or not append_store.is_configured():
        return
    _trgm["running"] = True
    try:
        pool = await append_store.get_pool()
        async with pool.acquire() as conn:
            if await conn.fetchval("SELECT to_regclass($1)", f"public.{ROWS_TABLE}") is None:
                return
            valid = await conn.fetchval(
                "SELECT x.indisvalid FROM pg_index x WHERE x.indexrelid = to_regclass($1)",
                f"public.{TRGM_INDEX}")
            if valid:
                _trgm["ok"] = True
                return
            if valid is False:
                # An interrupted CONCURRENTLY build leaves an INVALID index that
                # IF NOT EXISTS would keep, and the planner never uses.
                await conn.execute(f"DROP INDEX CONCURRENTLY IF EXISTS public.{_qi(TRGM_INDEX)}",
                                   timeout=TRGM_BUILD_TIMEOUT_S)
            # pg_trgm lives in its own schema (``ocal`` on production), which
            # is not on this role's search_path: an unqualified gin_trgm_ops is
            # "operator class does not exist" (2026-12-10, the first boot of
            # the background build). Qualify it, as geo_names does.
            sch = await conn.fetchval(
                "SELECT extnamespace::regnamespace::text FROM pg_extension "
                "WHERE extname = 'pg_trgm'")
            if not sch:
                raise RuntimeError("pg_trgm is not installed")
            started = time.monotonic()
            logger.info("engagements: building %s (CONCURRENTLY)", TRGM_INDEX)
            await conn.execute(
                f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {_qi(TRGM_INDEX)} "
                f"ON public.{_qi(ROWS_TABLE)} USING gin (({SEARCH_EXPR}) {sch}.gin_trgm_ops)",
                timeout=TRGM_BUILD_TIMEOUT_S)
            _trgm["ok"] = True
            logger.info("engagements: %s built in %.0fs", TRGM_INDEX, time.monotonic() - started)
    except Exception:  # noqa: BLE001 — search still works without it, by seq scan
        _trgm["ok"] = False
        logger.warning("engagements: could not build %s; search runs by sequential scan",
                       TRGM_INDEX, exc_info=True)
    finally:
        _trgm["running"] = False


async def ensure_tables() -> None:
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        for stmt in _ddl():
            await conn.execute(stmt)
        from app.services.index_mirror import _readonly_role
        role = _readonly_role()
        if role:
            for t in ALL_TABLES:
                try:
                    await conn.execute(f"GRANT SELECT ON public.{_qi(t)} TO {_qi(role)}")
                except Exception:  # noqa: BLE001
                    logger.debug("engagements: grant on %s failed", t, exc_info=True)


# ── the item list ────────────────────────────────────────────────────────────

_SLUG = re.compile(r"/repository-of-answers_(.+?)_[^_/]+\.[A-Za-z0-9]+$")


def office_slug(url: str | None, url_name: str | None = None) -> str | None:
    """'repository-of-answers_galilee-medical-center_galilrep1.XLSX' → the
    office part. The item's UrlName is the suffix, and may itself hold '_'."""
    if not url:
        return None
    tail = url.rsplit("/", 1)[-1]
    if url_name and "_" in url_name:
        pre = "repository-of-answers_"
        if tail.startswith(pre):
            rest = tail[len(pre):]
            stem = rest.rsplit(".", 1)[0]
            if stem.endswith("_" + url_name):
                return stem[: -(len(url_name) + 1)] or None
    m = _SLUG.search("/" + tail)
    return m.group(1) if m else None


def item_index(csv_text: str) -> dict[str, dict]:
    """{attachment file name: item} from the collector's CSV. An item with
    several attachments lists their names and URLs joined by '; ', in order."""
    out: dict[str, dict] = {}
    for r in csv.DictReader(io.StringIO(csv_text)):
        names = [n.strip() for n in (r.get("attachment_filename") or "").split(";")]
        urls = [u.strip() for u in (r.get("attachment_url") or "").split(";")]
        title = (r.get("Data.Des.Description_text") or r.get("Data.Title")
                 or r.get("Description") or "").strip()
        d = (r.get("Data.Date") or "")[:10]
        try:
            item_date = date.fromisoformat(d) if d else None
        except ValueError:
            item_date = None
        for i, n in enumerate(names):
            if not n:
                continue
            url = urls[i] if i < len(urls) else None
            out.setdefault(n, {
                "item_url_name": (r.get("UrlName") or "").strip() or None,
                "item_title": title or None,
                "item_date": item_date,
                "office_code": (r.get("Data.Office") or "").strip() or None,
                "attachment_url": url,
                "office_slug": office_slug(url, (r.get("UrlName") or "").strip()),
            })
    return out


# ── turning a parsed file into rows ─────────────────────────────────────────



_REPORT_WORDS = re.compile(r"דוח|דו\"ח|דו_ח|התקשרו|רבעון|רבעונ|שנת|תשלום|תשלומי|ספקים|\d{4}")
_NAME_SPLIT = re.compile(r"\s+[-–]\s*|\s*[-–]\s+")
_PAYMENT_UNITS = (("סנגור", "הסנגוריה הציבורית"), ("סניגור", "הסנגוריה הציבורית"),
                  ("סיוע", "הסיוע המשפטי"))


def publisher_of(file_name: str, rows: list[dict], *, payments: bool = False) -> str | None:
    """The report's publisher: the part of the file name that names an office
    ("דוח התקשרויות רבעון 3 שנת 2026 - משרד החקלאות.xlsx", "הסיוע המשפטי - דוח
    …"), else the most common purchasing organisation in its rows, else the
    most common company. A payments report is one of its two units."""
    if payments:
        for needle, unit in _PAYMENT_UNITS:
            if needle in (file_name or ""):
                return unit
    stem = re.sub(r"\.(xlsx|xls|xlsm)$", "", file_name or "", flags=re.I)
    parts = [p.strip(" _-") for p in _NAME_SPLIT.split(stem)]
    names = [p for p in parts[1:] + parts[:1]
             if p and re.search(r"[א-ת]", p) and not _REPORT_WORDS.search(p)]
    if len(parts) > 1 and names:
        return names[0]
    for key in ("purchasing_org", "company_name"):
        c = Counter(r.get(key) for r in rows if r.get(key))
        if c:
            return c.most_common(1)[0][0]
    return None


#: The columns free-text search reads, as ONE immutable expression — the same
#: text in the trigram index and in every query, or the index is not used.
SEARCH_FIELDS = ("publisher", "purpose", "supplier_name", "supplier_id", "purchasing_org",
                 "company_name", "budget_item_desc", "exemption_reason", "procurement_method")
SEARCH_EXPR = " || ' ' || ".join(f"coalesce({_qi(c)}, '')" for c in SEARCH_FIELDS)


def file_report(kind, sheets: list[ep.SheetResult]) -> dict:
    """The per-file mapping summary stored on over_engagement_files."""
    sh, header_map, unmapped = [], {}, []
    for s in sheets:
        entry = {"name": s.name, "total_rows": s.total_rows, "report_type": s.report_type,
                 "header_row": s.header.row if s.header else None,
                 "rows": len(s.rows), "skipped": s.skipped_blank}
        if s.header:
            entry["mapped"] = s.header.original
            entry["unmapped"] = list(s.header.extra.values())
            for k, v in s.header.original.items():
                header_map.setdefault(k, v)
            for h in s.header.extra.values():
                if h not in unmapped:
                    unmapped.append(h)
        sh.append(entry)
    rows = sum(len(s.rows) for s in sheets)
    if kind is None:
        status = "not_excel"
    elif not any(s.header for s in sheets):
        status = "no_header"
    elif rows == 0:
        status = "empty"
    else:
        status = "loaded"
    types = {s.report_type for s in sheets if s.header and s.rows}
    report_type = "payments" if types == {"payments"} else ("engagements" if types else None)
    return {"sheets": sh, "header_map": header_map, "unmapped": unmapped,
            "rows": rows, "status": status, "report_type": report_type}


def engagement_key(prov: dict, f: dict) -> str | None:
    """One engagement across reports: the office, the order and its budget
    line. None without an order number — such a row cannot be followed."""
    order = (f.get("order_number") or "").strip()
    office = prov.get("office_slug") or prov.get("publisher")
    if not order or not office:
        return None
    return f"{office}|{order.lstrip('0')}|{(f.get('budget_item') or '').strip()}"


def _prov_values(prov: dict, sheet: str, row_no: int) -> list:
    return [prov["file_sha256"], prov["dataset_id"], prov["version_id"], prov["version_number"],
            prov["file_name"], sheet, row_no, prov["publisher"], prov["office_slug"],
            prov["report_year"], prov["report_quarter"], prov["item_url_name"],
            prov["attachment_url"], prov.get("report_date")]


def _extra_json(extra: dict) -> str | None:
    return json.dumps(extra, ensure_ascii=False, default=str) if extra else None


def _row_record(f: dict, *, prov: dict, sheet: str, row_no: int, extra: dict) -> tuple:
    vals = _prov_values(prov, sheet, row_no)
    vals += [f.get(k) for k in ep.FIELD_KEYS]
    vals.append(_extra_json(extra))
    vals.append(engagement_key(prov, f))
    return tuple(vals)


def _payment_record(f: dict, *, prov: dict, sheet: str, row_no: int, extra: dict) -> tuple:
    vals = _prov_values(prov, sheet, row_no)
    vals += [f.get(k) for k in ep.PAYMENT_KEYS]
    vals.append(_extra_json(extra))
    return tuple(vals)


ROW_COLUMNS = [k for k, _, _ in PROVENANCE_COLS] + ep.FIELD_KEYS + ["extra", "engagement_key"]
PAYMENT_COLUMNS = [k for k, _, _ in PROVENANCE_COLS] + ep.PAYMENT_KEYS + ["extra"]


def parse_member(blob: bytes, name: str, *, payments: bool = False
                 ) -> tuple[str | None, list[ep.SheetResult], str | None]:
    """parse_workbook, never raising: (kind, sheets, error)."""
    try:
        kind, sheets = ep.parse_workbook(blob, name, payments=payments)
        return kind, sheets, None
    except Exception as e:  # noqa: BLE001 — a broken file is reported, not fatal
        return ep.sniff_kind(blob, name), [], f"{type(e).__name__}: {e}"[:500]


# ── the load ────────────────────────────────────────────────────────────────

_state: dict = {"running": False, "last": None}
#: pg advisory-lock key for the load ("engag" as a number; any constant will do).
_LOCK_KEY = 0x656E676167


async def _latest_version(db):
    from sqlalchemy import select
    from app.models.version_index import VersionIndex
    return (await db.execute(
        select(VersionIndex)
        .where(VersionIndex.tracked_dataset_id == uuid.UUID(DATASET_ID))
        .order_by(VersionIndex.version_number.desc())
        .limit(1)
    )).scalar_one_or_none()


def _version_files(mappings: dict) -> tuple[str | None, list[str]]:
    """(item CSV value, [ZIP part values]) out of a version's resource_mappings."""
    from app.services.storage_client import is_storage_value
    csv_val = None
    for k, v in (mappings or {}).items():
        if k.startswith("_") or not isinstance(v, str) or not is_storage_value(v):
            continue
        if v.lower().endswith(".csv"):
            csv_val = v
    parts = mappings.get("_zip_parts") or []
    if isinstance(parts, str):
        parts = [parts]
    return csv_val, [p for p in parts if p]


async def load(db, *, force: bool = False, limit: int | None = None) -> dict:
    """Bring the two tables up to the dataset's latest version.

    ``force`` re-parses every file; ``limit`` caps how many files are parsed in
    this run (the rest wait for the next one), so a first load can be spread.
    """
    if _state["running"]:
        return {"ok": False, "detail": "טעינה כבר רצה"}
    _state["running"] = True
    started = time.time()
    # Across processes too: the admin trigger and the scheduler may sit in
    # different workers, and two loads of one file would each delete and then
    # insert its rows — twice. A session advisory lock on one held connection.
    pool = lock_conn = None
    locked = False
    try:
        pool = await append_store.get_pool()
        lock_conn = await pool.acquire()
        locked = bool(await lock_conn.fetchval("SELECT pg_try_advisory_lock($1)", _LOCK_KEY))
        if not locked:
            return {"ok": False, "detail": "טעינה כבר רצה בתהליך אחר"}
        out = await _load(db, force=force, limit=limit)
        out["seconds"] = round(time.time() - started, 1)
        _state["last"] = {**out, "finished_at": datetime.now(timezone.utc).isoformat()}
        invalidate_cache()
        return out
    finally:
        _state["running"] = False
        if lock_conn is not None:
            try:
                if locked:
                    await lock_conn.execute("SELECT pg_advisory_unlock($1)", _LOCK_KEY)
            finally:
                await pool.release(lock_conn)


async def _load(db, *, force: bool, limit: int | None) -> dict:
    from app.services.storage_client import storage_client
    if not storage_client.is_configured():
        return {"ok": False, "detail": "אחסון הקבצים אינו מוגדר"}
    v = await _latest_version(db)
    if v is None:
        return {"ok": False, "detail": "למאגר אין גרסאות"}
    csv_val, parts = _version_files(v.resource_mappings or {})
    if not parts:
        return {"ok": False, "detail": "בגרסה האחרונה אין קובץ ZIP של צרופות"}
    await ensure_tables()
    done_key = f"v{v.version_number}:p{PARSER_VERSION}"
    if not force and await _completed_key() == done_key:
        return {"ok": True, "skipped": "הגרסה האחרונה כבר נטענה במלואה",
                "version_number": v.version_number}
    items: dict[str, dict] = {}
    if csv_val:
        blob = await storage_client.get_object_bytes(csv_val)
        if blob:
            items = item_index(blob.decode("utf-8-sig", errors="replace"))

    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        known = {r["file_sha256"]: r["parser_version"] for r in await conn.fetch(
            f"SELECT file_sha256, parser_version FROM public.{_qi(FILES_TABLE)}")}

    stats = Counter()
    seen: set[str] = set()
    touched_keys: set[str] = set()
    unmatched: list[str] = []
    budget = limit
    for part in parts:
        fd, path = tempfile.mkstemp(prefix="engagements_", suffix=".zip")
        os.close(fd)
        try:
            if not await storage_client.download_to_file(part, path):
                stats["zip_missing"] += 1
                continue
            with zipfile.ZipFile(path) as z:
                for info in z.infolist():
                    if info.is_dir():
                        continue
                    name = info.filename.rsplit("/", 1)[-1]
                    ext = name.rsplit(".", 1)[-1].lower() if "." in name else ""
                    if ext not in EXCEL_EXT:
                        stats["not_excel_members"] += 1
                        continue
                    if info.file_size > MAX_MEMBER_BYTES:
                        stats["too_big"] += 1
                        continue
                    blob = z.read(info)
                    sha = hashlib.sha256(blob).hexdigest()
                    seen.add(sha)
                    item = items.get(name)
                    if item is None:
                        unmatched.append(name)
                        item = {}
                    if not force and known.get(sha) == PARSER_VERSION:
                        stats["unchanged"] += 1
                        continue
                    if budget is not None and budget <= 0:
                        stats["deferred"] += 1
                        continue
                    if budget is not None:
                        budget -= 1
                    payments = bool(ep.PAYMENT_PUBLISHERS.search(
                        f"{name} {item.get('item_title') or ''}"))
                    kind, sheets, err = await asyncio.to_thread(
                        parse_member, blob, name, payments=payments)
                    n, keys = await _store_file(
                        pool, sha=sha, name=name, member=info.filename, size=len(blob),
                        kind=kind, sheets=sheets, err=err, item=item, version=v, zip_key=part)
                    touched_keys |= keys
                    stats["parsed"] += 1
                    stats["rows"] += n
        finally:
            try:
                os.unlink(path)
            except OSError:
                pass

    stats["latest_updated"] = await refresh_latest(pool, touched_keys)

    async with pool.acquire() as conn:
        if seen:
            await conn.execute(
                f"UPDATE public.{_qi(FILES_TABLE)} SET in_latest = (file_sha256 = ANY($1::text[])), "
                f"version_id = CASE WHEN file_sha256 = ANY($1::text[]) THEN $2 ELSE version_id END, "
                f"version_number = CASE WHEN file_sha256 = ANY($1::text[]) THEN $3 ELSE version_number END, "
                f"seen_at = CASE WHEN file_sha256 = ANY($1::text[]) THEN now() ELSE seen_at END",
                list(seen), v.id, v.version_number)
        # Mark the version done only when nothing was deferred or missing, so
        # the next tick (a cheap no-op otherwise) picks the rest up. The mark
        # lives in the table's comment, like prices_unified's view signature.
        if not stats["deferred"] and not stats["zip_missing"]:
            await conn.execute(
                f"COMMENT ON TABLE public.{_qi(FILES_TABLE)} IS "
                + "'" + json.dumps({"completed": done_key}).replace("'", "''") + "'")
    return {"ok": True, "version_number": v.version_number, "version_id": str(v.id),
            "files_seen": len(seen), "unmatched_members": unmatched[:50],
            "unmatched_count": len(unmatched), **stats}


async def _completed_key() -> str | None:
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        raw = await conn.fetchval(
            "SELECT obj_description(to_regclass($1), 'pg_class')", f"public.{FILES_TABLE}")
    try:
        return (json.loads(raw) or {}).get("completed") if raw else None
    except ValueError:
        return None


async def _store_file(pool, *, sha, name, member, size, kind, sheets, err, item, version,
                      zip_key) -> tuple[int, set[str]]:
    """Replace one file's rows and its files-table entry, in one transaction.
    Returns (rows written, engagement keys whose latest report may have moved:
    the file's new keys and the ones its previous rows carried)."""
    rep = file_report(kind, sheets)
    status = "error" if err else rep["status"]
    year, quarter = ep.report_period(item.get("item_title"), name)
    eng_sheets = [x for x in sheets if x.report_type == "engagements"]
    pay_sheets = [x for x in sheets if x.report_type == "payments"]
    publisher = publisher_of(name, [f for x in eng_sheets for _, f, _ in x.rows],
                             payments=bool(pay_sheets) and not any(x.rows for x in eng_sheets))
    prov = {
        "file_sha256": sha, "dataset_id": uuid.UUID(DATASET_ID), "version_id": version.id,
        "version_number": version.version_number, "file_name": name, "publisher": publisher,
        "office_slug": item.get("office_slug"), "report_year": year, "report_quarter": quarter,
        "item_url_name": item.get("item_url_name"), "attachment_url": item.get("attachment_url"),
        "report_date": item.get("item_date"),
    }
    records = [
        _row_record(f, prov=prov, sheet=x.name, row_no=row_no, extra=extra)
        for x in eng_sheets for row_no, f, extra in x.rows
    ]
    payments = [
        _payment_record(f, prov=prov, sheet=x.name, row_no=row_no, extra=extra)
        for x in pay_sheets for row_no, f, extra in x.rows
    ]
    key_at = ROW_COLUMNS.index("engagement_key")
    keys = {r[key_at] for r in records if r[key_at]}
    async with pool.acquire() as conn:
        async with conn.transaction():
            old = await conn.fetch(
                f"DELETE FROM public.{_qi(ROWS_TABLE)} WHERE file_sha256 = $1 "
                f"RETURNING engagement_key", sha)
            keys |= {r["engagement_key"] for r in old if r["engagement_key"]}
            await conn.execute(
                f"DELETE FROM public.{_qi(PAYMENTS_TABLE)} WHERE file_sha256 = $1", sha)
            if records:
                await conn.copy_records_to_table(
                    ROWS_TABLE, records=records, columns=ROW_COLUMNS, schema_name="public")
            if payments:
                await conn.copy_records_to_table(
                    PAYMENTS_TABLE, records=payments, columns=PAYMENT_COLUMNS,
                    schema_name="public")
            await conn.execute(
                f"""
                INSERT INTO public.{_qi(FILES_TABLE)} (
                    file_sha256, file_name, member_path, kind, size_bytes, dataset_id,
                    first_version_id, first_version_number, version_id, version_number,
                    in_latest, zip_key, item_url_name, item_title, item_date, office_code,
                    office_slug, attachment_url, publisher, report_year, report_quarter,
                    status, error, rows_loaded, sheets, header_map, unmapped_headers,
                    parser_version, report_type, loaded_at, seen_at)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$7,$8,true,$9,$10,$11,$12,$13,$14,$15,$16,
                        $17,$18,$19,$20,$21,$22::jsonb,$23::jsonb,$24,$25,$26,now(),now())
                ON CONFLICT (file_sha256) DO UPDATE SET
                    file_name = EXCLUDED.file_name, member_path = EXCLUDED.member_path,
                    kind = EXCLUDED.kind, size_bytes = EXCLUDED.size_bytes,
                    version_id = EXCLUDED.version_id, version_number = EXCLUDED.version_number,
                    in_latest = true, zip_key = EXCLUDED.zip_key,
                    item_url_name = EXCLUDED.item_url_name, item_title = EXCLUDED.item_title,
                    item_date = EXCLUDED.item_date, office_code = EXCLUDED.office_code,
                    office_slug = EXCLUDED.office_slug, attachment_url = EXCLUDED.attachment_url,
                    publisher = EXCLUDED.publisher, report_year = EXCLUDED.report_year,
                    report_quarter = EXCLUDED.report_quarter, status = EXCLUDED.status,
                    error = EXCLUDED.error, rows_loaded = EXCLUDED.rows_loaded,
                    sheets = EXCLUDED.sheets, header_map = EXCLUDED.header_map,
                    unmapped_headers = EXCLUDED.unmapped_headers,
                    parser_version = EXCLUDED.parser_version,
                    report_type = EXCLUDED.report_type, loaded_at = now(), seen_at = now()
                """,
                sha, name, member, kind, size, uuid.UUID(DATASET_ID), version.id,
                version.version_number, zip_key, item.get("item_url_name"),
                item.get("item_title"), item.get("item_date"), item.get("office_code"),
                item.get("office_slug"), item.get("attachment_url"), publisher, year, quarter,
                status, err, len(records) + len(payments),
                json.dumps(rep["sheets"], ensure_ascii=False),
                json.dumps(rep["header_map"], ensure_ascii=False),
                rep["unmapped"] or None, PARSER_VERSION, rep["report_type"],
            )
    return len(records) + len(payments), keys


#: The latest-report rule, for a batch of keys. Per key, the files holding it
#: are ranked by report year, quarter and publication date (newest first; the
#: file hash breaks a tie so the answer is stable); every row of the first file
#: is the latest, and ``appearances`` is the number of files.
LATEST_SQL = f"""
WITH f AS (
    SELECT engagement_key, file_sha256,
           max(report_year) AS y, max(report_quarter) AS q, max(report_date) AS d
    FROM public.{_qi("over_engagements")}
    WHERE engagement_key = ANY($1::text[])
    GROUP BY engagement_key, file_sha256
), r AS (
    SELECT engagement_key, file_sha256,
           row_number() OVER (PARTITION BY engagement_key
                              ORDER BY y DESC NULLS LAST, q DESC NULLS LAST,
                                       d DESC NULLS LAST, file_sha256 DESC) AS rn,
           count(*) OVER (PARTITION BY engagement_key) AS n
    FROM f
)
UPDATE public.{_qi("over_engagements")} e
SET is_latest = (r.rn = 1), appearances = r.n
FROM r
WHERE e.engagement_key = r.engagement_key AND e.file_sha256 = r.file_sha256
  AND (e.is_latest IS DISTINCT FROM (r.rn = 1) OR e.appearances IS DISTINCT FROM r.n)
"""
LATEST_BATCH = 5_000


async def refresh_latest(pool, keys: set[str]) -> int:
    """Re-rank the reports of the given engagement keys. Returns rows changed."""
    changed = 0
    todo = sorted(keys)
    for i in range(0, len(todo), LATEST_BATCH):
        async with pool.acquire() as conn:
            res = await conn.execute(LATEST_SQL, todo[i:i + LATEST_BATCH])
        try:
            changed += int(str(res).rsplit(" ", 1)[-1])
        except ValueError:
            pass
    return changed


def load_state() -> dict:
    return {"running": _state["running"], "last": _state["last"]}


# ── reads ───────────────────────────────────────────────────────────────────

_ready: dict = {"at": 0.0, "ok": False}


def invalidate_cache() -> None:
    _ready["at"] = 0.0
    _stats["at"] = 0.0


async def _fetch(sql: str, *args) -> list[dict]:
    async with append_store.public_read(f"{_TIMEOUT_MS}ms") as conn:
        return [dict(r) for r in await conn.fetch(sql, *args)]


async def is_ready() -> bool:
    if time.time() - _ready["at"] < 300:
        return _ready["ok"]
    try:
        rows = await _fetch(
            "SELECT to_regclass($1) IS NOT NULL AS ok", f"public.{ROWS_TABLE}")
        ok = bool(rows and rows[0]["ok"])
        if ok:
            rows = await _fetch(f"SELECT EXISTS (SELECT 1 FROM public.{_qi(ROWS_TABLE)}) AS ok")
            ok = bool(rows and rows[0]["ok"])
    except Exception:  # noqa: BLE001
        logger.debug("engagements: readiness check failed", exc_info=True)
        ok = False
    _ready.update(at=time.time(), ok=ok)
    return ok


def version_url(version_id) -> str:
    return f"{SITE}/versions/{DATASET_ID}?version={version_id}" if version_id else VERSIONS_URL


_TOKEN = re.compile(r'"([^"]+)"|(\S+)')


def query_terms(q: str | None) -> list[str]:
    """Words and "quoted phrases" of a free-text query; each must match."""
    if not q:
        return []
    out = []
    for m in _TOKEN.finditer(q.strip()[:200]):
        t = (m.group(1) or m.group(2) or "").strip()
        if len(t) >= 2:
            out.append(t)
    return out[:8]


def _like(s: str) -> str:
    return "%" + s.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"


SORTS = {
    "value_desc": "order_value DESC NULLS LAST, id",
    "value_asc": "order_value ASC NULLS LAST, id",
    "date_desc": "order_date DESC NULLS LAST, id",
    "date_asc": "order_date ASC NULLS LAST, id",
    "period_desc": "report_year DESC NULLS LAST, report_quarter DESC NULLS LAST, id",
}


def build_where(f: dict) -> tuple[str, list]:
    """WHERE clause + args for the shared filter (pure, unit-tested).

    By default only each engagement's appearance in its LATEST report is
    returned (``is_latest``); ``history`` returns every appearance, and so does
    a filter that names one file or one engagement (``file``, ``key``) — those
    ask for exactly the rows they name.
    """
    conds, args = [], []
    if not (f.get("history") or f.get("file") or f.get("key")):
        conds.append("is_latest")

    def add(sql: str, val) -> None:
        # Every "$?" in one condition binds the same value.
        args.append(val)
        conds.append(sql.replace("$?", f"${len(args)}"))

    for t in query_terms(f.get("q")):
        add(f"({SEARCH_EXPR}) ILIKE $?", _like(t))
    if f.get("supplier"):
        add("supplier_name ILIKE $?", _like(f["supplier"].strip()))
    if f.get("supplier_id"):
        add("supplier_id = $?", str(f["supplier_id"]).strip())
    if f.get("publisher"):
        add("(publisher ILIKE $? OR purchasing_org ILIKE $? OR company_name ILIKE $?)",
            _like(f["publisher"].strip()))
    if f.get("procurement_method"):
        add("procurement_method ILIKE $?", _like(f["procurement_method"]))
    if f.get("exempt") is True:
        add("(procurement_method ILIKE $? OR exemption_reason IS NOT NULL)", "%פטור%")
    if f.get("year_from"):
        add("report_year >= $?", int(f["year_from"]))
    if f.get("year_to"):
        add("report_year <= $?", int(f["year_to"]))
    if f.get("quarter"):
        add("report_quarter = $?", int(f["quarter"]))
    if f.get("min_value") is not None:
        add("order_value >= $?", Decimal(str(f["min_value"])))
    if f.get("max_value") is not None:
        add("order_value <= $?", Decimal(str(f["max_value"])))
    if f.get("date_from"):
        add("order_date >= $?", _as_date(f["date_from"]))
    if f.get("date_to"):
        add("order_date <= $?", _as_date(f["date_to"]))
    if f.get("currency"):
        add("currency = $?", f["currency"].strip().upper())
    if f.get("file"):
        add("file_sha256 = $?", f["file"])
    if f.get("key"):
        add("engagement_key = $?", f["key"])
    return (" AND ".join(conds) or "TRUE"), args


def _as_date(v) -> date:
    return v if isinstance(v, date) else date.fromisoformat(str(v)[:10])


_LIST_COLS = ["id", "publisher", "report_year", "report_quarter", "purchasing_org",
              "company_name", "order_number", "purpose", "order_date", "valid_until",
              "supplier_name", "supplier_id", "order_value", "currency", "invoiced_total",
              "procurement_method", "exemption_reason", "tender_ref", "budget_item_desc",
              "file_name", "sheet", "source_row", "file_sha256", "version_id",
              "version_number", "attachment_url", "report_date", "engagement_key",
              "is_latest", "appearances"]


def _jsonable(r: dict) -> dict:
    out = {}
    for k, v in r.items():
        if isinstance(v, Decimal):
            out[k] = float(v)
        elif isinstance(v, (date, datetime)):
            out[k] = v.isoformat()
        elif isinstance(v, uuid.UUID):
            out[k] = str(v)
        else:
            out[k] = v
    return out


def with_links(r: dict) -> dict:
    r = _jsonable(r)
    r["version_url"] = version_url(r.get("version_id"))
    r["source_url"] = r.get("attachment_url")
    return r


async def search(f: dict, *, limit: int = 50, offset: int = 0, sort: str = "value_desc",
                 count: bool = True) -> dict:
    limit = max(1, min(int(limit or 50), MAX_LIMIT))
    offset = max(0, min(int(offset or 0), 100_000))
    where, args = build_where(f)
    order = SORTS.get(sort, SORTS["value_desc"])
    cols = ", ".join(_qi(c) for c in _LIST_COLS)
    sql = (f"SELECT {cols} FROM public.{_qi(ROWS_TABLE)} WHERE {where} "
           f"ORDER BY {order} LIMIT {limit} OFFSET {offset}")
    rows = await _fetch(sql, *args)
    total = None
    if count:
        try:
            c = await _fetch(
                f"SELECT count(*) AS n FROM (SELECT 1 FROM public.{_qi(ROWS_TABLE)} "
                f"WHERE {where} LIMIT 10001) s", *args)
            total = int(c[0]["n"]) if c else None
        except append_store.PublicReadBusy:
            total = None
    return {"rows": [with_links(r) for r in rows], "total": total,
            "total_capped": total is not None and total > 10_000,
            "limit": limit, "offset": offset, "sort": sort if sort in SORTS else "value_desc"}


async def get_row(row_id: int) -> dict | None:
    rows = await _fetch(
        f"SELECT r.*, f.item_title, f.member_path, f.zip_key, f.header_map, f.in_latest "
        f"FROM public.{_qi(ROWS_TABLE)} r JOIN public.{_qi(FILES_TABLE)} f USING (file_sha256) "
        f"WHERE r.id = $1", int(row_id))
    if not rows:
        return None
    r = rows[0]
    for k in ("extra", "header_map"):
        if isinstance(r.get(k), str):
            try:
                r[k] = json.loads(r[k])
            except ValueError:
                pass
    out = with_links(r)
    # Each mapped field with the header it was read from, so a reader can check it.
    hm = out.get("header_map") or {}
    out["fields"] = [
        {"key": k, "label": ep.FIELD_LABEL[k], "value": out.get(k), "original_header": hm.get(k)}
        for k in ep.FIELD_KEYS
    ]
    out["history"] = await history(out.get("engagement_key")) if out.get("engagement_key") else []
    return out


_HISTORY_COLS = ["id", "report_year", "report_quarter", "report_date", "order_value", "currency",
                 "invoiced_total", "invoiced_period", "valid_until", "file_name", "sheet",
                 "source_row", "version_id", "version_number", "attachment_url", "is_latest"]


async def history(key: str, limit: int = 100) -> list[dict]:
    """Every report an engagement appears in, newest first: the running totals
    as each quarter's report gave them."""
    cols = ", ".join(_qi(c) for c in _HISTORY_COLS)
    rows = await _fetch(
        f"SELECT {cols} FROM public.{_qi(ROWS_TABLE)} WHERE engagement_key = $1 "
        f"ORDER BY report_year DESC NULLS LAST, report_quarter DESC NULLS LAST, "
        f"report_date DESC NULLS LAST, id LIMIT {int(limit)}", key)
    return [with_links(r) for r in rows]


#: The stats box counts every row of the tables — exact count(*) over millions
#: of rows, on every page view. With the database short of cache on 2026-12-14
#: that ran past its 15 s limit and the page opened on an error. The figures
#: change only when a load runs (which calls invalidate_cache), so they are
#: kept for STATS_TTL_S, computed by one request at a time with a longer limit,
#: and a failed refresh keeps serving the last good copy.
STATS_TTL_S = 1800
STATS_TIMEOUT_MS = 60_000
_stats: dict = {"at": 0.0, "value": None, "lock": None, "loop": None}


async def stats() -> dict:
    if _stats["value"] is not None and time.time() - _stats["at"] < STATS_TTL_S:
        return _stats["value"]
    loop = asyncio.get_running_loop()
    if _stats["loop"] is not loop:
        _stats["loop"], _stats["lock"] = loop, asyncio.Lock()
    async with _stats["lock"]:
        if _stats["value"] is not None and time.time() - _stats["at"] < STATS_TTL_S:
            return _stats["value"]
        try:
            value = await _stats_now()
        except append_store.PublicReadBusy:
            if _stats["value"] is not None:
                return _stats["value"]
            raise
        _stats.update(at=time.time(), value=value)
        return value


async def _stats_fetch(sql: str) -> list[dict]:
    async with append_store.public_read(f"{STATS_TIMEOUT_MS}ms") as conn:
        return [dict(r) for r in await conn.fetch(sql)]


async def _stats_now() -> dict:
    rows = await _stats_fetch(
        f"""SELECT
              (SELECT count(*) FROM public.{_qi(ROWS_TABLE)}) AS rows,
              (SELECT count(*) FROM public.{_qi(ROWS_TABLE)} WHERE is_latest) AS latest_rows,
              (SELECT count(*) FROM public.{_qi(PAYMENTS_TABLE)}) AS payment_rows,
              (SELECT count(*) FROM public.{_qi(FILES_TABLE)}) AS files,
              (SELECT count(*) FROM public.{_qi(FILES_TABLE)} WHERE status = 'loaded') AS files_loaded,
              (SELECT count(DISTINCT publisher) FROM public.{_qi(FILES_TABLE)} WHERE status = 'loaded') AS publishers,
              (SELECT min(report_year) FROM public.{_qi(FILES_TABLE)} WHERE status = 'loaded') AS year_min,
              (SELECT max(report_year) FROM public.{_qi(FILES_TABLE)} WHERE status = 'loaded') AS year_max,
              (SELECT max(version_number) FROM public.{_qi(FILES_TABLE)}) AS version_number,
              (SELECT max(loaded_at) FROM public.{_qi(FILES_TABLE)}) AS loaded_at""")
    by_status = await _stats_fetch(
        f"SELECT status, count(*) AS files, sum(rows_loaded) AS rows "
        f"FROM public.{_qi(FILES_TABLE)} GROUP BY status ORDER BY files DESC")
    return {**_jsonable(rows[0]), "by_status": [_jsonable(r) for r in by_status]}


async def publishers(limit: int = 400) -> list[dict]:
    rows = await _fetch(
        f"SELECT publisher, count(*) AS files, sum(rows_loaded) AS rows, "
        f"min(report_year) AS year_min, max(report_year) AS year_max "
        f"FROM public.{_qi(FILES_TABLE)} WHERE status = 'loaded' AND publisher IS NOT NULL "
        f"GROUP BY publisher ORDER BY sum(rows_loaded) DESC LIMIT {int(limit)}")
    return [_jsonable(r) for r in rows]


async def files(*, status: str | None = None, q: str | None = None, limit: int = 100,
                offset: int = 0) -> dict:
    conds, args = [], []
    if status:
        args.append(status)
        conds.append(f"status = ${len(args)}")
    if q:
        args.append(_like(q))
        conds.append(f"(file_name ILIKE ${len(args)} OR publisher ILIKE ${len(args)})")
    where = " AND ".join(conds) or "TRUE"
    limit = max(1, min(int(limit), 500))
    rows = await _fetch(
        f"SELECT file_sha256, file_name, publisher, office_slug, report_year, report_quarter, "
        f"status, error, rows_loaded, unmapped_headers, sheets, header_map, in_latest, "
        f"version_id, version_number, first_version_number, attachment_url, item_title "
        f"FROM public.{_qi(FILES_TABLE)} WHERE {where} "
        f"ORDER BY report_year DESC NULLS LAST, report_quarter DESC NULLS LAST, file_name "
        f"LIMIT {limit} OFFSET {max(0, int(offset))}", *args)
    total = await _fetch(f"SELECT count(*) AS n FROM public.{_qi(FILES_TABLE)} WHERE {where}", *args)
    out = []
    for r in rows:
        for k in ("sheets", "header_map"):
            if isinstance(r.get(k), str):
                r[k] = json.loads(r[k])
        out.append(with_links(r))
    return {"files": out, "total": int(total[0]["n"]) if total else 0}


async def unmapped_headers(limit: int = 200) -> list[dict]:
    """Every header no synonym maps, with how many files carry it — the work
    list for extending engagements_parse.SYNONYMS."""
    rows = await _fetch(
        f"SELECT h AS header, count(*) AS files FROM public.{_qi(FILES_TABLE)}, "
        f"unnest(unmapped_headers) AS h GROUP BY h ORDER BY count(*) DESC, h LIMIT {int(limit)}")
    return [_jsonable(r) for r in rows]


_EXTRA_DOC = {"name": "extra", "type": "jsonb", "label": "עמודות שלא מופו, לפי הכותרת המקורית שלהן"}


def schema_doc() -> list[dict]:
    """The unified table's columns with their Hebrew meaning (for the page/API)."""
    return ([{"name": k, "type": t, "label": d} for k, t, d in PROVENANCE_COLS]
            + [{"name": k, "type": _PG_TYPE[kind], "label": lbl} for k, kind, lbl in ep.FIELDS]
            + [_EXTRA_DOC]
            + [{"name": k, "type": t, "label": d} for k, t, d in LATEST_COLS])


def payment_schema_doc() -> list[dict]:
    return ([{"name": k, "type": t, "label": d} for k, t, d in PROVENANCE_COLS]
            + [{"name": k, "type": _PG_TYPE[kind], "label": lbl}
               for k, kind, lbl in ep.PAYMENT_FIELDS]
            + [_EXTRA_DOC])


def mapping_table() -> list[dict]:
    """The explicit header-synonym tables, as data."""
    return [{"field": k, "label": ep.FIELD_LABEL[k], "headers": v} for k, v in ep.SYNONYMS.items()]


def payment_mapping_table() -> list[dict]:
    return [{"field": k, "label": ep.PAYMENT_LABEL[k], "headers": v}
            for k, v in ep.PAYMENT_SYNONYMS.items()]


# ── payments to lawyers ──────────────────────────────────────────────────────

PAYMENT_SORTS = {
    "amount_desc": "amount DESC NULLS LAST, id",
    "amount_asc": "amount ASC NULLS LAST, id",
    "period_desc": "report_year DESC NULLS LAST, report_quarter DESC NULLS LAST, amount DESC NULLS LAST, id",
}
PAYMENT_CAVEATS = [
    "דוחות התשלומים של הסנגוריה הציבורית והסיוע המשפטי: כמה שולם לכל עורך דין (או מוטב "
    "אחר) ברבעון. בניגוד לדוח ההתקשרויות הם אינם מצטברים — כל דוח הוא הרבעון שלו בלבד.",
    "עורך דין מזוהה במספר החשבון שלו במרכבה; שמות נכתבים לפעמים אחרת מדוח לדוח.",
]


def build_payment_where(f: dict) -> tuple[str, list]:
    conds, args = [], []

    def add(sql: str, val) -> None:
        args.append(val)
        conds.append(sql.replace("$?", f"${len(args)}"))

    for t in query_terms(f.get("q")):
        add("(coalesce(payee_name, '') || ' ' || coalesce(payee_code, '')) ILIKE $?", _like(t))
    if f.get("publisher"):
        add("publisher ILIKE $?", _like(f["publisher"].strip()))
    if f.get("payee_code"):
        add("payee_code = $?", str(f["payee_code"]).strip())
    if f.get("year_from"):
        add("report_year >= $?", int(f["year_from"]))
    if f.get("year_to"):
        add("report_year <= $?", int(f["year_to"]))
    if f.get("quarter"):
        add("report_quarter = $?", int(f["quarter"]))
    if f.get("min_amount") is not None:
        add("amount >= $?", Decimal(str(f["min_amount"])))
    return (" AND ".join(conds) or "TRUE"), args


_PAYMENT_LIST_COLS = ["id", "publisher", "report_year", "report_quarter", "payee_code",
                      "payee_name", "budget_item", "amount", "file_name", "sheet", "source_row",
                      "file_sha256", "version_id", "version_number", "attachment_url"]


async def search_payments(f: dict, *, limit: int = 50, offset: int = 0,
                          sort: str = "amount_desc") -> dict:
    limit = max(1, min(int(limit or 50), MAX_LIMIT))
    offset = max(0, min(int(offset or 0), 100_000))
    where, args = build_payment_where(f)
    order = PAYMENT_SORTS.get(sort, PAYMENT_SORTS["amount_desc"])
    cols = ", ".join(_qi(c) for c in _PAYMENT_LIST_COLS)
    rows = await _fetch(
        f"SELECT {cols} FROM public.{_qi(PAYMENTS_TABLE)} WHERE {where} "
        f"ORDER BY {order} LIMIT {limit} OFFSET {offset}", *args)
    agg = await _fetch(
        f"SELECT count(*) AS n, sum(amount) AS total, count(DISTINCT payee_code) AS payees "
        f"FROM public.{_qi(PAYMENTS_TABLE)} WHERE {where}", *args)
    a = _jsonable(agg[0]) if agg else {}
    return {"rows": [with_links(r) for r in rows], "total": a.get("n"),
            "amount_total": a.get("total"), "payees": a.get("payees"),
            "limit": limit, "offset": offset,
            "sort": sort if sort in PAYMENT_SORTS else "amount_desc"}
