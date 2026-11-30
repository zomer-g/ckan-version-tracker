"""דוחות התקשרויות — the uniform row, and how each publisher's Excel reaches it.

Pure functions only (no DB, no network), so every rule here is a unit test.

The reports
-----------
Every government office publishes a quarterly "דו"ח התקשרויות" to gov.il's
"מאגר התשובות" collector (DynamicCollectors/repository-of-answers). OVER tracks
that collector as one scraper dataset; each version carries the item list as a
CSV and every attachment in a ZIP. ~2,450 of the attachments are Excel files.

Almost all of them are the same report — the מרכבה (SAP) "דוח התקשרויות"
export — in a handful of generations: the 2016-era 20-column layout, the
2019-era 30-column one that added options and continuation contracts, and the
2024-era one that renamed the budget columns to "פריט התחייבות". Offices also
reorder columns, drop some, add their own ("הזמנה רגישה", "קבוצת רכש"), put a
title block above the header, or rename a header by a word. So a column is
never found by POSITION: it is found by its header, through the explicit
synonym table below. A header the table does not know is kept, verbatim, in
the row's ``extra`` — never dropped — and is reported per file.

Provenance
----------
Every unified row carries where it came from: the dataset, the version, the ZIP
member and its sha256, the sheet and the 1-based row number in that sheet. The
original header of each mapped field is held once per file (the file's
``header_map``), not repeated on each of its rows — the mapping is a property
of the file, and the row → file join is the lossless way back to it.
"""
from __future__ import annotations

import io
import re
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Iterator

# ---------------------------------------------------------------------------
# The canonical schema
# ---------------------------------------------------------------------------
# (key, kind, Hebrew label). kind: text | num | date | flag.
# Order is the column order of public.over_engagements.

FIELDS: list[tuple[str, str, str]] = [
    ("company_name", "text", "שם חברה (הגוף המדווח במרכבה)"),
    ("purchasing_org", "text", "ארגון הרכש"),
    ("purchasing_group", "text", "קבוצת רכש"),
    ("purchasing_group_desc", "text", "תיאור קבוצת רכש"),
    ("site_name", "text", "שם אתר"),
    ("budget_item", "text", "תקנה תקציבית / פריט התחייבות"),
    ("budget_item_desc", "text", "תיאור התקנה / שם פריט ההתחייבות"),
    ("order_number", "text", "מספר הזמנת הרכש / מסמך הרכש"),
    ("purpose", "text", "מטרת ההתקשרות"),
    ("order_date", "date", "תאריך יצירת ההזמנה"),
    ("valid_until", "date", "סיום תקופת התוקף"),
    ("supplier_code", "text", "קוד ספק (במרכבה)"),
    ("supplier_name", "text", "שם הספק"),
    ("supplier_id", "text", "מספר ח\"פ / ת\"ז של הספק"),
    ("order_value", "num", "ערך ההזמנה כולל מע\"מ"),
    ("currency", "text", "מטבע ההזמנה"),
    ("invoiced_total", "num", "ביצוע חשבוניות מצטבר (כולל מע\"מ והצמדות)"),
    ("invoiced_period", "num", "ביצוע חשבוניות בתקופת הדוח"),
    ("invoice_currency", "text", "מטבע החשבונית"),
    ("procurement_method", "text", "אופן הרכישה"),
    ("tender_ref", "text", "מספר פנייה / פרסום (מנו\"ף)"),
    ("exemption_reason", "text", "סיבת הפטור ממכרז"),
    ("option_date", "date", "תאריך מימוש אופציה"),
    ("option_ref", "text", "מספר פניית מימוש אופציה"),
    ("option_amount", "num", "סכום אופציה"),
    ("option_amount_total", "num", "סכום אופציה מצטבר"),
    ("continuation_date", "date", "תאריך התקשרות המשך"),
    ("continuation_reason", "text", "סיבת התקשרות המשך"),
    ("continuation_ref", "text", "מספר פניית התקשרות המשך"),
    ("continuation_amount", "num", "סכום התקשרות המשך"),
    ("continuation_amount_total", "num", "סכום התקשרות מצטבר"),
    ("sensitive", "text", "הזמנה רגישה"),
    ("sensitive_reason", "text", "סיבת הרגישות"),
]
FIELD_KEYS = [k for k, _, _ in FIELDS]
FIELD_KIND = {k: kind for k, kind, _ in FIELDS}
FIELD_LABEL = {k: label for k, _, label in FIELDS}

# ---------------------------------------------------------------------------
# Header synonyms — the explicit mapping table
# ---------------------------------------------------------------------------
# Spelled as the reports spell them; matching goes through norm_header(), so
# quote styles (״ " ׳ '), runs of spaces, a trailing colon/period and case do
# not need their own entries. Everything else does: a header is mapped only if
# it is listed here. Add a spelling when the unmapped-header report shows one.

SYNONYMS: dict[str, list[str]] = {
    "company_name": ["שם חברה", "שם החברה", "חברה", "שם משרד", "משרד", "תיאור קוד חברה", "תאור קוד חברה"],
    "purchasing_org": [
        "תאור של ארגון רכש", "תיאור של ארגון רכש", "תיאור ארגון רכש", "תאור ארגון רכש",
        "ארגון רכש", "תיאור", "תאור", "שם ארגון רכש", "תיאור ארגון הרכש", "ארגון רוכש",
        # לפ"מ (the government advertising bureau) reports the ordering office.
        "שם מזמין",
    ],
    "purchasing_group": ["קבוצת רכש", "קבוצה רוכשת"],
    "purchasing_group_desc": ["תיאור קבוצת רכש", "תאור קבוצת רכש"],
    "site_name": ["שם אתר", "אתר", "שם האתר", "תיאור אתר", "תאור אתר"],
    "budget_item": [
        "תקנה תקציבית", "תקנה", "פריט התחייבות", "מספר תקנה", "תקנה תקציבית מקור",
        "סעיף תקציבי", "פריט התחייבות מקור", "מס תקנה",
    ],
    "budget_item_desc": [
        "תיאור תקנה תקציבית", "תאור תקנה תקציבית", "שם פריט התחייבות", "תיאור תקנה",
        "תאור תקנה", "שם תקנה", "תיאור פריט התחייבות", "שם תקנה תקציבית", "שם התקנה",
    ],
    "order_number": [
        "הזמנת רכש", "מסמך רכש", "מספר הזמנה", "מספר הזמנת רכש", "מס' הזמנה",
        "מס הזמנה", "הזמנה", "מספר מסמך רכש", "מסמך רכישה", "מספר מסמך",
    ],
    "purpose": ["מטרת התקשרות", "מטרת ההתקשרות", "נושא ההתקשרות", "נושא התקשרות", "תיאור ההתקשרות",
                "טקסט כותרת", "שם קמפיין", "תיאור שורת מסמך"],
    "order_date": [
        "תאריך יצירת ההזמנה", "תאריך מסמך", "תאריך יצירת הזמנה", "תאריך הזמנה",
        "תאריך ההזמנה", "תאריך יצירה", "תאריך התקשרות", "תאריך מסמך רכש",
        # SAP clips long headers to ten characters; these clippings are unambiguous.
        "תאריך יציר",
    ],
    "valid_until": ["סיום תקופת תוקף", "סיום תקופת התוקף", "תאריך סיום", "תוקף עד", "סיום תוקף",
                    "תאריך סיום תוקף", "סיום תקופת"],
    # A bare "ספק" is the supplier's CODE wherever it sits beside a name column
    # ("ספק" + "שם ספק" / "שם הספק"); it is never the name.
    "supplier_code": ["קוד ספק", "מספר ספק", "מס' ספק", "ספק", "מספר מוטב ספק"],
    "supplier_name": ["שם הספק", "שם ספק"],
    "supplier_id": [
        "מספר ח\"פ", "מס' ח\"פ", "ח\"פ", "מספר חפ", "ח.פ", "ח\"פ/ת\"ז", "מספר ח\"פ/ת\"ז",
        "ח.פ.", "מספר עוסק", "ח\"פ ספק", "מספר מזהה", "מספר ח.פ", "מספר רישום מע\"מ",
        "מספר עוסק מורשה",
    ],
    "order_value": [
        "ערך ההזמנה כולל מע\"מ", "ערך הזמנה כולל מע\"מ", "ערך ההזמנה", "ערך הזמנה",
        "סכום ההזמנה כולל מע\"מ", "סכום ההתקשרות", "ערך ההזמנה כולל מע\"מ במטבע מקומי",
        "ערך ההזמנה כולל מע\"מ במט\"מ", "ערך הזמנה + מע\"מ", "ערך הזמנה במט\"מ",
        "ערך הזמנה במ.ט.מ", "סה\"כ ערך הזמנה במטבע מקומי כולל מע\"מ", "סכום כולל מע\"מ",
    ],
    "currency": ["מטבע", "מטבע הזמנה", "מטבע ההזמנה", "מטבע מקומי"],
    "invoiced_total": [
        "ביצוע חשבוניות במטבע מקומי כולל מע\"מ והצ",
        "ביצוע חשבוניות במטבע מקומי כולל מע\"מ והצמדות",
        "ביצוע חשבוניות מצטבר כולל מע\"מ והצמדות",
        "ב. חשבוניות מצטבר + מע\"מ והצמדות במט\"מ",
        "ב. חשבוניות מצטבר + מע\"מ והצמדות",
        "ביצוע חשבוניות מצטבר",
        "ביצוע חשבוניות",
        "ביצוע חשבוניות כולל מע\"מ",
        "ביצוע חשבוניות מצטבר כולל מע\"מ והצמדות במטבע מקומי",
        "ביצוע חשבוניות מצטבר כולל מע\"מ",
        "ביצוע חשבוניות כולל מע\"מ והצמדות במט\"מ",
    ],
    "invoiced_period": [
        "ביצוע חשבוניות לתקופת הדוח' במטבע מקומי",
        "ביצוע חשבוניות לתקופת הדוח במטבע מקומי",
        "ביצוע חשבוניות לתקופת הדוח",
        "ביצוע חשבוניות בתקופת הדוח",
        "ביצוע חשבוניות לתקופת הדו\"ח",
    ],
    "invoice_currency": ["מטבע חשבונית", "מטבע החשבונית"],
    "procurement_method": ["אופן רכישה", "אופן רכישה מקור", "אופן הרכישה", "אופן התקשרות", "אופן ההתקשרות",
                           "אופן רכישה תיאור", "תיאור אופן רכישה", "אופן רכישה מעודכן"],
    "tender_ref": [
        "מס' פנייה במנו\"ף/מנור\"", "מס' פנייה במנו\"ף/מנור\"ה", "מספר פניית פרסום",
        "מס' פנייה במנוף", "מספר פנייה", "מס' פנייה", "מספר פנייה במנו\"ף",
        "מס' פניה במנו\"ף/מנור\"", "מספר מכרז", "מס' מכרז", "מספר מנוף",
    ],
    "exemption_reason": ["סיבת פטור", "סיבות פטור", "סיבת הפטור", "סיבת פטור ממכרז", "נימוק לפטור",
                         "סיבת פטור ממכרז תיאור", "סיבת פטור ממכרז תיאור / אופן רכישה",
                         "תאור סיבת פטור", "תיאור סיבת פטור"],
    "option_date": ["תאריך מימוש אופציה", "תאריך מימו"],
    "option_ref": ["מספר פניית מימוש אופציה"],
    "option_amount": ["סכום אופציה במטבע מקומי", "סכום אופציה"],
    "option_amount_total": ["סכום אופציה מצטבר במטבע מקומי", "סכום אופציה מצטבר"],
    "continuation_date": ["תאריך התקשרות המשך", "תאריך התקש"],
    "continuation_reason": ["סיבת התקשרות המשך", "סיבת התקשר"],
    "continuation_ref": ["מספר פניית התקשרות המשך"],
    "continuation_amount": ["סכום התקשרות המשך במטבע מקומי", "סכום התקשרות המשך"],
    "continuation_amount_total": ["סכום התקשרות מצטבר במטבע מקומי", "סכום התקשרות מצטבר"],
    "sensitive": ["הזמנה רגישה", "רגיש", "הזמנה רגישה?", "הזמנה רגיש", "הזמנות רגישות"],
    "sensitive_reason": ["תאור סיבת רגישות", "תיאור סיבת רגישות", "סיבת הרגישות", "סיבת רגישות",
                         "סיבת רגישו"],
}

_QUOTES = str.maketrans({"״": '"', "”": '"', "“": '"', "׳": "'", "’": "'", "‘": "'", "`": "'"})
_WS = re.compile(r"\s+")


def norm_header(h: Any) -> str:
    """The comparison form of a header: quote styles unified, whitespace
    collapsed, trailing punctuation dropped, case folded."""
    if h is None:
        return ""
    s = str(h).translate(_QUOTES).replace("‏", "").replace("‎", "")
    s = _WS.sub(" ", s).strip().strip(":").strip()
    s = re.sub(r"\s*/\s*", "/", s)
    s = s.rstrip(".").strip() if not s.endswith(" .") else s
    # "ח.פ." / "ח.פ" both reach "ח.פ"
    return s.casefold()


_LOOKUP: dict[str, str] = {}
for _k, _spellings in SYNONYMS.items():
    for _s in _spellings:
        _n = norm_header(_s)
        prior = _LOOKUP.get(_n)
        if prior and prior != _k:  # pragma: no cover — caught by the unit test
            raise ValueError(f"header {_s!r} is a synonym of both {prior} and {_k}")
        _LOOKUP[_n] = _k


def field_for(header: Any) -> str | None:
    return _LOOKUP.get(norm_header(header))


@dataclass
class HeaderMap:
    """How one sheet's header row maps onto the canonical schema."""
    row: int                                   # 1-based header row number
    fields: dict[int, str]                     # column index → field key
    original: dict[str, str]                   # field key → header as written
    extra: dict[int, str]                      # column index → unmapped header
    duplicates: list[str] = field(default_factory=list)  # headers whose field was already taken

    @property
    def mapped_count(self) -> int:
        return len(self.fields)


#: A header row must map at least this many fields, and among them a supplier
#: (name, code or ID) and an amount or an order number — so a title block, a
#: summary sheet or a pivot table is never mistaken for the report.
MIN_MAPPED = 5

#: When a field's header appears a second time in one row, the second column is
#: this field. Only where the reports are consistent about it.
SECOND_OCCURRENCE = {"currency": "invoice_currency"}

#: Headers that take their field over from a column that claimed it earlier in
#: the row. The 2026 layout carries "סיבת פטור" as a CODE ("0") and the text in
#: "סיבת פטור ממכרז תיאור"; the text is the field, the code stays in extra.
PREFERRED = {norm_header(h) for h in (
    "סיבת פטור ממכרז תיאור", "סיבת פטור ממכרז תיאור / אופן רכישה",
    "תאור סיבת פטור", "תיאור סיבת פטור", "תיאור אופן רכישה", "אופן רכישה תיאור",
)}


def map_header_row(cells: list[Any], row_number: int,
                   lookup: dict[str, str] | None = None) -> HeaderMap:
    lookup = _LOOKUP if lookup is None else lookup
    fields: dict[int, str] = {}
    original: dict[str, str] = {}
    extra: dict[int, str] = {}
    dups: list[str] = []
    for i, c in enumerate(cells):
        if c is None or str(c).strip() == "":
            continue
        key = lookup.get(norm_header(c))
        if key is None:
            extra[i] = _WS.sub(" ", str(c)).strip()
        elif key in original and SECOND_OCCURRENCE.get(key) and SECOND_OCCURRENCE[key] not in original:
            # A repeated "מטבע": the first is the order's, the second the invoice's.
            fields[i] = SECOND_OCCURRENCE[key]
            original[SECOND_OCCURRENCE[key]] = _WS.sub(" ", str(c)).strip()
        elif key in original and norm_header(c) in PREFERRED:
            prev = next(ci for ci, k in fields.items() if k == key)
            extra[prev] = original[key]
            del fields[prev]
            dups.append(original[key])
            fields[i] = key
            original[key] = _WS.sub(" ", str(c)).strip()
        elif key in original:
            # Two columns claim one field ("תיאור" beside "תאור של ארגון רכש").
            # The first wins; the second is kept, verbatim, as an extra.
            dups.append(str(c).strip())
            extra[i] = _WS.sub(" ", str(c)).strip()
        else:
            fields[i] = key
            original[key] = _WS.sub(" ", str(c)).strip()
    # Two unmapped columns under one header ("סכום אופצי" twice, SAP's clipping)
    # must not overwrite each other in the row's ``extra``: number the repeats.
    seen: Counter = Counter()
    for i in sorted(extra):
        h = extra[i]
        seen[h] += 1
        if seen[h] > 1:
            extra[i] = f"{h} ({seen[h]})"
    return HeaderMap(row=row_number, fields=fields, original=original, extra=extra, duplicates=dups)


def is_report_header(hm: HeaderMap) -> bool:
    keys = set(hm.fields.values())
    return (
        hm.mapped_count >= MIN_MAPPED
        and bool(keys & {"supplier_name", "supplier_code", "supplier_id"})
        and bool(keys & {"order_value", "invoiced_total", "order_number"})
    )


def find_header(rows: list[list[Any]], scan: int = 25) -> HeaderMap | None:
    """The header row among the first ``scan`` rows: the one that maps the most
    fields and passes is_report_header."""
    best: HeaderMap | None = None
    for i, r in enumerate(rows[:scan]):
        hm = map_header_row(list(r), i + 1)
        if is_report_header(hm) and (best is None or hm.mapped_count > best.mapped_count):
            best = hm
    return best


# ---------------------------------------------------------------------------
# The second report type: payments to lawyers
# ---------------------------------------------------------------------------
# הסנגוריה הציבורית and הסיוע המשפטי publish, in the same collector and under
# titles that say "דוח התקשרויות", what they PAID each private lawyer in the
# quarter: account, name, budget item, amount. It is not an engagement report
# (no order, no procurement method), so it gets its own table and its own,
# much smaller, synonym table. Measured on version 11: five spellings of one
# layout, ~45 files.

PAYMENT_FIELDS: list[tuple[str, str, str]] = [
    ("seq", "text", "מספר סידורי בדוח"),
    ("payee_code", "text", "מספר החשבון / הספק (במרכבה)"),
    ("payee_name", "text", "שם עורך הדין / המוטב"),
    ("budget_item", "text", "תקנה תקציבית / פריט התחייבות"),
    ("amount", "num", "הסכום ששולם בתקופה (₪)"),
]
PAYMENT_KEYS = [k for k, _, _ in PAYMENT_FIELDS]
PAYMENT_KIND = {k: kind for k, kind, _ in PAYMENT_FIELDS}
PAYMENT_LABEL = {k: label for k, _, label in PAYMENT_FIELDS}

PAYMENT_SYNONYMS: dict[str, list[str]] = {
    "seq": ["מס\"ד", "מספר סידורי"],
    "payee_code": ["חשבון", "מספר ספק", "מספר חשבון"],
    # In these reports a bare "ספק" IS the name (beside "מספר ספק").
    "payee_name": ["שם חשבון", "שם ספק", "ספק", "שם עורך הדין"],
    "budget_item": ["תקנה", "פריט התחייבות", "תקנה תקציבית"],
    "amount": ["תשלום בש\"ח", "סה\"כ בש\"ח", "סכום בש\"ח", "סכום", "סה\"כ התשלומים", "סכום ששולם"],
}

_PAY_LOOKUP: dict[str, str] = {}
for _k, _spellings in PAYMENT_SYNONYMS.items():
    for _s in _spellings:
        _n = norm_header(_s)
        if _PAY_LOOKUP.get(_n, _k) != _k:  # pragma: no cover
            raise ValueError(f"payment header {_s!r} maps twice")
        _PAY_LOOKUP[_n] = _k

#: Which publishers' files may hold a payments report. The layout (name +
#: amount) is too generic to trust anywhere else: it is read only in files of
#: these two units, by their file name or item title.
PAYMENT_PUBLISHERS = re.compile(r"סנגור|סניגור|סיוע המשפטי|סיוע משפטי")


def is_payment_header(hm: HeaderMap) -> bool:
    keys = set(hm.fields.values())
    return {"payee_name", "amount"} <= keys and bool(keys & {"payee_code", "budget_item"})


def find_payment_header(rows: list[list[Any]], scan: int = 25) -> HeaderMap | None:
    best: HeaderMap | None = None
    for i, r in enumerate(rows[:scan]):
        hm = map_header_row(list(r), i + 1, _PAY_LOOKUP)
        if is_payment_header(hm) and (best is None or hm.mapped_count > best.mapped_count):
            best = hm
    return best


# ---------------------------------------------------------------------------
# Values
# ---------------------------------------------------------------------------

_EXCEL_EPOCH = datetime(1899, 12, 30)
_DMY = re.compile(r"^(\d{1,2})[./\-](\d{1,2})[./\-](\d{2,4})")
_YMD = re.compile(r"^(\d{4})-(\d{1,2})-(\d{1,2})")
_NUM_JUNK = re.compile(r"[,\s₪$€]|ILS|NIS|ש\"ח", re.IGNORECASE)
_NA = {"", "#n/a", "n/a", "na", "-", "--", ".", "null", "none", "#value!", "#ref!"}


def clean_text(v: Any) -> str | None:
    if v is None:
        return None
    if isinstance(v, float) and v.is_integer():
        v = int(v)
    if isinstance(v, (datetime, date)):
        return v.isoformat()[:10]
    s = _WS.sub(" ", str(v)).strip()
    return None if s.casefold() in _NA else s


def to_date(v: Any) -> date | None:
    """A date out of an Excel cell: a real datetime, an Excel serial (as a
    number or numeric string), ISO, or D/M/YYYY (Israeli order). None — never a
    guess — for anything else, and for years outside 1990..2100."""
    if v is None:
        return None
    d: date | None = None
    if isinstance(v, datetime):
        d = v.date()
    elif isinstance(v, date):
        d = v
    elif isinstance(v, (int, float)) and not isinstance(v, bool):
        if 20000 < float(v) < 80000:
            d = (_EXCEL_EPOCH + timedelta(days=float(v))).date()
    else:
        s = str(v).strip()
        if not s:
            return None
        m = _YMD.match(s)
        if m:
            y, mo, dd = int(m.group(1)), int(m.group(2)), int(m.group(3))
        else:
            m = _DMY.match(s)
            if m:
                dd, mo, y = int(m.group(1)), int(m.group(2)), int(m.group(3))
                if y < 100:
                    y += 2000
            else:
                try:
                    f = float(s)
                except ValueError:
                    return None
                return to_date(f)
        try:
            d = date(y, mo, dd)
        except ValueError:
            return None
    if d is None or not (1990 <= d.year <= 2100):
        return None
    return d


def to_num(v: Any) -> Decimal | None:
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        try:
            return Decimal(str(v))
        except InvalidOperation:
            return None
    s = _NUM_JUNK.sub("", str(v))
    if not s or s.casefold() in _NA:
        return None
    neg = s.endswith("-") or (s.startswith("(") and s.endswith(")"))
    s = s.strip("()-") if neg else s
    try:
        n = Decimal(s)
    except InvalidOperation:
        return None
    if not n.is_finite() or abs(n) >= Decimal("1e15"):
        return None
    return -n if neg else n


def json_value(v: Any) -> Any:
    """An extra cell as JSON: dates as ISO, numbers as numbers, the rest text."""
    if v is None:
        return None
    if isinstance(v, (datetime, date)):
        return v.isoformat()[:10] if isinstance(v, date) and not isinstance(v, datetime) or (
            isinstance(v, datetime) and v.time() == datetime.min.time()) else v.isoformat()
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return int(v) if isinstance(v, float) and v.is_integer() else v
    return clean_text(v)


def coerce(key: str, v: Any, kinds: dict[str, str] | None = None) -> Any:
    kind = (kinds or FIELD_KIND)[key]
    if kind == "num":
        return to_num(v)
    if kind == "date":
        return to_date(v)
    t = clean_text(v)
    # Identifiers that Excel turned into numbers: 500105994.0 → "500105994".
    return t


# ---------------------------------------------------------------------------
# The report period, from the item title or file name
# ---------------------------------------------------------------------------

_Q_WORDS = {"ראשון": 1, "שני": 2, "שלישי": 3, "רביעי": 4, "א": 1, "ב": 2, "ג": 3, "ד": 4}
# "רבעון 3", "ר' 3", "רבעונים 3-4" / "3 ו-4" (a span reads as its LAST quarter,
# since the report runs to its end), "Q3", "3 רבעון".
_Q = re.compile(
    r"(?:רבעונים|רבעון|(?<![א-ת])רבע|(?<![א-ת])ר)\s*['\"׳]?\s*(\d)(?!\d)"
    r"(?:\s*(?:-|–|ו-?|,)\s*(\d)(?!\d))?"
    r"|Q\s*(\d)\b|(\d)\s*(?:st|nd|rd|th)?\s*(?:רבעון|Q)", re.I)
_Q_WORD = re.compile(r"רבעון\s+(ראשון|שני|שלישי|רביעי|[אבגד])['\"׳]?(?=\s|$|\W)")
_YEAR = re.compile(r"(?<!\d)(20[0-3]\d)(?!\d)")
_HALF = re.compile(r"(חצי שנה|חציון|מחצית)\s*(ראשון|ראשונה|שני|שנייה|שניה|[12אב])")


def report_period(*texts: str | None) -> tuple[int | None, int | None]:
    """(year, quarter) named by the first text that names them. Quarter is 1..4;
    a "half year" report reads as its last quarter (2 or 4); an annual one has
    no quarter."""
    year = quarter = None
    for t in texts:
        if not t:
            continue
        t = str(t)
        if year is None:
            ys = _YEAR.findall(t)
            if ys:
                year = int(ys[-1]) if len(set(ys)) == 1 else int(max(ys))
        if quarter is None:
            m = _Q.search(t)
            if m:
                g = m.groups()
                q = int(g[1] or g[0] or g[2] or g[3])
                if 1 <= q <= 4:
                    quarter = q
            if quarter is None:
                m = _Q_WORD.search(t)
                if m:
                    quarter = _Q_WORDS.get(m.group(1).strip("'\"׳"))
            if quarter is None:
                m = _HALF.search(t)
                if m:
                    quarter = 2 if m.group(2) in ("ראשון", "ראשונה", "1", "א") else 4
    return year, quarter


# ---------------------------------------------------------------------------
# Reading a workbook
# ---------------------------------------------------------------------------

@dataclass
class SheetResult:
    name: str
    total_rows: int
    header: HeaderMap | None
    rows: list[tuple[int, dict, dict]]          # (row_number, fields, extra)
    skipped_blank: int = 0
    report_type: str = "engagements"            # engagements | payments


def _iter_xlsx(blob: bytes) -> Iterator[tuple[str, Iterator[tuple]]]:
    import openpyxl
    wb = openpyxl.load_workbook(io.BytesIO(blob), read_only=True, data_only=True)
    try:
        for ws in wb.worksheets:
            yield ws.title, ws.iter_rows(values_only=True)
    finally:
        wb.close()


def _iter_xls(blob: bytes) -> Iterator[tuple[str, Iterator[tuple]]]:
    import xlrd
    wb = xlrd.open_workbook(file_contents=blob)
    for ws in wb.sheets():
        def gen(ws=ws):
            for i in range(ws.nrows):
                out = []
                for c in ws.row(i):
                    if c.ctype == xlrd.XL_CELL_DATE:
                        try:
                            out.append(xlrd.xldate.xldate_as_datetime(c.value, wb.datemode))
                        except Exception:  # noqa: BLE001
                            out.append(c.value)
                    elif c.ctype in (xlrd.XL_CELL_EMPTY, xlrd.XL_CELL_BLANK):
                        out.append(None)
                    else:
                        out.append(c.value)
                yield tuple(out)
        yield ws.name, gen()


def sniff_kind(blob: bytes, name: str) -> str | None:
    """'xlsx' | 'xls' by content, not by extension: some '.xls' are XLSX."""
    if blob[:2] == b"PK":
        return "xlsx"
    if blob[:8] == b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1":
        return "xls"
    return None


#: A trailing summary row ("סה"כ") is the publisher's arithmetic, not a contract.
_TOTAL_WORDS = ("סה\"כ", "סהכ", "סה״כ", "total", "סך הכל", "סך הכול")


def _is_total_row(fields: dict) -> bool:
    """A summary line: some text cell opens with "סה"כ" and the row names no
    supplier and no order — a real engagement (or payee) always has one."""
    if (fields.get("supplier_name") or fields.get("order_number") or fields.get("supplier_code")
            or fields.get("payee_code")):
        return False
    return any(isinstance(v, str) and v.strip().casefold().startswith(_TOTAL_WORDS)
               for v in fields.values())


def parse_workbook(blob: bytes, name: str, *, payments: bool = False
                   ) -> tuple[str | None, list[SheetResult]]:
    """Every sheet of one file, with its header found and its rows mapped.

    Returns (kind, sheets). A sheet with no report header is returned with
    ``header=None`` and no rows, so the caller can report it. With
    ``payments``, a sheet that is not an engagement report is tried as a
    payments report (see PAYMENT_PUBLISHERS for when the caller allows it).
    """
    kind = sniff_kind(blob, name)
    if kind is None:
        return None, []
    it = _iter_xlsx(blob) if kind == "xlsx" else _iter_xls(blob)
    out: list[SheetResult] = []
    for sheet_name, rows_iter in it:
        head: list[list[Any]] = []
        rest_start = 0
        all_rows: list[tuple] = []
        for r in rows_iter:
            all_rows.append(r)
        head = [list(r) for r in all_rows[:25]]
        hm = find_header(head)
        report_type, kinds = "engagements", FIELD_KIND
        if hm is None and payments:
            hm = find_payment_header(head)
            if hm is not None:
                report_type, kinds = "payments", PAYMENT_KIND
        res = SheetResult(name=str(sheet_name), total_rows=len(all_rows), header=hm, rows=[],
                          report_type=report_type)
        if hm is None:
            out.append(res)
            continue
        rest_start = hm.row  # header row is 1-based ⇒ data starts at this 0-based index
        for idx in range(rest_start, len(all_rows)):
            r = all_rows[idx]
            if r is None or all(c is None or str(c).strip() == "" for c in r):
                res.skipped_blank += 1
                continue
            fields: dict[str, Any] = {}
            for ci, key in hm.fields.items():
                fields[key] = coerce(key, r[ci] if ci < len(r) else None, kinds)
            extra: dict[str, Any] = {}
            for ci, h in hm.extra.items():
                v = json_value(r[ci]) if ci < len(r) else None
                if v is not None:
                    extra[h] = v
            # Cells under a blank header (inside the table or past its last
            # column) are kept too, by their column number.
            for ci in range(len(r)):
                if ci in hm.fields or ci in hm.extra:
                    continue
                v = json_value(r[ci])
                if v is not None:
                    extra[f"עמודה {ci + 1}"] = v
            if not any(v is not None for v in fields.values()):
                res.skipped_blank += 1
                continue
            if _is_total_row(fields):
                res.skipped_blank += 1
                continue
            if report_type == "payments" and not (fields.get("payee_name") or fields.get("payee_code")):
                res.skipped_blank += 1
                continue
            res.rows.append((idx + 1, fields, extra))
        out.append(res)
    return kind, out
