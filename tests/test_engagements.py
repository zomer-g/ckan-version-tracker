"""דוחות התקשרויות — header mapping, value parsing, provenance and the filter.

The layouts below are copied from real files in the dataset's version 11
(2026-11-24), cut to a few columns each.
"""
import io
from datetime import date, datetime
from decimal import Decimal

import openpyxl
import pytest

from app.services import engagements as eng
from app.services import engagements_parse as ep


# ── the synonym table ────────────────────────────────────────────────────────

def test_no_header_is_a_synonym_of_two_fields():
    seen = {}
    for key, spellings in ep.SYNONYMS.items():
        assert key in ep.FIELD_KIND, f"synonym for unknown field {key}"
        for s in spellings:
            n = ep.norm_header(s)
            assert seen.get(n, key) == key, f"{s!r} maps to {seen[n]} and {key}"
            seen[n] = key


def test_every_field_has_at_least_one_header():
    assert set(ep.SYNONYMS) == set(ep.FIELD_KEYS)


def test_header_matching_ignores_quote_style_spacing_and_colons():
    assert ep.field_for('מספר ח״פ') == "supplier_id"
    assert ep.field_for('מספר  ח"פ :') == "supplier_id"
    assert ep.field_for("ביצוע חשבוניות  מצטבר כולל מע\"מ והצמדות") == "invoiced_total"
    assert ep.field_for("מס' פנייה במנו\"ף/ מנור\"") == "tender_ref"
    assert ep.field_for("סתם כותרת") is None


def test_a_bare_supplier_header_is_the_code_not_the_name():
    """The 2026 layout has "ספק" (code) and "שם ספק" (name) side by side; read
    "ספק" as the name and the real name lands in extra."""
    hm = ep.map_header_row(["מספר הזמנה", "ספק", "שם ספק", "ערך הזמנה כולל מע\"מ", "מטרת התקשרות",
                            "תקנה תקציבית"], 1)
    assert hm.fields[1] == "supplier_code"
    assert hm.fields[2] == "supplier_name"


def test_the_exemption_text_wins_over_its_code_column():
    """2026 layout: "סיבת פטור" = "0", "סיבת פטור ממכרז תיאור" = the regulation."""
    hm = ep.map_header_row(["שם ספק", "סיבת פטור", "סיבת פטור ממכרז תיאור"], 1)
    assert hm.fields == {0: "supplier_name", 2: "exemption_reason"}
    assert hm.extra == {1: "סיבת פטור"}
    assert hm.original["exemption_reason"] == "סיבת פטור ממכרז תיאור"


def test_repeated_currency_is_the_invoice_currency():
    hm = ep.map_header_row(["מטבע", "ערך ההזמנה", "מטבע"], 1)
    assert hm.fields == {0: "currency", 1: "order_value", 2: "invoice_currency"}


def test_repeated_unmapped_headers_do_not_overwrite_each_other():
    """SAP clips headers to ten characters: two columns arrive as "סכום אופצי"."""
    hm = ep.map_header_row(["שם הספק", "סכום אופצי", "סכום אופצי"], 1)
    assert sorted(hm.extra.values()) == ["סכום אופצי", "סכום אופצי (2)"]


def test_a_second_column_for_a_taken_field_is_kept_as_extra():
    hm = ep.map_header_row(["תיאור", "תאור של ארגון רכש", "שם הספק"], 1)
    assert hm.fields[0] == "purchasing_org"
    assert hm.extra[1] == "תאור של ארגון רכש"
    assert hm.duplicates == ["תאור של ארגון רכש"]


def test_a_title_block_or_summary_sheet_is_not_a_header():
    assert ep.find_header([["דוח התקשרויות רבעון 3 2022"], ["סיבת הפטור", "ערך הזמנה כולל מע\"מ"]]) is None


def test_the_header_is_found_below_a_title_block():
    rows = [["רשימת הזמנות מידע מרוכז"], [], [],
            ["תאריך הזמנה", "מספר הזמנה", "שם ספק", "מספר מוטב ספק", "שם מזמין", "שם קמפיין",
             "סכום כולל מע\"מ"]]
    hm = ep.find_header(rows)
    assert hm and hm.row == 4
    assert set(hm.fields.values()) >= {"order_date", "order_number", "supplier_name", "order_value"}


# ── values ───────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("raw,expected", [
    (datetime(2024, 7, 3), date(2024, 7, 3)),
    (45270, date(2023, 12, 10)),
    ("45270", date(2023, 12, 10)),
    ("2024-01-31", date(2024, 1, 31)),
    ("31/01/2024", date(2024, 1, 31)),
    ("3.7.24", date(2024, 7, 3)),
    ("", None), ("לא ידוע", None), (12, None),
    (datetime(1899, 12, 31), None),
])
def test_to_date(raw, expected):
    assert ep.to_date(raw) == expected


@pytest.mark.parametrize("raw,expected", [
    (3167000.0, Decimal("3167000.0")),
    ("         0.00", Decimal("0.00")),
    ("1,234.50", Decimal("1234.50")),
    ("₪ 500", Decimal("500")),
    ("120-", Decimal("-120")),
    ("#N/A", None), ("", None), ("abc", None), (True, None),
])
def test_to_num(raw, expected):
    assert ep.to_num(raw) == expected


def test_identifiers_lose_the_float_artifact():
    assert ep.coerce("supplier_id", 514804830.0) == "514804830"
    assert ep.coerce("supplier_id", "000070002") == "000070002"


@pytest.mark.parametrize("texts,expected", [
    (("דו\"ח התקשרויות רבעון 3 לשנת 2026",), (2026, 3)),
    (("דוח התקשרויות רבעון ראשון 2023",), (2023, 1)),
    (("התקשרויות רבעונים 3 ו-4 לשנת 2021- שירות בתי הסוהר.xlsx",), (2021, 4)),
    (("דוח התקשרויות רבעונים 3-4 שנת 2025 - המרכז הרפואי זיו.xlsx",), (2025, 4)),
    (("מספר 3 בטבלה 2020",), (2020, None)),
    (("התקשרויות שנת 2024 - שירות התעסוקה.xlsx",), (2024, None)),
    ((None, "שעמ רבעון 2 2018.xlsx"), (2018, 2)),
])
def test_report_period(texts, expected):
    assert ep.report_period(*texts) == expected


# ── a whole workbook ────────────────────────────────────────────────────────

def _xlsx(sheets: dict[str, list[list]]) -> bytes:
    wb = openpyxl.Workbook()
    wb.remove(wb.active)
    for name, rows in sheets.items():
        ws = wb.create_sheet(name)
        for r in rows:
            ws.append(r)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


HEADER_2019 = ["הזמנה רגישה", "שם חברה", "תאור של ארגון רכש", "שם אתר", "תקנה תקציבית",
               "תיאור תקנה תקציבית", "הזמנת רכש", "מטרת התקשרות", "תאריך יצירת ההזמנה",
               "סיום תקופת תוקף", "קוד ספק", "שם הספק", "מספר ח\"פ", "ערך ההזמנה כולל מע\"מ", "מטבע",
               "אופן רכישה מקור", "סיבת פטור", "עמודה פרטית"]
ROW_2019 = ["לא", "הנהלת בתי הדין הרבניים", "בתי דין רבניים", "בתי דין רבניים", "22030112",
            "הוצאות תפעול", "4501005598", "דמי ניהול בי\"ד צפת", datetime(2015, 1, 14),
            datetime(2015, 12, 31), "40243011", "ב.ש. צפת אחזקות בע\"מ", "513423640", 82197.69,
            "ILS", "פטור ממכרז", "תקנה 3ג - מימוש זכות ברירה", "ערך פרטי", None, "תא בלי כותרת"]


def test_parse_workbook_maps_keeps_extras_and_row_numbers():
    blob = _xlsx({
        "סיכום": [["סיבת הפטור", "ערך הזמנה כולל מע\"מ"], ["תקנה 3(1)", 100]],
        "גיליון1": [["דוח התקשרויות"], HEADER_2019, ROW_2019, [None] * 5,
                    ["סה\"כ", None, None, None, None, None, None, None, None, None, None, None, None, 999]],
    })
    kind, sheets = ep.parse_workbook(blob, "x.xlsx")
    assert kind == "xlsx"
    summary, data = sheets
    assert summary.header is None and summary.rows == []
    assert data.header.row == 2
    assert len(data.rows) == 1, "blank and total rows are skipped"
    row_no, f, extra = data.rows[0]
    assert row_no == 3
    assert f["supplier_name"] == "ב.ש. צפת אחזקות בע\"מ"
    assert f["supplier_id"] == "513423640"
    assert f["order_value"] == Decimal("82197.69")
    assert f["order_date"] == date(2015, 1, 14)
    assert f["exemption_reason"] == "תקנה 3ג - מימוש זכות ברירה"
    assert extra == {"עמודה פרטית": "ערך פרטי", "עמודה 20": "תא בלי כותרת"}
    assert data.header.original["supplier_id"] == "מספר ח\"פ"


def test_a_file_that_is_not_a_workbook_is_reported_not_raised():
    kind, sheets, err = eng.parse_member(b"<html>not excel</html>", "x.xlsx")
    assert kind is None and sheets == [] and err is None
    rep = eng.file_report(kind, sheets)
    assert rep["status"] == "not_excel"


def test_file_report_lists_unmapped_headers_and_status():
    blob = _xlsx({"Sheet1": [HEADER_2019, ROW_2019]})
    kind, sheets = ep.parse_workbook(blob, "x.xlsx")
    rep = eng.file_report(kind, sheets)
    assert rep["status"] == "loaded" and rep["rows"] == 1
    assert rep["unmapped"] == ["עמודה פרטית"]
    assert rep["header_map"]["order_value"] == "ערך ההזמנה כולל מע\"מ"
    assert rep["sheets"][0]["header_row"] == 1


# ── the item list and provenance ────────────────────────────────────────────

ITEMS_CSV = (
    "Data.Office,Data.Info,Data.Topic,Data.Date,Data.Des.DescriptionHtmlString,"
    "Data.Des.Description_text,Data.Des.DescriptionBlankTextString,Description,UrlName,"
    "Data.Title,attachment_filename,attachment_url\n"
    '18,1,8,2026-11-21T22:00:00Z,,"דו""ח התקשרויות רבעון 1 שנת 2026",,,galilrep1,,'
    "דו_ח התקשרויות רבעון 1 שנת 2026.XLSX,"
    "https://www.gov.il/BlobFolder/dynamiccollectorresultitem/galilrep1/he/"
    "repository-of-answers_galilee-medical-center_galilrep1.XLSX\n"
    '24,1,8,2026-11-18T22:00:00Z,,רבעונים,,,ziv_2_3_2026,,'
    '"א.xlsx; ב.xlsx",'
    '"https://www.gov.il/x/repository-of-answers_ziv-medical-center_ziv_2_3_2026.xlsx; '
    'https://www.gov.il/x/repository-of-answers_ziv-medical-center_ziv_2_3_2026_1.xlsx"\n'
)


def test_item_index_pairs_each_attachment_with_its_url():
    idx = eng.item_index(ITEMS_CSV)
    g = idx["דו_ח התקשרויות רבעון 1 שנת 2026.XLSX"]
    assert g["item_url_name"] == "galilrep1"
    assert g["office_slug"] == "galilee-medical-center"
    assert g["item_date"] == date(2026, 11, 21)
    assert idx["ב.xlsx"]["attachment_url"].endswith("ziv_2_3_2026_1.xlsx")
    assert idx["א.xlsx"]["office_slug"] == "ziv-medical-center"


def test_publisher_prefers_the_file_name_then_the_rows():
    assert eng.publisher_of("דוח התקשרויות רבעון 3 שנת 2026 - משרד החקלאות.xlsx", []) == "משרד החקלאות"
    rows = [{"purchasing_org": "נתיב"}, {"purchasing_org": "נתיב"}, {"purchasing_org": "אחר"}]
    assert eng.publisher_of("שעמ רבעון 2 2018.xlsx", rows) == "נתיב"
    assert eng.publisher_of("x.xlsx", [{"company_name": "רוה\"מ"}]) == "רוה\"מ"


def test_row_record_matches_the_column_list():
    prov = {"file_sha256": "a" * 64, "dataset_id": None, "version_id": None, "version_number": 11,
            "file_name": "f.xlsx", "publisher": "פ", "office_slug": "s", "report_year": 2026,
            "report_quarter": 3, "item_url_name": "u", "attachment_url": "https://x"}
    rec = eng._row_record({"supplier_name": "ספק"}, prov=prov, sheet="Sheet1", row_no=7,
                          extra={"x": 1})
    assert len(rec) == len(eng.ROW_COLUMNS)
    cols = dict(zip(eng.ROW_COLUMNS, rec))
    assert cols["source_row"] == 7 and cols["sheet"] == "Sheet1"
    assert cols["supplier_name"] == "ספק"
    assert cols["extra"] == '{"x": 1}'


def test_search_uses_the_indexed_expression():
    where, _ = eng.build_where({"q": "ניקיון", "history": True})
    assert where == f"({eng.SEARCH_EXPR}) ILIKE $1"


# ── latest report and history ───────────────────────────────────────────────

def test_latest_is_the_default_and_history_or_a_named_file_lifts_it():
    assert eng.build_where({})[0] == "is_latest"
    assert eng.build_where({"history": True})[0] == "TRUE"
    assert "is_latest" not in eng.build_where({"file": "a" * 64})[0]
    where, args = eng.build_where({"key": "office|4501|0203"})
    assert where == "engagement_key = $1" and args == ["office|4501|0203"]


def test_engagement_key_is_office_order_and_budget_line():
    prov = {"office_slug": "ministry-of-finance", "publisher": "נציגות"}
    k1 = eng.engagement_key(prov, {"order_number": "004501537644", "budget_item": "05-51-08-27"})
    assert k1 == "ministry-of-finance|4501537644|05-51-08-27"
    # The same order on another budget line is another engagement line.
    assert eng.engagement_key(prov, {"order_number": "4501537644", "budget_item": "37-03-16-24"}) != k1
    assert eng.engagement_key({"office_slug": None, "publisher": "פ"}, {"order_number": "1"}) == "פ|1|"
    assert eng.engagement_key(prov, {"order_number": None}) is None


def test_latest_sql_ranks_files_not_rows_and_counts_reports():
    sql = eng.LATEST_SQL
    assert "GROUP BY engagement_key, file_sha256" in sql
    assert "ORDER BY y DESC NULLS LAST, q DESC NULLS LAST" in sql
    assert "count(*) OVER (PARTITION BY engagement_key)" in sql
    assert "IS DISTINCT FROM" in sql, "only rows whose flag changes are rewritten"


# ── payments to lawyers ─────────────────────────────────────────────────────

PAY_SHEET = [["הסנגוריה הציבורית - דוח תשלום לעורכי דין ברבעון השלישי לשנת 2026"],
             ["מס\"ד", "חשבון", "שם חשבון", "תקנה", "תשלום בש\"ח"],
             [1, "40000243", "אוניברסיטת תל-אביב", "08-51-04-03", 7468.82],
             [2, "40006299", "מקלר חיים", "08-51-04-03", 37565.64],
             ["סה\"כ", None, None, None, 45034.46]]


def test_payments_are_read_only_when_the_caller_allows_them():
    blob = _xlsx({"רבעון 3": PAY_SHEET})
    _, sheets = ep.parse_workbook(blob, "x.xlsx")
    assert sheets[0].header is None, "not an engagement report"
    _, sheets = ep.parse_workbook(blob, "x.xlsx", payments=True)
    s = sheets[0]
    assert s.report_type == "payments" and s.header.row == 2
    assert [r[0] for r in s.rows] == [3, 4], "the total line is not a payment"
    assert s.rows[1][1] == {"seq": "2", "payee_code": "40006299", "payee_name": "מקלר חיים",
                            "budget_item": "08-51-04-03", "amount": Decimal("37565.64")}


@pytest.mark.parametrize("header", [
    ["מספר ספק", "שם ספק", "תקנה", "סכום"],
    ["מספר ספק", "ספק", "תקנה", "סכום"],
    ["מס\"ד", "שם חשבון", "חשבון", "סה\"כ בש\"ח", "תקנה"],
    ["מס\"ד", "חשבון", "שם חשבון", "סכום בש\"ח", "פריט התחייבות"],
    ["מספר ספק", "שם ספק", "תקנה", "סה\"כ התשלומים"],
])
def test_every_payment_layout_seen_in_the_dataset(header):
    hm = ep.find_payment_header([header])
    assert hm is not None and {"payee_name", "amount"} <= set(hm.fields.values())


def test_a_payments_header_without_an_amount_is_not_a_report():
    assert ep.find_payment_header([["מספר ספק", "שם ספק", "תקנה"]]) is None


def test_payment_units_are_recognised_by_name():
    assert ep.PAYMENT_PUBLISHERS.search("תשלומי הסיוע המשפטי ברבעון הרביעי 2020.xlsx")
    assert ep.PAYMENT_PUBLISHERS.search("סניגוריה ציבורית - תשלום בפועל")
    assert not ep.PAYMENT_PUBLISHERS.search("דוח התקשרויות רבעון 3 - משרד החקלאות.xlsx")
    assert eng.publisher_of("הסיוע המשפטי - דוח התקשרויות ברבעון 1 לשנת 2026.xlsx", [],
                            payments=True) == "הסיוע המשפטי"
    assert eng.publisher_of("תשלומי הסנגוריה הציבורית ברבעון הרביעי 2020.xlsx", [],
                            payments=True) == "הסנגוריה הציבורית"


def test_publisher_from_a_name_that_leads_with_the_office():
    assert eng.publisher_of("מינהל המחקר החקלאי - דוח התקשרויות רבעון 2 לשנת 2023.xlsx", []) \
        == "מינהל המחקר החקלאי"
    assert eng.publisher_of("התקשרויות רבעון 4 לשנת 2022- הרשות הממשלתית למים וביוב.xlsx", []) \
        == "הרשות הממשלתית למים וביוב"


def test_build_payment_where():
    where, args = eng.build_payment_where({"q": "מקלר", "publisher": "סנגוריה", "year_from": 2024})
    assert where.count("$") == 3 and args[0] == "%מקלר%"
    assert "coalesce(\"supplier_name\", '')" in eng.SEARCH_EXPR


def test_version_files_finds_the_csv_and_zip_parts():
    m = {"_hashes": {"scraper": "x"},
         "_zip_parts": ["r2:datasets/d/v1/a_part-1.zip"],
         "_resource_ids": [],
         "נתוני הסורק": "r2:datasets/d/v11/b_file.csv"}
    assert eng._version_files(m) == ("r2:datasets/d/v11/b_file.csv", ["r2:datasets/d/v1/a_part-1.zip"])


# ── the filter ──────────────────────────────────────────────────────────────

def test_build_where_binds_every_value_and_never_interpolates():
    where, args = eng.build_where({
        "q": 'ייעוץ "משרד עורכי דין"', "publisher": "החקלאות", "supplier_id": "513423640",
        "year_from": 2024, "min_value": 1000, "exempt": True, "date_from": "2024-01-01",
    })
    assert "עורכי" not in where and "החקלאות" not in where
    assert args[0] == "%ייעוץ%" and args[1] == "%משרד עורכי דין%"
    # the publisher condition binds one value three times
    assert where.count("$4") == 3 and args[3] == "%החקלאות%"
    assert date(2024, 1, 1) in args and Decimal("1000") in args


def test_like_escapes_wildcards():
    where, args = eng.build_where({"supplier": "100%_x"})
    assert args == ["%100\\%\\_x%"]


def test_query_terms():
    assert eng.query_terms('a "שני מילים" ג׳ ספק') == ["שני מילים", "ג׳", "ספק"]
    assert eng.query_terms(None) == []


# ── the load, end to end, against a fake pool and fake storage ──────────────
import asyncio
import re as _re
import types
import uuid
import zipfile


class _FakeConn:
    def __init__(self, log):
        self.log = log

    def _check(self, sql, args):
        nums = [int(n) for n in _re.findall(r"\$(\d+)", sql)]
        assert (max(nums) if nums else 0) == len(args), (sql[:80], len(args))
        self.log.append((sql, args))

    async def execute(self, sql, *args):
        self._check(sql, args)

    async def fetch(self, sql, *args):
        self._check(sql, args)
        return []

    async def fetchval(self, sql, *args):
        self._check(sql, args)
        return True if "advisory_lock" in sql else None

    async def copy_records_to_table(self, table, *, records, columns, schema_name):
        assert all(len(r) == len(columns) for r in records)
        self.log.append(("COPY", table, records))

    def transaction(self):
        class T:
            async def __aenter__(s):
                return s

            async def __aexit__(s, *a):
                return False
        return T()


class _Acq:
    def __init__(self, conn):
        self.conn = conn

    def __await__(self):
        async def get():
            return self.conn
        return get().__await__()

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *a):
        return False


class _FakePool:
    def __init__(self):
        self.log = []
        self.conn = _FakeConn(self.log)

    def acquire(self, **kw):
        return _Acq(self.conn)

    async def release(self, conn):
        pass


def test_load_end_to_end(monkeypatch, tmp_path):
    from app.services import storage_client as sc

    good = _xlsx({"Sheet1": [HEADER_2019, ROW_2019, ROW_2019]})
    bad = _xlsx({"Sheet1": [["מס\"ד", "חשבון", "שם חשבון", "תקנה", "תשלום בש\"ח"], [1, "4", "x", "08", 5]]})
    zpath = tmp_path / "part.zip"
    with zipfile.ZipFile(zpath, "w") as z:
        z.writestr("מאגר התשובות/attachments/א.xlsx", good)
        z.writestr("מאגר התשובות/attachments/ב.xlsx", bad)
        z.writestr("מאגר התשובות/attachments/מסמך.pdf", b"%PDF")
        z.writestr("מאגר התשובות/attachments/תשלומי הסיוע המשפטי 2020.xlsx",
                   _xlsx({"רבעון 3": PAY_SHEET}))
    csv_text = ITEMS_CSV.encode("utf-8")

    pool = _FakePool()
    monkeypatch.setattr(eng.append_store, "get_pool", lambda: asyncio.sleep(0, pool))
    monkeypatch.setattr(sc.storage_client, "is_configured", lambda: True)

    async def get_bytes(v):
        return csv_text

    async def download(v, dest):
        with open(dest, "wb") as f, open(zpath, "rb") as src:
            f.write(src.read())
        return True
    monkeypatch.setattr(sc.storage_client, "get_object_bytes", get_bytes)
    monkeypatch.setattr(sc.storage_client, "download_to_file", download)

    version = types.SimpleNamespace(
        id=uuid.uuid4(), version_number=11,
        resource_mappings={"_zip_parts": ["r2:datasets/d/v1/p.zip"], "נתוני הסורק": "r2:datasets/d/v11/f.csv"})

    async def latest(db):
        return version
    monkeypatch.setattr(eng, "_latest_version", latest)

    out = asyncio.run(eng.load(None))
    assert out["ok"] and out["parsed"] == 3 and out["rows"] == 4, out
    assert out["not_excel_members"] == 1
    copies = [e for e in pool.log if e[0] == "COPY"]
    assert [(c[1], len(c[2])) for c in copies] == [("over_engagements", 2), ("over_lawyer_payments", 2)]
    pay = dict(zip(eng.PAYMENT_COLUMNS, copies[1][2][0]))
    assert pay["payee_name"] == "אוניברסיטת תל-אביב" and pay["publisher"] == "הסיוע המשפטי"
    rec = dict(zip(eng.ROW_COLUMNS, copies[0][2][0]))
    assert rec["source_row"] == 2 and rec["version_number"] == 11
    assert rec["file_name"] == "א.xlsx"
    stmts = [e for e in pool.log if e[0] != "COPY"]
    upserts = [a for s, a in stmts if "INSERT INTO" in s]
    statuses = {a[1]: (a[18], a[25]) for a in upserts}
    assert statuses == {"א.xlsx": ("loaded", "engagements"), "ב.xlsx": ("no_header", None),
                        "תשלומי הסיוע המשפטי 2020.xlsx": ("loaded", "payments")}
    latest = [a for s, a in stmts if s == eng.LATEST_SQL]
    assert latest and rec["engagement_key"] in latest[0][0]
    assert any("COMMENT ON TABLE" in s for s, _ in stmts)
    assert any("pg_advisory_unlock" in s for s, _ in stmts)
