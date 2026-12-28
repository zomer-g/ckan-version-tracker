"""Police answers to FOI requests, 2010 to March 2021 -> ``model.COLUMNS``.

The files are pivot tables exported to Excel and published on מידע לעם
(odata.org.il). They do not change, so this runs by hand
(``scripts/crime_series_import.py``), not on a schedule. Everything here is pure:
rows of cells in, dictionaries out.

Three things the files force on a reader:

* **Totals sit among the data.** The file's grand total is taken out and kept as
  a check. A place's own total row stays, as ``offence_group = ""``: a case can be
  in several groups, so a total is never the sum of the groups.
* **The 2010-2013 file for א-ב was exported with its groups folded**, except for
  its first place. Those places have totals and no groups: a missing number, not
  a zero (``series.load`` tells the two apart).
* **Two answers can overlap.** Each source says which columns it contributes; the
  rest are read as a check only.
"""
from __future__ import annotations

import calendar
import datetime as dt
import re
from dataclasses import dataclass, field

BASE = "https://www.odata.org.il/dataset/{pkg}/resource/{rid}"
TOTAL = {"Total", 'סה"כ', "סהכ"}
UNKNOWN_PLACE = {"", "-"}
# Every group name the files use. Anything else with no place beside it is the
# footer some exports carry (the pivot's own settings).
GROUPS = {"-", "סעיפי הגדרה", "עבירות בטחון", "עבירות כלכליות", "עבירות כלפי המוסר",
          "עבירות כלפי הרכוש", "עבירות מין", "עבירות מנהליות", "עבירות מרמה", "עבירות נגד אדם",
          "עבירות נגד גוף", "עבירות סדר ציבורי", "עבירות רשוי", "עבירות תנועה", "שאר עבירות",
          "שגיאת הזנה", "לא ידוע"}

CASES = "cases_settlement"                  # a year, or the span one answer covers
MONTHLY = "cases_settlement_month"
BURGLARY = "burglary_home_settlement"
BURGLARY_STATION = "burglary_station"
HOME = "התפרצות לבית דירה"
# The burglary files were made on 23.5.2019, so their 2019 is under five months (5,441 home
# burglaries against 15,131 the year before) and not a year to compare with.
BURGLARY_CUT = "2019-05-23"


@dataclass(frozen=True)
class Source:
    rid: str
    pkg: str
    kind: str                 # years | months | span | march2021 | burglary_*
    title: str
    sheet: str | None = None
    span: tuple[str, str] | None = None
    expected: dict = field(default_factory=dict)   # period -> the published grand total

    @property
    def url(self) -> str:
        return BASE.format(pkg=self.pkg, rid=self.rid)


_L = "c9c80d1f-3ebe-47d5-a4ed-364fed99efc2"
_B = "e3c77c2a-4d37-4ec7-afef-f482c4b3f2e7"
SOURCES: tuple[Source, ...] = (
    *(Source(rid, _L, "years", f"תיקים לפי יישוב 2010–2013, אותיות {letters}") for rid, letters in (
        ("94cbf476-2935-4cf8-a0b5-66af00f09c55", "א-ב"),
        ("dd1bfc9f-f549-428b-8119-83a73e5e7671", "ג-ה"),
        ("6768d4fa-6ac7-4a44-9893-e9a4d4907f7f", "ו-ח"),
        ("c90de2d7-4a07-4575-8d63-b039704edacb", "ט-כ"),
        ("14b25836-0065-4903-be56-08e5cc018876", "ל-נ"),
        ("39954a58-09f5-4851-9773-cdb8a9bd6e4c", "ס-פ"),
        ("c50b21bf-52d3-4704-b00e-9133f8cec414", "צ-ר"),
        ("422a2839-69e1-4e17-8b55-857ad5ce30e2", "ש-ת"))),
    Source("a28bf73c-8153-4777-bbdd-9a10f12b258b", "a68797c1-4310-45fd-bfe1-8be8dfaa70c7", "years",
           "תיקים לפי יישוב 2014–2019",
           expected={"2014": 353615, "2015": 339804, "2016": 328681, "2017": 329265,
                     "2018": 320713, "2019": 301142}),
    Source("e44653d4-bfc0-4933-8511-5c91af32c676", "6424ac53-c970-451f-8ba1-ea7827b9a7f7", "months",
           "תיקים לפי יישוב וחודש 2014–2019", expected={"all": 1972924}),
    Source("3db8f487-dc16-4d04-903a-223314b34e51", "1744e1a5-44dc-4b15-8662-176023ae9ec0", "span",
           "תיקים לפי יישוב, ינואר–אפריל 2020", sheet="תיקים",
           span=("2020-01-01", "2020-04-30"), expected={"all": 86844}),
    Source("21c06369-3c15-4f7e-b24c-0358fb233082", "2b23ea65-9d2d-4ede-81fa-5fdc54d18bb7", "months",
           "תיקים לפי יישוב, מאי עד 6 בספטמבר 2020",
           span=("2020-05-01", "2020-09-06"), expected={"all": 108125}),
    Source("b0bf7979-9cf8-4fbf-aa68-52f9fd911580", "0baf0fbc-b44a-400b-9464-373583643a4b", "months",
           "תיקים לפי יישוב, 7 בספטמבר 2020 עד 2 במרץ 2021",
           span=("2020-09-07", "2021-03-02"), expected={"2020": 92006, "2021": 47400}),
    Source("088b1e11-4266-4c55-94da-0ffee5992205", "19-2021", "march2021",
           "תיקים לפי יישוב, מרץ עד 19 במאי 2021 (בקרה בלבד)", expected={"all": 66920}),
    Source("5498a193-0212-4eb7-9866-0ef7b17baa97", _B, "burglary_settlement",
           "התפרצויות לבתי מגורים לפי יישוב 2011–2019", expected={"all": 176697}),
    Source("25a23fdb-34eb-4274-be75-a13837297052", _B, "burglary_station",
           "התפרצויות לפי תחנה וסוג 2011–2019", expected={"all": 243131}),
    Source("f64194fb-0428-456a-abfb-fb2e839885ad", _B, "burglary_status",
           "התפרצויות לפי תחנה ומצב התיק 2011–2019 (בקרה בלבד)", expected={"all": 243131}),
)


class BadSheet(ValueError):
    """The sheet is not the one this reader was written for."""


def cell(v) -> str:
    """A cell as text: Excel's 12.0 is "12", None is ""."""
    if v is None:
        return ""
    if isinstance(v, float) and v.is_integer():
        v = int(v)
    return str(v).strip()


def number(v: str) -> int | None:
    """"-" and "" are how the pivot prints "no cases"; anything else must be a number."""
    if v in ("", "-"):
        return None
    if not re.fullmatch(r"\d+(\.0+)?", v):
        raise BadSheet(f"not a count: {v!r}")
    return int(float(v))


def read_sheet(path: str, sheet: str | None = None) -> list[list[str]]:
    """All cells of one sheet as text, for .xls and .xlsx alike."""
    with open(path, "rb") as fh:
        legacy = fh.read(4) == b"\xd0\xcf\x11\xe0"
    if legacy:
        import xlrd
        wb = xlrd.open_workbook(path)
        sh = wb.sheet_by_name(sheet) if sheet else wb.sheet_by_index(0)
        return [[cell(v) for v in sh.row_values(i)] for i in range(sh.nrows)]
    import openpyxl
    wb = openpyxl.load_workbook(path, data_only=True)
    ws = wb[sheet] if sheet else next(w for w in wb.worksheets if w.sheet_state == "visible")
    return [[cell(v) for v in row] for row in ws.iter_rows(values_only=True)]


def _month(y: int, m: int, span: tuple[str, str] | None) -> tuple[str, str]:
    a, b = f"{y}-{m:02d}-01", f"{y}-{m:02d}-{calendar.monthrange(y, m)[1]:02d}"
    if span:                       # the answer starts or stops inside the month
        a, b = max(a, span[0]), min(b, span[1])
    return a, b


def _grain(a: str, b: str) -> str:
    x, y = dt.date.fromisoformat(a), dt.date.fromisoformat(b)
    if a.endswith("-01-01") and b.endswith("-12-31") and x.year == y.year:
        return "year"
    if x.day == 1 and (x.year, x.month) == (y.year, y.month) \
            and y.day == calendar.monthrange(y.year, y.month)[1]:
        return "month"
    return "period"


def _columns(rows: list[list[str]], src: Source) -> tuple[int, dict[int, tuple]]:
    """(first data row, {column: (key, start, end)}). key is "all", a year or "YYYY-MM"."""
    width = max(len(r) for r in rows[:4])
    if src.kind == "march2021":
        want = {"מרץ": ("2021-03-01", "2021-03-31"), "אפריל": ("2021-04-01", "2021-04-30")}
        cols = {i: (want[h][0][:7], *want[h]) for i, h in enumerate(rows[0]) if h in want}
        cols[rows[0].index('סה"כ')] = ("all", "", "")
        return 1, cols
    head = next((i for i, r in enumerate(rows[:4]) if any(re.fullmatch(r"20\d\d", c) for c in r)), None)
    if head is None:
        raise BadSheet("no year in the header")
    years = rows[head] + [""] * (width - len(rows[head]))
    cols: dict[int, tuple] = {}
    if src.kind != "months":
        for i, h in enumerate(years):
            if h in TOTAL:
                cols[i] = ("all", "", "")
            elif re.fullmatch(r"20\d\d", h):
                end = min(f"{h}-12-31", BURGLARY_CUT) if src.kind.startswith("burglary") else f"{h}-12-31"
                cols[i] = (h, *(src.span or (f"{h}-01-01", end)))
        return head + 1, cols
    months, year = rows[head + 1] + [""] * width, None
    for i, h in enumerate(years):
        if h in TOTAL:
            cols[i] = ("all", "", "")
            continue
        if re.fullmatch(r"20\d\d", h):
            year = int(h)
        if year is None:
            continue
        if months[i] in TOTAL:
            a, b = f"{year}-01-01", f"{year}-12-31"
            if src.span:
                a, b = max(a, src.span[0]), min(b, src.span[1])
            cols[i] = (str(year), a, b)
        elif re.fullmatch(r"\d{1,2}", months[i]):
            m = int(months[i])
            cols[i] = (f"{year}-{m:02d}", *_month(year, m, src.span))
    return head + 2, cols


def _row(series, place, group, a, b, n, src, **extra) -> dict:
    return {"series": series, "unit": "case", "offence_group": group, "offence_type": "",
            "area_level": "settlement", "area_code": "", "area_vintage": "", "place_raw": place,
            "period_start": a, "period_end": b, "grain": _grain(a, b), "count": n,
            "masked": False, "source_id": f"odata:{src.rid}", **extra}


def parse(rows: list[list[str]], src: Source) -> dict:
    """{"rows": [COLUMNS dicts], "totals": {key: the file's own grand total}}."""
    rows = [r for r in rows if any(r)]                        # exports start with empty lines
    first, cols = _columns(rows, src)
    out: list[dict] = []
    totals: dict[str, int] = {}
    with_total = {r[0] for r in rows[first:] if len(r) > 1 and r[1] in TOTAL}
    for r in rows[first:]:
        r = r + [""] * (max(cols) + 1 - len(r))
        if r[0] == "" and r[1] not in GROUPS and r[1] not in TOTAL:
            continue
        if r[0] in TOTAL:                                     # the grand total of the file
            if src.kind == "burglary_settlement" and not r[1].startswith("תיקים – נפתחו"):
                continue
            if src.kind == "burglary_status" and not r[3].startswith("תיקים – נפתחו"):
                continue
            for i, (key, *_ ) in cols.items():
                n = number(r[i])
                if n is not None:
                    totals[key] = n
            continue
        if src.kind == "burglary_status":                     # read for its grand total only
            continue
        if src.kind == "burglary_settlement":
            if not r[1].startswith("תיקים – נפתחו"):
                continue
            series, place, group, extra = BURGLARY, r[0], "עבירות כלפי הרכוש", {"offence_type": HOME}
        elif src.kind == "burglary_station":
            if r[1] in TOTAL or r[2] in TOTAL:                # subtotals of a district or a region
                continue
            series, place = BURGLARY_STATION, r[2]
            group = "" if r[3] in TOTAL else "עבירות כלפי הרכוש"
            extra = {"offence_type": "" if r[3] in TOTAL else r[3],
                     "area_level": "station", "area_code": r[2]}
        else:
            series, place, extra = CASES, r[0], {}
            # A blank group beside a total row is "no group", which other files print
            # as "-". Alone, it is a place whose groups were folded: its total.
            group = "" if r[1] in TOTAL or (r[1] == "" and r[0] not in with_total) else r[1] or "-"
            if group and group not in GROUPS:
                raise BadSheet(f"unknown offence group {group!r}")
            # "-" is a published group ("no group"), and a place of its own ("no place").
        for i, (key, a, b) in cols.items():
            n = number(r[i])
            if n is None or key == "all":
                continue
            monthly = len(key) == 7
            if monthly and src.kind != "months" and src.kind != "march2021":
                raise BadSheet("month in a yearly file")
            out.append(_row(MONTHLY if monthly else series, place, group, a, b, n, src, **extra))
    if not totals and src.kind == "months":                   # one answer has no grand-total row
        for x in out:
            if x["offence_group"] == "" and x["series"] == CASES:
                y = x["period_start"][:4]
                totals[y] = totals.get(y, 0) + x["count"]
        totals["_from_places"] = 1
    return {"rows": out, "totals": totals}


def contributes(row: dict, src: Source) -> bool:
    """Does this row belong in the series, or was it read for a check only?

    2014-2019 yearly totals come from the yearly file (the monthly one is 296 cases
    short), and 2021 comes from the police files."""
    if src.kind in ("march2021", "burglary_status"):
        return False
    if row["period_start"] >= "2021":
        return False
    return not (src.rid.startswith("e44653d4") and row["series"] == CASES)


# ── places ───────────────────────────────────────────────────────────────────
_REGIONAL = re.compile(r'^\s*(מועצה אזורית|מ\.\s?א\.?|מ"א)\s')


def place_of(name: str, codes: tuple[int | None, int | None] | None) -> tuple[str, str]:
    """(area_level, area_code) from the site's two resolvers.

    A regional council is asked for as an authority first: several carry the name
    of one settlement (מגידו, גזר, אשכול), and the settlement resolver, which drops
    the words "מועצה אזורית", would hand all of the council's cases to it."""
    settlement, authority = codes or (None, None)
    if name.strip() in UNKNOWN_PLACE:
        return "settlement", ""
    if _REGIONAL.match(name):
        return "authority", str(authority) if authority is not None else ""
    if settlement is not None:
        return "settlement", str(settlement)
    if authority is not None:
        return "authority", str(authority)
    return "settlement", ""


def apply_places(rows: list[dict], codes: dict[str, tuple]) -> None:
    for r in rows:
        if r["area_level"] == "settlement":
            r["area_level"], r["area_code"] = place_of(r["place_raw"], codes.get(r["place_raw"]))


def coverage(rows: list[dict]) -> dict:
    """Measured match of place names, on the total rows only (one per place and period)."""
    tot = [r for r in rows if r["offence_group"] == "" or r["series"] == BURGLARY]
    named = [r for r in tot if r["place_raw"] not in UNKNOWN_PLACE]
    ok = [r for r in named if r["area_code"]]
    miss: dict[str, int] = {}
    for r in named:
        if not r["area_code"]:
            miss[r["place_raw"]] = miss.get(r["place_raw"], 0) + r["count"]
    s = lambda xs: sum(x["count"] for x in xs)  # noqa: E731
    return {"rows": len(tot), "rows_resolved": len(ok), "cases": s(tot), "cases_resolved": s(ok),
            "cases_without_place": s(tot) - s(named),
            "names": len({r["place_raw"] for r in named}),
            "names_resolved": len({r["place_raw"] for r in ok}),
            "unresolved": dict(sorted(miss.items(), key=lambda kv: -kv[1]))}
