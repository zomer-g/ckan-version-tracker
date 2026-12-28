"""Import of the "after the case" replies (stage 3) into one long Parquet.

    python -m app.services.crime.outcomes_import --src DIR [--download]

DIR holds the publisher's files exactly as published, named <resource_id>.<ext>;
``--download`` fetches the missing ones. Their SHA-256 is pinned in SOURCES, so a
file that was replaced at the source stops the import instead of changing the
numbers quietly. The output is ``data/crime_outcomes.parquet`` in the shape of
``model.COLUMNS``, and ``data/crime_outcomes.json`` with the checks that passed.

What a row means here:

* ``series`` is "<topic>.<measure>"; the topics and measures are described in
  ``outcomes.TOPICS``.
* Empty ``offence_group`` and ``offence_type`` mean "all offences". That number
  is the one the source gives, never a sum: an arrest with offences from two
  groups is counted in both. Rows with a type and no group come from replies
  that name the law section only.
* Totals over several years, and totals that only repeat a finer row, are used
  as checks and not written.
* A year that the reply covers only in part keeps grain "year" and says so in
  ``period_end``.

Left out on purpose: breakdowns by religion or origin, and every case number.
"""
from __future__ import annotations

import argparse
import calendar
import collections
import hashlib
import json
import os
import time

from app.services import settlement_index as si
from app.services.crime import model

_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
PARQUET = os.path.join(_ROOT, "data", "crime_outcomes.parquet")
MANIFEST = os.path.join(_ROOT, "data", "crime_outcomes.json")

ODATA = "https://www.odata.org.il/dataset"

# key -> (dataset, resource, ext, sha256)
SOURCES = {
    "arrests_2011": ("arrests-2011-2017", "989504d9-cde9-4b32-9c49-0c6ad20ce669", "xls",
                     "bf389c26b7bf9d653ed7789d9a8115574be590b91a869a15430e4e62fdcc0c27"),
    "arrests_2013": ("72986562-7b22-4b0e-8fba-6d623d147dd1", "29d9d85e-c43a-4437-a680-cc09c09ce5d8", "xlsx",
                     "213dc7de2df9514d5f41298a39fe754292d5de8ed7dd8d6b497b3c1be996139c"),
    "arrests_offence": ("72986562-7b22-4b0e-8fba-6d623d147dd1", "4d06d8d4-db5b-44c0-88fb-619ad04b56b4", "xlsx",
                        "9bfa2f83d03d303eb7cc718bcc85fd3fcaaf73a69104cc30158271c1a6870273"),
    "closure": ("430631ae-9932-4b9a-a6b6-fe33404c600b", "48ea77f4-bf74-4cfc-b954-c843f5991209", "xlsx",
                "bea772266f51a4403c1ab144f117ec1fb04c795d8f9baeda7752aa37fc5f130d"),
    "exposure": ("430631ae-9932-4b9a-a6b6-fe33404c600b", "1070c7d8-bdd9-449d-a789-c62e460b8b16", "xlsx",
                 "6e25b158d1a5c211a58381d706e9538f5373d39038a1ce9cef7239b48d7f89f6"),
    "indictments": ("80146728-c83a-4cb4-afc2-4ac8b3e4accd", "4b764ced-a7b3-42c8-99cb-a5c586e248dd", "xlsx",
                    "17a5267722d133cbd52b5fd3d7c2b8d35e985c6f5c178bc2ee676bf6ce7e78eb"),
    "drugs_offence": ("26179a00-3bb5-4621-a307-f1a50d7288a3", "376f7430-578e-40bb-9a4f-aa0c67c4671a", "xlsx",
                      "edcace534ffd4dfccb499bf0a89169712559d98546751a8a48527f71f0e74ba1"),
    "drugs_home_cities": ("26179a00-3bb5-4621-a307-f1a50d7288a3", "13f8a8a3-66e6-4ced-acf4-3337d4135932", "xlsx",
                          "1573a08b0455dc7ac4ed7094f580e14156c4c17ff75f2201ff0660be24305b3b"),
    "drugs_home_councils": ("26179a00-3bb5-4621-a307-f1a50d7288a3", "376f2954-6c36-42aa-b93c-caa87dab66d7", "xlsx",
                            "51f976b05ce1fee8f28cb6f264994ccb9339a2a786ec9f980106b9dbc10e73a9"),
    "calls": ("e-haim", "054551ed-70ba-4432-bbe4-5b333765ee44", "xls",
              "2e02a72b760f14e9615c3d48a0fc5e6a22871966cee00834be35863b4bfb6ce4"),
}

TOTAL = {"סה\"כ", "Total"}
# The last day a reply covers, where that is before the end of its last period.
# Arrests: the same request (701-20) states 26 July 2020. Calls: the workbook
# was created on 21 May 2017, and Q2 holds about half of an ordinary quarter.
LAST_DAY = {"arrests": "2020-07-26", "calls": "2017-05-21", "drugs": "2018-06-30"}

ARREST_MEASURES = {
    "מעצרים–סה\"כ": "total", "מעצרים-תום הליכים בלבד": "until_end_only",
    "מעצרים-עד החלטה אחרת": "other_decision_only", "מעצרים–תום הליכים והחלטה אחרת": "until_end_or_other",
    "מעצרי ימים": "days", "מעצרים עם כתב אישום": "with_indictment", "מעצרים עם הרשעה": "with_conviction",
    # the wording of the 2011-2017 reply
    "כמות מעצרים": "total", "תום הליכים בלבד": "until_end_only", "עד החלטה אחרת בלבד": "other_decision_only",
    "תום הליכים והחלטה אחרת": "until_end_or_other", "מעצר עד 24 שעות": "up_to_24h",
}
DRUG_MEASURES = {
    "תיקים – נפתחו": "opened", "חשודים": "suspects", "תיקים עם כתב אישום – סה\"כ": "with_indictment",
    "תיקים עם כתב אישום-לפי": "indictment_filed",
}
CLOSURE_MEASURES = {
    "תיקים – נפתחו סה\"כ": "opened",
    "תיקים סגורים": "closed",
    "נסגרו מחוסר ראיות": "closed_evidence",
    "נסגרו מאין עניין לציבור": "closed_interest",
    "נסגרו על\"ן": "closed_unknown",
    "נסגרו בתביעה - סה\"כ": "pros_closed",
    "נסגרו בתביעה - חוסר ראיות": "pros_closed_evidence",
    "נסגרו בתביעה - אין עניין לציבור": "pros_closed_interest",
    "נסגרו בתביעה - על\"ן": "pros_closed_unknown",
    "תיקים עם כתב אישום – סה\"כ": "indicted",
    "כתב אישום – הוגש ע\"י התביעות": "indicted_police",
    "כתב אישום - הוגש ע\"י הפרקליטות": "indicted_state",
    "כתב אישום הוגש ע\"י גורם אחר": "indicted_other",
    "תיקים עם כתב אישום-לפי תאריך הגשה": "filed",
    "תיקים עם כ\"א שהוגשו בתביעות-לפי תאריך הגשה": "filed_police",
    "תיקים עם כ\"א שהוגשו בפרקליטות-לפי תאריך הגשה": "filed_state",
    "תיקים עם כ\"א שהוגשו ע\"י מקור אחר-לפי תאריך הגשה": "filed_other",
    "תיקים – הועברו לתביעה סה\"כ לפי תאריך העברה לתביעות": "moved",
    "עברו לתביעות – נסגרו סה\"כ": "moved_closed",
    "עברו לתביעות – נסגרו מחוסר ראיות": "moved_closed_evidence",
    "עברו לתביעות – נסגרו מאין עניין לציבור": "moved_closed_interest",
    "עברו לתביעות – הוגש כתב אישום (כולל \"נידון\")": "moved_indicted",
}


# Spellings the shared index does not know, each one place beyond doubt. Names of
# councils that have split since, or that point elsewhere ("ראה"), stay without a code.
SAME_PLACE = {
    "באקה אל ע'רביה": "באקה אל-גרביה", "בועיינה נוג'יידאת": "בועיינה-נוג'ידאת", "בוקעתא": "בוקעאתא",
    "ביענה": "בענה", "ג'יש": "ג'ש (גוש חלב)", "כיסרא סומיע": "כסרא-סמיע", "שבלי": "שבלי - אום אל-גנם",
    "סביון-גני יהודה": "סביון", "בית אריה": "בית אריה-עופרים", "כעביה-טבש-חגג": "כעביה-טבאש-חג'אג'רה",
}


class CheckFailed(ValueError):
    """The file does not add up the way it did when it was read by a person."""


class Checks(list):
    def equal(self, name: str, got: int, expected: int) -> None:
        if got != expected:
            raise CheckFailed(f"{name}: {got} != {expected}")
        self.append({"check": name, "value": got})


# ── small helpers ─────────────────────────────────────────────────────────────
def text(v) -> str:
    if v is None:
        return ""
    if isinstance(v, float) and v.is_integer():
        v = int(v)
    return " ".join(str(v).split())


def number(v) -> int | None:
    """None is a number the source hid ("$"); an empty cell or "-" is zero."""
    t = text(v)
    if t == "$":
        return None
    return 0 if t in ("", "-") else int(t)


def period(year: int, quarter: int | None = None, last_day: str = "") -> tuple[str, str, str]:
    m1, m2 = (1, 12) if quarter is None else (3 * quarter - 2, 3 * quarter)
    end = f"{year}-{m2:02d}-{calendar.monthrange(year, m2)[1]}"
    if last_day and last_day[:4] == str(year):
        end = min(end, last_day)
    return f"{year}-{m1:02d}-01", end, "year" if quarter is None else "quarter"


def measure_of(header: str, names: dict[str, str]) -> str:
    """The longest known name the header starts with."""
    hits = [k for k in names if header.startswith(k)]
    if not hits:
        raise CheckFailed(f"unknown measure: {header!r}")
    return names[max(hits, key=len)]


def unit_of(series: str) -> str:
    topic, measure = series.split(".")
    if topic.startswith("arrests") or measure.startswith("arrest_"):
        return "arrest"
    if topic == "calls":
        return "incident"
    return "suspect" if measure == "suspects" else "case"


def row(series, span, count, source, *, group="", kind="", level="country", code="", place="") -> tuple:
    return (series, unit_of(series), group, kind, level, code, "", place,
            span[0], span[1], span[2], count, count is None, f"odata:{SOURCES[source][1]}")


class Authorities:
    """Name to authority code, from the same seeds as over_authority_code()."""

    def __init__(self):
        recs = si._load_json(si.AUTH_SEED_PATH)
        rows = [(k, r["code"], s, kind, w) for r in recs for k, s, kind, w in si.aliases_for(r)]
        rows = si.dedupe_aliases(rows + si.manual_rows(si._load_json(si.AUTH_MANUAL_PATH), recs, quiet=True)
                                 + si.manual_rows(si._load_json(si.MANUAL_PATH), recs, quiet=True))
        rows += si.ktiv_swap_rows(rows)
        self.best: dict[str, tuple[int, set]] = {}
        for key, code, _s, _k, w in rows:
            top = self.best.get(key)
            if top is None or w > top[0]:
                self.best[key] = (w, {code})
            elif w == top[0]:
                top[1].add(code)

    def code(self, name: str) -> str:
        """"" when the name is unknown or fits two authorities."""
        hit = self.best.get(si.norm(SAME_PLACE.get(name, name)))
        return str(next(iter(hit[1]))) if hit and len(hit[1]) == 1 else ""


# ── one reader per reply ──────────────────────────────────────────────────────
def read_arrests_2011(g: list, ck: Checks) -> list[tuple]:
    """2011-2012 only; from 2013 the later reply is preferred. Whole country."""
    years, quarters, out = [text(x) for x in g[0]], [text(x) for x in g[1]], []
    for r in g[2:]:
        if text(r[0]) != "Total":       # the rest is by sector, not imported
            continue
        m = measure_of(text(r[1]), ARREST_MEASURES)
        by_year = collections.defaultdict(int)
        for c in range(3, len(r)):
            y, q = int(years[c]), quarters[c]
            if q != "Total":
                by_year[y] += number(r[c])
                if y in (2011, 2012):
                    out.append(row(f"arrests.{m}", period(y, int(q)), number(r[c]), "arrests_2011"))
        for c in range(3, len(r)):
            if quarters[c] == "Total":
                ck.equal(f"arrests 2011-2017 {m} {years[c]}", by_year[int(years[c])], number(r[c]))
        ck.equal(f"arrests 2011-2017 {m}", sum(by_year.values()), number(r[2]))
    return out


def read_arrests_2013(g: list, ck: Checks) -> list[tuple]:
    names = [measure_of(text(h), ARREST_MEASURES) for h in g[0][2:]]
    out, got, totals = [], collections.Counter(), {}
    for r in g[1:]:
        for m, v in zip(names, r[2:]):
            if text(r[1]) in ("", "Total"):
                totals[(m, text(r[0]))] = number(v)
                continue
            y = int(text(r[0]))
            got[(m, str(y))] += number(v)
            got[(m, "סה\"כ")] += number(v)
            out.append(row(f"arrests.{m}", period(y, int(text(r[1])), LAST_DAY["arrests"]), number(v),
                           "arrests_2013"))
    for key, v in totals.items():
        ck.equal(f"arrests 2013-2020 {key[0]} {key[1]}", got[key], v)
    return out


def read_arrests_offence(g: list, ck: Checks) -> list[tuple]:
    """2019-2020. An arrest counts in every group it has an offence in."""
    names = [measure_of(text(h), ARREST_MEASURES) for h in g[0][3:]]
    out, grand, years = [], {}, collections.Counter()
    for r in g[1:]:
        year, group, kind = (text(x) for x in r[:3])
        if year in TOTAL:
            grand = dict(zip(names, r[3:]))
            continue
        if not group or not any(number(v) for v in r[3:]):
            continue                    # empty group and all-zero lines
        whole = group in TOTAL
        for m, v in zip(names, r[3:]):
            if whole:
                years[m] += number(v)
            out.append(row(f"arrests_offence.{m}", period(int(year), None, LAST_DAY["arrests"]), number(v),
                           "arrests_offence", group="" if whole else group,
                           kind="" if whole or kind in TOTAL else kind))
    for m, v in grand.items():
        ck.equal(f"arrests by offence 2019-2020 {m}", years[m], number(v))
    return out


def read_closure(g: list, ck: Checks, topic: str) -> list[tuple]:
    years, out = [int(text(y)) for y in g[0][3:]], []
    for r in g[1:]:
        m, group = CLOSURE_MEASURES[text(r[1])], text(r[0])
        group = "" if group in TOTAL else group
        name, total, got = f"{topic} {group or 'all'} {m} 2013-2018", number(r[2]), sum(number(v) for v in r[3:])
        if m.startswith("filed") and got > total:
            # A case with indictments filed in two years is in both, and once in the total.
            ck.append({"check": name, "value": total, "sum_of_years": got})
        else:
            ck.equal(name, got, total)
        out += [row(f"{topic}.{m}", period(y), number(v), topic, group=group) for y, v in zip(years, r[3:])]
    return out


def read_indictments(g: list, ck: Checks) -> list[tuple]:
    """One line per case and law section; cases are counted by distinct number.

    The case and court file numbers are used for counting only.
    """
    totals: dict[tuple, int] = {}
    cases = collections.defaultdict(set)
    lines = 0
    for r in g[1:]:
        year, unit, case, court, section, n = ((text(x) for x in (*r, *[None] * 6)[:6]))
        if year in TOTAL:
            totals[("", "")] = int(n)
        elif not year.isdigit():
            continue                    # the footer with the query's filters
        elif unit == "Total":
            totals[(year, "")] = int(n)
        elif case == "Total":
            totals[(year, unit)] = int(n)
        elif court != "Total" and section != "Total":
            lines += 1
            for key in ((year, unit, section), (year, unit, ""), (year, "", section), (year, "", ""), ("", "", "")):
                cases[key].add(case)
    ck.append({"check": "indictments: lines of case and section", "value": lines})
    for (year, unit), n in totals.items():
        ck.equal(f"indictments {year or '2021-2025'} {unit}".strip(), len(cases[(year, unit, "")]), n)
    return [row("indictments.cases", period(int(y)), len(c), "indictments", kind=section,
                level="district" if unit else "country", place=unit)
            for (y, unit, section), c in cases.items() if y]


def read_drugs(g: list, ck: Checks, topic: str, source: str, auth: Authorities) -> list[tuple]:
    """Year and quarter columns, ten measures in each; the most serious offence of the case."""
    years, quarters = [text(x) for x in g[0]], [text(x) for x in g[1]]
    cols = []
    for c in range(2, len(g[2])):
        h = text(g[2][c])
        m = ("arrest_" + measure_of(h, ARREST_MEASURES)) if h.startswith("מעצר") else measure_of(h, DRUG_MEASURES)
        cols.append((c, m, years[c], quarters[c]))
    out, by_type, by_quarter = [], collections.Counter(), collections.Counter()
    for r in g[3:]:
        place, kind = text(r[0]), text(r[1])
        country = place in TOTAL
        whole = country or kind in TOTAL
        for c, m, y, q in cols:
            n = number(r[c])
            if m == "opened":           # each case has one most serious offence
                if not country and y == "Total":
                    by_type[(place, whole)] += n
                if y != "Total" and q != "Total":
                    by_quarter[(place, kind)] += n
                elif y == "Total":
                    by_quarter[(place, kind)] -= n
            if y == "Total" or (country and topic == "drugs_home"):
                continue                # residence comes in two files: no national number
            out.append(row(f"{topic}.{m}", period(int(y), None if q == "Total" else int(q), LAST_DAY["drugs"]), n,
                           source, kind="" if whole else kind, level="country" if country else "authority",
                           place="" if country else place, code="" if country else auth.code(place)))
    ck.equal(f"{source}: cases by type against places", sum(v for (p, w), v in by_type.items() if not w),
             sum(v for (p, w), v in by_type.items() if w))
    ck.equal(f"{source}: rows whose quarters miss the total", sum(v != 0 for v in by_quarter.values()), 0)
    return out


def read_calls(g: list, ck: Checks, auth: Authorities) -> list[tuple]:
    years, quarters = [text(x) for x in g[0]], [text(x) for x in g[1]]
    out, sums, bad = [], collections.Counter(), 0
    for r in g[2:]:
        place, group, kind = (text(x) for x in r[:3])
        country = place in TOTAL
        group = "" if country or group in TOTAL else group
        kind = "" if kind in TOTAL else kind
        vals = {(years[c], quarters[c]): number(r[c]) for c in range(5, len(r))}
        for (y, q), n in vals.items():
            out.append(row("calls.events", period(int(y), None if q == "Total" else int(q[1]), LAST_DAY["calls"]), n,
                           "calls", group=group, kind=kind, level="country" if country else "authority",
                           code="" if country else auth.code(place), place="" if country else place or "ללא רשות"))
            if not group:
                sums[(country, y, q)] += n or 0
        for y in {y for y, _ in vals}:
            parts = [n for (yy, q), n in vals.items() if yy == y and q != "Total"]
            if None not in parts and vals[(y, "Total")] is not None:
                bad += sum(parts) != vals[(y, "Total")]
    ck.equal("calls: rows whose quarters miss the year", bad, 0)
    # Places fall short of the country only by the numbers the source hid.
    ck.append({"check": "calls: country minus places, all periods",
               "value": sum(v if c else -v for (c, _y, q), v in sums.items() if q == "Total")})
    return out


# ── files ─────────────────────────────────────────────────────────────────────
def load_grid(path: str) -> list[list]:
    if path.endswith(".xls"):
        import xlrd
        s = xlrd.open_workbook(path).sheet_by_index(0)
        rows = [s.row_values(i) for i in range(s.nrows)]
    else:
        import openpyxl
        wb = openpyxl.load_workbook(path, read_only=True)
        rows = [list(r) for r in wb.worksheets[0].iter_rows(values_only=True)]
    # The arrests workbook ends with its filter settings, after an empty line.
    for i, r in enumerate(rows):
        if text(r[0]) == "Selection Status:":
            rows = rows[:i]
            break
    while rows and not any(text(x) for x in rows[-1]):
        rows.pop()
    return rows


def fetch(src: str, key: str, download: bool) -> str:
    dataset, rid, ext, sha = SOURCES[key]
    path = os.path.join(src, f"{rid}.{ext}")
    if not os.path.exists(path):
        if not download:
            raise FileNotFoundError(f"{path} (run with --download)")
        import httpx
        r = httpx.get(f"{ODATA}/{dataset}/resource/{rid}/download/{rid}.{ext}", timeout=180, follow_redirects=True)
        r.raise_for_status()
        with open(path, "wb") as fh:
            fh.write(r.content)
        time.sleep(1)
    with open(path, "rb") as fh:
        got = hashlib.sha256(fh.read()).hexdigest()
    if got != sha:
        raise CheckFailed(f"{key}: the published file changed (sha256 {got})")
    return path


def build(grids, ck: Checks) -> list[tuple]:
    """``grids(key)`` returns the sheet as a list of rows."""
    auth = Authorities()
    rows = read_arrests_2011(grids("arrests_2011"), ck)
    rows += read_arrests_2013(grids("arrests_2013"), ck)
    rows += read_arrests_offence(grids("arrests_offence"), ck)
    rows += read_closure(grids("closure"), ck, "closure")
    rows += read_closure(grids("exposure"), ck, "exposure")
    rows += read_indictments(grids("indictments"), ck)
    rows += read_drugs(grids("drugs_offence"), ck, "drugs_offence", "drugs_offence", auth)
    rows += read_drugs(grids("drugs_home_cities"), ck, "drugs_home", "drugs_home_cities", auth)
    rows += read_drugs(grids("drugs_home_councils"), ck, "drugs_home", "drugs_home_councils", auth)
    rows += read_calls(grids("calls"), ck, auth)
    keys = collections.Counter((r[0], r[2], r[3], r[4], r[7], r[8], r[10]) for r in rows)
    ck.equal("rows with a repeated key", sum(n > 1 for n in keys.values()), 0)
    return rows


def write_parquet(rows: list[tuple], path: str) -> None:
    import csv
    import tempfile

    import duckdb
    with tempfile.TemporaryDirectory() as tmp:
        part = os.path.join(tmp, "rows.csv")
        with open(part, "w", encoding="utf-8", newline="") as fh:
            csv.writer(fh, quoting=csv.QUOTE_NOTNULL).writerows(rows)
        types = {c: "VARCHAR" for c in model.COLUMNS} | {
            "period_start": "DATE", "period_end": "DATE", "count": "INTEGER", "masked": "BOOLEAN"}
        con = duckdb.connect()
        con.execute(
            f"COPY (SELECT * REPLACE (coalesce(area_code, '') AS area_code) FROM read_csv(?, header=false, "
            f"columns={types!r}, force_not_null={[c for c, t in types.items() if t == 'VARCHAR']!r}) "
            f"ORDER BY series, grain, area_level, place_raw, offence_group, offence_type, period_start) "
            f"TO '{path.replace(chr(39), chr(39) * 2)}' (FORMAT parquet, COMPRESSION zstd)", [part])
        con.close()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--src", required=True)
    ap.add_argument("--download", action="store_true")
    a = ap.parse_args()
    ck = Checks()
    rows = build(lambda key: load_grid(fetch(a.src, key, a.download)), ck)
    write_parquet(rows, PARQUET)
    places = {(r[7], r[5]) for r in rows if r[4] == "authority"}
    with open(MANIFEST, "w", encoding="utf-8", newline="\n") as fh:
        json.dump({
            "rows": len(rows),
            "places": len(places), "places_without_code": sorted(p for p, c in places if not c),
            "sources": {k: {"source_id": f"odata:{rid}", "url": f"{ODATA}/{ds}/resource/{rid}",
                            "file": f"{rid}.{ext}", "sha256": sha}
                        for k, (ds, rid, ext, sha) in SOURCES.items()},
            "checks": ck,
        }, fh, ensure_ascii=False, indent=1)
    print(f"{len(rows):,} rows, {len(ck)} checks, {os.path.getsize(PARQUET):,} bytes")


if __name__ == "__main__":
    main()
