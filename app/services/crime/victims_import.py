"""Builds data/crime_victims.csv from the tables of the CBS crime victimization survey.

Run by hand when an edition comes out (once a year, in May; the statistical
abstract follows in August):

    python -m app.services.crime.victims_import <directory of the xlsx files>

The files: ``st08_02.xlsx`` (the abstract's table 8.2, every year since 2014 in one
sheet) and ``v<yy>_t<table>.xlsx`` for the detailed tables, e.g. ``v25_t01_05.xlsx``.
SOURCES in ``victims.py`` holds their addresses.

The trap: an estimate with a relative sampling error of 15%-30% is printed in
brackets, and in most files the brackets are only in the cell's NUMBER FORMAT.
Reading values alone loses the warning, so ``read_cell`` returns it with the
value. ".." is an estimate too weak to publish, "-" is no case in the sample.
"""
from __future__ import annotations

import csv
import re
import sys
from pathlib import Path

OUT = Path(__file__).resolve().parents[3] / "data" / "crime_victims.csv"
COLUMNS = ("year", "table", "offence", "group", "measure", "value", "quality")
QUALITY = ("ok", "low", "hidden", "none")
DETAILED = range(2020, 2026)

PERSON = ("any", "theft", "violence", "harassment", "cyber")
HOUSEHOLD = ("dwelling_theft", "break_in", "car_theft", "car_parts")
# The order of the columns in table 8.2.
ABSTRACT = ("car_parts", "car_theft", "break_in", "dwelling_theft", "cyber", "sex", "harassment", "violence", "theft")

# Persons hurt by any offence. The abstract has no such column, and the editions
# below came out as PDF only: thousands and percent, from the text of each.
ANY_FROM_PDF = {2014: (714, 13.8), 2015: (690, 13.1), 2016: (632, 11.8), 2017: (649.8, 11.9),
                2018: (649.4, 11.7), 2019: (651, 11.5)}


class CheckFailed(ValueError):
    pass


def read_cell(value, number_format: str = "General") -> tuple[float | None, str]:
    """(value, quality) of one cell."""
    text = str(value if value is not None else "").replace(" ", "")
    if text in ("", "..", "...", "(..)"):
        return None, "hidden"
    if text in ("-", "–"):
        return None, "none"
    low = "(" in text or "(" in (number_format or "")
    try:
        return round(float(text.strip("()").replace(",", "")), 2), "low" if low else "ok"
    except ValueError:
        raise CheckFailed(f"not a number: {value!r}") from None


def _label(v) -> str:
    """A row's Hebrew name without footnote marks and double spaces."""
    return re.sub(r"\s+", " ", re.sub(r"\(\d\)", "", str(v or ""))).strip(" :")


class Sheet:
    def __init__(self, path: Path, index: int = 0):
        import openpyxl
        book = openpyxl.load_workbook(path, data_only=True)
        self.name = path.name
        self.ws = [s for s in book if s.sheet_state == "visible"][index]
        self.col = 1 if any(_label(self.ws.cell(r, 1).value).startswith(("סך הכל", "2014")) for r in range(1, 30)) else 2

    def row(self, label: str, after: int = 1) -> int:
        """The first row named exactly ``label`` at or below ``after``."""
        for r in range(after, self.ws.max_row + 1):
            if _label(self.ws.cell(r, self.col).value) == label:
                return r
        raise CheckFailed(f"{self.name}: no row {label!r} after {after}")

    def percent_row(self) -> int:
        for r in range(1, self.ws.max_row + 1):
            if any(_label(self.ws.cell(r, c).value) == "אחוזים" for c in range(1, 7)) and r > 9:
                return r
        raise CheckFailed(f"{self.name}: no percentages")

    def cell(self, r: int, offset: int) -> tuple[float | None, str]:
        c = self.ws.cell(r, self.col + offset)
        return read_cell(c.value, c.number_format)

    def column(self, *words: str) -> int:
        """The offset of the column whose heading holds one of ``words``."""
        for c in range(self.col + 1, self.col + 11):
            head = " ".join(_label(self.ws.cell(r, c).value) for r in range(4, 12))
            if any(w in head for w in words):
                return c - self.col
        raise CheckFailed(f"{self.name}: no column {words}")


PERSON_HEADS = {"theft": ("גנבה",), "violence": ("אלימות או",), "harassment": ("הטרדה",), "cyber": ("מקוונת",)}
HOUSEHOLD_HEADS = {"car_theft": ("גנבת מכונית",), "car_parts": ("גנבת חלקי",), "dwelling_theft": ("גנבת רכוש",),
                   "break_in": ("פריצה או",)}


def read_abstract(folder: Path) -> list[tuple]:
    sheet = Sheet(folder / "st08_02.xlsx")
    ws, out, year, block = sheet.ws, [], None, "thousands"
    for r in range(1, ws.max_row + 1):
        name = str(ws.cell(r, 1).value or "")
        if _label(ws.cell(r, 2).value) == "אחוזים":
            block = "percent"
        found = re.match(r"\s*(20\d\d)", name)
        if found:
            year, measure = int(found[1]), block
        elif "Reported to police" in name:
            measure = "reported_" + block
        else:
            continue
        for i, offence in enumerate(ABSTRACT):
            if offence == "sex":        # published in four years of twelve only
                continue
            out.append((year, "8.2", offence, "all", measure, *sheet.cell(r, i + 1)))
    return out


def read_groups(folder: Path, year: int) -> list[tuple]:
    """1.1: population groups. The 2020 edition gives Jews, not Jews and others."""
    sheet, out = Sheet(folder / f"v{year % 100}_t01_01.xlsx"), []
    names = {"theft": "גנבה", "violence": "אלימות או איום באלימות", "harassment": "הטרדה מינית", "cyber": "עבירה מקוונת"}
    for group, title in (("all", "סך הכל"), ("jews", "יהודים" if year == 2020 else "יהודים ואחרים"), ("arabs", "ערבים")):
        top = sheet.row(title)
        for offence in PERSON:
            r = top if offence == "any" else sheet.row(names[offence], top)
            out.append((year, "1.1", offence, group, "thousands", *sheet.cell(r, 1)))
            out.append((year, "1.1", offence, group, "percent", *sheet.cell(r, 2)))
    return out


AGES = {"20-24": "24-20", "25-34": "34-25", "35-44": "44-35", "45-54": "54-45", "55-64": "64-55", "65+": "65 ומעלה"}


def read_age_sex(folder: Path, year: int) -> list[tuple]:
    sheet, out = Sheet(folder / f"v{year % 100}_t01_03.xlsx", 1), []
    rows = {**AGES, "men": "גברים - סך הכל", "women": "נשים - סך הכל"}
    cols = {k: sheet.column(*w) for k, w in PERSON_HEADS.items()}
    cols["any"] = 2
    for group, title in rows.items():
        r = sheet.row(title)
        for offence in PERSON:
            out.append((year, "1.3", offence, group, "percent", *sheet.cell(r, cols[offence])))
    return out


REASONS = {"trivial": "מקרה קל ערך", "unable": "חוסר יכולת", "unwilling": "חוסר רצון", "elsewhere": "גורם אחר", "other": "אחר"}


def read_reporting(folder: Path, year: int, table: str) -> list[tuple]:
    """1.5 and 2.3: reported or not, satisfied or not, and the main reason for not reporting."""
    sheet, out = Sheet(folder / f"v{year % 100}_t{'01_05' if table == '1.5' else '02_03'}.xlsx"), []
    heads = PERSON_HEADS if table == "1.5" else HOUSEHOLD_HEADS
    cols = {k: sheet.column(*w) for k, w in heads.items()}
    top = sheet.percent_row()
    lines = {}
    for r in range(top, sheet.ws.max_row + 1):
        name = _label(sheet.ws.cell(r, sheet.col).value)
        if name == "דיווחו למשטרה":
            lines.setdefault("reported", r)
        elif name == "לא דיווחו למשטרה":
            lines.setdefault("not_reported", r)
        elif name.startswith("מרוצים"):
            lines.setdefault("satisfied", r)
        elif "satisfied" in lines:
            for key, words in REASONS.items():
                if (name == words) if key == "other" else (words in name and len(name) < 60):
                    lines.setdefault("reason_" + key, r)
    if len(lines) != 8:
        raise CheckFailed(f"{sheet.name}: rows found {sorted(lines)}")
    for offence, c in cols.items():
        for measure, r in lines.items():
            out.append((year, table, offence, "all", measure, *sheet.cell(r, c)))
    return out


def read_times(folder: Path, year: int, table: str) -> list[tuple]:
    """1.1.1 and 2.1.1: the share hurt once only. How the rest is split changed in 2023."""
    person = table == "1.1.1"
    sheet = Sheet(folder / f"v{year % 100}_t{'01_01_1' if person else '02_01_1'}.xlsx")
    r = sheet.row("פעם אחת", sheet.percent_row())
    return [(year, table, k, "all", "once", *sheet.cell(r, sheet.column(*w)))
            for k, w in (PERSON_HEADS if person else HOUSEHOLD_HEADS).items()]


def read_safety(folder: Path, year: int) -> list[tuple]:
    """4.1.2: the share who feel safe walking alone after dark, by district and by city."""
    sheet, out, seen = Sheet(folder / f"v{year % 100}_t04_01_02.xlsx"), [], set()
    kind = "country"
    for r in range(sheet.percent_row() + 1, sheet.ws.max_row + 1):
        name = _label(sheet.ws.cell(r, sheet.col).value)
        if name.startswith("יישוב מגורים"):
            kind = "city"
            continue
        if not name or sheet.ws.cell(r, sheet.col + 1).value not in (100, "100", 100.0) or name in seen:
            continue
        seen.add(name)
        if kind != "city":
            kind = "country" if name == "סך הכל" else "district"
        out.append((year, "4.1.2", "safe_dark", f"{kind}:{name}", "percent", *sheet.cell(r, 2)))
    if sum(1 for x in out if x[3].startswith("district:")) != 7:
        raise CheckFailed(f"{sheet.name}: districts")
    return out


def build(folder: Path) -> list[tuple]:
    rows = read_abstract(folder)
    for year, (thousands, percent) in ANY_FROM_PDF.items():
        rows += [(year, "1.1", "any", "all", "thousands", float(thousands), "ok"),
                 (year, "1.1", "any", "all", "percent", percent, "ok")]
    for year in DETAILED:
        rows += read_groups(folder, year) + read_age_sex(folder, year)
        rows += read_reporting(folder, year, "1.5") + read_reporting(folder, year, "2.3")
        rows += read_times(folder, year, "1.1.1") + read_times(folder, year, "2.1.1") + read_safety(folder, year)
    check(rows)
    # One figure per question: the share that reported is the abstract's, for all the years.
    return [r for r in rows if r[4] not in ("reported", "not_reported")]


def check(rows: list[tuple]) -> None:
    """The detailed editions and the abstract are two publications of the same estimates."""
    keys = [r[:5] for r in rows]
    if len(keys) != len(set(keys)):
        raise CheckFailed("the same figure twice")
    got = {r[:5]: r[5] for r in rows}
    for (year, table, offence, group, measure), value in got.items():
        if table != "8.2" or value is None:
            continue
        if measure == "percent" and offence in PERSON:
            twin = got.get((year, "1.1", offence, "all", "percent"))
        elif measure == "reported_percent":
            twin = got.get((year, "1.5" if offence in PERSON else "2.3", offence, "all", "reported"))
        else:
            continue
        # The abstract divides the 2023 reports by a slightly different base: up to 2 points apart.
        if twin is not None and abs(twin - value) > (2 if measure == "reported_percent" else 0.15):
            raise CheckFailed(f"{year} {offence} {measure}: {value} in 8.2, {twin} in the edition")


def main() -> None:
    rows = build(Path(sys.argv[1]))
    with open(OUT, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(COLUMNS)
        w.writerows(rows)
    print(len(rows), "rows,", OUT)


if __name__ == "__main__":
    main()
