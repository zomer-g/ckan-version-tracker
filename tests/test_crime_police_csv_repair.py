"""Rows swallowed by an unclosed quote come back; real multi-line cells stay whole."""
import asyncio
import csv
import io

from app.services import csv_repair, delta_archiver
from app.services.csv_parser import parse_csv

HEADER = ["id", "Year", "YeshuvKod", "Yeshuv", "Station", "Area", "GroupKod", "Group"]
RAW = (
    "A1,2021,7900,פתח תקווה,תחנה א,מרכז,200,סדר ציבורי\n"
    'B2,2021,6200,בת ים,תחנה ב,"בתי ספר שער רחמים,200,סדר ציבורי\n'
    "C3,2021,00005000,תל אביב יפו,תחנה ג,,700,רכוש\n"
    "D4,2021,,,תחנה ד,,700,רכוש\n"
    'E5,2021,00006600,חולון,תחנה ה,אזור רביבים",800,מרמה\n'
    "F6,2021,70,אשדוד,תחנה ו,רובע א,400,גוף\n")


def _csv(body: str) -> io.StringIO:
    return io.StringIO(",".join(HEADER) + "\n" + body, newline="")


def test_standard_parser_loses_the_rows_and_ours_does_not():
    assert len(list(csv.reader(_csv(RAW)))) == 1 + 3
    rows = list(csv_repair.reader(_csv(RAW)))[1:]
    assert [r[0] for r in rows] == ["A1", "B2", "C3", "D4", "E5", "F6"]
    assert {len(r) for r in rows} == {len(HEADER)}
    assert rows[1][5:] == ["בתי ספר שער רחמים", "200", "סדר ציבורי"]
    assert rows[4][5:] == ["אזור רביבים", "800", "מרמה"]


def test_valid_multiline_cells_are_untouched():
    body = io.StringIO(newline="")
    w = csv.writer(body)
    rows = [
        ["1", "2021", "70", "אשדוד", "תחנה", "רחוב א 1\nקומה 2", "200", "ג"],
        # as many commas as columns, on every line, and still prose
        ["2", "2021", "70", "אשדוד", "תחנה", "אחד, שתיים, שלוש\nא, ב, ג, ד, ה, ו", "200", "ג"],
        ["3", "2021", "70", "אשדוד", "תחנה\nא", "מרכז\nב", "200", "ג"],
        ["4", "2021", "70", "אשדוד", "", 'ציטוט "פנימי"\r\n\r\nוסוף', "200", "ג"],
    ]
    w.writerows(rows)
    got = list(csv_repair.reader(_csv(body.getvalue())))[1:]
    assert got == list(csv.reader(_csv(body.getvalue())))[1:] == rows


def test_narrow_tables_are_never_split():
    assert csv_repair.split_swallowed(["1", "2\n3,4", "5"], 3) is None


def test_parse_csv_uses_it():
    _, records = parse_csv((",".join(HEADER) + "\n" + RAW).encode())
    assert len(records) == 6


def test_datastore_page_is_repaired_and_the_offset_still_counts_records(monkeypatch):
    """The path the police files really took: data.gov.il's datastore had
    already swallowed the rows when OVER read it."""
    cell = ('בתי ספר,200,סדר ציבורי\nC3,2021,00005000,תל אביב יפו,תחנה,,700,רכוש\n'
            'E5,2021,,,תחנה,אזור')
    page = [{"_id": 1, "id": "B2", "Year": 2021, "YeshuvKod": 6200, "Yeshuv": "בת ים",
             "Station": "ב", "Area": cell, "GroupKod": 800, "Group": "מרמה"}]
    fields = [{"id": "_id", "type": "int"}] + [
        {"id": c, "type": "numeric" if c in ("Year", "YeshuvKod", "GroupKod") else "text"}
        for c in HEADER]

    async def fetch(client, base, rid, size, offset):
        return {"result": {"fields": fields, "records": page if offset == 0 else []}}

    monkeypatch.setattr(delta_archiver, "_fetch_datastore_page", fetch)

    async def run():
        return [p async for p in delta_archiver._stream_datastore_pages("r")]

    [(offset, rows)] = asyncio.run(run())
    assert offset == 1
    assert [r["id"] for r in rows] == ["B2", "C3", "E5"]
    # typed like the rows the datastore parsed well, so the identity is the same
    assert [r["YeshuvKod"] for r in rows] == [6200, 5000, None]
    assert [r["GroupKod"] for r in rows] == [200, 700, 800]
