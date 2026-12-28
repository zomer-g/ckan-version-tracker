"""What happens after a case is opened: reads data/crime_outcomes.parquet.

The file is built by ``outcomes_import`` and ships with the code, so nothing
here touches the database. Every number that leaves this module has been through
``model.shown_count``; the publisher's own files are linked, not copied.

Topics are separate on purpose. A case, an arrest, a suspect and a call are
different units: no function here adds or divides one by another.
"""
from __future__ import annotations

import csv
import functools
import io
import threading

from app.services.crime import model
from app.services.crime.outcomes_import import ODATA, PARQUET, SOURCES

UNIT_LABELS = {"case": "תיקים", "arrest": "מעצרים", "suspect": "חשודים", "incident": "אירועים"}

_ARRESTS = {
    "total": "כל המעצרים",
    "with_indictment": "מעצרים עם כתב אישום",
    "days": "מעצר ימים בלבד",
    "until_end_or_other": "מעצר עד תום ההליכים או עד החלטה אחרת",
    "until_end_only": "מעצר עד תום ההליכים",
    "other_decision_only": "מעצר עד החלטה אחרת, בלי תום ההליכים",
    "with_conviction": "מעצרים עם הרשעה (מ-2013)",
    "up_to_24h": "מעצר עד 24 שעות (2011–2012)",
}
_CLOSURE = {
    "opened": "תיקים שנפתחו",
    "closed": "תיקים סגורים",
    "closed_evidence": "נסגרו מחוסר ראיות",
    "closed_interest": "נסגרו מחוסר עניין לציבור",
    "closed_unknown": "נסגרו כי העבריין לא נודע",
    "indicted": "תיקים עם כתב אישום",
    "indicted_police": "כתב אישום שהגישה התביעה המשטרתית",
    "indicted_state": "כתב אישום שהגישה הפרקליטות",
    "indicted_other": "כתב אישום שהגיש גורם אחר",
    "pros_closed": "נסגרו בתביעה המשטרתית",
    "pros_closed_evidence": "נסגרו בתביעה: חוסר ראיות",
    "pros_closed_interest": "נסגרו בתביעה: חוסר עניין לציבור",
    "pros_closed_unknown": "נסגרו בתביעה: עבריין לא נודע",
    "filed": "כתב אישום, לפי שנת ההגשה",
    "filed_police": "הגישה התביעה המשטרתית, לפי שנת ההגשה",
    "filed_state": "הגישה הפרקליטות, לפי שנת ההגשה",
    "filed_other": "הגיש גורם אחר, לפי שנת ההגשה",
    "moved": "הועברו לתביעה, לפי שנת ההעברה",
    "moved_closed": "הועברו לתביעה ונסגרו",
    "moved_closed_evidence": "הועברו לתביעה ונסגרו מחוסר ראיות",
    "moved_closed_interest": "הועברו לתביעה ונסגרו מחוסר עניין לציבור",
    "moved_indicted": "הועברו לתביעה והוגש כתב אישום",
}
_DRUGS = {
    "opened": "תיקים שנפתחו",
    "suspects": "חשודים ונילונים (כלשון המשטרה)",
    "with_indictment": "תיקים עם כתב אישום",
    "indictment_filed": "תיקים עם כתב אישום, לפי מועד ההגשה",
    "arrest_total": "מעצרים",
    "arrest_with_indictment": "מעצרים עם כתב אישום",
    "arrest_days": "מעצר ימים בלבד",
    "arrest_until_end_or_other": "מעצר עד תום ההליכים או עד החלטה אחרת",
    "arrest_until_end_only": "מעצר עד תום ההליכים",
    "arrest_other_decision_only": "מעצר עד החלטה אחרת, בלי תום ההליכים",
}

_OVERLAP = "השורות אינן מסתכמות לסך הכול: מעצר או תיק עם כמה עבירות נספר בכל אחת מהן."
_PENDING = "בשנים האחרונות של כל תשובה יש פחות סגירות, כתבי אישום והרשעות, כי חלק מהתיקים עוד היו בטיפול כשהנתונים הופקו."
_DRUG_NOTES = [
    "2018 כוללת רק את החציון הראשון.",
    "כל תיק נספר פעם אחת, לפי העבירה החמורה בו. בתיק יכולים להיות כמה חשודים.",
    "תיק שהוגשו בו כתבי אישום בשני רבעונים נספר בשניהם ופעם אחת בשנה, ולכן סכום הרבעונים לא תמיד שווה לשנה.",
    "יותר תיקי סמים ביישוב משקפים גם יותר אכיפה, ולא רק יותר עבירות.",
]

TOPICS = {
    "arrests": {
        "title": "מעצרים", "sources": ("arrests_2013", "arrests_2011"), "measures": _ARRESTS, "quarters": True,
        "notes": [
            "2020 כוללת מעצרים עד 26 ביולי.",
            "2011–2012 לקוחות מתשובה אחת ו-2013–2020 מתשובה מאוחרת יותר. שתי התשובות לא זהות: ל-2017 נמסרו "
            "60,138 מעצרים במוקדמת ו-59,413 במאוחרת. מוצגת המאוחרת, ולכן המעבר בין 2012 ל-2013 אינו רציף לגמרי.",
            "ל-2020 נמסרו באותה תשובה שני מספרים: 26,198 בטבלה הרבעונית ובטבלת האסמכתאות, ו-26,030 בטבלאות "
            "השנתיות. כאן מוצג 26,198.",
            _PENDING,
        ]},
    "arrests_offence": {
        "title": "מעצרים לפי עבירה", "sources": ("arrests_offence",), "quarters": False,
        "measures": {k: v for k, v in _ARRESTS.items() if k != "up_to_24h"},
        "notes": [
            _OVERLAP,
            "2020 כוללת מעצרים עד 26 ביולי.",
            "הסך של 2020 כאן הוא 26,030, לעומת 26,198 בטבלה הרבעונית של אותה תשובה. המשטרה לא הסבירה את הפער.",
            _PENDING,
        ]},
    "closure": {
        "title": "סגירת תיקים והעמדה לדין", "sources": ("closure",), "measures": _CLOSURE, "quarters": False,
        "notes": [
            "הנתונים ארציים. בתשובה אין פירוט לפי יישוב.",
            "שלוש עילות הסגירה המוצגות אינן כל העילות, ולכן הן לא מסתכמות לכל התיקים הסגורים.",
            "\"לפי שנת ההגשה\" סופר את השנה שבה הוגש כתב האישום. שאר השורות הן לפי השנה שבה נפתח התיק.",
            _PENDING,
        ]},
    "exposure": {
        "title": "סגירה והעמדה לדין בעבירות חשיפה", "sources": ("exposure",), "measures": _CLOSURE,
        "quarters": False,
        "notes": [
            "עבירות חשיפה הן עבירות שמתגלות בעיקר בפעילות יזומה של המשטרה. ההגדרה הזאת לקוחה מתיאור החבילה "
            "במידע לעם ואינה כתובה בקובץ עצמו. אלה כחמישית מהתיקים, ואי אפשר להסיק מהם על כלל התיקים.",
            _OVERLAP,
            "הנתונים ארציים. בתשובה אין פירוט לפי יישוב.",
            _PENDING,
        ]},
    "indictments": {
        "title": "כתבי אישום של התביעה המשטרתית", "sources": ("indictments",), "quarters": False,
        "measures": {"cases": "תיקים עם כתב אישום"}, "place_label": "יחידת תביעות",
        "notes": [
            "נספרים תיקי משטרה שונים שהוגש בהם כתב אישום, לפי שנת כתב האישום. "
            "תיקים שהגישה הפרקליטות אינם כלולים.",
            _OVERLAP,
            "923 תיקים מופיעים ביותר משנה אחת. לכן סכום השנים הוא 158,853, ומספר התיקים השונים הוא 157,926.",
            "אלה נתוני התשובה המשלימה. בתשובה הראשונה נמסרו 158,264.",
        ]},
    "drugs_offence": {
        "title": "סמים, לפי מקום העבירה", "sources": ("drugs_offence",), "measures": _DRUGS, "quarters": True,
        "place_label": "רשות",
        "notes": ["הפירוט לפי סוג עבירה נמסר לכל רשות בנפרד. בחרו רשות כדי לראות אותו.", *_DRUG_NOTES]},
    "drugs_home": {
        "title": "סמים, לפי מקום המגורים", "sources": ("drugs_home_cities", "drugs_home_councils"),
        "measures": _DRUGS, "quarters": True, "place_label": "רשות", "place_required": True,
        "notes": [
            "אין כאן מספר ארצי: תיק עם חשודים משתי רשויות נספר בשתיהן, ולכן אי אפשר לחבר רשויות.",
            *_DRUG_NOTES]},
    "calls": {
        "title": "קריאות למוקד 100 בענייני איכות חיים", "sources": ("calls",), "quarters": True,
        "measures": {"events": "אירועים שנפתחו במוקד"}, "place_label": "רשות",
        "notes": [
            "אלה פניות למוקד, לא תיקי חקירה ולא עבירות שהוכחו.",
            "הנתונים של 2017 מגיעים עד 21 במאי, ולכן הרבעון השני שלה חלקי.",
            "המשטרה הסתירה מספרים קטנים מ-5. סכום הרשויות נמוך מעט מהמספר הארצי מהסיבה הזאת.",
        ]},
}
SOURCE_TITLES = {
    "arrests_2011": "נתוני מעצרים 2011–2017", "arrests_2013": "מעצרים 2013–2020 לפי רבעון",
    "arrests_offence": "מעצרים 2019–2020 לפי קבוצת עבירה", "closure": "נתוני התביעה המשטרתית 2013–2018, נספח א",
    "exposure": "נתוני התביעה המשטרתית 2013–2018, נספח ב", "indictments": "כתבי אישום 2021–2025, מענה משלים",
    "drugs_offence": "סמים 2016–2018, מקום העבירה", "drugs_home_cities": "סמים 2016–2018, מגורים: עיריות ומועצות מקומיות",
    "drugs_home_councils": "סמים 2016–2018, מגורים: מועצות אזוריות", "calls": "אירועי מוקד 100 לפי רשות ורבעון",
}


class BadRequest(ValueError):
    pass


# ── reading ───────────────────────────────────────────────────────────────────
_lock = threading.Lock()
_con = None


def _query(sql: str, params: list) -> list[tuple]:
    """``o`` is the whole file. One small connection, a cursor per call."""
    global _con
    with _lock:
        if _con is None:
            import duckdb
            con = duckdb.connect(config={"threads": 1, "memory_limit": "256MB"})
            con.execute(f"CREATE VIEW o AS SELECT * FROM read_parquet('{PARQUET.replace(chr(39), chr(39) * 2)}')")
            _con = con
        cur = _con.cursor()
    try:
        return cur.execute(sql, params).fetchall()
    finally:
        cur.close()


def _topic(topic: str) -> dict:
    if topic not in TOPICS:
        raise BadRequest("נושא לא מוכר")
    return TOPICS[topic]


def _place_filter(topic: str, place: str) -> tuple[str, list]:
    """``place`` is a code or the name as published; "" is the whole country."""
    if not place:
        return "area_level = 'country'", []
    if not any(place in (p["code"], p["name"]) for p in places(topic)):
        raise BadRequest("המקום לא מופיע בנתוני הנושא")
    return "area_level <> 'country' AND (area_code = ? OR place_raw = ?)", [place, place]


@functools.lru_cache(maxsize=None)
def places(topic: str) -> tuple[dict, ...]:
    _topic(topic)
    rows = _query("SELECT DISTINCT area_code, place_raw FROM o WHERE series LIKE ? AND area_level <> 'country' "
                  "ORDER BY 2", [topic + ".%"])
    return tuple({"value": code or name, "code": code, "name": name} for code, name in rows)


@functools.lru_cache(maxsize=None)
def years(topic: str) -> tuple[int, ...]:
    _topic(topic)
    return tuple(r[0] for r in _query(
        "SELECT DISTINCT year(period_start) FROM o WHERE series LIKE ? ORDER BY 1", [topic + ".%"]))


def topics() -> list[dict]:
    return [{
        "key": k, "title": t["title"], "quarters": t["quarters"], "years": list(years(k)),
        "measures": [{"key": m, "label": label, "unit": UNIT_LABELS[_unit(k, m)]} for m, label in t["measures"].items()],
        "place_label": t.get("place_label"), "place_required": t.get("place_required", False),
        "places": [{"value": p["value"], "name": p["name"]} for p in places(k)],
        "notes": t["notes"], "sources": _sources(k),
    } for k, t in TOPICS.items()]


def _unit(topic: str, measure: str) -> str:
    from app.services.crime.outcomes_import import unit_of
    return unit_of(f"{topic}.{measure}")


def _sources(topic: str) -> list[dict]:
    return [{"id": f"odata:{SOURCES[s][1]}", "title": SOURCE_TITLES[s],
             "url": f"{ODATA}/{SOURCES[s][0]}/resource/{SOURCES[s][1]}"} for s in TOPICS[topic]["sources"]]


def _partial(grain: str, end) -> bool:
    return (end.month, end.day) != (12, 31) if grain == "year" else end.day < 30 or end.month % 3 != 0


def _point(grain: str, start, end, count) -> dict:
    label = str(start.year) if grain == "year" else f"{start.year} רבעון {(start.month + 2) // 3}"
    return {"period": label, "start": start.isoformat(), "end": end.isoformat(),
            "partial": _partial(grain, end), **model.shown_count(count)}


def series(topic: str, measure: str, place: str = "", group: str = "", kind: str = "",
           grain: str = "year", first: int | None = None, last: int | None = None) -> dict:
    """The chart's points, and a table of years beside them.

    The table lists offences, or the measures where the reply has no offences.
    """
    t = _topic(topic)
    if measure not in t["measures"]:
        raise BadRequest("מדד לא מוכר")
    if grain not in ("year", "quarter") or (grain == "quarter" and not t["quarters"]):
        raise BadRequest("אין נתונים ברזולוציה הזאת")
    if t.get("place_required") and not place:
        raise BadRequest("בנושא הזה צריך לבחור רשות")
    where, params = _place_filter(topic, place)
    first, last = first or years(topic)[0], last or years(topic)[-1]
    span = " AND year(period_start) BETWEEN ? AND ?"
    # Arrests have no year rows of their own: quarters add up to the year, checked at import.
    points = _query(
        f"SELECT period_start, period_end, count FROM o WHERE series = ? AND grain = ? AND {where} "
        f"AND offence_group = ? AND offence_type = ?{span} ORDER BY 1",
        [f"{topic}.{measure}", grain, *params, group, kind, first, last])
    if topic == "arrests" and grain == "year":
        points = _arrest_years(measure, first, last)
    return {
        "topic": topic, "measure": measure, "unit": UNIT_LABELS[_unit(topic, measure)],
        "points": [_point(grain, *p) for p in points],
        "table": _table(topic, measure, where, params, group, first, last),
    }


def _arrest_years(measure: str, first: int, last: int) -> list[tuple]:
    return _query("SELECT min(period_start), max(period_end), sum(count)::INTEGER FROM o WHERE series = ? "
                  "AND year(period_start) BETWEEN ? AND ? GROUP BY year(period_start) ORDER BY 1",
                  [f"arrests.{measure}", first, last])


def _table(topic, measure, where, params, group, first, last) -> dict:
    """Rows by year. ``kind`` says whether a row is a measure, a group or a type."""
    cells: dict[tuple, dict] = {}
    t = TOPICS[topic]
    if topic in ("arrests", "closure"):
        what = "measure"
        for m, label in t["measures"].items():
            rows = (_arrest_years(m, first, last) if topic == "arrests" else _query(
                f"SELECT period_start, period_end, count FROM o WHERE series = ? AND grain = 'year' AND {where} "
                "AND year(period_start) BETWEEN ? AND ?", [f"{topic}.{m}", *params, first, last]))
            for start, _end, n in rows:
                cells.setdefault((m, label), {})[start.year] = n
    else:
        has_groups = topic in ("arrests_offence", "exposure", "calls")
        what = "group" if has_groups and not group else "type"
        cond = "offence_group <> '' AND offence_type = ''" if what == "group" else \
            "offence_group = ? AND offence_type <> ''"
        level = "authority" if params else "country"
        for name, year, n in _query(
                f"SELECT {'offence_group' if what == 'group' else 'offence_type'}, year(period_start), count FROM o "
                f"WHERE series = ? AND grain = 'year' AND {where} AND {cond} AND year(period_start) BETWEEN ? AND ?",
                [f"{topic}.{measure}", *params, *([] if what == "group" else [group]), first, last]):
            if model.allowed(name if what == "group" else group, level):
                cells.setdefault((name, name), {})[year] = n
    ys = [y for y in years(topic) if first <= y <= last]
    rows = []
    for (key, label), by_year in cells.items():
        if what != "measure" and not any(n is None or n for n in by_year.values()):
            continue
        # A year without a row is zero where offences are listed, and missing where measures are.
        shown = [model.shown_count(by_year.get(y, 0)) if what != "measure" or y in by_year else None for y in ys]
        rows.append({"key": key, "label": label, "cells": shown})
    if what != "measure":
        # Ordered by the shown numbers only, so that the order gives no hidden one away.
        rows.sort(key=lambda r: (-sum(c["count"] or 0 for c in r["cells"]), r["label"]))
    return {"kind": what, "years": ys, "rows": rows}


# ── download ──────────────────────────────────────────────────────────────────
def download(topic: str, place: str = "", grain: str = "year"):
    """CSV lines: the topic, all its measures and offences, small counts masked."""
    t = _topic(topic)
    if grain not in ("year", "quarter") or (grain == "quarter" and not t["quarters"]):
        raise BadRequest("אין נתונים ברזולוציה הזאת")
    if topic == "arrests":
        grain = "quarter"               # the reply is quarterly
    where, params = _place_filter(topic, place) if place else ("true", [])
    if grain == "quarter" and not place and t.get("place_label"):
        raise BadRequest("לקובץ רבעוני צריך לבחור רשות")
    rows = _query(f"SELECT {', '.join(model.COLUMNS)} FROM o WHERE series LIKE ? AND grain = ? AND {where} "
                  "ORDER BY series, place_raw, offence_group, offence_type, period_start",
                  [topic + ".%", grain, *params])
    return _csv(t, rows)


def _csv(t: dict, rows: list[tuple]):
    at = model.COLUMNS.index("count")
    buf = io.StringIO()
    out = csv.writer(buf)
    buf.write("\ufeff")
    out.writerow((*model.COLUMNS, "count_label", "measure_label"))
    for i, r in enumerate(rows, 1):
        shown = model.shown_count(r[at])
        row = dict(zip(model.COLUMNS, r))
        row["count"] = "" if shown["count"] is None else shown["count"]
        row["masked"] = shown["count"] is None      # hidden here or by the police
        out.writerow((*row.values(), shown["label"], t["measures"][r[0].split(".")[1]]))
        if i % 2000 == 0:
            yield buf.getvalue()
            buf.seek(0)
            buf.truncate()
    yield buf.getvalue()
