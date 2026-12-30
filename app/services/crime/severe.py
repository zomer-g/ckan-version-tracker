"""Severe violence: people admitted to hospital after an assault, and homicide victims.

Reads data/crime_severe.csv, typed by hand from the charts and the text of one
paper of the Knesset research centre, which got the figures from the Gertner
Institute's trauma registry and from the police. The types of violence are
printed for 2015, 2024 and 2025 only; the years between are lines without
numbers, so they are not here.
"""
from __future__ import annotations

import csv
import functools
import io
from pathlib import Path

FILE = Path(__file__).resolve().parents[3] / "data" / "crime_severe.csv"
PAPER = ("https://fs.knesset.gov.il/globaldocs/MMM/17752924-406d-f111-a13e-005056aa7c52/"
         "2_17752924-406d-f111-a13e-005056aa7c52_11_21612.pdf")

GROUPS = {"all": "כולם", "arabs": "ערבים", "jews": "יהודים", "other": "אחר או לא ידוע"}
WEAPONS = {"all": "כל סוגי האלימות", "gun": "ירי", "knife": "דקירה", "other": "אלימות אחרת"}
SERIES = {"hospital": "מאושפזים ונפטרים בבתי חולים", "homicide_victims": "קורבנות רצח", "homicide_events": "אירועי רצח"}

HOSPITAL_NOTES = [
    "נספרים מי שאושפזו עקב אלימות ומי שנפטרו בבית החולים. מי ששוחררו מחדר המיון ומי שמתו לפני שהגיעו לבית החולים אינם כאן.",
    "הנתונים מרישום הטראומה של מכון גרטנר. ב-2015 עד 2024 הם מ-21 בתי חולים, ולא מכל בתי החולים בארץ.",
    "נתוני 2025 הם מ-24 בתי חולים ועדיין חלקיים. לכן הם אינם בגרף, ואין להשוות אותם לשנים הקודמות.",
    "המספרים אינם תלויים בפתיחת תיק במשטרה. הם כן תלויים בהגעה לבית חולים ובהחלטה לאשפז.",
]
HOMICIDE_NOTES = [
    "המספרים ממשטרת ישראל. מרכז המחקר של הכנסת מסיק שהם כוללים רצח פלילי בלבד, ולא את נפגעי הטרור, כמו נרצחי 7 באוקטובר 2023.",
    "קורבן הוא אדם, ואירוע יכול לכלול כמה קורבנות. לכן יש יותר קורבנות מאירועים.",
    "הלמ\"ס פרסמה מספרים מעט שונים: 286 קורבנות ב-2024 ו-307 ב-2025, לעומת 282 ו-308 כאן. "
    "שני הפרסומים נשענים על המשטרה, והם אינם מסבירים את הפער. ייתכן שהוא נובע ממועד ההפקה.",
    "בקובצי תיקי החקירה של המשטרה יש 458 תיקים מ-2024 עם סעיף רצח. זה אינו מספר הנרצחים, ולכן הוא אינו מוצג כאן.",
    "ברבעון הראשון של 2026 נרשמו 65 אירועי רצח ובהם 75 קורבנות.",
]


@functools.lru_cache(maxsize=1)
def rows() -> tuple[dict, ...]:
    with open(FILE, encoding="utf-8", newline="") as f:
        return tuple({"year": int(r["year"]), "series": r["series"], "group": r["group"], "weapon": r["weapon"],
                      "value": int(r["value"]), "partial": r["partial"] == "1"} for r in csv.DictReader(f))


def view() -> dict:
    return {
        "rows": rows(), "groups": GROUPS, "weapons": WEAPONS,
        "hospital_notes": HOSPITAL_NOTES, "homicide_notes": HOMICIDE_NOTES,
        "sources": [
            {"title": "מרכז המחקר והמידע של הכנסת, קורבנות רצח ואלימות בחברה הערבית, יוני 2026", "url": PAPER},
            {"title": "הלמ\"ס, הודעה לתקשורת 374/2026: נשים נפגעות אלימות (מספרי הנרצחים להשוואה)",
             "url": "https://www.cbs.gov.il/he/mediarelease/DocLib/2026/374/18_26_374b.pdf"},
        ],
    }


def download() -> str:
    out = io.StringIO()
    out.write("\ufeff")
    w = csv.writer(out)
    w.writerow(["שנה", "סדרה", "קבוצה", "סוג אלימות", "מספר", "חלקי"])
    for r in rows():
        w.writerow([r["year"], SERIES[r["series"]], GROUPS[r["group"]], WEAPONS[r["weapon"]], r["value"],
                    "כן" if r["partial"] else ""])
    return out.getvalue()
