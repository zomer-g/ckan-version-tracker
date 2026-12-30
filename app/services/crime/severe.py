"""Severe violence: people admitted to hospital after an assault, and homicide victims.

Reads data/crime_severe.csv, typed by hand from the charts and the text of one
paper of the Knesset research centre, which got the figures from the Gertner
Institute's trauma registry and from the police. The types of violence are
printed for 2015, 2024 and 2025 only; the years between are lines without
numbers, so they are not here.

data/crime_residents.csv is what the rates divide by: the CBS average population
of Israelis in each year, without foreigners, as the paper counts residents only.
2022 is the figure on the basis of the 2022 census.
"""
from __future__ import annotations

import csv
import functools
import io
from pathlib import Path

FILE = Path(__file__).resolve().parents[3] / "data" / "crime_severe.csv"
PAPER = ("https://fs.knesset.gov.il/globaldocs/MMM/17752924-406d-f111-a13e-005056aa7c52/"
         "2_17752924-406d-f111-a13e-005056aa7c52_11_21612.pdf")

RESIDENTS = FILE.with_name("crime_residents.csv")
_CBS = "https://www.cbs.gov.il/he/publications/DocLib/2026/2.ShnatonPopulation/"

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


RATE_NOTES = [
    "השיעור הוא מספר הנפגעים חלקי האוכלוסייה הממוצעת של הקבוצה באותה שנה לפי הלמ\"ס, כפול 100,000. נספרים ישראלים בלבד, בלי זרים, כמו בנתוני הנפגעים.",
    "ל\"אחר או לא ידוע\" אין שיעור, כי אין נתון אוכלוסייה שמתאים לקבוצה הזאת.",
    "השיעור בבתי החולים נמוך מהשיעור האמיתי: הנפגעים הם מ-21 בתי חולים בלבד, והאוכלוסייה היא של כל הארץ.",
    "השיעור אינו מתוקנן לגיל. האוכלוסייה הערבית צעירה יותר, וזה עשוי להסביר חלק מהפער בין הקבוצות.",
    "מ-2022 האוכלוסייה מבוססת על מפקד 2022, ועד 2021 על המפקד הקודם. ב-2022 ההפרש בין שני הבסיסים היה 0.3% אצל ערבים ו-0.7% אצל יהודים.",
]


@functools.lru_cache(maxsize=1)
def residents() -> dict[tuple[int, str], int]:
    with open(RESIDENTS, encoding="utf-8", newline="") as f:
        return {(int(r["year"]), r["group"]): round(float(r["thousands"]) * 1000) for r in csv.DictReader(f)}


def _rate(year: int, series: str, group: str, value: int) -> float | None:
    """People hurt per 100,000 residents. An event is not a person, and "other" has no population."""
    people = residents().get((year, group))
    return None if series == "homicide_events" or not people else value * 100_000 / people


@functools.lru_cache(maxsize=1)
def rows() -> tuple[dict, ...]:
    with open(FILE, encoding="utf-8", newline="") as f:
        return tuple({"year": int(r["year"]), "series": r["series"], "group": r["group"], "weapon": r["weapon"],
                      "value": int(r["value"]), "rate": _rate(int(r["year"]), r["series"], r["group"], int(r["value"])),
                      "partial": r["partial"] == "1"} for r in csv.DictReader(f))


def view() -> dict:
    return {
        "rows": rows(), "groups": GROUPS, "weapons": WEAPONS,
        "hospital_notes": HOSPITAL_NOTES, "homicide_notes": HOMICIDE_NOTES, "rate_notes": RATE_NOTES,
        "sources": [
            {"title": "מרכז המחקר והמידע של הכנסת, קורבנות רצח ואלימות בחברה הערבית, יוני 2026", "url": PAPER},
            {"title": "הלמ\"ס, הודעה לתקשורת 374/2026: נשים נפגעות אלימות (מספרי הנרצחים להשוואה)",
             "url": "https://www.cbs.gov.il/he/mediarelease/DocLib/2026/374/18_26_374b.pdf"},
            {"title": "הלמ\"ס, שנתון 2026, לוח 2.1: אוכלוסייה לפי קבוצת אוכלוסייה (לחישוב השיעור)", "url": _CBS + "st02_01.xlsx"},
            {"title": "הלמ\"ס, שנתון 2026, לוח 2.2: אוכלוסיית הישראלים לפי דת (לחישוב השיעור)", "url": _CBS + "st02_02.xlsx"},
        ],
    }


def download() -> str:
    out = io.StringIO()
    out.write("\ufeff")
    w = csv.writer(out)
    w.writerow(["שנה", "סדרה", "קבוצה", "סוג אלימות", "מספר", "ל-100,000 תושבים", "אוכלוסייה ממוצעת", "חלקי"])
    for r in rows():
        w.writerow([r["year"], SERIES[r["series"]], GROUPS[r["group"]], WEAPONS[r["weapon"]], r["value"],
                    "" if r["rate"] is None else round(r["rate"], 2), "" if r["rate"] is None else residents()[(r["year"], r["group"])],
                    "כן" if r["partial"] else ""])
    return out.getvalue()
