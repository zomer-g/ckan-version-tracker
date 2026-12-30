"""Who was hurt by crime, reported or not: the CBS crime victimization survey.

Reads data/crime_victims.csv, which ``victims_import`` builds and which ships
with the code. These are estimates from a sample, not counts of cases, so they
do not go through ``model.shown_count``: what guards them is ``quality``, the
publisher's own mark, and it travels with every figure.

    ok      relative sampling error up to 15%
    low     15%-30%: the publisher prints it in brackets, the page marks it
    hidden  above 30%: not published
    none    no such case in the sample

Two units that are never added: persons aged 20 and over (theft, violence,
sexual harassment, cyber-crime) and households (dwelling and car).
"""
from __future__ import annotations

import csv
import functools
import io

from app.services.crime import police
from app.services.crime.victims_import import COLUMNS, HOUSEHOLD, OUT, PERSON

_CBS = "https://www.cbs.gov.il/he/publications/DocLib/"

OFFENCES = {
    "any": "עבירה כלשהי כלפי אדם",
    "theft": "גנבה",
    "violence": "אלימות או איום באלימות",
    "harassment": "הטרדה מינית",
    "cyber": "עבירה מקוונת",
    "dwelling_theft": "גנבת רכוש מהדירה או מחוצה לה",
    "break_in": "פריצה או ניסיון פריצה לדירה, בלי גנבה",
    "car_theft": "גנבת מכונית",
    "car_parts": "גנבת חלקי רכב או חפצים ממכונית",
}

# year -> (address of the edition's folder, people sampled, response rate in percent)
EDITIONS = {
    2025: ("2026/1992", 7714, 69.7), 2024: ("2025/victim24_1974", 7106, 68.8), 2023: ("2025/1948", 7118, 68),
    2022: ("2023/victim22_1907", 7094, 70), 2021: ("2022/1867", 7126, 75.6), 2020: ("2021/1834", 7119, 76),
    2019: ("2020/1808_victimization_survey_2019", 7128, 76), 2018: ("2019/1767_bitachon_ishi_2018", 7300, 73),
    2017: ("2018/victim17_1731", 7000, 68), 2016: ("2018/victim16_1702", 7145, None),
    2015: ("2016/1653_bitachon_ishi_2015", 7139, 67), 2014: ("2015/victim14_1614/pdf", 7137, 70),
}
# The same tables as OVER keeps them, a dataset each, with versions. The tab reads
# the checked-in CSV, not these: compare the two when an edition comes out.
DATASETS = {
    "8.2": "8c944c2e-5357-4684-aaa4-0df89b7da7b5",
    "1.1": "ad5fda86-5b8c-4c2b-bf18-2a054a010118",
    "1.1.1": "0256a262-4220-4e3b-9005-c81a7695a48c",
    "1.3": "24827946-d2cc-43f3-8fea-f0281e947cc2",
    "1.5": "c4322455-6cd8-4a78-b0ba-899d1d9b0602",
    "2.1.1": "7b514af9-359f-4668-9188-8f302ee51a8f",
    "2.3": "0d17e119-4495-4f1d-a930-dcf0c72ce1e1",
    "4.1.2": "c9b6fafc-dfc3-4bf6-aa35-47acf24ef9fd",
}
ABSTRACT_URL = _CBS + "2026/8.ShnatonCrimeandJustice/st08_02.xlsx"

NOTES = [
    "הסקר שואל אנשים בני 20 ומעלה אם נפגעו מעבירה ב-12 החודשים שקדמו לריאיון, גם אם לא דיווחו למשטרה. לכן הוא קרוב "
    "יותר לפשיעה עצמה מנתוני המשטרה, אבל זה אומדן ממדגם ולא ספירה.",
    "מ-2017 הסקר של שנה מסוימת נערך מאוקטובר של השנה הקודמת עד ספטמבר, ולכן התשובות נוגעות גם לשנה שלפניה. "
    "ב-2014 עד 2016 הוא נערך בשנה קלנדרית.",
    "גנבה, אלימות, הטרדה מינית ועבירה מקוונת נמדדות באנשים. עבירות נגד דירה ומכונית נמדדות במשקי בית. "
    "אין לחבר ביניהן, ואין לחבר גם סוגי עבירות באותה יחידה: אדם יכול להיפגע מכמה.",
    "האחוזים בעבירות נגד מכונית הם מתוך משקי הבית שיש להם מכונית.",
    "גנבת מכונית נדירה בסקר, ומספר הנפגעים בה הוא תמיד במהימנות נמוכה. ב-2019 וב-2020 כל הנפגעים שבמדגם אמרו שדיווחו, "
    "ולכן מופיע שם 100%.",
    "עבירות מין אינן מוצגות: ברוב השנים האומדן חלש מכדי שהלמ\"ס תפרסם אותו.",
    "נוסח השאלה הפותחת על עבירות מקוונות זהה בשאלוני 2019 ו-2021 עד 2025, ולכן העלייה ב-2021 אינה נובעת משינוי בנוסח. "
    "ב-2023 נוספה לרשימת סוגי העבירה התשובה \"פריצה לחשבון אישי ברשתות חברתיות\", וזה יכול להשפיע על ההשוואה לשנים שלפניה.",
    "ב-2020 הקבוצה \"יהודים\" אינה כוללת \"אחרים\". בשאר השנים היא \"יהודים ואחרים\".",
    "הסקר אינו כולל ילדים ובני נוער, עבירות נגד עסקים, רצח, ועבירות שאין בהן נפגע שאפשר לשאול.",
]

# What the survey can be set beside: the same offence, by the police's own type codes.
POLICE_TYPES = {"car_theft": (711,), "car_parts": (712, 723), "dwelling_theft": (707,)}
# Interviews of survey N run from October N-1 to September N and ask about the 12 months
# before each, so a quarter counts by the share of interviews that ask about it.
WEIGHTS = {(-2, 4): .125, (-1, 1): .375, (-1, 2): .625, (-1, 3): .875,
           (-1, 4): .875, (0, 1): .625, (0, 2): .375, (0, 3): .125}


@functools.lru_cache(maxsize=1)
def rows() -> tuple[tuple, ...]:
    with open(OUT, encoding="utf-8", newline="") as f:
        reader = csv.reader(f)
        if tuple(next(reader)) != COLUMNS:
            raise ValueError("crime_victims.csv: unexpected columns")
        return tuple((int(y), t, o, g, m, float(v) if v else None, q) for y, t, o, g, m, v, q in reader)


def view() -> dict:
    """Everything the tab draws. Small enough (some 1,300 figures) to go in one answer."""
    return {
        "columns": COLUMNS, "rows": rows(), "offences": OFFENCES,
        "person": [o for o in PERSON if o != "any"], "household": HOUSEHOLD, "notes": NOTES,
        "sources": [{"title": "הלמ\"ס, שנתון סטטיסטי 2026, לוח 8.2: 2014 עד 2025", "url": ABSTRACT_URL}] + [
            {"title": f"הלמ\"ס, סקר ביטחון אישי {y}", "url": f"{_CBS}{path}/{'e' if y == 2020 else 'h'}_print.pdf",
             "year": y, "sample": sample, "response": response} for y, (path, sample, response) in EDITIONS.items()],
    }


def _aligned(year: int, by_quarter: dict[tuple[int, int], int]) -> int | None:
    """The cases of the months survey ``year`` asked about; None when a quarter is missing."""
    total = 0.0
    for (back, quarter), weight in WEIGHTS.items():
        n = by_quarter.get((year + back, quarter))
        if n is None:
            return None
        total += weight * n
    return round(total)


def beside_police() -> dict:
    """Households hurt, how many of them reported, and the police's cases on the same months.

    Three offences only. In the others the units (a person, a case) or the
    definitions are too far apart to stand side by side.
    """
    figures = {r[:5]: r[5:] for r in rows()}
    out = []
    for offence, types in POLICE_TYPES.items():
        by_quarter = {(r["year"], r["quarter"]): r["n"] for r in police.fetch(
            "SELECT year, quarter, count(DISTINCT case_no) AS n FROM facts "
            f"WHERE type_code IN ({', '.join('?' * len(types))}) GROUP BY 1, 2", types)}
        for year in sorted(EDITIONS):
            cases = _aligned(year, by_quarter)
            if cases is None:
                continue
            hurt = figures[(year, "8.2", offence, "all", "thousands")]
            told = figures[(year, "8.2", offence, "all", "reported_thousands")]
            out.append({"year": year, "offence": offence, "cases": cases,
                        "hurt": hurt[0] and round(hurt[0] * 1000), "hurt_quality": hurt[1],
                        "reported": told[0] and round(told[0] * 1000), "reported_quality": told[1]})
    return {"rows": out, "source": police.SOURCE}


def download() -> str:
    """The figures as a CSV with Hebrew names beside the keys."""
    out = io.StringIO()
    out.write("\ufeff")
    w = csv.writer(out)
    w.writerow(["שנת הסקר", "לוח", "עבירה", "קבוצה", "מדד", "ערך", "מהימנות", "מפתח עבירה"])
    for y, t, o, g, m, v, q in rows():
        w.writerow([y, t, OFFENCES.get(o, "מרגישים בטוחים ללכת לבד בחשכה"), GROUPS.get(g, g.split(":")[-1]),
                    MEASURES[m], "" if v is None else v, QUALITY_NAMES[q], o])
    return out.getvalue()


GROUPS = {"all": "כלל האוכלוסייה", "jews": "יהודים ואחרים", "arabs": "ערבים", "men": "גברים", "women": "נשים",
          "65+": "65 ומעלה"}
MEASURES = {
    "thousands": "אלפים", "percent": "אחוז", "reported_thousands": "דיווחו למשטרה, אלפים",
    "reported_percent": "דיווחו למשטרה, אחוז", "satisfied": "מרוצים מטיפול המשטרה, אחוז מהמדווחים",
    "reason_trivial": "לא דיווחו: מקרה קל ערך", "reason_unable": "לא דיווחו: המשטרה לא יכולה לטפל",
    "reason_unwilling": "לא דיווחו: המשטרה לא רוצה לטפל", "reason_elsewhere": "לא דיווחו: פנו לגורם אחר",
    "reason_other": "לא דיווחו: סיבה אחרת", "once": "נפגעו פעם אחת, אחוז מהנפגעים",
}
QUALITY_NAMES = {"ok": "רגילה", "low": "נמוכה (טעות דגימה 15%-30%)", "hidden": "לא פורסם (טעות דגימה מעל 30%)",
                 "none": "אין מקרים במדגם"}
