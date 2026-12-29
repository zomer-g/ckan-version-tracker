"""Build the planning-limit layers of data/aviation from the airport_limits source.

    python scripts/aviation_plan_layers.py <govscraper/scrapers/airport_limits/data>

One layer per tracked dataset, listed in plans.json: aviation_layers.py rewrites
index.json, and these do not come from the AIP. The heights are of sloping
surfaces, so they are ``base_m`` and ``edge_m`` and never ``lower_m``/``upper_m``,
which a map would draw as a flat box.
"""
import json
import sys
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "data" / "aviation"
HERZLIYA = ("הנוסח המחייב הוא התכנית עצמה. ייתכן שהתכנית כבר אינה בתוקף: לפי סעיף 7.2 "
            "היא פוקעת בהתקיים אחד התנאים שנקבעו בה.")
NATBAG = "הנוסח המחייב הוא התכנית עצמה. תוקף המגבלות היום לא נבדק."
TAMA_2_4 = ("הנוסח המחייב הוא התכנית עצמה. באתר מינהל התכנון היא רשומה כמאושרת (נבדק ב-29.12.2026). "
            'לפי שינוי 2 מ-2014 הוועדה למר"מ רשאית לצמצם את המגבלות באזורים מסוימים, '
            "והקלות כאלה אינן מסומנות כאן.")
# A layer whose dataset is not open in OVER yet has None, and links to the plan's page instead.
LAYERS = [
    ("herzliya_height", "height", "הרצליה: מישורי הגבלת גובה לבנייה",
     'תמ"א 15/ב', "eafb7690-8432-481c-a2b4-772848d9afb4", HERZLIYA),
    ("herzliya_noise", "noise", 'הרצליה: אזורי מגבלות רעש (מר"מ)',
     'תמ"א 15/ב', "d6cc6ea7-c549-43ef-8863-69cbe30af66d", HERZLIYA),
    ("natbag_limits", "natbag_limits", 'נתב"ג: קווי מגבלת גובה וציפורים',
     'תמ"מ 3/21', "24c1f61a-8f80-4005-9e0e-422f461dfe15", NATBAG),
    ("natbag_noise", "natbag_noise", 'נתב"ג: קווי מגבלות רעש',
     'תמ"מ 3/21', "a808c1ac-5fd0-4276-a3b5-e9d7e6e84edd", NATBAG),
    ("natbag_height", "natbag_height", 'נתב"ג: מישורי הגבלת גובה לבנייה',
     'תמ"א 2/4', None, TAMA_2_4),
]


def height(p) -> dict:
    base, edge = p["גובה בסיס (מ' מוחלט)"], p["גובה קצה (מ' מוחלט)"]
    q = {"name": " ".join(x for x in (p["סוג מישור"], p["צד"]) if x),
         "build_height": p["נוסחת גובה"], "clause": p["סעיף"],
         "status": "review" if base is None or "סתירה" in (p["הערה"] or "") or p["סוג מישור"] == "מישור מעבר"
         else "unchecked"}
    if base is not None:
        q["build_height"] = (f"{base} מ' מעל פני הים" if base == edge
                             else f"עולה מ-{base} עד {edge} מ' מעל פני הים")
        q |= {"base_m": base, "edge_m": edge}
    if p["הפחתות"]:
        cut = p["הפחתות"]
        q["exceptions"] = f"הפחתות במטרים: {cut}" if any(c.isdigit() for c in cut) else cut
    return q


def natbag_height(p) -> dict:
    """TAMA 2/4: official shapes, compared with the plan's own measures when the table was built."""
    q = height(p)
    if p["הערה"]:
        q["status"] = "review"
    elif q["status"] == "unchecked":
        q["status"] = "matched"
    if "base_m" not in q and p["גובה קצה (מ' מוחלט)"] is not None:
        q["edge_m"] = p["גובה קצה (מ' מוחלט)"]
    if p["סוג מישור"] != "רצועת המסלולים":
        q["limits_note"] = "במקום שבו כמה מישורים חופפים, הנמוך מביניהם קובע" + (
            ". הגובה בסוף הקטע מעוגל בתכנית" if "מעוגל" in p["ערך מחושב או רשום"] else "")
    return q


def noise(p) -> dict:
    top = p["רעש עד"]
    return {"name": p["אזור"], "noise": f"{p['רעש מ-']}-{top} Ldn" if top else f"מעל {p['רעש מ-']} Ldn",
            "noise_from": p["רעש מ-"], "clause": p["סעיף הגבלות"], "rule": p["תמצית ההגבלה"],
            "status": "unchecked"}


def line(p) -> dict:
    missing = p["קטע שאינו בגרסה המעודכנת (מ')"]
    q = {"name": p["סוג מגבלה"], "status": "review" if missing else "matched"}
    if "רמת רעש" in p:
        q |= {"noise": f"{p['רמת רעש']} Ldn", "noise_from": p["רמת רעש"]}
    return q


MAKE = {"height": height, "natbag_height": natbag_height, "noise": noise, "natbag_limits": line, "natbag_noise": line}


def rounded(c):
    return [round(x, 6) for x in c] if isinstance(c[0], (int, float)) else [rounded(x) for x in c]


def build(src: Path) -> list[dict]:
    index = []
    for key, file, title, plan, dataset, warning in LAYERS:
        found = json.loads((src / f"{file}.geojson").read_text(encoding="utf-8"))["features"]
        # The widest first: a small surface inside a wide one is drawn over it and can be clicked.
        found.sort(key=lambda f: -(f["properties"].get('שטח (מ"ר)') or 0))
        count, rows = {"matched": 0, "review": 0, "unchecked": 0}, []
        for f in found:
            p = f["properties"]
            q = {"designator": p["קוד שדה"], **MAKE[file](p), "kind": f"{plan}, {p['שם שדה']}",
                 "geometry_source": p["מקור הגאומטריה"], "warning": warning,
                 "source_title": f"{plan}, מינהל התכנון",
                 "source_url": p.get("קישור לתכנית") or p["קישור למקור"]}
            if p["הערה"]:
                q["review_reasons" if q["status"] == "review" else "limits_note"] = p["הערה"]
            if q["status"] == "matched" and MAKE[file] is line:
                q["limits_note"] += ". הקו זהה לגרסה המעודכנת לינואר 2025"
            count[q["status"]] += 1
            rows.append({"type": "Feature", "id": p["מזהה"], "properties": q, "geometry": {
                "type": f["geometry"]["type"], "coordinates": rounded(f["geometry"]["coordinates"])}})
        (OUT / f"{key}.geojson").write_text(json.dumps(
            {"type": "FeatureCollection", "features": rows},
            ensure_ascii=False, separators=(",", ":")), encoding="utf-8", newline="\n")
        index.append({"key": key, "title": title, "records": len(rows), "shapes": len(rows), **count,
                      "plan": plan, "source": "מינהל התכנון",
                      **({"dataset_id": dataset} if dataset else {"source_url": rows[0]["properties"]["source_url"]})})
    (OUT / "plans.json").write_text(json.dumps({"layers": index}, ensure_ascii=False, indent=1) + "\n",
                                    encoding="utf-8", newline="\n")
    return index


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    for x in build(Path(sys.argv[1])):
        print(x)
