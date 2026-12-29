"""Build data/aviation/natbag_height.geojson: the building height limits around Ben Gurion.

    python scripts/aviation_natbag_height.py <...gdb of sheet 2>

The plan is TAMA 2/4, https://mavat.iplan.gov.il/SV4/1/99001747/310. Its "GIS drawing (shp)"
zip has a geodatabase per sheet; sheet 2 is the height limits. The shapes are that file's own.
The heights are the regulations' (chapter D and annex C): the file cuts every approach surface
into bands and gives each only the height it begins at. Every surface is compared with the
measures of annex C, and the build stops when one is off by more than TOL_M.

Needs pyogrio and pyproj, which the site itself does not.
"""
import json
import math
import struct
import sys
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "data" / "aviation"
KEY, PLAN = "natbag_height", 'תמ"א 2/4'
TITLE = 'נתב"ג: מישורי הגבלת גובה לבנייה'
URL = "https://mavat.iplan.gov.il/SV4/1/99001747/310"
TOL_M = 100  # 2 mm on a sheet of 1:50,000
SOURCE = ("קובץ ה-GIS הרשמי של מינהל התכנון לתשריט 2 (קנה מידה 1:50,000). "
          "המסלולים בתשריט מצוירים כ-90 מ' מצפון-מזרח למסלולים שבפמ\"ת")
WARNING = ("הנוסח המחייב הוא התכנית עצמה. באתר מינהל התכנון היא רשומה כמאושרת (נבדק ב-29.12.2026). "
           "לפי שינוי 2 מ-2014 הוועדה למר\"מ רשאית לצמצם את המגבלות באזורים מסוימים, "
           "והקלות כאלה אינן מסומנות כאן.")
CUTS = "הפחתות במטרים: מכשול דקיק 15-; דרך 5-; מסילה 7-"
LOWEST = "במקום שבו כמה מישורים חופפים, הנמוך מביניהם קובע"

# Annex C, 4: heights at the base, 3,000 m, 6,600 m and 15,000 m from it. Then the numbers, in the
# file, of the bands where the three segments begin.
RUNWAYS = {
    "12": ((31, 91, 180, 180), (2, 9, 1)), "30": ((40, 100, 190, 190), (39, 31, 30)),
    "08": ((29, 89, 180, 180), (50, 57, 49)), "26": ((41, 101, 190, 190), (11, 21, 20)),
    "21": ((41, 101, 190, 190), (29, 18, 10)), "03": ((37, 97, 190, 190), (41, 47, 40)),
}
AT, WIDTH = (0, 3000, 6600, 15000), (300, 1200, 2280, 4800)


def polygons(wkb: bytes) -> list:
    """The polygons of a little-endian WKB multipolygon, each a list of rings."""
    out, at = [], 9
    for _ in range(struct.unpack_from("<I", wkb, 5)[0]):
        rings, n, at = [], struct.unpack_from("<I", wkb, at + 5)[0], at + 9
        for _ in range(n):
            k, at = struct.unpack_from("<I", wkb, at)[0], at + 4
            v = struct.unpack_from(f"<{2 * k}d", wkb, at)
            at += 16 * k
            rings.append(list(zip(v[::2], v[1::2])))
        out.append(rings)
    return out


def area(ring) -> float:
    return abs(sum(a[0] * b[1] - b[0] * a[1] for a, b in zip(ring, ring[1:]))) / 2


def to_line(q, ring) -> float:
    """From a point to the nearest place on a ring."""
    best = math.inf
    for a, b in zip(ring, ring[1:]):
        u, v = b[0] - a[0], b[1] - a[1]
        t = ((q[0] - a[0]) * u + (q[1] - a[1]) * v) / ((u * u + v * v) or 1)
        t = min(1, max(0, t))
        best = min(best, math.dist(q, (a[0] + t * u, a[1] + t * v)))
    return best


def middle(edge):
    return tuple((a + b) / 2 for a, b in zip(*edge))


def quad(ring) -> list:
    """The four corners of a band: points on its sides, and slivers at a corner, are dropped."""
    r = ring[:-1]
    while len(r) > 4:
        r.pop(min(range(len(r)), key=lambda i: area([r[i - 1], r[i], r[(i + 1) % len(r)], r[i - 1]])))
    return r


def ends(ring) -> tuple:
    """The two parallel edges of a band, the narrow one first, each from its left end to its right,
    as seen looking from the narrow edge to the wide one."""
    r = quad(ring)

    def turn(i):
        a, b, c, d = (r[(i + j) % 4] for j in range(4))
        u, v = (b[0] - a[0], b[1] - a[1]), (d[0] - c[0], d[1] - c[1])
        return abs(u[0] * v[1] - u[1] * v[0]) / (math.hypot(*u) * math.hypot(*v))
    i = min((0, 1), key=turn)
    low, high = sorted([(r[i], r[i + 1]), (r[(i + 3) % 4], r[i + 2])], key=lambda x: math.dist(*x))
    m, n = middle(low), middle(high)
    if (n[0] - m[0]) * (low[1][1] - low[0][1]) > (n[1] - m[1]) * (low[1][0] - low[0][0]):
        low, high = low[::-1], high[::-1]
    return low, high


def measure(what: str, got: float, want: float, seen: list) -> None:
    seen.append((abs(got - want), what, round(got), want))
    if abs(got - want) > TOL_M:
        raise SystemExit(f"{what}: {got:.0f} m, the plan says {want}")


def surfaces(rows: list) -> tuple[list, list]:
    """[(id, polygon in ITM, properties)] and the measures that were compared."""
    one = {k: [p for p in polygons(g) if area(p[0]) > 100] for k, _, g in rows}
    kind = {t.strip(): one[k] for k, t, _ in rows}
    flat, cone, side, strip = (kind[k] for k in (
        "מישור אופקי בגובה 86+", "מישור קוני בגובה 1.20", "מישור מעבר", "רצועת המסלול"))
    out, seen, bases = [], [], []
    for name, (h, bands) in RUNWAYS.items():
        a, b, c = (ends(one[k][0][0]) for k in bands)
        edges = [a[0], b[0], c[0], c[1]]
        bases.append(middle(edges[0]))
        for e, at, width in zip(edges, AT, WIDTH):
            measure(f"{name}, width at {at}", math.dist(*e), width, seen)
            measure(f"{name}, length at {at}", math.dist(middle(e), bases[-1]), at, seen)
        for i, part in enumerate("אבג"):
            low, high = edges[i], edges[i + 1]
            p = {"name": f'מישור גישה ונסיקה (מגנל"ה) {name}, קטע {part}\'', "base_m": h[i], "edge_m": h[i + 1],
                 "clause": "פרק ד', 3(ב); נספח ג', 4", "status": "matched", "exceptions": CUTS, "limits_note": LOWEST}
            if part == "ב" and name != "30":
                p["limits_note"] += ". הגובה בסוף הקטע מעוגל בתכנית"
            if part == "ג" and name in ("26", "30"):
                p |= {"status": "review", "review_reasons":
                      "נספח ג' אומר שבקטע הזה קיימות חריגות בגין הטופוגרפיה, ולא מפרט אותן"}
            out.append((f"{name}-{'abc'[i]}", [[*low, *high[::-1], low[0]]], p))
    for what, ring, r in (("horizontal", flat[0][0], 4000), ("conical", cone[0][0], 6000)):
        for name, b in zip(RUNWAYS, bases):  # the outline is arcs round the bases and their tangents
            measure(f"{what}, from the base of {name}", to_line(b, ring), r, seen)
    gap = max(to_line(q, flat[0][0]) for q in cone[0][1])
    measure("conical begins where the horizontal ends", gap, 0, seen)
    out += [
        ("horizontal", flat[0], {
            "name": "מישור אופקי", "base_m": 86, "edge_m": 86, "clause": "פרק ד', 3(ד); נספח ג', 6",
            "status": "matched", "limits_note": f"המצולע כולל גם את השטח שמתחת למישורים הנמוכים. {LOWEST}"}),
        ("conical", cone[0], {
            "name": "מישור קוני", "base_m": 86, "edge_m": 186, "clause": "פרק ד', 3(ה); נספח ג', 7",
            "status": "matched", "limits_note": LOWEST}),
        ("transition", side[0], {
            "name": "מישור מעבר", "edge_m": 86, "clause": "פרק ד', 3(ג); נספח ג', 5",
            "build_height": "עולה 1 מ' לכל 7 מ' מרחק משולי הרצועה או המגנל\"ה, עד 86 מ' מעל פני הים",
            "status": "review", "exceptions": CUTS, "review_reasons":
            "אין גובה התחלה אחד: הוא משתנה לאורך המסלול, והתכנית רושמת רק את גובה הספים (29 עד 41 מ'). "
            "המצולע כולל גם את הרצועה ואת תחילת המגנל\"ה"}),
        ("strip", strip[0], {
            "name": "רצועת המסלולים", "clause": "פרק ד', 3(א); נספח ג', 3",
            "build_height": "פנויה מכל מכשול", "status": "review",
            "exceptions": "למעט מתקני עזר לניווט",
            "review_reasons": "שלוש הרצועות הן מצולע אחד בקובץ הרשמי, והתכנית אינה רושמת להן גובה"}),
    ]
    for _, _, p in out:
        if "build_height" not in p:
            lo, hi = p["base_m"], p["edge_m"]
            p["build_height"] = f"{lo} מ' מעל פני הים" if lo == hi else f"עולה מ-{lo} עד {hi} מ' מעל פני הים"
    return out, seen


def build(gdb: str) -> list:
    from pyogrio.raw import read
    from pyproj import Transformer
    meta, _, shapes, fields = read(gdb, layer="גובה")
    rows = list(zip(range(len(shapes)), fields[list(meta["fields"]).index("סוג")], shapes))
    found, seen = surfaces(rows)
    # The widest first: a small surface inside a wide one is drawn over it and can be clicked.
    found.sort(key=lambda x: -area(x[1][0]))
    to = Transformer.from_crs(2039, 4326, always_xy=True)
    feats, count = [], {"matched": 0, "review": 0, "unchecked": 0}
    for key, rings, p in found:
        count[p["status"]] += 1
        coords = [[[round(v, 6) for v in to.transform(*q)] for q in r] for r in rings]
        feats.append({"type": "Feature", "id": f"{KEY}-{key}", "properties": {
            "designator": "LLBG", **p, "kind": f'{PLAN}, נתב"ג', "geometry_source": SOURCE, "warning": WARNING,
            "source_title": f"{PLAN}, מינהל התכנון", "source_url": URL},
            "geometry": {"type": "MultiPolygon", "coordinates": [coords]}})
    (OUT / f"{KEY}.geojson").write_text(json.dumps(
        {"type": "FeatureCollection", "features": feats}, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8", newline="\n")
    index = json.loads((OUT / "plans.json").read_text(encoding="utf-8"))["layers"]
    mine = {"key": KEY, "title": TITLE, "records": len(feats), "shapes": len(feats), **count,
            "plan": PLAN, "source": "מינהל התכנון", "source_url": URL}
    layers = [x for x in index if x["key"] != KEY] + [mine]
    (OUT / "plans.json").write_text(json.dumps({"layers": layers}, ensure_ascii=False, indent=1) + "\n",
                                    encoding="utf-8", newline="\n")
    return sorted(seen, reverse=True)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    for off, what, got, want in build(sys.argv[1]):
        print(f"{off:5.0f} m  {what}: {got} (plan {want})")
