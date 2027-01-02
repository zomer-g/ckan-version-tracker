"""data/roads/station_elements.geojson: the Yitzhak Navon station under the ground, from two approved plans, and the
two stations planned after it (the end of this file).

Written by hand from the sheets, by a language model that read them:
  - permit 2007/0777.05 (Jerusalem's building archive; the plan is kept in OVER with the model p-2007-0777.05): a schematic
    section along the whole station, 1:500, a section of the entrance building, 1:200, and a plan of every floor;
  - plan 108 (mavat, the railway's way on to the city centre): the platforms on the Israeli grid, 1:2500, and the rail's height.
Only what passengers use, and the outer shape of the rest: no technical rooms.

Places are along the station's axis: `s` metres east of the middle of the lift shaft, `t` metres north of the axis.
Run it to write the file again.  python scripts/station_navon.py
"""
import json
import math
from pathlib import Path

import numpy as np

OUT = Path(__file__).resolve().parents[1] / "data" / "roads" / "station_elements.geojson"
# the west ends of the two platforms on the grid (plan 108, read off its grid lines, about half a metre), as WGS84
P12, P34 = (35.20227389, 31.78844715), (35.20217782, 31.78796556)
E12, E34 = (35.20641597, 31.78779872), (35.20631037, 31.78730993)          # the east ends after the longer platforms of plan 108
SHAFT = 14.9                                # the shaft's middle, metres east of the platforms' west ends
KX, KY = 111320 * math.cos(math.radians(31.788)), 110880.0
W = [(a + b) / 2 for a, b in zip(P12, P34)]
dx, dy = (sum(e[0] for e in (E12, E34)) / 2 - W[0]) * KX, (sum(e[1] for e in (E12, E34)) / 2 - W[1]) * KY
L = math.hypot(dx, dy)
D = dx / L, dy / L
HALF = abs((P12[0] - P34[0]) * KX * -D[1] + (P12[1] - P34[1]) * KY * D[0]) / 2     # from the axis to the middle of a platform: 27 m

PERMIT = {"plan": "2007/0777.05", "plan_name": "תחנת הרכבת יצחק נבון, היתר בנייה", "approved": "2017-09-27",
          "url": "https://ykpubdata.jerusalem.muni.il/#/Details?TikNum=2007/0777.05&SystemCode=26400046&Page=ArchivInfo"}
PLAN = {"plan": "תתל/108", "plan_name": "המשך קו הרכבת לירושלים, קטע תחנת יצחק נבון - תחנת החאן", "approved": "2024-08-14",
        "url": "https://mavat.iplan.gov.il/SV4/1/99005048004/310"}
SECTION, FLOORS, TRACK = "חתך אורך סכמטי דרך כל התחנה, 1:500", "תוכניות הקומות וחתך H1-H1, 1:200", "תנוחת מסילות 1:2500 וחתך לאורך"
OFF = "נמדד על הגיליון, בדיוק של כחצי מטר"
STREET, ENTRANCE, HALL, PIT = 815.27, 808.0, 799.0, 793.0                  # as the sheets write them


def at(s, t):
    x, y = (s + SHAFT) * D[0] - t * D[1], (s + SHAFT) * D[1] + t * D[0]
    return [round(W[0] + x / KX, 7), round(W[1] + y / KY, 7)]


rail = lambda s: 738.50 + .002 * (s + SHAFT + 42)                          # 738.50 at the sheet's zero, 42 m before the platforms; 2 per mille up
up = lambda s, h: h + .002 * s                                             # the halls climb with the tracks
rows = []


def add(src, sheet, part, name, kind, ring, floor, top, how="read", note=""):
    """ring: for a piece that runs from one end to another, its corners left and right at the first end, right and left at the other;
    floor, top: heights at the two ends."""
    f, c = (v if isinstance(v, tuple) else (v, v) for v in (floor, top))
    rows.append({"type": "Feature", "properties": {
        "station": "תחנת ירושלים - יצחק נבון", "status": "built", **src, "sheet": sheet, "part": part, "name": name, "kind": kind,
        "seq": sum(r["properties"]["part"] == part for r in rows) + 1, "floor_a": round(f[0], 2), "floor_b": round(f[1], 2), "top_a": round(c[0], 2), "top_b": round(c[1], 2), "how": how, "note": note},
        "geometry": {"type": "Polygon", "coordinates": [[at(*p) for p in [*ring, ring[0]]]]}})


def run(s0, s1, t, width):
    return [(s0, t + width / 2), (s0, t - width / 2), (s1, t - width / 2), (s1, t + width / 2)]


def across(t0, t1, s, width):
    return [(s - width / 2, t0), (s + width / 2, t0), (s + width / 2, t1), (s - width / 2, t1)]


a, b = -SHAFT, 320 - SHAFT                  # the platforms as they stand, 320 m
for side, name in ((HALF, "רציפים 1 ו-2"), (-HALF, "רציפים 3 ו-4")):
    k = "north" if side > 0 else "south"
    add(PERMIT, "תיאור הפרויקט של מתכנן השלד (י.ש.ש)", "cavern-" + k, "אולם " + name, "vault", run(a, b, side, 20), (rail(a) - 1.5, rail(b) - 1.5), (rail(a) + 20.5, rail(b) + 20.5),
        "assumed", "רוחב 20 מטר וגובה 22 מטר לפי אתר המתכנן, www.yss.co.il; הגובה של הרצפה, 1.5 מטר מתחת לפני המסילה, הוא הנחה")
    add(PLAN, TRACK, "platform-" + k, name, "platform", run(a, b, side, 9.8), (rail(a), rail(b)), (rail(a) + 1.06, rail(b) + 1.06),
        "calculated", "המיקום, האורך והרוחב נקראו; הגובה: פני המסילה שבחתך ועוד 1.06 מטר. בחתך של ההיתר הרציף מצויר בגובה 740")
    for d in (-6.6, 6.6):
        add(PLAN, TRACK, "track-" + k, "מסילה", "track", run(a, b, side + d, 2.4), (rail(a), rail(b)), (rail(a), rail(b)), "calculated", "הגובה נקרא; המרחק מהרציף הוא הנחה")

# the middle hall: lift lobby, the long part, the high part under the last escalator, the east part
for s0, s1, top in ((10.7, 41.4, 755.6), (41.4, 147.5, 752.3), (147.5, 191.6, 755.7), (191.6, 262, 752.0)):
    add(PERMIT, SECTION, "hall", "האולם המרכזי", "vault", run(s0, s1, 0, 13), (up(s0, 746.1), up(s1, 746.1)), (up(s0, top), up(s1, top)), "assumed",
        "האורך והגבהים: " + OFF + "; הרוחב, 13 מטר, הוא הנחה")
for s in (19.2, 131.6, 246.8):              # three passages to each platform
    for side in (1, -1):
        add(PERMIT, SECTION, "passage", "מעבר לרציפים", "box", across(6.5 * side, HALF * side, s, 6.5), up(s, 746.1), up(s, 750.3), "calculated",
            "המקום לאורך התחנה והגובה: " + OFF + "; הקצה הוא אמצע הרציף")
        for d in (1, -1):
            add(PERMIT, SECTION, "platform-stairs", "מדרגות נעות לרציף", "escalator", run(s + 3.2 * d, s + 14 * d, HALF * side, 3), (up(s, 746.1), rail(s) + 1.06), (up(s, 746.1), rail(s) + 1.06),
                "assumed", "ב-OpenStreetMap מסומנות מדרגות נעות בשני הכיוונים; המיקום המדויק לא נקרא")
# the three flights of escalators and the tunnel around them
deck = [(32, HALL), (63.4, 781.2), (83.9, 781.2), (115.2, 763.5), (136.4, 763.5), (171.4, up(171.4, 746.1))]
for (s0, h0), (s1, h1) in zip(deck, deck[1:]):
    add(PERMIT, SECTION, "escalators", "ארבע מדרגות נעות", "escalator" if h0 != h1 else "floor", run(s0, s1, 0, 7.3), (h0, h1), (h0, h1), "read", OFF)
lo = np.array([(35.8, 792.8), (62.1, 777.9), (82.7, 777.9), (113.9, 760.4), (135, 760.4), (147.5, 753.9)]).T
hi = np.array([(35.8, 801.6), (64, 787.8), (85.3, 787.8), (116.3, 770.2), (137.9, 770.2), (163.7, 756.1)]).T
cuts = [35.8, 63, 84, 115, 136.5, 147.5]
for s0, s1 in zip(cuts, cuts[1:]):
    add(PERMIT, SECTION, "escalator-tunnel", "מנהרת המדרגות הנעות", "vault", run(s0, s1, 0, 10.6), tuple(np.interp((s0, s1), *lo)), tuple(np.interp((s0, s1), *hi)), "read", OFF)
ring = [(10.7 * math.cos(k / 24 * 2 * math.pi), 10.7 * math.sin(k / 24 * 2 * math.pi)) for k in range(24)]
add(PERMIT, SECTION, "shaft", "פיר המעליות ומדרגות החירום", "shaft", ring, 741.3, PIT, "read", OFF)
# the entrance building's floors under the street, from the plan of the lowest floor
pit = [((x - 704) * .0718, (520 - y) * .0718) for x, y in ((447, 125), (1380, 292), (1467, 743), (875, 857), (535, 908), (527, 880), (268, 890), (268, 712), (447, 670))]
add(PERMIT, FLOORS, "entrance", "קומות הכניסה שמתחת לרחוב", "block", pit, PIT, STREET, "read", "המפלסים רשומים בגיליון")
add(PERMIT, FLOORS, "floor-entrance", "קומת הכניסה", "floor", pit, ENTRANCE, ENTRANCE, "read", "המפלס רשום בגיליון")
add(PERMIT, FLOORS, "floor-passengers", "אולם הנוסעים", "floor", pit, HALL, HALL, "read", "המפלס רשום בגיליון")

# The two stations plan 108 lays down the line, the city centre and the Khan. It gives their platforms, tracks, the rail's height and
# where the entrance buildings stand; no section of a station, so the halls are assumed and nothing between them and the street is drawn.
AHEAD = {                                   # platforms: the corners of a side at the first end and at the other; the rail there; entrances and the ground
    "תחנת מרכז העיר": (719.72, 718.71, [
        ("north", "רציף צפוני", [[35.2149489, 31.7847645], [35.2148835, 31.7846707], [35.2186334, 31.7828216], [35.2186989, 31.7829154]]),
        ("south", "רציף דרומי", [[35.2147409, 31.7844768], [35.2146754, 31.7843831], [35.2184264, 31.7825348], [35.2184908, 31.7826277]])], [
        ("מבנה הכניסה הראשי", 801.8, [[35.2167466, 31.7844423], [35.2171712, 31.7842632], [35.2168568, 31.7839648]]),
        ("מבנה כניסה משני", 794.8, [[35.2182047, 31.7834991], [35.2185535, 31.7832788], [35.2184491, 31.7831582], [35.2182337, 31.7832902], [35.2181494, 31.7831838], [35.2180159, 31.783261]]),
        ("מבנה כניסה דרומי", 801.0, [[35.2161975, 31.7830678], [35.2165101, 31.7830311], [35.2164862, 31.7829082], [35.2161806, 31.7829483]])]),
    "תחנת החאן": (700.35, 699.34, [
        ("north", "רציף מערבי", [[35.2247558, 31.7680639], [35.2246291, 31.7680748], [35.2241987, 31.7644864], [35.2243254, 31.7644747]]),
        ("south", "רציף מזרחי", [[35.2251686, 31.7680278], [35.2250419, 31.7680395], [35.2246146, 31.7644494], [35.2247402, 31.7644376]])], [
        ("מבנה הכניסה הראשי", 751.3, [[35.2241386, 31.7669358], [35.2243953, 31.7669992], [35.2244319, 31.7666582], [35.2242327, 31.7666407]]),
        ("מבנה כניסה משני", 755.4, [[35.2249275, 31.7650466], [35.2249415, 31.7652966], [35.2251726, 31.7652815], [35.2251584, 31.7651121], [35.2252465, 31.7651093], [35.225237, 31.7650312]])]),
}
SAME = "הגובה חושב מהחתך לאורך"
for station, (r0, r1, platforms, doors) in AHEAD.items():
    def planned(part, name, kind, ring, floor, top, how, note, sheet=TRACK):
        rows.append({"type": "Feature", "properties": {
            "station": station, "status": "planned", **PLAN, "sheet": sheet, "part": part, "name": name, "kind": kind,
            "seq": sum(r["properties"]["part"] == part and r["properties"]["station"] == station for r in rows) + 1,
            "floor_a": floor[0], "floor_b": floor[1], "top_a": top[0], "top_b": top[1], "how": how, "note": note},
            "geometry": {"type": "Polygon", "coordinates": [[*ring, ring[0]]]}})

    for k, name, ring in platforms:
        mid = lambda p, q: ((p[0] + q[0]) / 2, (p[1] + q[1]) / 2)
        p0, p1 = mid(ring[0], ring[1]), mid(ring[3], ring[2])
        ux, uy = (p1[0] - p0[0]) * KX, (p1[1] - p0[1]) * KY
        n = math.hypot(ux, uy)
        side = lambda p, t: [round(p[0] - uy / n * t / KX, 7), round(p[1] + ux / n * t / KY, 7)]      # t metres to the left of the way along
        strip = lambda t, w: [side(p0, t + w / 2), side(p0, t - w / 2), side(p1, t - w / 2), side(p1, t + w / 2)]
        planned("cavern-" + k, "אולם " + name, "vault", strip(0, 23), (round(r0 - 1.5, 2), round(r1 - 1.5, 2)), (round(r0 + 10.5, 2), round(r1 + 10.5, 2)), "assumed",
                "בתוכנית אין חתך של התחנה: רוחב האולם (23 מטר) והגובה שלו (12 מטר) הם הנחה, שמכילה את הרציף ואת שתי המסילות")
        planned("platform-" + k, name, "platform", strip(0, 12.1), (r0, r1), (round(r0 + 1.06, 2), round(r1 + 1.06, 2)), "calculated",
                "המיקום, האורך והרוחב נקראו; " + SAME + " ועוד 1.06 מטר, כמו בתחנת יצחק נבון")
        for t in (-7.66, 7.66):
            planned("track-" + k, "מסילה", "track", strip(t, 2.4), (r0, r1), (r0, r1), "calculated", SAME)
    for name, h, ring in doors:
        planned("entrance-site", name, "floor", ring, (h, h), (h, h), "calculated",
                "המיקום נקרא; הגובה הוא גובה הקרקע היום לפי מודל הגבהים של המרכז למיפוי ישראל. מה שבין הכניסה לרציפים לא מצויר, כי התוכנית לא נותנת לו גבהים")


def save(path, mine, key):
    """Write these rows into the file in place of the ones with the same key; the other rows of the file stay."""
    names = {r["properties"][key] for r in mine}
    old = [f for f in json.loads(path.read_bytes())["features"] if f["properties"][key] not in names]
    path.write_text('{"type":"FeatureCollection","features":[\n' + ",\n".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) for r in old + mine) + "\n]}\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    save(OUT, rows, "station")
    print(len(rows), "rows; platforms", round(HALF * 2, 1), "m apart; rail", round(rail(a), 2), "to", round(rail(b), 2), "; platform", round(rail(0) + 1.06, 2), ", under the street", round(STREET - rail(0) - 1.06, 1))
