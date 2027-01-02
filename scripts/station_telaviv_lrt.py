"""The light rail of Tel Aviv under the ground, from approved plans: the underground stations of the Green Line and the Red Line in
data/roads/station_elements.geojson, and the tracks between them in data/roads/rail_plan_tracks.geojson.

Written by hand from the sheets, by a language model that read them:
  - plan תתל/71/ב (mavat; the Green Line, middle section, approved 2017): the track annex, 1:1250, with the line on the Israeli grid
    and its long section; the annex of the stations, 1:500, with their plans and sections;
  - plan תתל/102 (mavat; metro line M2, approved 2024): its track annex draws the Red Line as it is known there, with both tracks, the
    tunnels, the Yehudit station and the outline of Karlibach, and writes the rail's height where the metro passes under it;
  - plan תממ/5/1 (mavat; the Red Line, approved 2003): the track annex, 1:1250. Its heights were changed later: at Karlibach the rail was
    drawn at +6.48, and the plan of 2016 has it at -3.00. What still rests on it is marked as assumed.
  - the plans of the authorisations to build the boxes of Allenby, Yehudit, Shaul HaMelech and Arlozorov (Tel Aviv's engineering archive, June 2015,
    1:200): the box's corners in a table of coordinates, the floors' heights, the halls, platforms, stairs, escalators, lifts and entrances.
Only what passengers use, and the outer shape of the rest: no technical rooms.

Places are metres on the new Israeli grid (EPSG:2039). Run it to write its rows again; the other rows of the files stay.
  python scripts/station_telaviv_lrt.py
"""
import math
from pathlib import Path

from station_navon import save

ROADS = Path(__file__).resolve().parents[1] / "data" / "roads"
# the grid to WGS84 around Tel Aviv, fitted to the exact conversion: within 2 mm
LNG = (34.7865377036, .1059129785, -.0004102186, 8.841e-07, .000103993, -8.841e-07)
LAT = (32.0776019222, .0003492717, .0901774273, -4.42697e-05, 1.1706e-06, -6.448e-07)
GREEN = {"plan": "תתל/71/ב", "plan_name": "רכבת קלה במטרופולין ת״א, הקו הירוק, מקטע מרכזי", "approved": "2017-01-09", "url": "https://mavat.iplan.gov.il/SV4/1/99000312179/310"}
METRO = {"plan": "תתל/102", "plan_name": "קו מטרו M2", "approved": "2024-04-30", "url": "https://mavat.iplan.gov.il/SV4/1/99001003585/310"}
RED = {"plan": "תממ/5/1", "plan_name": "תוכנית מתאר מחוזית, מחוז תל אביב, שינוי מס׳ 1, מערכת הסעת המונים", "approved": "2003-09-02", "url": "https://mavat.iplan.gov.il/SV4/1/99001666/310"}
def permit(number, folder):
    return {"plan": "הרשאה " + number, "plan_name": "תוכנית הבקשה לבניית קופסת התחנה, הקו האדום, 2015", "approved": "",
            "url": f"https://handasa.tel-aviv.gov.il/Pages/SearchResultsAnonPageNew.aspx?partialAddress=5002_{folder}"}


TRACKS, WAYS, M2 = "נספח המסילה, תנוחה וחתך לאורך 1:1250", "נספח מבני דרך, תנוחות וחתכים של התחנות", "נספח מסילה, גיליונות 8 ו-9, 1:1250"
OLD = "נספח מס׳ 2, תנוחת המסילות וחתכים לאורך 1:1250"

# the Green Line's middle every 20 m: chainage, E - 179000, N - 662000, metres from the middle to each track, the rail's height
LINE = (
    "10295 68.0 761.0 5.3 10.70;10315 78.1 778.3 5.3 10.70;10335 88.1 795.6 5.3 10.70;10355 98.1 812.9 5.3 10.70;10375 108.0 830.3 5.3 10.70;10395 118.0 847.6 5.3 10.70;"
    "10415 128.0 864.9 5.3 10.70;10435 138.0 882.2 5.3 10.70;10455 148.0 899.6 5.3 10.70;10475 158.0 916.9 5.3 10.70;10495 168.0 934.2 5.3 10.70;"
    "10515 177.0 952.1 5.3 10.70;10535 184.3 970.6 5.3 10.70;10555 187.8 990.2 5.3 10.70;10575 187.8 1010.2 5.3 10.70;10595 185.8 1030.1 5.3 10.70;"
    "10615 179.5 1049.0 5.4 10.74;10635 172.1 1066.9 5.5 10.78;10656 161.9 1083.9 5.5 10.83;10676 152.8 1101.7 5.5 10.88;10696 145.7 1120.2 5.4 10.92;"
    "10716 140.1 1139.4 5.5 10.97;10737 138.4 1159.2 5.7 11.02;10757 135.8 1179.0 5.7 11.07;10777 138.9 1198.7 5.7 11.11;10797 141.3 1218.4 5.6 11.16;"
    "10818 147.3 1237.4 5.4 11.21;10838 154.9 1255.9 5.3 11.26;10858 164.0 1273.7 5.3 11.30;10878 173.3 1291.3 5.3 11.35;10899 183.7 1308.3 5.4 11.40;"
    "10919 195.5 1324.5 5.5 11.45;10939 209.2 1338.8 5.5 11.50;10960 223.7 1352.5 5.3 11.41;10980 240.4 1363.5 5.2 11.17;11000 257.4 1373.9 5.2 10.94;"
    "11020 275.6 1382.2 5.2 10.69;11041 293.8 1390.4 5.2 10.43;11061 312.0 1398.6 5.2 10.19;11081 330.2 1407.0 5.3 9.94;11102 348.1 1415.9 5.5 9.69;"
    "11122 365.8 1425.3 5.9 9.44;11142 383.0 1435.4 6.3 9.20;11162 400.1 1445.8 6.8 8.95;11183 416.6 1457.1 7.0 8.69;11203 433.5 1467.7 7.1 8.44;"
    "11223 449.8 1479.3 7.0 8.20;11244 466.4 1490.6 6.9 7.95;11264 483.1 1501.4 6.8 7.77;11284 499.8 1512.6 7.0 7.63;11304 516.4 1523.7 7.0 7.52;"
    "11325 533.1 1534.6 7.0 7.51;11345 549.4 1546.3 7.0 7.50;11365 565.0 1558.7 7.0 7.50;11384 580.4 1571.5 6.9 7.50;11404 596.0 1584.1 7.0 7.50;"
    "11423 611.5 1596.7 7.0 7.50;11443 626.1 1610.3 7.0 7.50;11462 639.5 1625.2 7.0 7.50;11482 652.9 1640.0 7.0 7.50;11501 666.3 1654.9 7.0 7.50;"
    "11520 679.7 1669.7 7.0 7.50;11540 693.1 1684.6 7.0 7.50;11560 705.9 1699.9 7.1 7.50;11579 717.5 1716.2 7.1 7.50;11598 721.1 1735.4 7.1 7.50;"
    "11618 718.3 1755.2 7.2 7.42;11637 715.4 1774.9 7.0 7.34;11657 709.8 1794.1 6.3 7.19;11676 704.7 1813.5 5.5 6.92;11696 700.6 1833.0 4.6 6.64;"
    "11715 696.8 1852.6 4.6 6.36;11735 692.9 1872.2 4.8 6.08;11754 689.3 1891.9 5.0 5.80;11774 685.6 1911.6 5.2 5.52;11793 681.8 1931.2 5.3 5.25;"
    "11813 678.0 1950.8 5.3 4.97;11832 674.3 1970.5 5.3 4.69;11852 670.2 1990.1 5.3 4.42;11871 666.3 2009.7 5.3 4.13;11891 662.5 2029.3 5.3 3.85;"
    "11910 658.3 2048.9 5.3 3.58;11930 653.8 2068.3 5.3 3.30;11949 649.3 2087.8 5.4 3.02;11969 645.1 2107.4 5.3 2.74;11988 640.6 2126.9 5.2 2.46;"
    "12008 635.5 2146.2 5.1 2.18;12027 631.9 2165.8 5.5 1.91;12046 626.8 2185.1 5.7 1.63;12066 620.9 2204.2 6.2 1.35;12086 610.4 2221.1 5.9 1.08;"
    "12105 600.7 2238.5 5.9 0.80;12124 588.6 2254.3 5.7 0.52;12144 577.2 2270.7 5.4 0.24;12163 569.3 2288.9 5.5 0.00;12183 562.0 2307.4 6.0 -0.21;"
    "12202 557.4 2326.9 6.8 -0.40;12222 553.7 2346.5 7.4 -0.42;12241 552.1 2366.4 7.4 -0.44;12260 552.0 2386.4 7.4 -0.45;12280 551.9 2406.4 7.4 -0.45;"
    "12299 551.8 2426.4 7.4 -0.45;12318 551.6 2446.4 7.4 -0.45;12338 551.5 2466.4 7.4 -0.45;12357 551.4 2486.4 7.4 -0.45;12376 551.3 2506.4 7.4 -0.45;"
    "12395 551.1 2526.4 7.4 -0.45;12415 550.6 2546.4 7.1 -0.50;12435 549.7 2566.4 6.5 -0.56;12456 548.5 2586.4 6.0 -0.68;12476 548.4 2606.4 5.7 -0.95;"
    "12496 547.5 2626.3 5.8 -1.22;12516 547.3 2646.3 5.9 -1.51;12536 546.7 2666.3 5.9 -1.80;12557 545.7 2686.3 5.9 -2.10;12577 544.3 2706.2 5.8 -2.39;"
    "12597 542.4 2726.1 5.7 -2.68;12617 540.3 2746.0 5.6 -2.97;12638 537.8 2765.9 5.5 -3.27;12658 534.9 2785.7 5.4 -3.56;12678 532.0 2805.4 5.3 -3.85;"
    "12698 528.7 2825.2 5.3 -4.15;12718 526.2 2845.0 5.4 -4.44;12739 523.1 2864.8 5.4 -4.73;12759 520.0 2884.5 5.3 -5.02;12779 516.9 2904.3 5.2 -5.32;"
    "12799 514.0 2924.1 5.1 -5.61;12820 511.1 2943.9 5.0 -5.90;12840 508.6 2963.7 4.9 -6.19;12860 506.7 2983.6 4.9 -6.49;12880 505.6 3003.6 5.0 -6.78;"
    "12901 505.0 3023.6 5.2 -7.08;12921 504.2 3043.5 5.5 -7.32;12941 504.2 3063.4 5.7 -7.56;12961 503.5 3083.4 5.7 -7.77;12982 504.6 3103.3 5.3 -7.95;"
    "13002 503.8 3123.3 5.1 -8.13;13022 504.8 3143.3 5.2 -8.24;13042 503.6 3163.2 5.8 -8.35;13062 503.1 3183.2 6.3 -8.42;13083 502.0 3203.0 6.8 -8.46;"
    "13103 502.3 3223.0 7.1 -8.50;13123 500.5 3242.9 7.4 -8.50;13143 499.8 3262.8 7.4 -8.50;13163 500.2 3282.8 7.4 -8.50;13183 500.5 3302.8 7.4 -8.50;"
    "13203 500.8 3322.8 7.4 -8.50;13223 501.1 3342.8 7.4 -8.50;13243 501.5 3362.8 7.4 -8.50;13263 501.9 3382.8 7.4 -8.50;13283 502.9 3402.8 7.4 -8.50;"
    "13303 503.4 3422.8 7.1 -8.51;13323 503.4 3442.8 6.5 -8.58;13343 503.4 3462.8 5.6 -8.65;13363 503.9 3482.8 5.1 -8.74;13383 504.1 3502.8 5.2 -8.83;"
    "13403 504.0 3522.8 5.3 -8.92;13423 504.3 3542.8 5.3 -9.02;13443 505.2 3562.8 5.5 -9.12;13463 506.8 3582.7 5.5 -9.21;13483 509.1 3602.5 5.6 -9.31;"
    "13503 511.5 3622.4 5.4 -9.40;13523 515.0 3642.0 5.4 -9.50;13543 518.0 3661.8 5.3 -9.60;13563 521.8 3681.4 5.2 -9.69;13583 525.1 3701.2 5.2 -9.79;"
    "13603 528.8 3720.8 5.3 -9.88;13623 532.3 3740.5 5.3 -9.98;13643 536.0 3760.2 5.4 -10.08;13663 539.5 3779.9 5.5 -10.17;13683 543.1 3799.5 5.5 -10.26;"
    "13703 546.4 3819.2 5.6 -10.35;13723 549.8 3838.9 5.7 -10.39;13743 552.9 3858.7 6.3 -10.43;13763 556.6 3878.3 6.8 -10.45;13783 560.3 3898.0 7.3 -10.45;"
    "13803 563.8 3917.7 7.4 -10.45;13823 567.0 3937.4 7.4 -10.45;13843 570.1 3957.2 7.4 -10.45;13863 573.1 3977.0 7.4 -10.45;13883 576.2 3996.7 7.4 -10.45;"
    "13903 579.3 4016.5 7.4 -10.45;13923 582.4 4036.3 7.4 -10.45;13943 585.4 4056.0 7.4 -10.45;13963 589.4 4075.6 7.4 -10.40;13983 593.8 4095.1 7.4 -10.32;"
    "14003 598.0 4114.7 6.8 -10.23;14023 601.3 4134.4 6.1 -10.03;14043 604.7 4154.1 5.5 -9.83;14063 608.2 4173.8 5.4 -9.55;14083 611.2 4193.6 5.3 -9.22;"
    "14103 614.8 4213.2 5.3 -8.88;14123 618.3 4232.9 5.3 -8.48;14143 621.6 4252.7 5.3 -8.08;14163 625.1 4272.3 5.3 -7.68;14183 628.5 4292.1 5.2 -7.28;"
    "14203 632.0 4311.7 5.1 -6.88;14223 635.4 4331.4 5.0 -6.48;14243 638.8 4351.2 5.0 -6.08;14263 642.5 4370.8 5.1 -5.68;14283 646.5 4390.4 5.2 -5.28;"
    "14303 649.4 4410.2 5.0 -4.88;14323 652.9 4429.9 4.8 -4.48;14343 655.8 4449.7 4.6 -4.08;14363 659.6 4469.3 5.0 -3.68;14383 660.6 4489.2 5.7 -3.28;"
    "14403 663.1 4509.0 5.8 -2.88;14423 668.2 4528.3 5.6 -2.47;14443 674.8 4547.2 5.0 -2.05;14463 677.0 4567.0 4.8 -1.36;14483 681.4 4586.5 4.8 -0.50;"
    "14503 683.9 4606.3 4.8 0.38")


def wgs(e, n):
    x, y = (e - 180000) / 1e4, (n - 665000) / 1e4
    b = (1, x, y, x * x, x * y, y * y)
    return [round(sum(c * v for c, v in zip(k, b)), 7) for k in (LNG, LAT)]


def left(line, off):
    """A line moved `off` metres to its left; off: one number, or one for every point."""
    out = []
    for i, p in enumerate(line):
        a, b = line[max(0, i - 1)], line[min(len(line) - 1, i + 1)]
        ux, uy = b[0] - a[0], b[1] - a[1]
        u, o = math.hypot(ux, uy), off[i] if isinstance(off, list) else off
        out.append((p[0] - uy / u * o, p[1] + ux / u * o))
    return out


def dense(line, step=20):
    out = [line[0]]
    for a, b in zip(line, line[1:]):
        n = max(1, round(math.dist(a, b) / step))
        out += [(a[0] + (b[0] - a[0]) * k / n, a[1] + (b[1] - a[1]) * k / n) for k in range(1, n + 1)]
    return out


def along(line, known):
    """Heights along a line from heights at places near it: [((E, N), height)], in order."""
    far, at = [0.0], []
    for a, b in zip(line, line[1:]):
        far.append(far[-1] + math.dist(a, b))
    for p, h in known:
        best = min((abs((p[0] - a[0]) * (b[1] - a[1]) - (p[1] - a[1]) * (b[0] - a[0])) / l + 9 * max(0, -t, t - 1) * l, s + min(1, max(0, t)) * l)
                   for a, b, s in zip(line, line[1:], far) if (l := math.dist(a, b)) for t in [((p[0] - a[0]) * (b[0] - a[0]) + (p[1] - a[1]) * (b[1] - a[1])) / l / l])
        at.append((best[1], h))
    assert all(a[0] < b[0] for a, b in zip(at, at[1:])), at
    out = []
    for s in far:
        k = next((i for i, v in enumerate(at) if v[0] >= s), len(at) - 1)
        (s0, h0), (s1, h1) = at[max(0, k - 1)], at[k]
        out.append(h1 if s1 == s0 or s >= s1 else h0 if s <= s0 else h0 + (h1 - h0) * (s - s0) / (s1 - s0))
    return out


class Box:
    """A station's box by its inner corners, as its plan writes them: left and right at the start, left and right at the end.
    Places in it: s metres from its start along its middle, t metres to the left of the middle."""

    def __init__(self, a, d, b, c):
        self.p, q = ((a[0] + d[0]) / 2, (a[1] + d[1]) / 2), ((b[0] + c[0]) / 2, (b[1] + c[1]) / 2)
        self.L = math.dist(self.p, q)
        self.u = (q[0] - self.p[0]) / self.L, (q[1] - self.p[1]) / self.L

    def at(self, s, t=0):
        return self.p[0] + s * self.u[0] - t * self.u[1], self.p[1] + s * self.u[1] + t * self.u[0]

    def where(self, p):
        x, y = p[0] - self.p[0], p[1] - self.p[1]
        return x * self.u[0] + y * self.u[1], y * self.u[0] - x * self.u[1]

    def through(self, line, off=0, room=45):
        """A line that passes the station, moved to run through its box `off` metres to the left of its middle."""
        keep = [p for p in line if abs(self.where(p)[1]) > 60 or not -room < self.where(p)[0] < self.L + room]
        k = next(i for i, p in enumerate(keep) if self.where(p)[0] > 0 and abs(self.where(p)[1]) < 60) if any(self.where(p)[0] > 0 and abs(self.where(p)[1]) < 60 for p in keep) else len(keep)
        return [*keep[:k], self.at(0, off), self.at(self.L, off), *keep[k:]]


B_ALLENBY = Box((178851.83, 663331.59), (178864.27, 663313.44), (178957.66, 663404.08), (178970.09, 663385.93))
B_YEHUDIT = Box((180123.39, 664128.01), (180140.82, 664114.59), (180202.17, 664230.32), (180219.60, 664216.90))
B_SHAUL = Box((180474.22, 664834.20), (180493.87, 664824.30), (180529.68, 664944.18), (180549.33, 664934.27))
B_ARLOZOROV = Box((180878.91, 665424.94), (180885.85, 665404.07), (180995.79, 665463.80), (181002.73, 665442.92))
# ---------- the tracks ----------
tracks = []


def track(src, sheet, code, name, line, heights, how, note, status, width=7.5):
    tracks.append({"type": "Feature", "properties": {**src, "sheet": sheet, "track": code, "name": name, "kind": "light", "status": status, "how": how, "note": note,
                                                     "width": width, "heights": " ".join(f"{h:.2f}" for h in heights)},
                   "geometry": {"type": "LineString", "coordinates": [wgs(*p) for p in line]}})


pts = [tuple(float(v) for v in q.split()) for q in LINE.split(";")]
mid, half, rail = [(179000 + p[1], 662000 + p[2]) for p in pts], [p[3] for p in pts], [p[4] for p in pts]
SAID = "בבנייה. התוואי נמדד על הגיליון, בדיוק של כמטר עד שניים; הגובה נקרא מהחתך לאורך, ובין תחנת לוינסקי לתחילת החתך, כ-350 מטר, הושלם בקו ישר"
track(GREEN, TRACKS, "ירוק-מערב", "הקו הירוק, המסילה המערבית", left(mid, half), rail, "calculated", SAID, "planned")
track(GREEN, TRACKS, "ירוק-מזרח", "הקו הירוק, המסילה המזרחית", left(mid, [-h for h in half]), rail, "calculated", SAID, "planned")

W = [(179652.5, 663649.8), (179675.3, 663671.9), (179700.7, 663696.1), (179738.0, 663731.2), (180048.5, 664033.6), (180076.8, 664061.8), (180104.7, 664093.2), (180129.5, 664124.6), (180219.8, 664241.8),
     (180266.5, 664306.7), (180290.1, 664349.5), (180319.8, 664423.8), (180408.3, 664666.9), (180488.5, 664849), (180538.9, 664944.3), (180566.3, 664998.7)]
E = [(179674.8, 663649.8), (179711.0, 663685.6), (179747.2, 663721.9), (180058.3, 664024.9), (180086.6, 664053.1), (180114.6, 664084.5), (180139.3, 664115.8), (180224.8, 664226.9),
     (180274.4, 664295.9), (180296.0, 664334.9), (180328.1, 664413.5), (180423.1, 664670.0), (180500.5, 664843), (180550.2, 664938.6), (180580.5, 664998.7)]
sheet8 = lambda x, y: (177500 + ((x - 1133) * .8 + (y - 108) * .6) / 1.57, 662850 + ((x - 1028) * .6 - (y - 108) * .8) / 1.57)          # the small pictures of the three sheets, by their grid lines
sheet9 = lambda x, y: (179000 + ((x - 1845) * .942 + (y - 113) * .336) / 1.592, 663638 + ((x - 1845) * .336 - (y - 113) * .942) / 1.592)
sheet11 = lambda x, y: (180425 + ((x - 1690) * .568 + (y - 108) * .823) / 1.58, 664750 + ((x - 1100) * .823 - (y - 108) * .568) / 1.58)
sheet12 = lambda x, y: (180775 + ((x - 718) * .912 + (y - 113) * .41) / 1.573, 665455 + ((x - 718) * .41 - (y - 113) * .912) / 1.573)
west = [sheet8(*p) for p in ((1545, 400), (1575, 408), (1640, 420), (1720, 428), (1800, 430), (1900, 427), (2000, 425), (2090, 426), (2160, 431), (2220, 444))] + \
       [sheet9(*p) for p in ((367, 436), (475, 450), (592, 478), (715, 505), (800, 520), (870, 540), (960, 560), (1050, 562), (1150, 555), (1275, 546), (1390, 531))]
center = [sheet9(*p) for p in ((1390, 531), (1452, 514), (1532, 493), (1612, 472), (1680, 455), (1750, 440), (1830, 438), (1900, 450), (2000, 485), (2100, 530), (2200, 575), (2290, 605))] + [(179433.5, 663467.7), (179552, 663552), (179596, 663584.1)]
north = [sheet11(*p) for p in ((1760, 350), (1850, 333), (1950, 313), (2050, 296), (2150, 280), (2220, 272))] + \
        [sheet12(*p) for p in ((520, 255), (560, 238), (600, 225), (650, 217), (700, 217), (755, 222), (874, 233), (1000, 247), (1200, 267), (1400, 287), (1480, 300), (1560, 320), (1650, 345), (1740, 372))]
KARLIBACH = -3.0                                            # the Red Line's rail in its stations
ALLENBY, YEHUDIT, SHAUL, ARLOZOROV = .35 - .35, -4.15 - .35, -9.15 - .35, -13.15 - .35          # the platform's height is written; the rail 0.35 below it
west = [*west[:-1], B_ALLENBY.at(-48), B_ALLENBY.at(0)]
center = [B_ALLENBY.at(0), B_ALLENBY.at(B_ALLENBY.L), *center[5:]]
W, E = (B_SHAUL.through(B_YEHUDIT.through(line, off), off) for line, off in ((W, 6.6), (E, -6.6)))
north = B_ARLOZOROV.through(north, 0, 60)
GUESS = "קו בנוי, ואלה לא נתונים של מה שנבנה. "
track(RED, OLD, "אדום-יפו", "הקו האדום, מהיציאה ביפו עד תחנת אלנבי, שתי המסילות", dense(west), along(dense(west), [(west[0], -.16), (west[-1], ALLENBY)]), "assumed",
      GUESS + "התוואי מתוכנית 2003, ששונתה אחר כך. הגובה הוא הנחה: 0.16 מטר מתחת לפני הים ביציאה לפי התוכנית, ובגובה פני הים באלנבי לפי תוכנית התחנה מ-2015", "built", 11)
known = [(center[0], ALLENBY), (center[1], ALLENBY), ((179247, 663368), -1.25), ((179552, 663552), KARLIBACH), ((179596, 663584), KARLIBACH)]
d = dense(center)
for code, name, off in (("מערב", "המערבית", 6.6), ("מזרח", "המזרחית", -6.6)):
    track(RED, OLD, "אדום-דרום-" + code, "הקו האדום, תחנת אלנבי עד קרליבך, המסילה " + name, left(d, off), along(d, known), "assumed",
          GUESS + "התוואי מתוכנית 2003, ובאלנבי מתוכנית התחנה מ-2015. הגובה באלנבי מתוכנית התחנה, ובקרליבך ו-360 מטר ממערב לה מהחתך של הקו הירוק (תתל/71/ב, 2016)", "built")
for code, name, line in (("מערב", "המערבית", W), ("מזרח", "המזרחית", E)):
    d = dense(line)
    track(METRO, M2, "אדום-מרכז-" + code, "הקו האדום, תחנת קרליבך עד שאול המלך, המסילה " + name, d,
          along(d, [(d[0], KARLIBACH), ((179754, 663737), KARLIBACH), ((180062, 664035), -4.4), (B_YEHUDIT.at(0), YEHUDIT), (B_YEHUDIT.at(B_YEHUDIT.L), YEHUDIT), (B_SHAUL.at(0), SHAUL), (B_SHAUL.at(B_SHAUL.L), SHAUL), (d[-1], -10.0)]), "assumed",
          GUESS + "התוואי והרוחב נמדדו בתוכנית המטרו, שמשרטטת את הקו. הגובה נקרא בקרליבך (3.00 מטר מתחת לפני הים) וליד תחנת יהודית (4.4 מתחת), ובתחנות יהודית ושאול המלך הוא מתוכניות התחנות מ-2015; בין התחנות השיפוע הושלם בקו ישר", "built")
    side = 6.6 if code == "מערב" else -6.6
    q = [d[-1], *left(dense(north), side)]
    track(RED, OLD, "אדום-צפון-" + code, "הקו האדום, תחנת שאול המלך עד תחנת אבא הלל, המסילה " + name, q,
          along(q, [(q[0], -10.0), (B_ARLOZOROV.at(0), ARLOZOROV), (B_ARLOZOROV.at(B_ARLOZOROV.L), ARLOZOROV), (sheet12(1740, 372), -2.0)]), "assumed",
          GUESS + "התוואי מתוכנית 2003, ובתחנת ארלוזורוב מתוכנית התחנה. הגובה בשאול המלך ובארלוזורוב מתוכניות התחנות מ-2015, ובאבא הלל מתוכנית 2003; ביניהם הושלם בקו ישר", "built")

# ---------- the stations ----------
rows = []


class Station:
    """Places in it: s metres along from p0 towards p1, t metres to the left."""

    def __init__(self, name, status, p0, p1, src, sheet):
        self.name, self.status, self.p0, self.src, self.sheet = name, status, p0, src, sheet
        self.L = math.dist(p0, p1)
        self.u = (p1[0] - p0[0]) / self.L, (p1[1] - p0[1]) / self.L

    def at(self, s, t):
        return self.p0[0] + s * self.u[0] - t * self.u[1], self.p0[1] + s * self.u[1] + t * self.u[0]

    def run(self, s0, s1, t, width):
        return [self.at(s0, t + width / 2), self.at(s0, t - width / 2), self.at(s1, t - width / 2), self.at(s1, t + width / 2)]

    def add(self, part, name, kind, ring, floor, top, how, note="", src=None, sheet=None):
        f, c = (v if isinstance(v, tuple) else (v, v) for v in (floor, top))
        rows.append({"type": "Feature", "properties": {
            "station": self.name, "status": self.status, **(src or self.src), "sheet": sheet or self.sheet, "part": part, "name": name, "kind": kind,
            "seq": sum(r["properties"]["part"] == part and r["properties"]["station"] == self.name for r in rows) + 1,
            "floor_a": round(f[0], 2), "floor_b": round(f[1], 2), "top_a": round(c[0], 2), "top_b": round(c[1], 2), "how": how, "note": note},
            "geometry": {"type": "Polygon", "coordinates": [[wgs(*p) for p in [*ring, ring[0]]]]}})

    def flight(self, kind, a, b, width, high, low, how, note, shift=0, **kw):
        """Stairs or escalators from a (their upper end) to b, `shift` metres to the left of that line."""
        l = math.dist(a, b)
        x, y = -(b[1] - a[1]) / l, (b[0] - a[0]) / l
        p, q = shift + width / 2, shift - width / 2
        self.add(*{"escalator": ("escalators", "מדרגות נעות"), "stairs": ("stairs", "מדרגות")}[kind], kind,
                 [(a[0] + x * p, a[1] + y * p), (a[0] + x * q, a[1] + y * q), (b[0] + x * q, b[1] + y * q), (b[0] + x * p, b[1] + y * p)], (high, low), (high, low), how, note, **kw)

    def lift(self, c, along, size, low, high, how, note, name="מעלית", **kw):
        """A lift's shaft around c; along: a direction, size: its length that way and its width. To the street it stands out 2.8 metres, its cabin's height."""
        l = math.hypot(*along)
        x, y = along[0] / l, along[1] / l
        p, q = size[0] / 2, size[1] / 2
        self.add("lifts", name, "lift", [(c[0] + x * i * p - y * j * q, c[1] + y * i * p + x * j * q) for i, j in ((-1, 1), (-1, -1), (1, -1), (1, 1))], low, high, how, note, **kw)

    def opening(self, name, ring, street, how, note, **kw):
        """Where one goes down from the street. The ring starts with the side one walks in through."""
        self.add("opening", name, "opening", ring, street, street + 1.1, how, note, **kw)

    def tunnel(self, a, b, width, high, low, how, note, clear=3.2, **kw):
        """The sloping passage around stairs that go on under the ground."""
        l = math.dist(a, b)
        x, y = -(b[1] - a[1]) / l * width / 2, (b[0] - a[0]) / l * width / 2
        self.add("escalator-tunnel", "מעבר משופע", "box", [(a[0] + x, a[1] + y), (a[0] - x, a[1] - y), (b[0] - x, b[1] - y), (b[0] + x, b[1] + y)], (high, low), (high + clear, low + clear), how, note, **kw)


def box(x0, x1, y0, y1):
    return [(x0, y1), (x0, y0), (x1, y0), (x1, y1)]


SEEN = "נמדד על הגיליון, בדיוק של כמטר עד שניים"
SLOPE = "המקום נמדד על הגיליון; השיפוע והמקום המדויק של המדרגות הם הנחה"


def island(st, r, s0, s1, width, outer, apart, hall, ceiling, how, why):
    """The parts every station with one platform between two tracks has. r: the rail; s0, s1: the box's ends; hall, ceiling: the floor and ceiling of the ticket hall."""
    st.add("cavern-north", "קומת הרציף", "box", st.run(s0, s1, 0, outer), r, hall - 1.5, how, why)
    st.add("platform-north", "הרציף", "platform", st.run(0, st.L, 0, width), r, r + .3, how, why)
    for side in (apart, -apart):
        st.add("track-north", "מסילה", "track", st.run(s0, s1, side, 2.4), r, r, how, why)
    st.add("hall", "אולם הכרטיסים", "box", st.run(s0, s1, 0, outer), hall, ceiling, how, why)


def inside(st, hall, rail, esc, stair, how, why, ends=((32, 13.6), (49.4, 67.4)), lift=40.7):
    """Between the ticket hall and the platform: two flights and the lifts between them. esc, stair: metres to the left of the middle."""
    for a, b in ends:
        for kind, t, width in (("escalator", esc, 1.7), ("stairs", stair, 2.9)):
            st.flight(kind, st.at(a, t), st.at(b, t), width, hall, rail + .3, how, why)
    st.lift(st.at(lift, 0), st.u, (4.4, 3.2), rail + .3, hall + 3.5, how, why, "מעליות לרציף")


DIMS = "הקופסה והרציף נמדדו על התנוחה; הגבהים לפי המידות הכתובות בחתך: הרציף 0.30 מטר מעל המסילה, 5.15 מטר פנוי, תקרת ביניים 1.50 ואולם של 5.20 מטר"
LEVELS = "המקום נמדד בתנוחות של מפלס הרחוב ומפלס 1- בגיליון; גובה הרחוב הוא הקרקע של היום לפי מודל הגבהים של המרכז למיפוי ישראל"
DOWN = "המקום נמדד בתנוחות של מפלס 1- ומפלס 2- בגיליון, והגבהים לפי החתך"


def places(st, *views):
    """From a place on a sheet to the grid, a function for every view: metres for a pixel, and where s = 0 and t = 0 are (the drawn axis may lean)."""
    return [lambda *q, k=k, y0=y0, x0=x0, lean=lean, side=side: [st.at((y0 - y) * k * side, (x0 + (y0 - y) * lean - x) * k * side) for x, y in q] for k, x0, y0, lean, side in views]


# Arlozorov, Green Line: its sheet has the south on top
s = Station("תחנת אבן גבירול-ארלוזורוב", "planned", (179572.2, 665966.5), (179585.7, 666044.2), GREEN, WAYS)
island(s, -10.45, -66, 130, 9.6, 25.5, 7.4, -3.5, 1.7, "calculated", DIMS + ". בחתך של 2016 התחנה קצרה יותר, 165 מטר")
inside(s, -3.5, -10.45, -1.2, 1.25, "calculated", DOWN, ((31.1, 13.2), (48.4, 65.3)), 39.6)
one, top = places(s, (.1256, 830.5, 1290, .0066, -1), (.0726, 859, 2206.5, 0, -1))
pit = top((485, 1193), (527, 1283), (592, 1440), (275, 1440), (275, 1283))
s.opening("הכניסה מהכיכר", pit, 13.2, "calculated", LEVELS)
s.add("entrance", "חצר הכניסה הפתוחה", "block", pit, -3.5, 13.2, "calculated", LEVELS)
for kind, a, b, w in (("escalator", (512, 1262), (303, 1352), 2.9), ("stairs", (492, 1216), (290, 1303), 2.1)):
    s.flight(kind, *top(a, b), w, 13.2, 5.4, "calculated", LEVELS + ". גובה מפלס הביניים נמדד בחתך")
s.add("floor-middle", "מפלס הביניים בחצר", "floor", [s.at(-67, -43), s.at(-67, -39), s.at(-50, -37.5), s.at(-50, -43)], 5.4, 5.4, "calculated", DOWN)
for kind, y, w in (("escalator", 855, 2.9), ("stairs", 878, 2.5)):
    s.flight(kind, *one((530, y), (688, y)), w, 5.4, -3.5, "calculated", DOWN)
s.lift(top((512, 1313))[0], (top((527, 1283))[0][0] - top((485, 1193))[0][0], top((527, 1283))[0][1] - top((485, 1193))[0][1]), (2.6, 2.6), -3.5, 16, "calculated", LEVELS)
s.add("passage", "מעבר לאולם הכרטיסים", "block", one((690, 675), (742, 675), (742, 770), (752, 890), (680, 890), (637, 770), (690, 735)), -3.5, .3, "calculated", DOWN)
s.opening("הכניסה מעבר לרחוב ארלוזורוב", top((1023, 200), (963, 200), (963, 355), (1023, 355)), 10.0, "calculated", LEVELS)
for kind, x, w in (("escalator", 974, 1.6), ("stairs", 1004, 2.3)):
    s.flight(kind, *top((x, 200), (x, 355)), w, 10, 4.2, "calculated", LEVELS)
for kind, x, w in (("escalator", 707, 1.8), ("stairs", 726, 2.5)):
    s.flight(kind, *one((x, 500), (x, 675)), w, 4.2, -3.5, "calculated", DOWN)
s.tunnel(*one((718, 500), (718, 675)), 6.2, 4.2, -3.5, "calculated", DOWN)
s.add("passage", "מעבר מתחת לרחוב ארלוזורוב", "block", one((893, 222), (937, 222), (937, 262), (745, 448), (745, 500), (693, 500), (693, 425)), 4.2, 7.4, "calculated", DOWN)
s.opening("הכניסה המערבית", top((1195, 1985), (1195, 1948), (1303, 1948), (1303, 1985)), 11, "calculated", LEVELS + ". הכניסה בתוך מבנה")
for n, (x0, x1, y) in enumerate(((1195, 1303, 1957), (1303, 1195, 1976), (1195, 1303, 1957))):
    s.flight("stairs", *top((x0, y), (x1, y)), 1.3, 11 - n * 4.833, 11 - (n + 1) * 4.833, "calculated", LEVELS + ". המהלכים בין המפלסים לפי החתך")
s.lift(top((1261, 2090))[0], s.u, (3.2, 5.8), -3.5, 13.8, "calculated", LEVELS, "מעליות")
s.add("passage", "אולם הכניסה המערבית", "block", one((925, 1140), (1140, 1140), (1140, 1235), (925, 1235)), -3.5, .3, "calculated", DOWN)
# Rabin square
s = Station("תחנת כיכר רבין", "planned", (179503, 665272), (179503, 665353), GREEN, WAYS)
island(s, -8.5, -34, 136, 10, 25.5, 7.4, -1.55, 3.6, "calculated", DIMS)
inside(s, -1.55, -8.5, 1.9, -1.35, "calculated", DOWN, ((31.2, 12.6), (49.3, 67.9)), 41.6)
one, top = places(s, (.1113, 442, 1868, 0, 1), (.082, 613, 2312, 0, 1))
pit = top((318, 2312), (128, 2312), (128, 1930), (318, 1930))
pit = [pit[1], pit[0], pit[3], pit[2]]
s.opening("הכניסה מהכיכר", pit, 10, "calculated", LEVELS)
s.add("entrance", "חצר הכניסה הפתוחה", "block", pit, -1.55, 10, "calculated", LEVELS)
for kind, x, w in (("escalator", 265, 3.2), ("stairs", 156, 4.2)):
    s.flight(kind, *top((x, 2302), (x, 1968)), w, 10, -1.55, "calculated", LEVELS)
s.lift(top((302, 2280))[0], s.u, (2.8, 2.4), -1.55, 12.8, "calculated", LEVELS)
s.add("passage", "אולם הכניסה מהכיכר", "block", one((75, 1480), (205, 1440), (335, 1440), (335, 1545), (220, 1545), (220, 1610), (75, 1610)), -1.55, 2.4, "calculated", DOWN)
s.opening("הכניסה מרחוב דוד המלך", top((1303, 2048), (1292, 2142), (1145, 2130), (1155, 2035)), 10, "calculated", LEVELS)
for kind, a, b, w in (("escalator", (1303, 2077), (720, 1676), 3.3), ("stairs", (1292, 2121), (703, 1703), 2.9)):
    s.flight(kind, top(a)[0], one(b)[0], w, 10, -1.55, "calculated", LEVELS)
s.tunnel(top((1150, 2085))[0], one((711, 1690))[0], 6.6, 3.9, -1.55, "calculated", DOWN)
s.lift(one((862, 1660))[0], s.u, (2.8, 3), -1.55, 12.8, "calculated", LEVELS)
s.add("passage", "מעבר לכניסה מרחוב דוד המלך", "block", one((551, 1415), (605, 1415), (722, 1625), (712, 1727), (585, 1715), (580, 1620), (551, 1590)), -1.55, 2.4, "calculated", DOWN)
s.add("passage", "מעבר למעלית", "block", one((722, 1628), (888, 1642), (886, 1672), (720, 1660)), -1.55, 1.8, "calculated", DOWN)
# Kaplan: 'Dizengoff' in the plan
s = Station("תחנת קפלן", "planned", (179555, 664390.4), (179552.5, 664471), GREEN, WAYS)
NAME = ". בתוכנית שמה תחנת דיזנגוף"
island(s, -.45, -50, 144, 9.5, 25.5, 7.4, 6.5, 11.7, "calculated", DIMS + NAME)
inside(s, 6.5, -.45, -1.7, 1.04, "calculated", DOWN)
one, top = places(s, (.1306, 406.3, 1600, .0032, 1), (.119, 524.5, 1558, 0, 1))
s.opening("הכניסה מרחוב קפלן", top((840, 159), (840, 221), (745, 221), (745, 159)), 15.8, "calculated", LEVELS)
for kind, y, y1, w in (("escalator", 178, 343, 3.3), ("stairs", 206, 365, 2.5)):
    s.flight(kind, top((838, y))[0], one((540, y1))[0], w, 15.8, 6.5, "calculated", LEVELS)
s.tunnel(top((745, 191))[0], one((540, 353))[0], 7, 10.4, 6.5, "calculated", DOWN)
s.lift(one((527, 283))[0], s.u, (2.8, 2.8), 6.5, 18.6, "calculated", LEVELS)
s.add("passage", "מעבר לכניסה מרחוב קפלן", "block", one((445, 450), (445, 372), (510, 300), (510, 268), (543, 268), (540, 385), (500, 405), (500, 450)), 6.5, 10.1, "calculated", DOWN)
s.opening("הכניסה המערבית", top((170, 640), (158, 692), (273, 722), (290, 668)), 18.8, "calculated", LEVELS)
for kind, a, b, w in (("escalator", (163, 678), (262, 845), 3.3), ("stairs", (172, 655), (247, 817), 2.5)):
    s.flight(kind, top(a)[0], one(b)[0], w, 18.8, 6.5, "calculated", LEVELS)
s.tunnel(top((282, 695))[0], one((255, 832))[0], 6.6, 11.6, 6.5, "calculated", DOWN)
s.lift(top((275, 655))[0], s.u, (2.8, 2.8), 6.5, 21.6, "calculated", LEVELS)
s.add("passage", "מעבר לכניסה המערבית", "block", one((170, 760), (322, 800), (322, 905), (245, 868), (252, 808), (164, 786)), 6.5, 10.1, "calculated", DOWN)
s.opening("הכניסה הדרומית", top((723, 2368), (723, 2310), (640, 2310), (640, 2368)), 18.8, "calculated", LEVELS)
for kind, y, w in (("escalator", 2326, 3.3), ("stairs", 2355, 2.4)):
    s.flight(kind, *top((722, y), (632, y)), w, 18.8, 13.4, "calculated", LEVELS + ". גובה מפלס הביניים נמדד בחתך")
for kind, x, w in (("escalator", 463, 3), ("stairs", 440, 2.6)):
    s.flight(kind, *one((x, 2250), (x, 2130)), w, 13.4, 6.5, "calculated", DOWN)
s.tunnel(*one((452, 2250), (452, 2130)), 7, 13.4, 6.5, "calculated", DOWN)
s.lift(one((527, 2352))[0], s.u, (2.8, 2.8), 6.5, 21.6, "calculated", LEVELS)
s.add("passage", "מעבר לכניסה הדרומית", "block", one((412, 1990), (487, 1990), (483, 2130), (428, 2130), (425, 2285), (458, 2340), (543, 2340), (543, 2368), (440, 2368), (400, 2300)), 6.5, 9.7, "calculated", DOWN)
s.add("passage", "מפלס הביניים של הכניסה הדרומית", "block", one((428, 2250), (480, 2250), (480, 2290), (540, 2290), (540, 2338), (458, 2338), (428, 2290)), 13.4, 16.6, "calculated", DOWN)
# Levinsky: one level, two platforms, the tracks in a trench with beams above
u = (179174 - 179068, 662940 - 662761)
l = math.hypot(*u)
end = (179174, 662940)
s = Station("תחנת לוינסקי", "planned", (end[0] - u[0] / l * 128, end[1] - u[1] / l * 128), end, GREEN, WAYS)
s.add("cavern-north", "תעלת המסילות", "box", s.run(0, 128, 0, 18.25), 10.7, 19.0, "calculated", SEEN + ". מעל המסילות קורות ולא תקרה מלאה")
for k, name, t in (("north", "הרציף המערבי", 1), ("south", "הרציף המזרחי", -1)):
    s.add("platform-" + k, name, "platform", s.run(0, 128, t * 4.97, 4.5), 10.7, 11.0, "calculated", "המפלסים כתובים בגיליון; " + SEEN)
    s.add("track-" + k, "מסילה", "track", s.run(0, 128, t * 1.4, 2), 10.7, 10.7, "calculated", "המפלס כתוב בגיליון; " + SEEN)
one, top = places(s, (.1134, 401, 1425, 0, 1), (.1134, 1336, 1425, 0, 1))
s.add("passage", "מעבר מתחת למסילות", "block", one((305, 1334), (512, 1334), (512, 1421), (305, 1421)), 4.65, 7.9, "calculated", DOWN)
for name, x, w, lx in (("לרציף המערבי", 345, 2.7, 320), ("לרציף המזרחי", 453, 3, 478)):
    s.flight("stairs", *one((x, 1240), (x, 1364)), w, 11, 4.65, "calculated", DOWN)
    s.lift(one((lx, 1348))[0], s.u, (2.8, 2.4), 4.65, 13.8, "calculated", DOWN, "מעלית " + name)
WEST, EAST = 18.5, 17.0
s.add("passage", "אולם הכניסה המערבית", "block", one((117, 1163), (245, 1170), (322, 1112), (322, 1240), (210, 1240), (210, 1360), (190, 1360), (190, 1420), (117, 1420)), 11, 15.2, "calculated", DOWN)
s.add("passage", "אולם הכניסה המזרחית", "block", one((482, 1112), (773, 1112), (773, 1370), (636, 1370), (636, 1276), (612, 1276), (612, 1240), (482, 1240)), 11, 15.2, "calculated", DOWN)
s.opening("הכניסה המערבית", top((1061, 1422), (1119, 1422), (1119, 1328), (1061, 1328)), WEST, "calculated", LEVELS)
for kind, x, x1, y1, w in (("escalator", 1076, 143, 1228, 3.2), ("stairs", 1105, 172, 1230, 2.8)):
    s.flight(kind, top((x, 1420))[0], one((x1, y1))[0], w, WEST, 11, "calculated", LEVELS)
s.lift(top((1130, 1343))[0], s.u, (3, 2.6), 11, WEST + 2.8, "calculated", LEVELS)
pit = top((1550, 1365), (1693, 1365), (1693, 1245), (1577, 1245), (1577, 1285), (1550, 1285))
s.opening("הכניסה המזרחית, מגן לוינסקי", top((1577, 1365), (1693, 1365), (1693, 1245), (1577, 1245)), EAST, "calculated", LEVELS)
for kind, x, y, x1, y1, w in (("escalator", 1679, 1363, 746, 1170, 3.2), ("stairs", 1594, 1360, 657, 1207, 4)):
    s.flight(kind, top((x, y))[0], one((x1, y1))[0], w, EAST, 11, "calculated", LEVELS)
s.lift(top((1563, 1260))[0], s.u, (3, 2.6), 11, EAST + 2.8, "calculated", LEVELS)
NOT_HERE = "הקרקע של היום לפי מודל הגבהים של המרכז למיפוי ישראל. הכניסות שנבנו לא מצוירות בתוכניות האלה"
# Karlibach: one box, the Green Line above the Red
green = Station("תחנת קרליבך (הקו הירוק)", "planned", (179611.5, 663600.5), (179669.5, 663655.4), GREEN, TRACKS)
red = Station("תחנת קרליבך (הקו האדום)", "built", (179611.5, 663600.5), (179669.5, 663655.4), GREEN, TRACKS)
axis = [(179552, 663552), (179596, 663584.1), (179663.6, 663650), (179754.2, 663737)]
far = [0.0]
for a, b in zip(axis, axis[1:]):
    far.append(far[-1] + math.dist(a, b))
lft, rgt = left(axis, 12.4), left(axis, -12.4)
LAST = "הגבהים לפי החתך לאורך של 2016; המתאר: החצי המזרחי לפי תוכנית המטרו (תתל/102), והמערבי חושב מאורך הקופסה, 266.5 מטר, לאורך התוואי"
roof = lambda d: 21.65 + (17.6 - 21.65) * d / far[-1]
for st, r, low, high, name in ((green, 7.5, 7.5, 12.8, "קומת הקו הירוק"), (red, -3.0, -3.0, 4.9, "קומת הקו האדום")):
    for i in range(3):
        ring = [lft[i], rgt[i], rgt[i + 1], lft[i + 1]]
        st.add("cavern-north", name, "box", ring, low, high, "calculated", LAST)
        st.add("hall", "אולם הכרטיסים", "box", ring, 13.9, (roof(far[i]), roof(far[i + 1])), "calculated", LAST)
        for off in (7, -7):
            q = left(axis, off)
            a, b = left(q, 1.2), left(q, -1.2)
            st.add("track-north", "מסילה", "track", [a[i], b[i], b[i + 1], a[i + 1]], r, r, "calculated", LAST)
    st.add("platform-north", "הרציף", "platform", st.run(0, st.L, 0, 10), r, r + .25, "assumed", "הגובה לפי החתך לאורך של 2016. קצה הרציף של הקו האדום מצויר בתוכנית המטרו; האורך, 80 מטר כמו בתחנות השכנות, והרוחב הם הנחה, וכך גם המקום של רציף הקו הירוק")
    inside(st, 13.9, r, -1.7, 1.04, "assumed", "הסידור הוא של תחנות הקו הירוק, והמקום הוא הנחה; התוכניות לא מציירות את המדרגות והמעליות", ((34, 34 - (13.9 - r) * 1.75), (46, 46 + (13.9 - r) * 1.75)), 40)
    for name, ring in (("אגף מזרחי של התחנה", [(179693, 663664), (179706, 663650.5), (179737, 663680.5), (179735, 663684), (179750, 663697.5), (179735.5, 663702.5)]), ("אגף מערבי של התחנה", [(179692, 663705), (179701, 663711), (179688, 663720), (179683, 663722.5), (179679, 663716.5)])):
        st.add("passage", name, "block", ring, 13.9, 17.5, "assumed", "המתאר נמדד בתוכנית המטרו, שלא אומרת מה יש באגף; הגובה הוא הנחה, מרצפת אולם הכרטיסים", METRO, M2)
    st.add("entrance-site", "הרחוב שמעל התחנה", "floor", st.run(0, st.L, 0, 10), 24.0, 24.0, "assumed", NOT_HERE)
green.add("cavern-north", "היציאה של הקו הירוק מהקופסה", "box", [(179702, 663711), (179746.5, 663745), (179733, 663759), (179729, 663778.5), (179707.5, 663774.5), (179712.5, 663744)], 7.5, 12.8, "calculated", "המתאר נמדד בתוכנית המטרו; הגבהים לפי החתך לאורך של 2016", METRO, M2)

# the four stations whose own plans of 2015 are known. Places: s metres along the box from its start, t to the left of its middle
WRITTEN = "המפלסים והמידות כתובים בתוכניות של 2015, שלב בניית הקופסה. אלה לא נתונים של מה שנבנה"
RAILS = "גובה הרציף כתוב בתוכנית; המסילה נמצאת כ-0.35 מטר מתחתיו"
READ = "המקום נמדד בתוכנית של 2015, שמשרטטת את המדרגות והמעליות, והגבהים כתובים בה. השיפוע המדויק לא נמדד"
HIGH = "המקום נמדד בתוכנית של 2015. גובה הרחוב נקרא מהמדידה שבתוכנית או ממודל הגבהים של המרכז למיפוי ישראל"
MIDDLE = "המקום נמדד בתוכנית של 2015. גובה מפלס הביניים לא כתוב בה, וחושב מאורך המדרגות"
PASS = "המתאר נמדד בתוכנית של 2015. הרצפה היא בגובה אולם הכרטיסים, והתקרה היא הנחה"


class Built(Station):
    def __init__(self, name, box, src, platform, tech, hall, roof, ends, public):
        super().__init__(name, "built", box.at(0), box.at(box.L), src, "תוכניות הקומות וחתכים, 1:200")
        rail = platform - .35
        self.platform, self.hall = platform, hall
        self.add("cavern-north", "קומת הרציף", "box", self.run(0, self.L, 0, 22), rail, tech - .9, "read", WRITTEN + ". בין קומת הרציף לאולם יש קומה טכנית, שלא מוצגת כאן")
        self.add("platform-north", "הרציף", "platform", self.run(*ends, 0, 9.8), rail, platform, "read", WRITTEN + ". " + RAILS)
        for side in (6.6, -6.6):
            self.add("track-north", "מסילה", "track", self.run(0, self.L, side, 2.4), rail, rail, "calculated", RAILS)
        for ring in public:
            self.add("hall", "אולם הכרטיסים", "box", self.ring(*ring), hall, roof, "read", WRITTEN + ". גובה התקרה נמדד בחתך")

    def ring(self, *q):
        return [self.at(*p) for p in q]

    def down(self, kind, a, b, width, high=None, low=None, why=READ, tunnel=None):
        """Stairs or escalators between two places; tunnel: the sloping passage around them, its width and how far along them it starts."""
        high, low = self.hall if high is None else high, self.platform if low is None else low
        self.flight(kind, self.at(*a), self.at(*b), width, high, low, "calculated", why)

    def slope(self, a, b, width, high, low, start):
        k = lambda i: a[i] + (b[i] - a[i]) * start
        self.tunnel(self.at(k(0), k(1)), self.at(*b), width, high + (low - high) * start, low, "calculated", HIGH)

    def cab(self, c, size, low, high, name="מעלית", to=(1, 0), why=READ):
        p, q = self.at(0, 0), self.at(*to)
        self.lift(self.at(*c), (q[0] - p[0], q[1] - p[1]), size, low, high, "calculated", why, name)

    def way(self, name, *q, floor=None, clear=3.4, why=PASS):
        floor = self.hall if floor is None else floor
        self.add("passage", name, "block", self.ring(*q), floor, floor + clear, "calculated", why)


# Allenby
al = Built("תחנת אלנבי", B_ALLENBY, permit("20151118", 4), .35, 7.05, 12.95, 17.9, (28, 108), [((29, 8.5), (29, -8.5), (108, -8.5), (108, 8.5))])
al.down("escalator", (47.6, 1.2), (70.5, 1.2), 2.9)
al.down("escalator", (77.9, -1.2), (100.3, -1.2), 2.9)
al.down("stairs", (89.5, 1.9), (76, 1.9), 2.1, low=6.5)
al.down("stairs", (76, -.6), (86.5, -.6), 2.1, high=6.5)
al.cab((48.2, -1.9), (3.1, 1.9), al.platform, al.hall + 3.2, "מעלית לרציף")
al.way("מעבר לכניסה המערבית", (-58, 16.3), (-58.9, 10.3), (-18, 3.9), (29, 3.4), (29, 9.6), (-18.5, 9.6))
al.opening("הכניסה המערבית", al.ring((-72.6, 17.5), (-73.6, 12.4), (-59.2, 10), (-58.4, 15)), 21.3, "calculated", HIGH)
al.down("escalator", (-69.5, 16.2), (-52.5, 14.2), 1.4, 21.3, 12.95, HIGH)
al.down("stairs", (-70.5, 14.3), (-54, 12.4), 2.1, 21.3, 12.95, HIGH)
al.down("escalator", (-70, 12.7), (-52.8, 10.9), 1.4, 21.3, 12.95, HIGH)
al.slope((-70, 14.4), (-52.6, 12.5), 6.4, 21.3, 12.95, .62)
al.way("מעבר לכניסה הצפון-מזרחית", (102, 8.5), (110.8, 8.5), (111.7, 14), (113.3, 15.7), (135.7, 19.4), (134.7, 25.3), (98.7, 19.4), (98.7, 12.7), (102, 12.7))
al.opening("הכניסה הצפון-מזרחית", al.ring((150.7, 26.3), (151.4, 21), (139.3, 19), (138.4, 24.3)), 23.1, "calculated", HIGH)
al.down("escalator", (147.8, 24.4), (127.8, 22.2), 2.9, 23.1, 12.95, HIGH)
al.down("stairs", (150, 21.9), (129.5, 19.6), 2.3, 23.1, 12.95, HIGH)
al.slope((148.5, 23.4), (128.3, 21.4), 6, 23.1, 12.95, .49)
al.way("מעבר לכניסה הדרומית", (27.5, -8.5), (34, -8.5), (34, -12.8), (53.3, -12.8), (53.3, -25), (35.5, -25.7), (35.5, -20), (23, -20.4), (23, -12.8), (27.5, -12.8))
al.opening("הכניסה הדרומית", al.ring((23.2, -20.4), (23.6, -26.1), (36, -25.7), (35.7, -20.1)), 22.65, "calculated", HIGH)
al.down("escalator", (25.5, -21.3), (45.4, -20.6), 1.4, 22.65, 12.95, HIGH)
al.down("stairs", (25, -23.1), (44, -22.5), 2, 22.65, 12.95, HIGH)
al.down("escalator", (25.3, -25), (45.4, -24.3), 1.4, 22.65, 12.95, HIGH)
al.slope((25.3, -23.1), (45.2, -22.5), 5.6, 22.65, 12.95, .53)
al.cab((24.9, -19), (3.1, 1.8), 12.95, 25.45, why=HIGH)
# Yehudit: an old drainage pipe crosses the hall, so it is two halls
ye = Built("תחנת יהודית", B_YEHUDIT, permit("20151119", 8), -4.15, 2.55, 8.45, 13.4, (23, 109),
           [((23.5, 8.3), (23.5, -8.3), (73.5, -8.3), (59, 8.3)), ((69, 8.3), (83, -8.3), (108.5, -8.3), (108.5, 8.3))])
ye.down("escalator", (56, .9), (34, .9), 2.9)
ye.down("escalator", (86.6, -1.2), (64.6, -1.2), 2.9)
ye.down("stairs", (79, 2.3), (91, 2.3), 2, low=2.2)
ye.down("stairs", (91, -.6), (82, -.6), 2, high=2.2)
ye.cab((100.8, -.6), (3, 1.9), ye.platform, ye.hall + 3.2, "מעלית לרציף")
ye.way("מעבר לכניסה המערבית", (-30.5, 31), (-33.5, 25.5), (-12, 14), (23, 13.2), (23, 8.3), (29, 8.3), (29, 13.2), (33.5, 13.2), (33.5, 21), (-14.5, 21))
ye.opening("הכניסה המערבית", ye.ring((-43.6, 36.2), (-46.3, 31.2), (-35.4, 25.6), (-32.9, 30.6)), 19.5, "calculated", HIGH)
ye.down("escalator", (-40.4, 33.7), (-24.5, 25.4), 1.4, 19.5, 8.45, HIGH)
ye.down("stairs", (-43, 32.8), (-26.5, 24), 2.3, 19.5, 8.45, HIGH)
ye.down("escalator", (-42.2, 30.1), (-26.3, 21.9), 1.4, 19.5, 8.45, HIGH)
ye.slope((-42, 32.1), (-25.5, 23.6), 6, 19.5, 8.45, .5)
ye.way("מעבר לכניסה הדרומית", (23.2, -8.3), (29, -8.3), (29, -13), (32.7, -13), (32.7, -19.7), (-6, -19.7), (-23.5, -23), (-24, -19.7), (-7, -16), (1, -13), (23.2, -13))
ye.opening("הכניסה הדרומית", ye.ring((-34.8, -22.1), (-34.1, -25.1), (-23, -22.6), (-23.6, -19.7)), 18.9, "calculated", HIGH)
ye.down("escalator", (-30.3, -22.5), (-11.9, -18.1), 2.9, 18.9, 8.45, HIGH)
ye.slope((-30.3, -22.5), (-11.9, -18.1), 3.4, 18.9, 8.45, .38)
ye.way("מעבר לכניסה הצפונית", (103, 8.3), (108.7, 8.3), (108.7, 32), (94, 32), (94, 24), (99.5, 24), (99.5, 13.2), (103, 13))
ye.way("מפלס הביניים של הכניסה הצפונית", (96.5, 32.8), (96.5, 38.3), (108.5, 38), (108.5, 29.5), (102.5, 29.5), (102.5, 32.6), floor=12.5, clear=3.2, why=MIDDLE)
ye.opening("הכניסה הצפונית", ye.ring((83.9, 38.8), (83.9, 33.3), (96.5, 32.8), (96.5, 38.3)), 17.6, "calculated", HIGH)
ye.down("escalator", (88, 34.9), (96.6, 34.5), 2.9, 17.6, 12.5, MIDDLE)
ye.down("stairs", (84.6, 37.6), (96.5, 37.2), 2, 17.6, 12.5, MIDDLE)
ye.down("escalator", (104.5, 29.9), (104.5, 22.8), 2.9, 12.5, 8.45, MIDDLE)
ye.down("stairs", (107.3, 30), (107.3, 22), 1.7, 12.5, 8.45, MIDDLE)
ye.cab((97.9, 31), (3, 1.8), 8.45, 21.2, why=HIGH)
ye.way("מעבר לכניסה המזרחית", (103, -8.3), (109, -8.3), (109, -13), (113, -13.3), (128.5, -22.3), (142, -21.8), (142, -28), (122.6, -28.7), (98.8, -19.3), (98.8, -12.7), (103, -12.7))
ye.opening("הכניסה המזרחית", ye.ring((153.5, -21.7), (153.7, -27), (142, -27.6), (141.7, -22.3)), 17.8, "calculated", HIGH)
ye.down("escalator", (149.8, -22.6), (134, -23.2), 1.4, 17.8, 8.45, HIGH)
ye.down("stairs", (153, -24.5), (134.5, -25.2), 2.3, 17.8, 8.45, HIGH)
ye.down("escalator", (150, -26.3), (134, -27), 1.4, 17.8, 8.45, HIGH)
ye.slope((150, -24.4), (134, -25.1), 5.6, 17.8, 8.45, .5)
# Shaul HaMelech
sh = Built("תחנת שאול המלך", B_SHAUL, permit("20151120", 10), -9.15, -2.45, 3.45, 8.7, (23, 103), [((23, 8.5), (23, -8.5), (102.5, -8.5), (102.5, 8.5))])
sh.down("escalator", (54.5, 1), (32, 1), 2.9)
sh.down("escalator", (84.8, -1.2), (62, -1.2), 2.9)
sh.down("stairs", (42.5, -1.8), (55, -1.8), 2, low=-2.9)
sh.down("stairs", (55, .7), (44.5, .7), 2, high=-2.9)
sh.cab((82.8, 2), (3.1, 1.9), sh.platform, sh.hall + 3.2, "מעלית לרציף")
sh.way("מעבר לכניסה הצפונית", (97, 8.5), (102.5, 8.5), (102.5, 12.5), (112.6, 12.5), (118.7, 16.1), (121.5, 16), (121.5, 20.2), (128.9, 20), (129.2, 25.6), (106.8, 26.6), (106.3, 20.5), (97, 19.6))
sh.opening("הכניסה הצפונית", sh.ring((143.1, 24.5), (142.8, 19.1), (128.9, 20), (129.2, 25.6)), 13.9, "calculated", HIGH)
sh.down("escalator", (139.2, 24), (121.5, 25), 1.4, 13.9, 3.45, HIGH)
sh.down("stairs", (142, 21.9), (122, 23.1), 2.3, 13.9, 3.45, HIGH)
sh.down("escalator", (139, 20.5), (121.3, 21.3), 1.4, 13.9, 3.45, HIGH)
sh.slope((139, 22.2), (121.4, 23.1), 5.6, 13.9, 3.45, .57)
sh.cab((122.8, 18.8), (2.9, 1.8), 3.45, 16.7, why=HIGH)
sh.way("מעבר לכניסה הצפון-מזרחית", (97, -8.5), (102.7, -8.5), (102.7, -12.5), (145, -14), (155.5, -35.3), (168.7, -35.7), (168.5, -41.4), (157, -41), (155, -40), (141.5, -19.3), (94.5, -17), (94.5, -12.8), (97, -12.8))
sh.opening("הכניסה הצפון-מזרחית", sh.ring((180.6, -36.4), (180.2, -41.9), (168.5, -41.4), (168.7, -35.7)), 12.6, "calculated", HIGH)
sh.down("escalator", (177.5, -37.8), (159.5, -37.2), 2.9, 12.6, 3.45, HIGH)
sh.down("stairs", (178.3, -41), (160, -40.3), 1.9, 12.6, 3.45, HIGH)
sh.slope((177.5, -39), (159.5, -38.4), 5.4, 12.6, 3.45, .5)
sh.way("מעבר לכניסה הדרומית", (22.8, -8.5), (28.5, -8.5), (28.5, -12.5), (30.5, -12.5), (30.5, -16.7), (-12.8, -17), (-14.3, -20), (-13, -33), (-11.8, -36), (-11.6, -41), (-20, -40.5), (-20, -33.9), (-17.6, -33.6), (-20.6, -13), (22.8, -12.9))
sh.way("מפלס הביניים של הכניסה הדרומית", (-24.3, -51), (-24, -61), (-19, -60.3), (-11, -53), (-11.3, -46), (-17.2, -46), (-17, -49), (-19, -53.5), (-19, -51.5), floor=6.7, clear=3.2, why=MIDDLE)
sh.opening("הכניסה הדרומית", sh.ring((-26, -35.3), (-19.4, -35), (-18.9, -48), (-25.3, -48)), 14.0, "calculated", HIGH)
sh.down("escalator", (-21.8, -38.3), (-21, -51.6), 2.9, 14.0, 6.7, MIDDLE)
sh.down("stairs", (-24.6, -36), (-23.8, -50.8), 2, 14.0, 6.7, MIDDLE)
sh.down("escalator", (-15.5, -46), (-16, -39.8), 2.9, 6.7, 3.45, MIDDLE)
sh.down("stairs", (-12.4, -46.5), (-12.8, -40.3), 1.9, 6.7, 3.45, MIDDLE)
sh.cab((-18.8, -38.2), (3.1, 2.1), 3.45, 16.8, to=(0, 1), why=HIGH)
# Arlozorov
ar = Built("תחנת ארלוזורוב (הקו האדום)", B_ARLOZOROV, permit("20151121", 12), -13.15, -6.45, -.55, 4.75, (23, 103), [((23.5, 8.3), (23.5, -8.3), (102, -8.3), (102, 8.3))])
ar.down("escalator", (53.8, 1.3), (31.7, 1.3), 2.9)
ar.down("escalator", (83.8, -1), (61.3, -1), 2.9)
ar.down("stairs", (42.8, -1.6), (55.5, -1.6), 2, low=-6.9)
ar.down("stairs", (55.5, .9), (44.8, .9), 2, high=-6.9)
ar.cab((82.3, 2), (3.1, 2), ar.platform, ar.hall + 3.2, "מעלית לרציף")
ar.way("מעבר לכניסה המערבית", (32, 8.3), (37.5, 8.3), (37.5, 13), (40, 13.5), (40, 17.6), (29.7, 17.8), (27.5, 20.4), (18, 21.3), (18, 19.2), (12, 19), (12, 13.5), (32, 13.2))
ar.way("מפלס הביניים של הכניסה המערבית", (-7.8, 13), (4, 13), (4, 18.6), (-4.5, 18.6), (-1.6, 23.4), (-6.6, 25.8), (-12, 18.1), floor=7.7, clear=3, why=MIDDLE)
ar.opening("הכניסה המערבית", ar.ring((-2, 33.4), (3.2, 31), (-1.6, 23.4), (-6.6, 25.8)), 11.4, "calculated", HIGH)
ar.down("escalator", (-2, 30.3), (-5.1, 25.3), 2.9, 11.4, 7.7, MIDDLE)
ar.down("stairs", (1.6, 31), (-2.3, 24.5), 2, 11.4, 7.7, MIDDLE)
ar.down("escalator", (6.5, 14.9), (20.6, 15), 2.9, 7.7, -.55, MIDDLE)
ar.down("stairs", (4.4, 17.6), (21.2, 17.7), 1.9, 7.7, -.55, MIDDLE)
ar.slope((6, 16), (20.8, 16.1), 5.8, 7.7, -.55, 0)
ar.cab((16.3, 20.2), (3, 1.8), -.55, 13.7, why=HIGH)
ar.way("מעבר לכניסה המזרחית", (96.6, 8.3), (102, 8.3), (102, 12.8), (105.5, 13.3), (105.5, 18.5), (86, 18.8), (86, 13.2), (96.6, 13))
ar.way("מעבר למעלית", (71.7, 8.3), (75.9, 8.3), (75.9, 16.8), (79, 19), (79, 21), (71.8, 21))
ar.way("מפלס הביניים של הכניסה המזרחית", (74, 4), (78.8, 5.8), (77, 11.6), (82, 13.2), (82, 18.8), (76.5, 18.8), (76.5, 13), (70.8, 11.6), floor=6.7, clear=3, why=MIDDLE)
ar.opening("הכניסה המזרחית", ar.ring((77.8, -5.2), (82.6, -3.4), (78.8, 5.8), (74, 4)), 10.0, "calculated", HIGH)
ar.down("escalator", (78, -2), (75.9, 3.4), 2.9, 10.0, 6.7, MIDDLE)
ar.down("stairs", (81, -2.4), (78, 5.2), 2, 10.0, 6.7, MIDDLE)
ar.down("escalator", (81.8, 17.2), (93, 17.2), 2.9, 6.7, -.55, MIDDLE)
ar.down("stairs", (80, 14.4), (94, 14.4), 1.9, 6.7, -.55, MIDDLE)
ar.slope((81.8, 16), (93.4, 16), 5.6, 6.7, -.55, 0)
ar.cab((77.6, 20), (3, 1.8), -.55, 12.8, why=HIGH)

if __name__ == "__main__":
    save(ROADS / "station_elements.geojson", rows, "station")
    save(ROADS / "rail_plan_tracks.geojson", tracks, "track")
    for t in tracks:
        h = [float(v) for v in t["properties"]["heights"].split()]
        q = t["geometry"]["coordinates"]
        d = [math.hypot((b[0] - a[0]) * 94400, (b[1] - a[1]) * 110900) for a, b in zip(q, q[1:])]
        print(t["properties"]["track"], len(h), "points", round(sum(d)), "m; rail", max(h), "to", min(h), "; steepest %", round(max(abs(b - a) / e * 100 for a, b, e in zip(h, h[1:], d) if e > 3), 1))
    print(len(rows), "pieces of", len({r["properties"]["station"] for r in rows}), "stations")
