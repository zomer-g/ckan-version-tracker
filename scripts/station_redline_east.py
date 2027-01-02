"""The Red Line east of Tel Aviv, from Ramat Gan to the way out to the street in Petah Tikva: three underground stations in
data/roads/station_elements.geojson (Abba Hillel, Bialik, Ben Gurion) and the two tracks in data/roads/rail_plan_tracks.geojson.

Written by hand from the sheets of plan תממ/5/1 (mavat; approved 2003), by a language model that read them:
  - annex 2, sheets 12 to 16, 1:1250, on the new Israeli grid: the line, the stations' boxes and platforms, and the rail's height every
    20 metres. Where the line was built it lies within a few metres of it;
  - annex 4, 1:250 and 1:100: a typical underground station, its two levels, its section with the heights, stairs, escalators, lift.
The line was built since, and partly changed: what was published of the stations as built says they are deeper. So all is marked as
assumed. Only what passengers use, and the outer shape of the rest: no technical rooms.
Aharonovich was built 400 metres east of its place in the plan, and Gesher Em HaMoshavot is not in it: they are not here. Nor are the
street entrances, which were built in other places than the plan's.

It uses the tools of station_telaviv_lrt.py and leaves its rows as they are.   python scripts/station_redline_east.py
"""
import math

import station_telaviv_lrt as T
from station_navon import save

T.rows, T.tracks = [], []
SHEETS = "נספח מס׳ 2, תנוחת המסילות וחתכים לאורך 1:1250, גיליונות 12 עד 16"
TYPICAL = "נספח מס׳ 4, תחנה תת-קרקעית טיפוסית, 1:250, ונספח מס׳ 2, 1:1250"
# the middle between the two tracks every 20 m: E - 180000, N - 665000
AXIS = (
    "1400 565;1420 567;1440 569;1460 572;1480 574;1500 576;1519 578;1538 580;1558 582;1578 584;1598 586;1618 588;1638 591;1657 593;1676 597;1694 601;1712 6"
    "06;1731 612;1750 618;1769 624;1788 630;1807 636;1826 642;1845 648;1864 654;1883 660;1902 666;1921 672;1940 678;1959 684;1978 690;1996 696;2015 703;203"
    "4 709;2053 716;2072 723;2090 731;2108 739;2126 749;2143 759;2159 771;2175 783;2190 796;2203 810;2217 824;2231 839;2244 854;2258 869;2271 883;2284 898;"
    "2297 912;2311 926;2325 940;2339 954;2354 967;2370 979;2386 991;2402 1003;2418 1016;2433 1027;2449 1039;2464 1051;2480 1062;2496 1073;2513 1084;2528 10"
    "96;2543 1109;2558 1122;2574 1134;2590 1146;2606 1158;2622 1170;2638 1181;2655 1192;2672 1202;2690 1210;2708 1218;2727 1225;2745 1231;2764 1237;2783 12"
    "43;2802 1248;2821 1253;2841 1258;2860 1262;2879 1267;2898 1272;2918 1277;2937 1283;2956 1289;2974 1295;2993 1302;3011 1310;3029 1319;3047 1328;3065 13"
    "37;3082 1346;3100 1355;3118 1364;3136 1372;3154 1380;3172 1388;3191 1394;3210 1400;3228 1405;3247 1410;3266 1415;3285 1420;3304 1424;3324 1429;3343 14"
    "34;3362 1439;3382 1444;3401 1448;3420 1453;3440 1457;3459 1462;3478 1467;3497 1472;3516 1477;3535 1482;3554 1487;3573 1492;3592 1497;3611 1501;3630 15"
    "06;3649 1510;3668 1515;3688 1520;3707 1525;3726 1529;3746 1534;3765 1540;3785 1544;3804 1547;3824 1550;3844 1551;3864 1551;3884 1550;3904 1548;3924 15"
    "45;3944 1542;3963 1539;3983 1536;4002 1533;4021 1530;4040 1526;4060 1523;4080 1521;4100 1520;4120 1521;4140 1522;4160 1524;4179 1527;4199 1532;4218 15"
    "37;4237 1543;4256 1550;4274 1557;4293 1565;4312 1572;4330 1580;4349 1587;4367 1594;4386 1601;4405 1607;4424 1612;4444 1616;4463 1620;4482 1623;4501 16"
    "26;4520 1629;4540 1633;4560 1636;4580 1639;4599 1642;4617 1646;4636 1649;4656 1653;4676 1656;4695 1659;4715 1662;4735 1664;4755 1664;4775 1664;4795 16"
    "64;4815 1663;4835 1662;4855 1661;4875 1660;4895 1659;4915 1658;4935 1657;4955 1656;4975 1655;4995 1654;5015 1653;5035 1652;5055 1651;5074 1650;5094 16"
    "48;5114 1647;5134 1646;5154 1645;5174 1644;5194 1643;5214 1642;5234 1640;5253 1639;5273 1638;5293 1638;5313 1636;5333 1636;5352 1634;5372 1634;5392 16"
    "33;5411 1632;5430 1631;5450 1630;5470 1628;5490 1628;5510 1626;5530 1625;5550 1624;5570 1623;5590 1622;5609 1622;5629 1621;5649 1621;5669 1621;5689 16"
    "21;5709 1621;5729 1622;5749 1623;5768 1624;5786 1625;5806 1626;5826 1628;5846 1629;5866 1630;5886 1632;5906 1633;5925 1635;5945 1636;5964 1637;5983 16"
    "38")
# the rail's height where its grade changes, by the chainage the sheets write; a round bend between two grades is left as a few points.
# East of Ben Gurion the table drops by 0.9 metre between two columns and the line drawn above it does not: taken as drawn
RAIL = ((13933.8, -2), (14213.8, -2), (14343.8, -3.24), (14483.8, -4.69), (14510, -4.9), (14530, -4.87), (14566, -4.31), (14665.6, -2.29), (14866.4, 1.7), (14906.9, 2.4), (14926, 2.5), (15177, 2.5),
        (15227.3, 2.32), (15528.3, -.48), (15688, -1.86), (15808.3, -.65), (15908.3, .44), (15972.8, .9), (16388.5, .9), (16568.5, 3.5), (16708.5, 5.95), (16888.5, 9.08), (16928.5, 9.43), (17398, 9.43), (17458, 9.1),
        (17828.5, 5.43), (17988.5, 3.64), (18048.5, 3.2), (18308.5, 3.2), (18688.5, 6.9), (18728.5, 8.1), (18748.5, 9.1))
ANCHOR = (181549.5, 665581), 14063.8          # post 715 on sheet 12


def height(c):
    for (a, h), (b, k) in zip(RAIL, RAIL[1:]):
        if a <= c <= b:
            return h + (k - h) * (c - a) / (b - a)
    return RAIL[0][1] if c < RAIL[0][0] else RAIL[-1][1]


mid = [(180000 + float(a), 665000 + float(b)) for a, b in (q.split() for q in AXIS.split(";"))]
mid = [T.sheet12(1740, 372), *(p for p in mid if p[0] > 181445)]          # from where the tracks of station_telaviv_lrt.py end
far = [0.0]
for a, b in zip(mid, mid[1:]):
    far.append(far[-1] + math.dist(a, b))
zero = min(range(len(mid)), key=lambda i: math.dist(mid[i], ANCHOR[0]))
here = far[zero] + (ANCHOR[0][0] - mid[zero][0])
END = 18748.5                                  # the drawn line comes out a little longer than the chainage written along it
k = (END - ANCHOR[1]) / (far[-1] - here)
rail = [round(height(ANCHOR[1] + (s - here) * k), 2) for s in far]
SAID = T.GUESS + "התוואי והגובה מתוכנית 2003, שהקו נבנה לפיה בסטייה של מטרים ספורים ושהגבהים שלה שונו אחר כך. הגובה נקרא מהחתך לאורך"
apart = [6.55 if p[0] < 185760 else max(2.2, 6.55 - (p[0] - 185760) * .0185) for p in mid]          # the two tracks close in before the way out
for code, name, side in (("מערב", "המערבית", 1), ("מזרח", "המזרחית", -1)):
    T.track(T.RED, SHEETS, "אדום-מזרחה-" + code, "הקו האדום, תחנת אבא הלל עד היציאה לקרקע ליד צומת שנקר, המסילה " + {1: "הצפונית", -1: "הדרומית"}[side], T.left(mid, [side * a for a in apart]), rail, "assumed", SAID, "built")

LIKE = "קו בנוי, ואלה לא נתונים של מה שנבנה. "
SECTION = "הרוחב, הגבהים והסידור לפי התחנה הטיפוסית של תוכנית 2003: רציף של 10.35 מטר, 0.30 מטר מעל המסילה, ואולם כרטיסים 6.00 מטר מעליה. "
WAY = "מקום המדרגות והמעלית לפי התחנה הטיפוסית של תוכנית 2003, ולא נבדק מול מה שנבנה"


def typical(st, r, how, why, apart=6.55):
    """One platform between two tracks, the ticket hall above it; the box 129 metres long and the platform 80, like Yehudit's in the plan of metro M2."""
    M = st.L / 2
    st.add("cavern-north", "קומת הרציף", "box", st.run(M - 64.5, M + 64.5, 0, 20.2), r, r + 5.45, how, why)
    st.add("platform-north", "הרציף", "platform", st.run(0, st.L, 0, 10.35), r, r + .3, how, why)
    for side in (apart, -apart):
        st.add("track-north", "מסילה", "track", st.run(M - 64.5, M + 64.5, side, 2.4), r, r, how, why)
    st.add("hall", "אולם הכרטיסים", "box", st.run(M - 64.5, M + 64.5, 0, 20.2), r + 6, r + 10.5, how, why)
    for s in (-1, 1):                          # two flights, rising towards the middle
        for kind, t, width in (("escalator", 1.5, 1.8), ("stairs", -1.28, 2.15)):
            st.flight(kind, st.at(M + s * 18.5, t), st.at(M + s * 28.4, t), width, r + 6, r + .3, how, LIKE + WAY)
    st.lift(st.at(M, 0), st.u, (2.75, 2.4), r + .3, r + 9.5, how, LIKE + WAY, "מעלית לרציף")


def station(name, c, way, src, sheet):
    w = math.hypot(*way)
    return T.Station(name, "built", (c[0] - way[0] / w * 40, c[1] - way[1] / w * 40), (c[0] + way[0] / w * 40, c[1] + way[1] / w * 40), src, sheet)


# name, the rail, the middle of the platform, the line's direction, the street today, what was published of the station as built
for name, r, c, way, street, deep in (("תחנת אבא הלל", -2.0, (181553.5, 665581.5), (80, 8.6), 16, 29), ("תחנת ביאליק", 2.5, (182449, 666037), (64, 47), 17, 28), ("תחנת בן גוריון", .9, (183516.5, 666477), (78, 19.5), 15, 27)):
    st = station(name, c, way, T.RED, TYPICAL)
    typical(st, r, "assumed", LIKE + SECTION + f"המקום וגובה המסילה, {abs(r):g} מטר {'מתחת לפני' if r < 0 else 'מעל פני'} הים, מתוכנית 2003. לפי ויקיפדיה התחנה שנבנתה עמוקה יותר, {deep} מטר. אורך הקופסה והרציף כמו בתחנת יהודית")
    st.add("entrance-site", "הרחוב שמעל התחנה", "floor", st.run(0, 80, 0, 10.3), street, street, "assumed", T.NOT_HERE)

if __name__ == "__main__":
    save(T.ROADS / "station_elements.geojson", T.rows, "station")
    save(T.ROADS / "rail_plan_tracks.geojson", T.tracks, "track")
    print(len(T.rows), "pieces;", len(mid), "points of a track,", round(far[-1]), "m, chainage a", round(k, 4), "of it")
