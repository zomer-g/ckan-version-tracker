"""The four views of the police files, all under one filter.

``Filter`` says which offences are asked about: a place, an offence group or
type, and years. The map, the trend, the breakdown, the table and the download
build their WHERE from the same method, so no two of them can describe
different cases.

What may be shown is decided here, once, by ``crime.model``: 1-4 cases are
"פחות מ-5", a statistical area shows four groups and the total, sex offences are
yearly, and no figure is given for the types of offences against a person. The
download is the publisher's own rows, as published.
"""
from __future__ import annotations

import csv
import io
import json
import os
from dataclasses import dataclass
from functools import lru_cache

from app.services.crime import councils, model, police, police_geo, residents

PAGE_MAX = 100
CSV_MAX = 50_000
LEVEL_COLUMN = {"stat_area": "area_kod", "settlement": "yeshuv_code", "station": "station_no"}


class Refused(ValueError):
    """The filter asks for a figure the page does not give; the text says why."""


@dataclass(frozen=True)
class Filter:
    settlement: int | None = None  # a settlement, or a regional council
    area: int | None = None
    station: str | None = None
    group: int | None = None       # the police's code, StatisticGroupKod
    type: int | None = None        # StatisticTypeKod
    year_from: int | None = None
    year_to: int | None = None

    def where(self, table: str = "facts") -> tuple[str, list]:
        """The one predicate. ``facts`` and ``rows`` differ only in how they
        name the station."""
        sql, params = ["true"], []
        if self.settlement in councils.names():
            sql.append("council = ?" if table == "facts" else
                       "((yeshuv_code IS NULL AND municipal IN (SELECT raw FROM council_names WHERE code = ?)) "
                       "OR yeshuv_code IN (SELECT yeshuv FROM council_members WHERE code = ?))")
            params += [self.settlement] * (1 if table == "facts" else 2)
        elif self.settlement is not None:
            sql.append("yeshuv_code = ?")
            params.append(self.settlement)
        for col, value in (("area_kod", self.area),
                           ("group_code", self.group), ("type_code", self.type)):
            if value is not None:
                sql.append(f"{col} = ?")
                params.append(value)
        if self.station is not None:
            sql.append("station_area = ?" if table == "rows"
                       else "station_no = (SELECT station_no FROM stations WHERE name = ?)")
            params.append(self.station)
        if self.year_from is not None:
            sql.append("year >= ?")
            params.append(self.year_from)
        if self.year_to is not None:
            sql.append("year <= ?")
            params.append(self.year_to)
        return " AND ".join(sql), params


@lru_cache(maxsize=4)
def _names(_build: str) -> dict:
    groups = {r["group_code"]: r["grp"] for r in police.fetch(
        "SELECT DISTINCT group_code, grp FROM rows WHERE group_code IS NOT NULL")}
    types = {r["type_code"]: (r["group_code"], r["typ"]) for r in police.fetch(
        "SELECT DISTINCT type_code, group_code, typ FROM rows WHERE type_code IS NOT NULL")}
    settlements = police.fetch(
        "SELECT area_code AS code, any_value(place_raw) AS name FROM cube_settlement "
        "WHERE area_code <> '' GROUP BY 1 ORDER BY 2")
    return {"groups": groups, "types": types,
            "settlements": {int(r["code"]): r["name"] for r in settlements},
            "councils": sorted(r["c"] for r in police.fetch(
                "SELECT DISTINCT council AS c FROM facts WHERE council IS NOT NULL")),
            # Which years the police name a settlement in; in the others it has no figure.
            "listed": {(r["c"], r["year"]) for r in police.fetch(
                "SELECT DISTINCT yeshuv_code AS c, year FROM facts WHERE yeshuv_code IS NOT NULL")},
            "covered": {r["y"] for r in police.fetch(
                "SELECT DISTINCT area_kod // 10000 AS y FROM facts WHERE area_kod IS NOT NULL")}}


def names() -> dict:
    return _names(json.dumps(police.manifest(), sort_keys=True))


def _untyped(group_code) -> bool:
    return names()["groups"].get(group_code) in police.UNTYPED_GROUPS


def _codes(group_names) -> list[int]:
    return [c for c, n in names()["groups"].items() if n in group_names]


def check(f: Filter, level: str | None = None) -> None:
    """Refuse a filter whose answer the page does not give."""
    n = names()
    if f.group is not None and f.group not in n["groups"]:
        raise Refused("אין קבוצת עבירות כזאת בקובצי המשטרה.")
    if f.type is not None:
        if f.type not in n["types"]:
            raise Refused("אין סוג עבירה כזה בקובצי המשטרה.")
        if _untyped(n["types"][f.type][0]):
            raise Refused("בקבוצת העבירות נגד אדם אין פילוח לפי סוג עבירה: "
                          "המספרים שפורסמו במקורות שונים אינם מתיישבים זה עם זה.")
    if f.year_from and f.year_to and f.year_from > f.year_to:
        raise Refused("שנת ההתחלה מאוחרת משנת הסיום.")
    if level == "stat_area" or f.area is not None:
        if f.type is not None:
            raise Refused("באזור סטטיסטי מוצגות קבוצות עבירה בלבד, לא סוגי עבירה.")
        if f.group is not None and not model.allowed(n["groups"][f.group], "stat_area"):
            raise Refused("הקבוצה הזאת אינה מוצגת לפי אזור סטטיסטי. אפשר לבחור יישוב או תחנה.")


def _is_sensitive(f: Filter) -> bool:
    n = names()
    group = n["types"][f.type][0] if f.type is not None else f.group
    return n["groups"].get(group) in model.SENSITIVE_GROUPS


def years() -> dict[int, dict]:
    return {int(y): v for y, v in police.manifest()["years"].items()}


def last_full_year() -> int:
    full = [y for y, v in years().items() if v["quarters"] >= 4]
    return max(full or years())


def options() -> dict:
    """What the filter can be set to, and which edition the figures are from."""
    n = names()
    by_group: dict[int, list] = {}
    for code, (group, name) in n["types"].items():
        by_group.setdefault(group, []).append({"code": code, "name": name})
    return {
        "years": [{"year": y, "quarters": v["quarters"], "rows": v["rows"], "cases": v["cases"],
                   "cases_without_settlement": v["cases"] - v["cases_with_settlement"],
                   "cases_without_area": v["cases"] - v["cases_with_area"],
                   "edition": v.get("edition"), "dataset_id": v.get("dataset_id") or None}
                  for y, v in sorted(years().items())],
        "default_year": last_full_year(),
        "population_year": police_geo.POPULATION_YEAR,
        "groups": [{"code": c, "name": name,
                    "in_stat_area": model.allowed(name, "stat_area"),
                    "yearly_only": name in model.SENSITIVE_GROUPS,
                    "types": [] if _untyped(c) else sorted(by_group.get(c, []), key=lambda t: t["name"])}
                   for c, name in sorted(n["groups"].items()) if c > 0],
        "settlements": [{"code": c, "name": name, "has_areas": c in n["covered"]}
                        for c, name in n["settlements"].items()]
                       + sorted(({"code": c, "name": councils.names()[c], "has_areas": False}
                                 for c in n["councils"]), key=lambda s: s["name"]),
        # The council a settlement is counted in, for the settlements the map draws.
        "members": {c: councils.member_of()[int(c)] for c in places("settlement")
                    if int(c) in councils.member_of()},
        "stations": [r["name"] for r in police.fetch("SELECT name FROM stations ORDER BY name")],
        "source": police.SOURCE,
    }


@lru_cache(maxsize=8)
def _places(level: str, _build: str) -> dict[str, dict]:
    path = os.path.join(police.directory(), f"geo_{level}.json")
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8") as fh:
        found = {f["properties"]["code"]: f["properties"] for f in json.load(fh)["features"]}
    if level == "stat_area":
        for code, name in _area_names(_build).items():
            if p := found.get(str(code)):
                p["name"] = f"{p['name'].rsplit(', ', 1)[0]}, {name} (אזור {code % 10000})"
    return found


@lru_cache(maxsize=2)
def _area_names(_build: str) -> dict[int, str]:
    """What the police call each statistical area, from the newest rows that name it."""
    rows = police.fetch("SELECT area_kod AS code, arg_max(area_name, year * 10 + quarter) AS name FROM rows "
                        "WHERE area_kod IS NOT NULL AND regexp_matches(area_name, '[א-ת]{2}') GROUP BY 1")
    return {r["code"]: " ".join(r["name"].split()) for r in rows if r["name"].strip() != "אזור"}


def places(level: str) -> dict[str, dict]:
    """The places that have a shape at this level, by code."""
    return _places(level, json.dumps(police.manifest(), sort_keys=True))


def _count(f: Filter) -> int:
    where, params = f.where()
    return police.fetch(f"SELECT count(DISTINCT case_no) AS n FROM facts WHERE {where}", params)[0]["n"]


def map_view(level: str, f: Filter) -> dict:
    """Cases per place. A place with a shape and no figure is not in ``items``:
    the police gave none for it, which is not the same as no cases."""
    if level not in LEVEL_COLUMN:
        raise Refused("רמת המפה היא אזור סטטיסטי, יישוב או תחנה.")
    check(f, level)
    where, params = f.where()
    col = LEVEL_COLUMN[level]
    key = "(SELECT name FROM stations s WHERE s.station_no = f.station_no)" if level == "station" else col
    counts = {str(r["code"]): r["n"] for r in police.fetch(
        f"SELECT {key} AS code, count(DISTINCT case_no) AS n FROM facts f "
        f"WHERE {where} AND {col} IS NOT NULL GROUP BY 1", params)}
    shapes = places(level)
    known = names()
    span = [y for y in years() if (f.year_from or 0) <= y <= (f.year_to or 9999)]
    covered = {"stat_area": lambda p: int(p["settlement"]) in known["covered"],
               "settlement": lambda p: any((int(p["code"]), y) in known["listed"] for y in span),
               "station": lambda p: True}[level]

    def inside(p):  # a place filter leaves the places it is about
        return ((f.settlement is None or level == "station" or str(f.settlement) == p.get("settlement"))
                and (f.area is None or level != "stat_area" or str(f.area) == p["code"])
                and (f.station is None or level != "station" or f.station == p["code"]))

    # A rate is a year's: over part of a year it would read as a low one.
    whole = bool(span) and all(years()[y]["quarters"] >= 4 for y in span)
    items = []
    # Under a filter of another level only places with cases are listed: a zero
    # there would only say the place lies elsewhere.
    crossed = (f.station is not None and level != "station") or \
              (level == "station" and (f.settlement is not None or f.area is not None)) or \
              (level == "settlement" and f.area is not None)
    for code in sorted(set(shapes) | set(counts)):
        p = shapes.get(code)
        n = counts.get(code, 0)
        if p is None or not n:
            if not n and (p is None or crossed or not covered(p) or not inside(p)):
                continue
        # A settlement's residents are those of the years asked about, as in the
        # comparison tab; an area has them for one year only.
        pop = (residents.average(residents.by_settlement().get(code, {}), span)
               if level == "settlement" else (p or {}).get("population"))
        rate = model.rate_per_1000(n, pop) if whole and level != "station" else None
        items.append({"code": code, "name": _place_name(level, code, p), "kind": "place",
                      **model.shown_count(n), "population": pop,
                      "rate": model.round_rate(rate / len(span)) if rate is not None else None})
    has_place = f"{col} IS NOT NULL"
    if level == "settlement" and f.settlement is None and f.area is None:
        has_place = f"({has_place} OR council IS NOT NULL)"
        items += _council_items(where, params, span, whole, every=f.station is None)
    total = _count(f)
    placed = police.fetch(f"SELECT count(DISTINCT case_no) AS n FROM facts WHERE {where} "
                          f"AND {has_place}", params)[0]["n"]
    return {"level": level, "unit": "case", "years": span, "full_years": whole,
            "total": model.shown_count(total), "without_place": model.shown_count(total - placed),
            "without_shape": sum(1 for i in items if i["kind"] == "place" and i["code"] not in shapes),
            "population_year": residents.basis(span) if level == "settlement" else police_geo.POPULATION_YEAR,
            "items": items, "source": police.SOURCE}


def _council_items(where: str, params: list, span: list[int], whole: bool, every: bool) -> list[dict]:
    """Regional councils, for the map to fill the settlements counted in them."""
    counts = {r["c"]: r["n"] for r in police.fetch(
        f"SELECT council AS c, count(DISTINCT case_no) AS n FROM facts "
        f"WHERE {where} AND council IS NOT NULL GROUP BY 1", params)}
    out = []
    for code in names()["councils"]:
        n = counts.get(code, 0)
        if not n and not every:
            continue
        pop = residents.average(councils.residents().get(code, {}), span)
        rate = model.rate_per_1000(n, pop) if whole else None
        out.append({"code": str(code), "name": councils.names()[code], "kind": "council",
                    **model.shown_count(n), "population": pop,
                    "rate": model.round_rate(rate / len(span)) if rate is not None else None})
    return out


def _place_name(level: str, code: str, p: dict | None) -> str:
    if level == "settlement":
        return names()["settlements"].get(int(code)) or (p or {}).get("name") or code
    if p is None and level == "stat_area":
        return f"אזור {code}"
    return (p or {}).get("name") or code


def trend_view(f: Filter, grain: str = "quarter") -> dict:
    """Cases per quarter or year. Every period of the files is there, also at 0."""
    check(f)
    forced = _is_sensitive(f)
    if grain not in ("quarter", "year"):
        raise Refused("הפירוט הוא לפי רבעון או לפי שנה.")
    if forced:
        grain = "year"
    where, params = f.where()
    q = "quarter" if grain == "quarter" else "0"
    got = {(r["year"], r["q"]): r["n"] for r in police.fetch(
        f"SELECT year, {q} AS q, count(DISTINCT case_no) AS n FROM facts WHERE {where} GROUP BY 1, 2",
        params)}
    data = []
    for y, v in sorted(years().items()):
        if (f.year_from and y < f.year_from) or (f.year_to and y > f.year_to):
            continue
        for quarter in (range(1, v["quarters"] + 1) if grain == "quarter" else (0,)):
            data.append({"year": y, "quarter": quarter or None,
                         "partial": grain == "year" and v["quarters"] < 4,
                         "quarters": v["quarters"] if grain == "year" else None,
                         **model.shown_count(got.get((y, quarter), 0))})
    return {"unit": "case", "grain": grain, "yearly_only": forced, "total": model.shown_count(_count(f)),
            "area_name": _place_name("stat_area", str(f.area), places("stat_area").get(str(f.area))) if f.area else None,
            "data": data, "source": police.SOURCE}


def breakdown_view(f: Filter) -> dict:
    """Cases by offence group, or by type once a group is chosen. A case with
    offences in two groups is in both: the parts are more than the total."""
    check(f)
    n = names()
    group = n["types"][f.type][0] if f.type is not None else f.group
    where, params = f.where()
    if group is None:
        by, col = "group", "group_code"
        keep = [c for c, name in n["groups"].items()
                if c > 0 and (f.area is None or model.allowed(name, "stat_area"))]
        label = n["groups"].get
    elif f.area is not None or _untyped(group):
        return {"unit": "case", "by": None, "total": model.shown_count(_count(f)), "data": [],
                "source": police.SOURCE}
    else:
        by, col = "type", "type_code"
        keep = [c for c, (g, _) in n["types"].items() if g == group]
        label = lambda c: n["types"][c][1]  # noqa: E731
    got = {r["code"]: r["n"] for r in police.fetch(
        f"SELECT {col} AS code, count(DISTINCT case_no) AS n FROM facts WHERE {where} "
        "GROUP BY 1 ORDER BY 2 DESC, 1", params)}
    return {"unit": "case", "by": by, "total": model.shown_count(_count(f)),
            "data": [{"code": c, "name": label(c), **model.shown_count(v)}
                     for c, v in got.items() if c in keep],
            "source": police.SOURCE}


# The publisher's column -> the column of rows.parquet that holds it.
PUBLISHED = (("FictiveIDNumber", "id"), ("Year", "year"), ("Quarter", "'Q' || quarter"),
             ("YeshuvKod", "yeshuv_code"), ("Yeshuv", "yeshuv"), ("PoliceDistrict", "district"),
             ("PoliceMerhav", "merhav"), ("PoliceStationKod", "station_code"),
             ("PoliceStation", "station"), ("municipalKod", "municipal_code"),
             ("municipalName", "municipal"), ("StatisticAreaKod", "area_kod"),
             ("StatisticArea", "area_name"), ("StatisticGroupKod", "group_code"),
             ("StatisticGroup", "grp"), ("StatisticTypeKod", "type_code"), ("StatisticType", "typ"))
_ORDER = "ORDER BY year DESC, quarter DESC, yeshuv_code, id, type_code"


def search_view(f: Filter, limit: int = 50, offset: int = 0) -> dict:
    """The rows on the page. A row whose group is not shown per area comes
    without its area, and one against a person without its type."""
    check(f)
    where, params = f.where("rows")
    head = police.fetch(f"SELECT count(*) AS r, count(DISTINCT case_no) AS c FROM rows WHERE {where}",
                        params)[0]
    if f.area is not None:
        # Listed under the area they would show it. They are in the download.
        codes = _codes(model.AREA_GROUPS)
        where += f" AND group_code IN ({', '.join(map(str, codes)) or 'NULL'})"
    listed = police.fetch(f"SELECT count(*) AS r FROM rows WHERE {where}", params)[0]["r"]
    rows = police.fetch(
        "SELECT id, year, quarter, yeshuv, municipal, district, merhav, station, area_kod, area_name, "
        f"group_code, grp, typ FROM rows WHERE {where} {_ORDER} "
        f"LIMIT {min(max(limit, 1), PAGE_MAX)} OFFSET {max(offset, 0)}", params)
    for r in rows:
        r["withheld"] = []
        if r["area_kod"] is not None and not model.allowed(r["grp"], "stat_area"):
            r["area_kod"] = r["area_name"] = None
            r["withheld"].append("area")
        if _untyped(r.pop("group_code")):
            r["typ"] = None
            r["withheld"].append("type")
    return {"unit": "offence", "rows_total": listed, "rows_in_download": head["r"],
            "cases": model.shown_count(head["c"]), "limit": limit, "offset": offset,
            "data": rows, "csv_max": CSV_MAX, "source": police.SOURCE}


def csv_rows(f: Filter):
    """The published rows under the filter, as CSV text, up to ``CSV_MAX``."""
    where, params = f.where("rows")
    cols = ", ".join(f'{expr} AS "{name}"' for name, expr in PUBLISHED)
    rows = police.fetch(f"SELECT {cols} FROM rows WHERE {where} {_ORDER} LIMIT {CSV_MAX}", params)
    buf = io.StringIO()
    buf.write("\ufeff")
    w = csv.writer(buf)
    w.writerow([name for name, _ in PUBLISHED])
    for i, r in enumerate(rows, 1):
        w.writerow(list(r.values()))
        if i % 2000 == 0:
            yield buf.getvalue()
            buf.seek(0)
            buf.truncate()
    yield buf.getvalue()
