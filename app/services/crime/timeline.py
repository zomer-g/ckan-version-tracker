"""The map over time: every place's figure in every period, in one answer.

The page moves between periods and draws two of them side by side, so it asks
once and holds the lot. From 2021 the figures are the police's yearly files, by
year or by quarter. A settlement map by year goes back to 2010 with the FOI
answers of the comparison tab; those have offence groups but no types, and
nothing below a settlement.

A figure is sent as a number, ``None`` when nothing was published, or ``SMALL``
for 1 to 4 cases: the number itself does not leave the server.
"""
from __future__ import annotations

from app.services.crime import councils, model, police, police_geo, police_query as pq, residents, series

SMALL = -1


def _sent(n: int | None) -> int | None:
    return None if n is None else SMALL if 0 < n < model.SMALL_COUNT else n


def counts(level: str, f: pq.Filter, by_quarter: bool) -> dict[tuple, int]:
    """(place, year, quarter or 0) -> distinct cases, from the yearly files."""
    where, params = f.where()
    q = "quarter" if by_quarter else "0"
    out = {}
    for key, col in ((pq.LEVEL_COLUMN[level], "p"), *([("council", "c")] if level == "settlement" else [])):
        for r in police.fetch(
                f"SELECT {key} AS code, year, {q} AS q, count(DISTINCT case_no) AS n FROM facts "
                f"WHERE {where} AND {key} IS NOT NULL GROUP BY 1, 2, 3", params):
            out[(col, r["code"], r["year"], r["q"])] = r["n"]
    return out


def periods(level: str, f: pq.Filter, by_quarter: bool) -> list[dict]:
    out = []
    group = pq.names()["groups"].get(f.group, "")
    if level == "settlement" and not by_quarter and f.type is None:
        d = series.data()
        if series.known_group(d, group):
            out = [{"year": y, "quarter": None, "source": "foi", "partial": False}
                   for y in d["years"] if y < series.POLICE_FROM]
    for y, v in sorted(pq.years().items()):
        for q in (range(1, v["quarters"] + 1) if by_quarter else (None,)):
            out.append({"year": y, "quarter": q, "source": "police",
                        "partial": q is None and v["quarters"] < 4})
    return out


def view(level: str, f: pq.Filter, grain: str = "year") -> dict:
    if level not in pq.LEVEL_COLUMN:
        raise pq.Refused("רמת המפה היא אזור סטטיסטי, יישוב או תחנה.")
    if grain not in ("quarter", "year"):
        raise pq.Refused("הפירוט הוא לפי רבעון או לפי שנה.")
    f = pq.Filter(settlement=f.settlement if level == "stat_area" else None, group=f.group, type=f.type)
    pq.check(f, level)
    yearly_only = pq._is_sensitive(f)
    by_quarter = grain == "quarter" and not yearly_only
    when = periods(level, f, by_quarter)
    got = counts(level, f, by_quarter)
    # A place with cases in a year is one the police listed that year: there no
    # row is a zero. A place they did not list has no figure at all.
    listed = {(kind, code, year) for kind, code, year, _ in
              counts(level, pq.Filter(settlement=f.settlement), False)}
    shapes = pq.places(level)
    old = series.data() if any(p["source"] == "foi" for p in when) else None
    group = pq.names()["groups"].get(f.group, "")
    stations = ({r["station_no"]: r["name"] for r in police.fetch("SELECT * FROM stations")}
                if level == "station" else {})

    keys = {(kind, code) for kind, code, _ in listed}
    if old:
        keys |= {("c" if i["kind"] == "council" else "p", int(c)) for c, i in old["info"].items()}
    if level == "stat_area":
        covered = pq.names()["covered"]
        keys |= {("p", int(c)) for c, p in shapes.items() if int(p["settlement"]) in covered
                 and f.settlement in (None, int(p["settlement"]))}

    items = []
    for kind, code in sorted(keys):
        name = str(stations.get(code, code))
        pop = (councils.residents().get(code, {}) if kind == "c" else
               residents.by_settlement().get(name, {}) if level == "settlement" else
               {str(police_geo.POPULATION_YEAR): p} if (p := shapes.get(name, {}).get("population")) else {})
        row, rates = [], []
        for p in when:
            y = p["year"]
            if p["source"] == "foi":
                n = series.value(old, str(code), group, y)
            elif (kind, code, y) in listed or level == "stat_area":
                n = got.get((kind, code, y, p["quarter"] or 0), 0)
            else:
                n = None
            row.append(_sent(n))
            rates.append(None if by_quarter or p["partial"] or level == "station" else
                         model.rate_per_1000(n, residents.population(pop, y)))
        if any(v is not None for v in row):
            # Named one by one in 2010-2013 only, and inside its council ever since:
            # the map draws the council all along, or 2014 would look like a jump.
            inside = (councils.member_of().get(code) if kind == "p" and level == "settlement" and not any(
                v is not None and p["year"] >= 2014 for v, p in zip(row, when)) else None)
            items.append({**({"inside": str(inside)} if inside else {}), "code": name, "kind": "council" if kind == "c" else "place",
                          "name": place_name(level, kind, code, shapes.get(name)),
                          "counts": row, **({} if by_quarter or level == "station" else {"rates": rates})})
    totals = _totals(f, by_quarter)
    for p in when:
        n = totals.get((p["year"], p["quarter"] or 0), 0) if p["source"] == "police" else None
        p["total"] = _sent(n)
    return {"level": level, "unit": "case", "grain": "quarter" if by_quarter else "year",
            "yearly_only": yearly_only, "periods": when, "items": items,
            "source": series.SOURCE if old else police.SOURCE}


def place_name(level: str, kind: str, code, shape: dict | None) -> str:
    if kind == "c":
        return councils.names().get(code, str(code))
    known = pq.names()["settlements"]
    if level == "settlement" and code not in known:
        info = series.data()["info"].get(str(code))
        return info["name"] if info else (shape or {}).get("name") or str(code)
    return pq._place_name(level, str(code), shape) if level != "station" else (shape or {}).get("name") or str(code)


def _totals(f: pq.Filter, by_quarter: bool) -> dict[tuple, int]:
    where, params = f.where()
    q = "quarter" if by_quarter else "0"
    return {(r["year"], r["q"]): r["n"] for r in police.fetch(
        f"SELECT year, {q} AS q, count(DISTINCT case_no) AS n FROM facts WHERE {where} GROUP BY 1, 2", params)}


def csv_rows(out: dict):
    """The same answer, a line per place and period."""
    for i in out["items"]:
        for k, p in enumerate(out["periods"]):
            n = i["counts"][k]
            if n is None:
                continue
            yield [i["code"], i["name"], p["year"], p["quarter"] or "",
                   f"פחות מ-{model.SMALL_COUNT}" if n == SMALL else n,
                   i["rates"][k] if "rates" in i else "", p["source"]]
