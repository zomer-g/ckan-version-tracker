"""The two summary layers of stage 2, one table each, a point per place.

* ``crime_cases_by_settlement``: cases opened per year, 2010 to now
* ``crime_home_burglaries_by_settlement``: home burglaries per year, 2011-2019.
  The last file stops in May 2019, so its column says ``partial`` and has no rate

A row is a place and a column is a year, because a map layer is coloured by a
column. Numbers go through the model's rules like everything the page shows: a
count of 1-4 is left empty and its year is named in ``fewer_than_5``; a year the
source does not give for the place is empty and named nowhere. No offence groups
here, so no sensitive group reaches a map. ``geometry_wkt`` is what the loader
turns into a PostGIS point (services/append_geometry.py).

Pure: ``scripts/crime_series_import.py layers`` writes the files. Opening the two
datasets on the site is a step of its own that a person approves.
"""
from __future__ import annotations

import os

from app.services.crime import series
from app.services.crime.model import rate_per_1000, shown_count
from app.services.crime.series_import import BURGLARY_CUT

BURGLARY_PARTIAL = {int(BURGLARY_CUT[:4])}
KIND = {"settlement": "יישוב", "council": "מועצה אזורית"}


def _place(info: dict) -> tuple[dict, str]:
    x, y = info["xy"]
    return {"settlement_code": info["code"], "name": info["name"], "kind": KIND[info["kind"]],
            "cluster_2021": info["cluster"],
            "population": series.population(info["pop"], 9999)}, f"POINT({x} {y})"


def _row(info: dict, counts: dict[int, int | None], partial, prefix: str) -> dict | None:
    if not info.get("xy") or all(n is None for n in counts.values()):
        return None
    row, wkt = _place(info)
    small = []
    for y, n in counts.items():
        shown = shown_count(n) if n is not None else {"count": None, "small": False}
        row[f"{prefix}_{y}" + ("_partial" if y in partial else "")] = shown["count"]
        if shown["small"]:
            small.append(str(y))
    rate_year = max(y for y in counts if y not in partial)
    row[f"per_1000_{rate_year}"] = rate_per_1000(
        counts.get(rate_year), series.population(info["pop"], rate_year))
    row["fewer_than_5"] = ", ".join(small)
    row["geometry_wkt"] = wkt
    return row


def cases(d: dict) -> list[dict]:
    rows = (_row(i, {y: series.value(d, code, "", y) for y in d["years"]}, d["partial"], "cases")
            for code, i in d["info"].items())
    return sorted((r for r in rows if r), key=lambda r: int(r["settlement_code"]))


def burglary_counts(path: str | None = None) -> dict[str, dict[int, int]]:
    import duckdb
    file = (path or os.path.join(series.DATA, "burglary_home_settlement.parquet")).replace("'", "''")
    con = duckdb.connect()
    try:
        out: dict[str, dict[int, int]] = {}
        for code, y, n in con.execute(
                f"""SELECT area_code, year(period_start), sum("count")::INTEGER
                    FROM read_parquet('{file}') WHERE area_code <> '' GROUP BY 1, 2""").fetchall():
            out.setdefault(code, {})[y] = n
        return out
    finally:
        con.close()


def burglaries(d: dict, counts: dict[str, dict[int, int]]) -> list[dict]:
    years = sorted({y for by in counts.values() for y in by})
    rows = (_row(d["info"][code], {y: by.get(y) for y in years}, BURGLARY_PARTIAL, "burglaries")
            for code, by in counts.items() if code in d["info"])
    return sorted((r for r in rows if r), key=lambda r: int(r["settlement_code"]))
