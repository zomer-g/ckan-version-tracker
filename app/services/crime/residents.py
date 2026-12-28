"""Residents per settlement and year, for every rate per 1,000 on the page.

``data/crime/places.json`` (CBS, 2011-2024; built by scripts/crime_series_import.py).
The map and the comparison both divide by these, so one place in one year has one
rate. Statistical areas have their own figure, on the 2011 division (police_geo).
"""
from __future__ import annotations

import json
import os
from functools import lru_cache

PLACES = os.path.join(os.path.dirname(__file__), "..", "..", "..", "data", "crime", "places.json")


@lru_cache(maxsize=1)
def by_settlement() -> dict[str, dict[str, int]]:
    """Settlement code -> {year: residents}."""
    with open(PLACES, encoding="utf-8") as fh:
        return {code: v["pop"] for code, v in json.load(fh)["settlements"].items()}


def year_used(pop: dict[str, int], year: int) -> str | None:
    """That year, or the nearest published year before it, or the first."""
    if not pop:
        return None
    before = [y for y in pop if int(y) <= year]
    return max(before) if before else min(pop)


def population(pop: dict[str, int], year: int) -> int | None:
    used = year_used(pop, year)
    return pop[used] if used else None


def average(pop: dict[str, int], years: list[int]) -> int | None:
    """Residents over several years; of one year, that year's."""
    if not pop or not years:
        return None
    return round(sum(population(pop, y) for y in years) / len(years))


def basis(years: list[int]) -> int | None:
    """The one year the residents of these years come from; None when it is more than one."""
    published = {y: 0 for pop in by_settlement().values() for y in pop}
    used = {year_used(published, y) for y in years}
    return int(used.pop()) if len(used) == 1 else None
