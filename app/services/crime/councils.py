"""Which regional council a small settlement's cases are counted in.

The police name a settlement when it is a local authority of its own (about 210
of them, and some 40 industrial zones and the like). A case in any other
settlement comes with the name of its regional council and no settlement, so
Kiryat Anavim has no number of its own and is inside מטה יהודה's.

A council is counted here as in the comparison tab (``series.py``): its own
cases, and those of members the police name today but the 2014-2020 answers did
not, so that its number means the same thing all along.
"""
from __future__ import annotations

from functools import lru_cache

from app.services import settlement_index as si
from app.services.crime import series


@lru_cache(maxsize=1)
def names() -> dict[int, str]:
    """Council code -> its name, as the page writes it."""
    return {int(c): series.COUNCIL + n for c, n in series._published()["councils"].items()}


@lru_cache(maxsize=1)
def member_of() -> dict[int, int]:
    """Settlement code -> the code of its council."""
    p = series._published()
    return {int(r["code"]): int(r["local_authority_code"]) for r in p["seed"]
            if str(r.get("local_authority_code")) in p["councils"]}


@lru_cache(maxsize=1)
def folded() -> dict[int, int]:
    """Members whose own cases are also added to their council."""
    listed = {int(code) for code, level, group, year, _ in series._published()["rows"]
              if level == "settlement" and group == "" and 2014 <= year < series.POLICE_FROM}
    return {s: c for s, c in member_of().items() if s not in listed}


@lru_cache(maxsize=1)
def _by_name() -> dict[str, int]:
    p = series._published()
    return {**{si.norm(n): int(c) for c, n in p["councils"].items()},
            **{si.norm(n): int(c) for n, c in series.RENAMED.items()}}


def code_of(raw: str | None) -> int | None:
    """The council a police row names in its municipality column, if it is one."""
    if not raw or not raw.startswith(series.COUNCIL):
        return None
    return _by_name().get(si.norm(raw[len(series.COUNCIL):]))


@lru_cache(maxsize=1)
def residents() -> dict[int, dict[str, int]]:
    """Council code -> {year: residents of the members counted in it}."""
    from app.services.crime import residents as people
    out: dict[int, dict[str, int]] = {}
    for settlement, council in folded().items():
        for year, n in people.by_settlement().get(str(settlement), {}).items():
            mine = out.setdefault(council, {})
            mine[year] = mine.get(year, 0) + n
    return out
