"""Police cases by settlement and offence group, 2010 to now, in memory.

Two sources meet at 2020/2021: police answers to FOI requests for 2010-2020
(``data/crime/*.parquet``, written by ``scripts/crime_series_import.py``) and
the police's own yearly files from 2021 on (``police.cube("settlement")``).
Without the second one this module still answers, with 2010-2020, and says so.

What a reader of the numbers must know, and the code keeps:

* **No row is not zero.** The 2014-2020 answers list about 200 settlements by
  name and fold the rest into their regional council; the police files from 2023
  list about 250. A place a source does not list has no number that year. Zero is
  said only for a group, when the source does give that place's other groups.
* **A regional council** is counted the same way all along: without the member
  settlements that the 2014-2020 answers list by name. The 2010-2013 answers have
  settlements only, so its number there is the sum of its members (``computed``).
* **A place's total is the source's total.** Groups never add up to it.
* **The last year may be partial**: it gets a count, never a rate.
"""
from __future__ import annotations

import json
import logging
import os
import statistics
import threading
import time

from app.services import settlement_index as si
from app.services.crime.model import MIN_POPULATION, SMALL_COUNT, allowed, rate_per_1000, round_rate, shown_count
from app.services.crime.residents import population

logger = logging.getLogger(__name__)

DATA = os.path.join(os.path.dirname(__file__), "..", "..", "..", "data", "crime")
POLICE_FROM = 2021
MAX_PLACES = 5
MIN_PEERS = 5
PEER_YEAR = "2020"
# How far a peer may be: population ratio, clusters apart. The first that finds enough.
PEER_STEPS = ((1.5, 1), (2.0, 1), (2.0, 2))
# Not an offence group: no group, or not said.
NOT_GROUPS = {"", "-", "לא ידוע", "לא צוין", "שגיאת הזנה"}
COUNCIL = "מועצה אזורית "
RENAMED = {"עמק לוד": 5540}            # today's שדות דן
SOURCE = "משטרת ישראל. 2010 עד 2020: תשובות לבקשות חופש מידע, מידע לעם. 2021 ואילך: data.gov.il, דרך גרסאות לעם"
POPULATION_SOURCE = "אוכלוסייה ואשכול חברתי-כלכלי (2021): הלשכה המרכזית לסטטיסטיקה"
# January-March 2021 is in both sources (distinct cases in the police file, 28.12.2026).
OVERLAP = {"foi": 72321, "police": 71949}

_RETRY = 60                             # seconds before asking again for a missing cube
_FRESH = 3600                           # and before reading a cube again
_lock = threading.Lock()
_old: dict | None = None
_store: dict = {"built": 0.0, "data": None}


def _json(*parts: str):
    with open(os.path.join(*parts), encoding="utf-8") as fh:
        return json.load(fh)


def _add(cells: dict, code: str, group: str, year: int, n: int) -> None:
    by_year = cells.setdefault((code, group), {})
    by_year[year] = by_year.get(year, 0) + n


def read_published(path: str | None = None) -> list[tuple]:
    """(code, level, group, year, cases) of the 2010-2020 answers. 2020 is the sum of
    three answers, which cover the year without a gap or an overlap."""
    import duckdb
    file = (path or os.path.join(DATA, "cases_settlement.parquet")).replace("'", "''")
    con = duckdb.connect()
    try:
        return con.execute(f"""SELECT area_code, area_level, offence_group, year(period_start),
                                      sum("count")::INTEGER
                               FROM read_parquet('{file}') WHERE area_code <> ''
                               GROUP BY 1, 2, 3, 4""").fetchall()
    finally:
        con.close()


def _published() -> dict:
    global _old
    if _old is None:
        seed = _json(si.SEED_PATH)
        _old = {"rows": read_published(), "places": _json(DATA, "places.json"),
                "report": _json(DATA, "report.json"), "seed": seed,
                "councils": {str(a["code"]): a["name"] for a in _json(si.AUTH_SEED_PATH)
                             if "אזורית" in (a.get("municipal_status") or "")}}
    return _old


def source_files() -> list[dict]:
    return _published()["report"]["files"]


def police_rows() -> list[dict] | None:
    """Stage 1's cube, totals and groups; None while it is not there."""
    try:
        from app.services.crime import police
        try:
            return police.cube("settlement", detail="total") + police.cube("settlement", detail="group")
        except TypeError:
            return [r for r in police.cube("settlement") if not r["offence_type"]]
    except Exception as e:              # not merged, not built, or failed: the page says so
        logger.info("crime series: no police cube (%s)", e)
        return None


def assemble(published: list[tuple], cube: list[dict] | None, places: dict,
             councils: dict[str, str], seed: list[dict]) -> dict:
    """The whole series as {(code, group): {year: cases}}. Pure."""
    cells: dict[tuple[str, str], dict[int, int]] = {}
    member_of = {str(r["code"]): str(r["local_authority_code"]) for r in seed
                 if str(r.get("local_authority_code")) in councils}
    # Settlements the 2014-2020 answers name one by one, so their council leaves them out.
    listed = {code for code, level, group, year, _ in published
              if level == "settlement" and group == "" and 2014 <= year < POLICE_FROM}
    computed: set[tuple[str, int]] = set()
    partial: dict[int, int] = {}
    folded: dict[tuple[str, int], list[str]] = {}      # council, year -> members added into it

    def put(code: str, level: str, group: str, year: int, n: int) -> None:
        _add(cells, code, group, year, n)
        council = member_of.get(code)
        if level == "settlement" and council and code not in listed and \
                (year < 2014 or year >= POLICE_FROM):
            _add(cells, council, group, year, n)
            if group == "":
                folded.setdefault((council, year), []).append(code)
            if year < 2014:
                computed.add((council, year))

    for code, level, group, year, n in published:
        put(code, level, group, year, n)

    if cube:
        by_name = {si.norm(name): code for code, name in councils.items()}
        by_name.update({si.norm(k): str(v) for k, v in RENAMED.items()})
        last: dict[int, str] = {}
        for r in cube:
            year = int(r["period_start"][:4])
            last[year] = max(last.get(year, ""), r["period_end"])
            if year < POLICE_FROM or r["count"] is None:
                continue
            code, level = r["area_code"], "settlement"
            if not code and r["place_raw"].startswith(COUNCIL):
                code, level = by_name.get(si.norm(r["place_raw"][len(COUNCIL):]), ""), "authority"
            if code:
                put(code, level, r["offence_group"], year, r["count"])
        partial = {y: int(end[5:7]) // 3 for y, end in last.items() if not end.endswith("12-31")}

    # Where the source gave the place's groups, a group with no row is a zero.
    grouped: set[tuple[str, int]] = set()
    for (code, group), by_year in cells.items():
        if group:
            grouped.update((code, y) for y in by_year)
    for (council, year), members in folded.items():    # one member without groups spoils the sum
        if any((m, year) not in grouped for m in members):
            grouped.discard((council, year))

    pop: dict[str, dict[str, int]] = {c: v["pop"] for c, v in places["settlements"].items()}
    for code, council in member_of.items():
        if code not in listed:
            for y, n in pop.get(code, {}).items():
                mine = pop.setdefault(council, {})
                mine[y] = mine.get(y, 0) + n
    info = {}
    names = {str(r["code"]): r["name"] for r in seed}
    for code in {c for c, _ in cells}:
        council = code in councils
        extra = (places["councils"] if council else places["settlements"]).get(code, {})
        info[code] = {"code": code, "name": COUNCIL + councils[code] if council else names.get(code, code),
                      "kind": "council" if council else "settlement",
                      "cluster": extra.get("cluster"), "xy": extra.get("xy"),
                      "pop": pop.get(code, {})}
    return {"cells": cells, "grouped": grouped, "computed": computed, "partial": partial,
            "info": info, "years": sorted({y for by in cells.values() for y in by}),
            "groups": sorted({g for _, g in cells if g not in NOT_GROUPS}),
            "police": bool(cube)}


def data() -> dict:
    with _lock:
        now = time.monotonic()
        have = _store["data"]
        if have is None or now - _store["built"] > (_FRESH if have["police"] else _RETRY):
            old = _published()
            cube = police_rows()
            if have is None or cube:    # a cube that went away does not take back what is held
                have = assemble(old["rows"], cube, old["places"], old["councils"], old["seed"])
            _store.update(built=now, data=have)
        return have


def value(d: dict, code: str, group: str, year: int) -> int | None:
    """Cases, 0 for a group the source would have shown, or None: not published."""
    n = d["cells"].get((code, group), {}).get(year)
    if group == "":
        return n
    return (n or 0) if (code, year) in d["grouped"] else None


def point(d: dict, code: str, group: str, year: int) -> dict:
    n = value(d, code, group, year)
    out = {"year": year, "partial": year in d["partial"]}
    if n is None:
        return {**out, "count": None, "label": "אין נתון", "small": False, "rate": None, "missing": True}
    rate = None if out["partial"] else rate_per_1000(n, population(d["info"][code]["pop"], year))
    return {**out, **shown_count(n), "rate": rate, "missing": False,
            **({"computed": True} if (code, year) in d["computed"] else {})}


def _public(info: dict) -> dict:
    return {"code": info["code"], "name": info["name"], "kind": info["kind"],
            "cluster": info["cluster"], "population": population(info["pop"], 9999)}


def series(d: dict, code: str, group: str) -> dict:
    return {**_public(d["info"][code]), "points": [point(d, code, group, y) for y in d["years"]]}


def peers(d: dict, code: str, everything: dict | None = None) -> tuple[list[str], dict | None]:
    """Places of the same kind, near in residents and in cluster. By name, never by number."""
    everything = everything or d        # the peers are the same whatever is asked about them
    me = d["info"][code]
    size = me["pop"].get(PEER_YEAR)
    if not size or not me["cluster"]:
        return [], None
    for ratio, apart in PEER_STEPS:
        found = [c for c, p in d["info"].items()
                 if c != code and p["kind"] == me["kind"] and p["cluster"]
                 and abs(p["cluster"] - me["cluster"]) <= apart
                 and size / ratio <= p["pop"].get(PEER_YEAR, 0) <= size * ratio
                 and value(everything, c, "", 2019) is not None]
        if len(found) >= MIN_PEERS:
            return (sorted(found, key=lambda c: d["info"][c]["name"]),
                    {"ratio": ratio, "clusters": apart, "year": int(PEER_YEAR)})
    return [], None


def peer_series(d: dict, codes: list[str], group: str) -> list[dict]:
    """The middle of the peers each year (median, quarter, three quarters)."""
    out = []
    for y in d["years"]:
        counts, rates = [], []
        for c in codes:
            n, pop = value(d, c, group, y), population(d["info"][c]["pop"], y)
            if n is not None:
                counts.append(n)
                if pop and pop >= MIN_POPULATION:
                    rates.append(1000 * n / pop)
        row = {"year": y, "partial": y in d["partial"], "n": len(counts), "count": None, "rate": None,
               "count_band": None, "rate_band": None}
        if len(counts) >= MIN_PEERS:
            q = statistics.quantiles(counts, n=4, method="inclusive")
            if q[0] >= SMALL_COUNT:     # below that, a quartile could give one place away
                row.update(count=round(q[1]), count_band=[round(q[0]), round(q[2])])
                if len(rates) >= MIN_PEERS and not row["partial"]:
                    r = statistics.quantiles(rates, n=4, method="inclusive")
                    row.update(rate=round_rate(r[1]), rate_band=[round_rate(r[0]), round_rate(r[2])])
        out.append(row)
    return out


def meta(d: dict) -> dict:
    return {"years": d["years"], "source_change": POLICE_FROM, "police_ready": d["police"],
            "partial": {str(y): f"רבעונים 1 עד {q}" if q > 1 else "רבעון 1"
                        for y, q in d["partial"].items()},
            "overlap": OVERLAP, "source": SOURCE, "population_source": POPULATION_SOURCE}


def with_type(d: dict, code: int) -> dict:
    """The same store asked about one offence type: 2021 on, since the FOI
    answers stop at the group. The type stands where a group's name does."""
    from app.services.crime import police_query, timeline
    f = police_query.Filter(type=code)
    police_query.check(f)
    cells: dict[tuple[str, str], dict[int, int]] = {}
    for (_, place, year, _q), n in timeline.counts("settlement", f, False).items():
        cells.setdefault((str(place), str(code)), {})[year] = n
    # A place named in a year has a zero there for a type with no row.
    named = {(str(place), year) for _, place, year, _q in
             timeline.counts("settlement", police_query.Filter(), False)}
    return {**d, "cells": cells, "grouped": named, "computed": set(),
            "years": [y for y in d["years"] if y >= POLICE_FROM]}


def offence_types() -> list[dict]:
    """The types to choose from, under their groups; none while the cube is not there."""
    from app.services.crime import police, police_query
    if not police.is_ready():
        return []
    return [{"code": t["code"], "name": t["name"], "group": g["name"]}
            for g in police_query.options()["groups"] for t in g["types"]]


def known_group(d: dict, group: str) -> bool:
    return group == "" or (group in d["groups"] and allowed(group, "settlement"))


def catalogue(d: dict) -> dict:
    """What can be asked for, by name."""
    rows = sorted((_public(i) for i in d["info"].values()), key=lambda p: p["name"])
    files = [{"title": f["title"], "url": f["url"]} for f in source_files()]
    return {**meta(d), "places": rows, "groups": d["groups"], "files": files,
            "types": offence_types(), "max_places": MAX_PLACES}


def compare(d: dict, codes: list[str], group: str, with_peers: bool, type_code: int | None = None) -> dict:
    everything, label = d, group
    if type_code is not None:
        d, group = with_type(d, type_code), str(type_code)
        label = next(t["name"] for t in offence_types() if t["code"] == type_code)
    out = {**meta(d), "group": label, "typed": type_code is not None, "series": [series(d, c, group) for c in codes], "peers": None}
    if with_peers:
        found, rule = peers(d, codes[0], everything)
        out["peers"] = {"rule": rule, "places": [_public(d["info"][c]) for c in found],
                        "points": peer_series(d, found, group) if found else []}
    return out
