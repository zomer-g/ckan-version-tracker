"""Israel Police crime cases per CBS statistical area, held in memory.

The police publish one file a year (data.gov.il ``crime_records_data``): one
row per case, with the settlement, the quarter, the offence group and type, and
the statistical area it happened in. Measured on the 2025 file (5.12.2026):
395 k rows; in Tel Aviv 152 areas, and 5,602 of 37,064 cases (15%) carry no
area at all.

The area code is the national 8-digit form (settlement * 10000 + area) of the
CBS **2011** division, the same one the socio-economic index uses
(``nadlan_query.stat_areas`` -> ``socio.yishuv_stat``), not the 2022 one.

A rate needs residents, and CBS publishes population only on the 2022
division. Each 2022 area is put into the 2011 area that holds its
point-on-surface and its population is added there: an estimate, said as such
(3,838 of 3,857 areas place, 3,165 of the 2011 areas get a population).

Everything is read once a day into a few dictionaries (a few thousand areas),
so a card costs no query for this part. A Postgres failure leaves the previous
copy in place.
"""
from __future__ import annotations

import asyncio
import logging
import time

from app.services import append_store, postgis_schema
from app.services.nadlan_index import (STAT_AREA_POP_SRC, STAT_AREA_SOCIO_SRC,
                                       STAT_AREA_SRC, _t)

logger = logging.getLogger(__name__)

# year -> the police file of that year (data.gov.il crime_records_data). The
# newest year with four quarters is the one shown; the year before it gives the
# change. A table that is not there is skipped.
CRIME_TABLES: dict[int, str] = {
    2025: "append_crime_records_data_69a37f7d",
    2024: "append_crime_records_data_a7958e37",
    2023: "append_crime_records_data_daa38036",
}
SOURCE = "משטרת ישראל, נתוני פשיעה לפי אזור סטטיסטי (data.gov.il); הלמ\"ס. דרך גרסאות לעם"
REFRESH_S = 24 * 3600
MIN_POP = 300  # areas with fewer residents get no rate: a few cases would read as a crime wave
_TIMEOUT_MS = 60000

_state: dict = {"at": 0.0, "data": None}
_lock = asyncio.Lock()


def _int(v) -> int | None:
    try:
        return int(float(str(v).strip()))
    except (TypeError, ValueError):
        return None


def counts_sql(table: str) -> str:
    return f"""
        SELECT nullif(btrim("StatisticAreaKod"), '') AS k,
               nullif(btrim("YeshuvKod"), '') AS y,
               max(nullif(btrim("StatisticArea"), '')) AS name,
               nullif(btrim("StatisticGroup"), '') AS grp,
               count(DISTINCT "Quarter") AS quarters,
               count(*) AS n
        FROM public.{append_store._qi(table)}
        WHERE last_seen IS NULL
        GROUP BY 1, 2, 4"""


def population_sql(pg: str) -> str:
    """2011 area -> residents, summed from the 2022 areas whose point-on-surface
    lies in it."""
    return f"""
        WITH a22 AS (
            SELECT DISTINCT ON (btrim(a."YISHUV_STAT_2022")) btrim(a."YISHUV_STAT_2022") AS k,
                   {pg}.ST_PointOnSurface(a.geom) AS p
            FROM {_t(STAT_AREA_SRC)} a
            WHERE a.last_seen IS NULL AND a.geom IS NOT NULL
            ORDER BY 1, a.first_seen DESC
        )
        SELECT k11, sum(pop)::bigint AS pop FROM (
            SELECT nullif(btrim(pop."Pop_Total"), '')::numeric AS pop,
                   (SELECT btrim(b."YISHUV_STAT11") FROM {_t(STAT_AREA_SOCIO_SRC)} b
                    WHERE b.last_seen IS NULL AND b.geom OPERATOR({pg}.&&) a22.p
                      AND {pg}.ST_Contains(b.geom, a22.p) LIMIT 1) AS k11
            FROM a22 LEFT JOIN {_t(STAT_AREA_POP_SRC)} pop
                   ON btrim(pop."YISHUV_STAT22") = a22.k
        ) j
        WHERE k11 IS NOT NULL AND pop IS NOT NULL
        GROUP BY k11"""


async def _fetch(sql: str) -> list[dict]:
    pool = await append_store.get_readonly_pool()
    async with pool.acquire() as conn:
        async with conn.transaction(readonly=True):
            await conn.execute(f"SET LOCAL statement_timeout = {_TIMEOUT_MS}")
            await conn.execute("SET LOCAL search_path = public, extensions, postgis")
            return [dict(r) for r in await conn.fetch(sql)]


async def _exists(table: str) -> bool:
    rows = await _fetch(f"SELECT to_regclass('public.{append_store._qi(table)}') IS NOT NULL AS ok")
    return bool(rows and rows[0]["ok"])


def fold(rows_by_year: dict[int, list[dict]], pop_rows: list[dict]) -> dict:
    """The raw grouped rows -> the in-memory index.

    ``years[y]["areas"][k]`` = {"n", "groups": {grp: n}, "name", "city"};
    ``years[y]["cities"][city]`` = {"n_all", "n_area"}; ``pop[k]`` = residents.
    Only years whose file covers four quarters count as full."""
    years: dict[int, dict] = {}
    for year, rows in rows_by_year.items():
        areas: dict[int, dict] = {}
        cities: dict[int, dict] = {}
        quarters = 0
        for r in rows:
            n = int(r["n"] or 0)
            quarters = max(quarters, int(r.get("quarters") or 0))
            k, city = _int(r.get("k")), _int(r.get("y"))
            if city is None and k is not None:
                city = k // 10000
            if city is not None:
                c = cities.setdefault(city, {"n_all": 0, "n_area": 0})
                c["n_all"] += n
                if k is not None:
                    c["n_area"] += n
            if k is None:
                continue
            a = areas.setdefault(k, {"n": 0, "groups": {}, "name": None, "city": city})
            a["n"] += n
            if r.get("name") and not a["name"]:
                a["name"] = r["name"]
            g = r.get("grp") or "אחר"
            a["groups"][g] = a["groups"].get(g, 0) + n
        years[year] = {"areas": areas, "cities": cities, "full": quarters >= 4}
    pop = {k: int(r["pop"]) for r in pop_rows
           if (k := _int(r.get("k11"))) is not None and r.get("pop") is not None}
    return {"years": years, "pop": pop}


async def index() -> dict | None:
    """The in-memory index, built on first use and refreshed once a day."""
    now = time.monotonic()
    if _state["data"] and now - _state["at"] < REFRESH_S:
        return _state["data"]
    async with _lock:
        if _state["data"] and time.monotonic() - _state["at"] < REFRESH_S:
            return _state["data"]
        try:
            by_year = {}
            for year, table in CRIME_TABLES.items():
                if await _exists(table):
                    by_year[year] = await _fetch(counts_sql(table))
            pop_rows = await _fetch(population_sql(postgis_schema.qschema()))
            _state["data"] = fold(by_year, pop_rows)
            _state["at"] = time.monotonic()
        except Exception as e:  # keep the old copy; try again in ten minutes
            logger.warning("crime index: build failed: %s", e)
            _state["at"] = time.monotonic() - REFRESH_S + 600
        return _state["data"]


def _rate(n: int, pop: int | None) -> float | None:
    return round(n / pop * 1000, 1) if pop and pop >= MIN_POP else None


def area_card(idx: dict, k11: int) -> dict | None:
    """Crime in one 2011 area against its settlement, for the newest full year.

    ``rank`` is the share of the settlement's areas (those with a rate) whose
    rate is lower than this one, 0 to 100. Offence groups are compared as rates
    per 1,000 residents against the same group across the settlement."""
    full = sorted((y for y, v in idx["years"].items() if v["full"]), reverse=True)
    if not full:
        return None
    year = full[0]
    cur = idx["years"][year]
    city = k11 // 10000
    if city not in cur["cities"]:
        return None  # the police file does not cover this settlement
    pop_of = idx["pop"]
    a = cur["areas"].get(k11) or {"n": 0, "groups": {}, "name": None}
    pop = pop_of.get(k11)

    # the settlement: only areas with a population enter rates and ranks
    rated = [(k, v) for k, v in cur["areas"].items()
             if v.get("city") == city and (pop_of.get(k) or 0) >= MIN_POP]
    c_pop = sum(pop_of[k] for k, _ in rated)
    c_n = sum(v["n"] for _, v in rated)
    rates = sorted(v["n"] / pop_of[k] * 1000 for k, v in rated)
    my = _rate(a["n"], pop)
    rank = (round(sum(1 for r in rates if r < my) / len(rates) * 100)
            if my is not None and rates else None)
    c_groups: dict[str, int] = {}
    for _, v in rated:
        for g, n in v["groups"].items():
            c_groups[g] = c_groups.get(g, 0) + n
    groups = [{"group": g, "n": n, "rate": _rate(n, pop),
               "city_rate": _rate(c_groups.get(g, 0), c_pop)}
              for g, n in sorted(a["groups"].items(), key=lambda x: -x[1])]

    prev = idx["years"].get(year - 1)
    prev_n = None
    if prev and prev["full"] and city in prev["cities"]:
        prev_n = (prev["areas"].get(k11) or {}).get("n", 0)
    c = cur["cities"][city]
    return {
        "year": year,
        "division": "2011",
        "area": {"code": k11, "name": a.get("name"), "cases": a["n"],
                 "cases_prev_year": prev_n, "population_est": pop,
                 "rate_per_1000": my, "groups": groups},
        "city": {"code": city, "rate_per_1000": _rate(c_n, c_pop),
                 "areas_rated": len(rates),
                 "median_area_rate": (round(rates[len(rates) // 2], 1) if rates else None),
                 "cases_total": c["n_all"], "cases_without_area": c["n_all"] - c["n_area"]},
        "rank_pct": rank,
        "source": SOURCE,
    }
