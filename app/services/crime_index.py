"""Israel Police crime cases per CBS statistical area, held in memory.

The police publish one file a year (data.gov.il ``crime_records_data``): one
row per **offence**, with a case id (``FictiveIDNumber``), the settlement, the
quarter, the offence group and type, and the statistical area. A case can have
several offences (2023: 423,624 rows, 303,290 cases), so cases are counted by
distinct id and offence groups by distinct id within the group. In Tel Aviv
(2025) 15% of the rows carry no area at all.

The area code is the national 8-digit form (settlement * 10000 + area) of the
CBS **2011** division, the same one the socio-economic index uses
(``nadlan_query.stat_areas`` -> ``socio.yishuv_stat``), not the 2022 one.

Rates need residents, and CBS publishes population only on the 2022 division.
Each 2022 area is put into the 2011 area that holds its point-on-surface and
its population (2024) is added there: an estimate, said as such, used for
every year.

Each 2011 area also gets its point-on-surface, socio-economic cluster, main
use and neighbourhood (GovMap layer 22, the latest load; 1,718 of 3,187 areas
lie in one), so a card can compare the area with its neighbourhood, the areas
within a kilometre, its settlement, the areas of the same cluster and the
country. Areas without cases in a year count as zero when their settlement is
in that year's file.

Only 2023 onwards: the 2021 and 2022 files hold about half as many cases
(Tel Aviv 20,220 and 17,345 rows against 36,573 in 2023), a change in what is
published rather than in crime, so they would fake a trend.

Everything is read once a day into a few dictionaries (about 3,000 areas), so a
card costs no query for this part. A failed build keeps the previous copy.
"""
from __future__ import annotations

import asyncio
import logging
import math
import time

from app.services import append_store, postgis_schema
from app.services.nadlan_index import (STAT_AREA_POP_SRC, STAT_AREA_SOCIO_SRC,
                                       STAT_AREA_SRC, _t)

logger = logging.getLogger(__name__)

# year -> the police file of that year (data.gov.il crime_records_data).
CRIME_TABLES: dict[int, str] = {
    2025: "append_crime_records_data_69a37f7d",
    2024: "append_crime_records_data_a7958e37",
    2023: "append_crime_records_data_daa38036",
}
HOODS = "idx.govmap_22_bd519a1c_f6a7046f"
SOURCE = "משטרת ישראל, נתוני פשיעה לפי אזור סטטיסטי (data.gov.il); הלמ\"ס; מפ\"י (שכונות). דרך גרסאות לעם"
REFRESH_S = 24 * 3600
MIN_POP = 300   # areas with fewer residents get no rate: a few cases would read as a crime wave
NEAR_M = 1000   # "the surroundings": other areas whose point lies within this distance
_TIMEOUT_MS = 90000

_state: dict = {"at": 0.0, "data": None}
_lock = asyncio.Lock()


def _int(v) -> int | None:
    try:
        return int(float(str(v).strip()))
    except (TypeError, ValueError):
        return None


def totals_sql(table: str) -> str:
    """Cases per area (and per settlement for the rows without an area)."""
    return f"""
        SELECT nullif(btrim("StatisticAreaKod"), '') AS k,
               nullif(btrim("YeshuvKod"), '') AS y,
               max(nullif(btrim("StatisticArea"), '')) AS name,
               count(DISTINCT "Quarter") AS quarters,
               count(DISTINCT "FictiveIDNumber") AS n
        FROM public.{append_store._qi(table)}
        WHERE last_seen IS NULL
        GROUP BY 1, 2"""


def groups_sql(table: str) -> str:
    """Cases per area and offence group (a case with offences in two groups
    counts in both)."""
    return f"""
        SELECT nullif(btrim("StatisticAreaKod"), '') AS k,
               coalesce(nullif(btrim("StatisticGroup"), ''), 'אחר') AS grp,
               count(DISTINCT "FictiveIDNumber") AS n
        FROM public.{append_store._qi(table)}
        WHERE last_seen IS NULL AND nullif(btrim("StatisticAreaKod"), '') IS NOT NULL
        GROUP BY 1, 2"""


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


def meta_sql(pg: str) -> str:
    """2011 area -> its point, cluster, main use and neighbourhood."""
    return f"""
        WITH h AS (
            SELECT s."objectId"::text AS id,
                   concat_ws(', ', nullif(btrim(s.fname), ''), nullif(btrim(s.setl_name), '')) AS name,
                   s.geom
            FROM {HOODS} s
            WHERE s._first_seen >= (SELECT max(_first_seen) - interval '6 hours' FROM {HOODS})
        ),
        b AS (
            SELECT DISTINCT ON (btrim("YISHUV_STAT11")) btrim("YISHUV_STAT11") AS k,
                   {pg}.ST_PointOnSurface(geom) AS p,
                   nullif(btrim(eshkol_madad2021), '') AS eshkol,
                   nullif(btrim("Main_Function_Txt"), '') AS func
            FROM {_t(STAT_AREA_SOCIO_SRC)}
            WHERE last_seen IS NULL AND geom IS NOT NULL
            ORDER BY 1, first_seen DESC
        )
        SELECT b.k, {pg}.ST_Y(b.p) AS lat, {pg}.ST_X(b.p) AS lon, b.eshkol, b.func,
               hh.id AS hood_id, hh.name AS hood_name
        FROM b LEFT JOIN LATERAL (
            SELECT h.id, h.name FROM h
            WHERE h.geom OPERATOR({pg}.&&) b.p AND {pg}.ST_Contains(h.geom, b.p) LIMIT 1
        ) hh ON true"""


async def _fetch(sql: str) -> list[dict]:
    # Only the background build (_build, from warm / _refresh_in_background)
    # reads here: it waits for a connection rather than failing in a burst.
    pool = await append_store.get_readonly_pool()
    async with pool.acquire(timeout=append_store.RO_BACKGROUND_ACQUIRE_S) as conn:
        async with conn.transaction(readonly=True):
            await conn.execute(f"SET LOCAL statement_timeout = {_TIMEOUT_MS}")
            await conn.execute("SET LOCAL search_path = public, extensions, postgis")
            return [dict(r) for r in await conn.fetch(sql)]


async def _exists(table: str) -> bool:
    rows = await _fetch(f"SELECT to_regclass('public.{append_store._qi(table)}') IS NOT NULL AS ok")
    return bool(rows and rows[0]["ok"])


def fold(by_year: dict[int, dict], pop_rows: list[dict], meta_rows: list[dict]) -> dict:
    """Raw grouped rows -> the in-memory index.

    ``by_year[y]`` = {"tot": totals_sql rows, "grp": groups_sql rows}.
    Returns {"years": {y: {"areas": {k: {"n", "groups", "name"}},
    "cities": {city: {"n_all", "n_area"}}, "full"}}, "pop": {k: residents},
    "meta": {k: {"lat", "lon", "eshkol", "func", "hood", "hood_name"}}}."""
    years: dict[int, dict] = {}
    for year, rows in by_year.items():
        areas: dict[int, dict] = {}
        cities: dict[int, dict] = {}
        quarters = 0
        for r in rows.get("tot", []):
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
            a = areas.setdefault(k, {"n": 0, "groups": {}, "name": None})
            a["n"] += n
            if r.get("name") and not a["name"]:
                a["name"] = r["name"]
        for r in rows.get("grp", []):
            k = _int(r.get("k"))
            if k is None:
                continue
            a = areas.setdefault(k, {"n": 0, "groups": {}, "name": None})
            g = r.get("grp") or "אחר"
            a["groups"][g] = a["groups"].get(g, 0) + int(r["n"] or 0)
        years[year] = {"areas": areas, "cities": cities, "full": quarters >= 4}
    pop = {k: int(r["pop"]) for r in pop_rows
           if (k := _int(r.get("k11"))) is not None and r.get("pop") is not None}
    meta = {}
    for r in meta_rows:
        k = _int(r.get("k"))
        if k is None:
            continue
        meta[k] = {"lat": r.get("lat"), "lon": r.get("lon"), "eshkol": _int(r.get("eshkol")),
                   "func": r.get("func"), "hood": r.get("hood_id"), "hood_name": r.get("hood_name")}
    return {"years": years, "pop": pop, "meta": meta}


async def index() -> dict | None:
    """The in-memory index, built once and refreshed once a day.

    Only a caller that finds no copy at all waits for the build (about 20 s on a
    cold database: one of its queries crosses every 2011 area with the 2022
    areas). A stale copy is answered at once and rebuilt in the background, and
    the app warms it at boot (``warm()``), so a map's first card after a deploy
    does not pay for it."""
    if _state["data"] is not None:
        if time.monotonic() - _state["at"] >= REFRESH_S:
            _refresh_in_background()
        return _state["data"]
    return await _build()


async def warm() -> None:
    """Build the index at boot, in the background. Never raises."""
    try:
        await _build()
    except Exception:  # noqa: BLE001
        logger.warning("crime index: warm-up failed", exc_info=True)


def _refresh_in_background() -> None:
    task = _state.get("task")
    if task is not None and not task.done():
        return
    _state["task"] = asyncio.create_task(_build())


async def _build() -> dict | None:
    async with _lock:
        if _state["data"] is not None and time.monotonic() - _state["at"] < REFRESH_S:
            return _state["data"]
        try:
            by_year = {}
            for year, table in CRIME_TABLES.items():
                if await _exists(table):
                    by_year[year] = {"tot": await _fetch(totals_sql(table)),
                                     "grp": await _fetch(groups_sql(table))}
            pg = postgis_schema.qschema()
            _state["data"] = fold(by_year, await _fetch(population_sql(pg)),
                                  await _fetch(meta_sql(pg)))
            _state["at"] = time.monotonic()
        except Exception as e:  # keep the old copy; try again in ten minutes
            logger.warning("crime index: build failed: %s", e)
            _state["at"] = time.monotonic() - REFRESH_S + 600
        return _state["data"]


def _rate(n: int, pop: int | None) -> float | None:
    return round(n / pop * 1000, 1) if pop and pop >= MIN_POP else None


def _dist_m(a: dict, b: dict) -> float:
    la, lb = math.radians(a["lat"]), math.radians(b["lat"])
    dl = math.radians(b["lon"] - a["lon"])
    h = (math.sin((lb - la) / 2) ** 2 + math.cos(la) * math.cos(lb) * math.sin(dl / 2) ** 2)
    return 2 * 6371000 * math.asin(min(1.0, math.sqrt(h)))


class _Year:
    """One year's figures over the areas that can carry a rate: a population
    of MIN_POP or more, in a settlement the police file covers that year.
    Areas without cases count as zero."""

    def __init__(self, idx: dict, year: int):
        y = idx["years"][year]
        self.areas = y["areas"]
        self.cities = y["cities"]
        pop = idx["pop"]
        self.rated = {k: p for k, p in pop.items() if p >= MIN_POP and (k // 10000) in self.cities}

    def n(self, k: int) -> int:
        return (self.areas.get(k) or {}).get("n", 0)

    def agg(self, keys) -> dict:
        keys = [k for k in keys if k in self.rated]
        pop = sum(self.rated[k] for k in keys)
        cases = sum(self.n(k) for k in keys)
        groups: dict[str, int] = {}
        for k in keys:
            for g, v in ((self.areas.get(k) or {}).get("groups") or {}).items():
                groups[g] = groups.get(g, 0) + v
        return {"areas": len(keys), "cases": cases, "population": pop,
                "rate": round(cases / pop * 1000, 1) if pop else None, "groups": groups}

    def rate_of(self, k: int) -> float | None:
        p = self.rated.get(k)
        return self.n(k) / p * 1000 if p else None

    def pct_below(self, k: int, keys) -> int | None:
        """Share of ``keys`` (rated) whose rate is lower than k's, 0 to 100."""
        mine = self.rate_of(k)
        rates = [self.rate_of(x) for x in keys if x in self.rated and x != k]
        if mine is None or not rates:
            return None
        return round(sum(1 for r in rates if r < mine) / len(rates) * 100)


def area_card(idx: dict, k11: int) -> dict | None:
    """Crime in one 2011 area against its neighbourhood, its surroundings, its
    settlement, the areas of its socio-economic cluster and the country, for
    the newest full year, plus the years before it."""
    full = sorted((y for y, v in idx["years"].items() if v["full"]), reverse=True)
    if not full:
        return None
    year = full[0]
    city = k11 // 10000
    if city not in idx["years"][year]["cities"]:
        return None  # the police file does not cover this settlement
    Y = _Year(idx, year)
    meta = idx.get("meta") or {}
    me = meta.get(k11) or {}
    a = Y.areas.get(k11) or {"n": 0, "groups": {}, "name": None}
    pop = idx["pop"].get(k11)

    sets: dict[str, list[int]] = {}
    sets["city"] = [k for k in Y.rated if k // 10000 == city]
    if me.get("hood"):
        sets["hood"] = [k for k, m in meta.items() if m.get("hood") == me["hood"]]
    if me.get("lat") is not None:
        sets["near"] = [k for k in Y.rated if k != k11 and meta.get(k, {}).get("lat") is not None
                        and _dist_m(me, meta[k]) <= NEAR_M]
    if me.get("eshkol"):
        sets["socio"] = [k for k in Y.rated if meta.get(k, {}).get("eshkol") == me["eshkol"]]
    sets["national"] = list(Y.rated)
    aggs = {name: Y.agg(keys) for name, keys in sets.items()}

    labels = {"hood": me.get("hood_name"), "near": f"{NEAR_M} m",
              "socio": me.get("eshkol"), "city": city, "national": None}
    compare = [{"level": "area", "rate": _rate(a["n"], pop), "cases": a["n"],
                "population": pop, "areas": 1}]
    for name in ("hood", "near", "city", "socio", "national"):
        g = aggs.get(name)
        if g and g["areas"] and not (name == "hood" and g["areas"] < 2):
            compare.append({"level": name, "label": labels[name], "rate": g["rate"],
                            "cases": g["cases"], "population": g["population"], "areas": g["areas"]})

    # offence groups: the area's rate against each comparison
    def grate(name, g):
        x = aggs.get(name)
        return round(x["groups"].get(g, 0) / x["population"] * 1000, 1) if x and x["population"] else None
    groups = [{"group": g, "n": n, "rate": _rate(n, pop),
               "hood_rate": grate("hood", g) if "hood" in aggs and aggs["hood"]["areas"] >= 2 else None,
               "city_rate": grate("city", g), "national_rate": grate("national", g)}
              for g, n in sorted(a["groups"].items(), key=lambda x: -x[1])]

    trend = []
    for y in sorted(full):
        if city not in idx["years"][y]["cities"]:
            continue
        T = _Year(idx, y)
        c = T.agg(sets["city"])
        h = T.agg(sets["hood"]) if "hood" in sets else None
        trend.append({"year": y, "cases": T.n(k11), "rate": _rate(T.n(k11), pop),
                      "city_rate": c["rate"],
                      "hood_rate": h["rate"] if h and h["areas"] >= 2 else None})

    prev = next((t["cases"] for t in trend if t["year"] == year - 1), None)
    hood_keys = [k for k in sets.get("hood", []) if k in Y.rated]
    hood_rank = None
    if k11 in Y.rated and len(hood_keys) >= 2:
        order = sorted(hood_keys, key=lambda k: -(Y.rate_of(k) or 0))
        hood_rank = {"pos": order.index(k11) + 1, "of": len(order)} if k11 in order else None
    c = Y.cities[city]
    city_agg = aggs["city"]
    city_rates = sorted(Y.rate_of(k) for k in sets["city"])
    return {
        "year": year,
        "division": "2011",
        "unit": "cases",
        "area": {"code": k11, "name": a.get("name"), "cases": a["n"],
                 "cases_prev_year": prev, "population_est": pop,
                 "rate_per_1000": _rate(a["n"], pop), "main_function": me.get("func"),
                 "eshkol": me.get("eshkol"), "hood": me.get("hood_name"), "groups": groups},
        "compare": compare,
        "trend": trend,
        "city": {"code": city, "rate_per_1000": city_agg["rate"],
                 "areas_rated": city_agg["areas"],
                 "median_area_rate": (round(city_rates[len(city_rates) // 2], 1) if city_rates else None),
                 "cases_total": c["n_all"], "cases_without_area": c["n_all"] - c["n_area"]},
        "rank_pct": Y.pct_below(k11, sets["city"]),
        "rank_national_pct": Y.pct_below(k11, sets["national"]),
        "hood_rank": hood_rank,
        "near_m": NEAR_M,
        "source": SOURCE,
    }
