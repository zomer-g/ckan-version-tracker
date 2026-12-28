"""The parcel card: the crime index, the sections built from an envelope, and
the route's wiring."""
import asyncio
import datetime
import json
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
os.environ.setdefault("JWT_SECRET_KEY", "test")

from app.api import parcel_card as pc  # noqa: E402
from app.services import crime_index as ci  # noqa: E402


def _year(spec, quarters=4):
    """[(k, y, name, grp, n)] -> totals and group rows as the two queries return them."""
    tot, grp = {}, []
    for k, y, name, g, n in spec:
        t = tot.setdefault((k, y), {"k": k, "y": y, "name": name, "quarters": quarters, "n": 0})
        t["n"] += n
        if k:
            grp.append({"k": k, "grp": g, "n": n})
    return {"tot": list(tot.values()), "grp": grp}


META = [
    {"k": "50000347", "lat": 32.080, "lon": 34.780, "eshkol": 9, "func": "מגורים", "hood_id": "h1", "hood_name": "צפון"},
    {"k": "50000522", "lat": 32.083, "lon": 34.781, "eshkol": 8, "func": "מסחר", "hood_id": "h1", "hood_name": "צפון"},
    {"k": "50000600", "lat": 32.050, "lon": 34.770, "eshkol": 9, "func": "מגורים", "hood_id": "h2", "hood_name": "דרום"},
    {"k": "50000700", "lat": 32.081, "lon": 34.781, "eshkol": 9, "func": "מגורים", "hood_id": "h1", "hood_name": "צפון"},
    {"k": "26000101", "lat": 29.55, "lon": 34.95, "eshkol": 9, "func": "מגורים", "hood_id": None, "hood_name": None},
    {"k": "50000800", "lat": 32.060, "lon": 34.775, "eshkol": 5, "func": "מגורים", "hood_id": "h2", "hood_name": "דרום"},
]


def _index():
    y25 = _year([
        ("50000347", "5000", "צפון", "רכוש", 60), ("50000347", "5000", "צפון", "גוף", 40),
        ("50000522", "5000", "מרכז", "רכוש", 300),
        ("50000600", "5000", "דרום", "רכוש", 50),
        ("50000700", "5000", "קטן", "רכוש", 9),
        (None, "5000", None, "רכוש", 100),
        ("26000101", "2600", "אילת", "רכוש", 20),
    ])
    y24 = _year([("50000347", "5000", "צפון", "רכוש", 80), ("50000522", "5000", "מרכז", "רכוש", 200)])
    pop = [{"k11": "50000347", "pop": 4000}, {"k11": "50000522", "pop": 3000},
           {"k11": "50000600", "pop": 5000}, {"k11": "50000700", "pop": 120},
           {"k11": "26000101", "pop": 2000}, {"k11": "50000800", "pop": 1000}]
    return ci.fold({2025: y25, 2024: y24}, pop, META)


def test_fold_counts_cities_with_and_without_area():
    idx = _index()
    y = idx["years"][2025]
    assert y["full"] and y["cities"][5000] == {"n_all": 559, "n_area": 459}
    assert y["areas"][50000347]["n"] == 100 and y["areas"][50000347]["groups"]["גוף"] == 40
    assert idx["pop"][50000522] == 3000 and idx["meta"][50000347]["hood"] == "h1"


def test_area_card_rates_rank_and_previous_year():
    c = ci.area_card(_index(), 50000347)
    assert c["year"] == 2025 and c["division"] == "2011" and c["unit"] == "cases"
    a = c["area"]
    assert a["cases"] == 100 and a["cases_prev_year"] == 80 and a["rate_per_1000"] == 25.0
    assert a["hood"] == "צפון" and a["eshkol"] == 9
    # the 120-resident area is left out; the quiet 50000800 counts as zero
    assert c["city"]["areas_rated"] == 4
    assert c["city"]["rate_per_1000"] == round(450 / 13000 * 1000, 1)
    assert c["rank_pct"] == 67  # above 600 (10) and 800 (0), below 522 (100)
    assert c["city"]["cases_without_area"] == 100
    body = {g["group"]: g for g in a["groups"]}
    assert body["רכוש"]["rate"] == 15.0 and body["רכוש"]["city_rate"] == round(410 / 13000 * 1000, 1)


def test_compare_levels():
    c = ci.area_card(_index(), 50000347)
    lv = {x["level"]: x for x in c["compare"]}
    assert lv["area"]["rate"] == 25.0
    assert lv["hood"]["areas"] == 2 and lv["hood"]["rate"] == round(400 / 7000 * 1000, 1)
    assert lv["near"]["areas"] == 1  # 522 is ~340 m away; 600 and 800 are over a kilometre
    assert lv["socio"]["label"] == 9 and lv["socio"]["areas"] == 3  # 347, 600, Eilat
    assert lv["national"]["areas"] == 5
    assert c["hood_rank"] == {"pos": 2, "of": 2}
    assert [t["year"] for t in c["trend"]] == [2024, 2025]
    assert c["trend"][0]["cases"] == 80 and c["trend"][0]["hood_rate"] == round(280 / 7000 * 1000, 1)


def test_area_card_tiny_area_has_no_rate_and_unknown_city_is_none():
    idx = _index()
    tiny = ci.area_card(idx, 50000700)
    assert tiny["area"]["rate_per_1000"] is None and tiny["rank_pct"] is None
    assert ci.area_card(idx, 99990001) is None  # settlement not in the police file
    quiet = ci.area_card(idx, 50000999)  # in a covered city, no cases at all
    assert quiet["area"]["cases"] == 0


def test_a_partial_year_is_not_shown():
    idx = ci.fold({2026: _year([("50000347", "5000", "צ", "רכוש", 5)], quarters=2)}, [], [])
    assert ci.area_card(idx, 50000347) is None


def test_sql_counts_cases_not_rows_and_reads_the_2011_polygons():
    assert 'count(DISTINCT "FictiveIDNumber")' in ci.totals_sql("t")
    assert 'count(DISTINCT "FictiveIDNumber")' in ci.groups_sql("t")
    assert "last_seen IS NULL" in ci.totals_sql("t")
    # The population CBS publishes on the 2011 division itself, by code.
    pop = ci.population_sql()
    assert "ST_" not in pop and "YISHUV_STAT11" in pop and "Pop_Total" in pop
    # 2021 and 2022 count too, but not while their tables hold swallowed rows.
    assert sorted(ci.CRIME_TABLES) == [2021, 2022, 2023, 2024, 2025]
    assert "chr(10)" in ci.whole_sql("t") and "last_seen IS NULL" in ci.whole_sql("t")
    meta = ci.meta_sql("postgis")
    assert ci.HOODS in meta and "eshkol_madad2021" in meta and "max(_first_seen)" in meta
    area = pc.area_median_sql("postgis")
    assert "YISHUV_STAT_2022" in area and "OFFSET 0" in area and "over_re_ppsqm" in area


def test_since_is_whole_years_back():
    assert pc._since(3, datetime.date(2026, 12, 5)) == 20231205
    assert pc._since(1, datetime.date(2028, 2, 29)) == 20270228


ENV = {
    "parcel_key": "6952-0-133",
    "identity": {"gush": 6952, "gush_suffix": 0, "helka": 133, "gp_key": "6952-133",
                 "settlement": {"code": 5000, "name": "תל אביב -יפו"},
                 "point": {"lat": 32.0795, "lon": 34.7805}, "streets": ["דיזנגוף"],
                 "addresses": [{"street": "דיזנגוף", "house": 1, "zip7": "6433201",
                                "lat": 1, "point_source": "x"}],
                 "zip7": ["6433201"], "zip5": []},
    "sources": {"parcels": {"fields": {"legal_area": 1585.0, "status": "מוסדר"}},
                "gazetteer": {"fields": {"floors_max": 6, "n_dwellings": 20,
                                         "building_year_min": 1960}}},
    "stat_area": {"code": 1341, "yishuv_stat": 50001341, "population": 3052,
                  "socio": {"eshkol": 9, "yishuv_stat": 50000347}},
    "match": {"confidence": "exact"},
    "geometry": '{"type":"Point","coordinates":[34.78,32.08]}',
}


def test_parcel_and_building_sections():
    p = pc.parcel_section(ENV, None)
    assert p["id"] == "6952-133" and p["legal_area"] == 1585.0
    assert p["addresses"] == [{"street": "דיזנגוף", "house": 1, "suffix": None,
                               "entrance": None, "zip7": "6433201"}]
    assert p["geometry"]["type"] == "Point"
    b = pc.building_section(ENV)
    assert b["floors_max"] == 6 and b["n_dwellings"] == 20
    assert pc.building_section({**ENV, "sources": {}}) is None


def test_card_survives_a_failing_section(monkeypatch):
    async def boom(env):
        raise RuntimeError("db down")

    async def area(env):
        return {"code": 1}
    monkeypatch.setattr(pc, "deals_section", boom)
    monkeypatch.setattr(pc, "area_section", area)
    card = asyncio.run(pc.build_card(ENV, 12.5, []))
    assert card["deals"] is None and card["unavailable"] == ["deals"]
    assert card["area"] == {"code": 1} and card["parcel"]["near_m"] == 12.5
    json.dumps(card, ensure_ascii=False)


def test_route_is_registered_on_the_app():
    from app.main import app
    paths = {getattr(r, "path", None) for r in app.routes}
    assert "/api/nadlan/card" in paths


def test_stale_crime_index_answers_at_once_and_refreshes_in_background(monkeypatch):
    builds = []

    async def fake_build():
        builds.append(1)
        await asyncio.sleep(0.05)
        ci._state.update(data={"v": len(builds)}, at=ci.time.monotonic())
        return ci._state["data"]

    monkeypatch.setattr(ci, "_build", fake_build)
    monkeypatch.setattr(ci, "_state", {"at": 0.0, "data": None})

    async def run():
        # no copy: the caller waits for the build
        assert await ci.index() == {"v": 1}
        # fresh copy: no build
        assert await ci.index() == {"v": 1} and len(builds) == 1
        # stale copy: answered at once, one background refresh even if asked twice
        ci._state["at"] = ci.time.monotonic() - ci.REFRESH_S - 1
        assert await ci.index() == {"v": 1}
        assert await ci.index() == {"v": 1}
        await ci._state["task"]
        assert len(builds) == 2 and await ci.index() == {"v": 2}

    asyncio.run(run())


def test_a_year_with_swallowed_rows_is_left_out(monkeypatch):
    seen = []

    async def fetch(sql):
        if "NOT EXISTS" in sql:
            return [{"ok": "5fe1a12f" not in sql}]
        if "to_regclass" in sql:
            return [{"ok": True}]
        seen.append(sql)
        return []

    monkeypatch.setattr(ci, "_fetch", fetch)
    monkeypatch.setattr(ci, "_state", {"at": 0.0, "data": None})
    monkeypatch.setattr(ci, "_lock", asyncio.Lock())
    out = asyncio.run(ci._build())
    assert sorted(out["years"]) == [2021, 2023, 2024, 2025]
    assert not any("5fe1a12f" in s for s in seen)


def test_warm_never_raises(monkeypatch):
    async def boom():
        raise RuntimeError("db down")

    monkeypatch.setattr(ci, "_build", boom)
    asyncio.run(ci.warm())


def test_boot_warms_the_crime_index():
    src = open(os.path.join(os.path.dirname(__file__), "..", "app", "main.py"), encoding="utf-8").read()
    # One of the staggered boot warm-ups (app/services/boot_warmup.py).
    assert '("crime index", _crime_index.warm)' in src
