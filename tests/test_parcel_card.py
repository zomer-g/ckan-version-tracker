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


def _rows(spec):
    """[(k, y, name, grp, n)] -> grouped rows as counts_sql returns them."""
    return [{"k": k, "y": y, "name": name, "grp": grp, "quarters": 4, "n": n}
            for k, y, name, grp, n in spec]


def _index():
    rows25 = _rows([
        ("50000347", "5000", "צפון", "רכוש", 60), ("50000347", "5000", "צפון", "גוף", 40),
        ("50000522", "5000", "מרכז", "רכוש", 300),
        ("50000600", "5000", "דרום", "רכוש", 50),
        ("50000700", "5000", "קטן", "רכוש", 9),
        (None, "5000", None, "רכוש", 100),
        ("26000101", "2600", "אילת", "רכוש", 20),
    ])
    rows24 = _rows([("50000347", "5000", "צפון", "רכוש", 80)])
    pop = [{"k11": "50000347", "pop": 4000}, {"k11": "50000522", "pop": 3000},
           {"k11": "50000600", "pop": 5000}, {"k11": "50000700", "pop": 120}]
    return ci.fold({2025: rows25, 2024: rows24}, pop)


def test_fold_counts_cities_with_and_without_area():
    idx = _index()
    y = idx["years"][2025]
    assert y["full"] and y["cities"][5000] == {"n_all": 559, "n_area": 459}
    assert y["areas"][50000347]["n"] == 100 and y["areas"][50000347]["groups"]["גוף"] == 40
    assert idx["pop"][50000522] == 3000


def test_area_card_rates_rank_and_previous_year():
    c = ci.area_card(_index(), 50000347)
    assert c["year"] == 2025 and c["division"] == "2011"
    a = c["area"]
    assert a["cases"] == 100 and a["cases_prev_year"] == 80 and a["rate_per_1000"] == 25.0
    # the 120-resident area is left out of rates and ranks
    assert c["city"]["areas_rated"] == 3
    assert c["city"]["rate_per_1000"] == round(450 / 12000 * 1000, 1)
    assert c["rank_pct"] == 33  # one of three areas (10/1000) is lower
    assert c["city"]["cases_without_area"] == 100
    body = {g["group"]: g for g in a["groups"]}
    assert body["רכוש"]["rate"] == 15.0 and body["רכוש"]["city_rate"] == round(410 / 12000 * 1000, 1)


def test_area_card_tiny_area_has_no_rate_and_unknown_city_is_none():
    idx = _index()
    tiny = ci.area_card(idx, 50000700)
    assert tiny["area"]["rate_per_1000"] is None and tiny["rank_pct"] is None
    assert ci.area_card(idx, 99990001) is None  # settlement not in the police file
    quiet = ci.area_card(idx, 50000999)  # in a covered city, no cases at all
    assert quiet["area"]["cases"] == 0


def test_a_partial_year_is_not_shown():
    idx = ci.fold({2026: [dict(r, quarters=2) for r in _rows([("50000347", "5000", "צ", "רכוש", 5)])]}, [])
    assert ci.area_card(idx, 50000347) is None


def test_sql_reads_current_rows_and_the_2011_polygons():
    assert "last_seen IS NULL" in ci.counts_sql("t")
    pop = ci.population_sql("postgis")
    assert "ST_PointOnSurface" in pop and "YISHUV_STAT11" in pop and "Pop_Total" in pop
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
    card = asyncio.run(pc.build_card(ENV, 12.5))
    assert card["deals"] is None and card["unavailable"] == ["deals"]
    assert card["area"] == {"code": 1} and card["parcel"]["near_m"] == 12.5
    json.dumps(card, ensure_ascii=False)


def test_route_is_registered_on_the_app():
    from app.main import app
    paths = {getattr(r, "path", None) for r in app.routes}
    assert "/api/nadlan/card" in paths
