"""The price map tiles: the query each level builds, and what a row becomes."""
import datetime
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
os.environ.setdefault("JWT_SECRET_KEY", "test")

from app.api import price_map as pm  # noqa: E402
from app.services import price_map_index as pmi  # noqa: E402


def test_periods_are_two_equal_spans_ending_today():
    assert pm.periods(3, datetime.date(2026, 11, 30)) == (20201130, 20231130, 20261130)
    assert pm.periods(1, datetime.date(2028, 2, 29)) == (20260228, 20270228, 20280229)


def test_each_level_reads_its_own_table_and_keys_deals_its_own_way():
    gush = pm.build_sql("gush", "postgis")
    assert "append_subgushallshape" in gush and "t.gush = pr.g" in gush
    assert "t.chelka" not in gush and "m.k = a.g" in gush  # one price per block number
    parcel = pm.build_sql("parcel", "postgis")
    assert "append_shape_ff3176b1" in parcel and "t.chelka = pr.h" in parcel
    for level in ("hood", "stat"):
        sql = pm.build_sql(level, "postgis")
        assert "over_re_parcels" in sql and "ST_Contains(a.geom, r.centroid)" in sql
    assert "_first_seen >= (SELECT max(_first_seen)" in pm.build_sql("hood", "postgis")


def test_every_level_dedupes_areas_and_fences_the_lateral():
    for level in pm.LEVELS:
        sql = pm.build_sql(level, "postgis")
        assert "DISTINCT ON (1)" in sql and "OFFSET 0" in sql
        assert f"public.{pmi.TABLE} t" in sql


def test_a_row_becomes_a_feature_with_change_only_on_enough_deals():
    geom = '{"type":"Polygon","coordinates":[[[34,32],[34.1,32],[34.1,32.1],[34,32]]]}'
    f = pm.feature({"id": "7", "name": "x", "n": 12, "med": 55000.4, "n0": 10, "med0": 50000, "geom": geom})
    assert f["id"] == "7" and f["properties"]["med"] == 55000 and f["properties"]["chg"] == 10.0
    thin = pm.feature({"id": "8", "name": "y", "n": 3, "med": 40000, "n0": 9, "med0": 30000, "geom": geom})
    assert "chg" not in thin["properties"]
    empty = pm.feature({"id": "9", "name": "z", "n": None, "med": None, "n0": None, "med0": None, "geom": geom})
    assert empty["properties"]["med"] is None and empty["properties"]["n"] == 0
    assert pm.feature({"id": "1", "geom": None}) is None


def test_the_working_table_keeps_home_kinds_and_sane_prices():
    sql = pmi.build_sql("public.deals", "20161130")
    assert "ORDER BY gush, chelka" in sql
    assert "'קוטג'' טורי'" in sql  # quotes inside a nature are escaped
    assert f"BETWEEN {pmi.MIN_PPSQM} AND {pmi.MAX_PPSQM}" in sql
    assert set(pmi.KIND_OF_NATURE.values()) == {1, 2, 3}
