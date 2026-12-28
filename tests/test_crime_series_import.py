"""Stage 2: reading the police's pivot exports, and the files built from them."""
import json
import os

import pytest

from app.services.crime import series, series_import as imp
from app.services.crime.model import COLUMNS

DATA = os.path.join(os.path.dirname(__file__), "..", "data", "crime")


def _src(kind, **kw):
    return imp.Source("rid", "pkg", kind, "t", **kw)


def _rows(*rows):
    return [[str(c) for c in r] for r in rows]


def test_totals_leave_the_data_and_a_place_keeps_its_own():
    got = imp.parse(_rows(["", ""], ["ישוב", "קבוצה", 2010, 2011],
                          ["עיר", "Total", 12, 9], ["עיר", "עבירות מין", 7, 9], ["עיר", "עבירות מרמה", 8, 0],
                          ["Total", "Total", 12, 9]), _src("years"))
    assert got["totals"]["2010"] == 12
    total = [r for r in got["rows"] if r["offence_group"] == "" and r["period_start"] == "2010-01-01"]
    assert [r["count"] for r in total] == [12]                # not 7 + 8
    assert all(set(r) == set(COLUMNS) for r in got["rows"])


def test_a_cell_that_is_not_a_count_stops_the_import():
    with pytest.raises(imp.BadSheet):
        imp.parse(_rows(["ישוב", "קבוצה", 2010], ["עיר", "Total", "***"]), _src("years"))


def test_a_regional_council_is_not_the_settlement_of_the_same_name():
    assert imp.place_of("מועצה אזורית מגידו", (586, 5513)) == ("authority", "5513")
    assert imp.place_of("מגידו", (586, 5513))[0] == "settlement"


def _report():
    with open(os.path.join(DATA, "report.json"), encoding="utf-8") as fh:
        return json.load(fh)


def test_national_totals_are_the_published_ones():
    r = _report()
    assert list(r["national"].values()) == [
        381915, 363742, 358770, 364649, 353615, 339804, 328681, 329265, 320713, 301142, 286975]
    assert r["overlap_2021_q1"]["total"] == series.OVERLAP["foi"] == 72321


def test_committed_parquet_matches_the_report():
    duckdb = pytest.importorskip("duckdb")
    r = _report()
    path = os.path.join(DATA, "{}.parquet").replace("\\", "/")
    names = duckdb.sql(f"SELECT * FROM '{path.format('cases_settlement')}' LIMIT 0").columns
    assert tuple(names) == COLUMNS
    by_year = duckdb.sql(f"""SELECT year(period_start), sum("count") FROM '{path.format('cases_settlement')}'
                             WHERE offence_group = '' GROUP BY 1""").fetchall()
    # Places add up to the published total, but for a few cases the source itself leaves out.
    assert all(abs(n - r["national"][str(y)]) <= 30 for y, n in by_year)
    n, end = duckdb.sql(f"""SELECT sum("count"), max(period_end)::VARCHAR
                            FROM '{path.format('burglary_home_settlement')}'""").fetchone()
    assert n == 176697 and end == imp.BURGLARY_CUT            # 2019 is not a whole year
