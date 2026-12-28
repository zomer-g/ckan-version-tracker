"""Stage 3 of the crime project: the import of the replies, and what is served."""
import csv
import io

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.crime.outcomes import router
from app.services.crime import model, outcomes
from app.services.crime import outcomes_import as imp


@pytest.fixture(scope="module")
def client():
    app = FastAPI()
    app.include_router(router, prefix="/api/crime")
    return TestClient(app)


def one(sql, *params):
    return outcomes._query(sql, list(params))[0][0]


# ── the readers, on small sheets in the layout of the replies ─────────────────
def test_partial_year_ends_where_the_reply_ends():
    assert imp.period(2020, 3, "2020-07-26") == ("2020-07-01", "2020-07-26", "quarter")
    assert imp.period(2020, 2, "2020-07-26") == ("2020-04-01", "2020-06-30", "quarter")
    assert imp.period(2019, None, "2020-07-26") == ("2019-01-01", "2019-12-31", "year")


def test_hidden_and_empty_cells():
    assert imp.number("$") is None
    assert imp.number("-") == imp.number(None) == 0
    assert imp.number(12.0) == 12


def test_measure_takes_the_longest_name():
    assert imp.measure_of("תיקים עם כתב אישום – סה\"כ", imp.DRUG_MEASURES) == "with_indictment"
    with pytest.raises(imp.CheckFailed):
        imp.measure_of("משהו חדש", imp.DRUG_MEASURES)


def test_arrests_totals_are_checked_and_not_written():
    head = ["שנה", "רבעון", "מעצרים–סה\"כ-לפי תאריך מעצר"]
    rows = [["סה\"כ", None, 30], [2013, "Total", 30], [2013, 2, 20], [2013, 1, 10]]
    out = imp.read_arrests_2013([head, *rows], imp.Checks())
    assert sorted(r[11] for r in out) == [10, 20]
    rows[1][2] = 31
    with pytest.raises(imp.CheckFailed):
        imp.read_arrests_2013([head, *rows], imp.Checks())


def test_indictments_count_cases_once_and_drop_case_numbers():
    g = [["שנת כתב אישום", "מחוזי", "מספר פלא", "מספר תיק", "עבירה", "תיקים"],
         ["Total", None, None, None, None, 2],
         [2021, "Total", None, None, None, 2],
         [2021, "יחידה א", "Total", None, None, 2],
         [2021, "יחידה א", "CASE-1", "Total", None, 1],
         [2021, "יחידה א", "CASE-1", "COURT-1", "Total", 1],
         [2021, "יחידה א", "CASE-1", "COURT-1", "10 - א", 1],
         [2021, "יחידה א", "CASE-1", "COURT-1", "20 - ב", 1],
         [2021, "יחידה א", "CASE-2", "COURT-2", "10 - א", 1],
         [None] * 6, ["סוג תאריך", None, "x", None, None, None]]
    out = imp.read_indictments(g, imp.Checks())
    got = {(r[4], r[3]): r[11] for r in out}
    assert got[("country", "")] == 2 and got[("country", "10 - א")] == 2 and got[("country", "20 - ב")] == 1
    assert not any("CASE" in str(v) or "COURT" in str(v) for r in out for v in r)


def test_names_resolve_like_the_site_and_doubt_stays_empty():
    auth = imp.Authorities()
    assert auth.code("תל אביב יפו") == auth.code("תל אביב -יפו") == "5000"
    assert auth.code("ביענה") == "483"
    assert auth.code("באקה-ג'ת") == ""
    assert auth.code("מועצה אזורית מטה בנימין") != ""


# ── the committed file ────────────────────────────────────────────────────────
def test_file_has_the_shared_columns_and_known_values():
    cols = [r[0] for r in outcomes._query("DESCRIBE o", [])]
    assert tuple(cols) == model.COLUMNS
    units = {r[0] for r in outcomes._query("SELECT DISTINCT unit FROM o", [])}
    levels = {r[0] for r in outcomes._query("SELECT DISTINCT area_level FROM o", [])}
    assert units <= set(model.UNITS) and levels <= set(model.AREA_LEVELS)
    assert one("SELECT count(*) FROM o WHERE masked <> (count IS NULL)") == 0


@pytest.mark.parametrize("total,where", [
    (426305, "series = 'arrests.total' AND period_start >= '2013-01-01'"),
    (53910 + 59167, "series = 'arrests.total' AND period_start < '2013-01-01'"),
    (76246, "series = 'arrests_offence.total' AND offence_group = ''"),
    (2037050, "series = 'closure.opened'"),
    (412447, "series = 'exposure.opened' AND offence_group = ''"),
    (158853, "series = 'indictments.cases' AND area_level = 'country' AND offence_type = ''"),
    (158853, "series = 'indictments.cases' AND area_level = 'district' AND offence_type = ''"),
    (82177, "series = 'drugs_offence.opened' AND grain = 'year' AND area_level = 'country'"),
    (82177, "series = 'drugs_offence.opened' AND grain = 'year' AND area_level = 'authority' AND offence_type <> ''"),
    (87955 + 6018, "series = 'drugs_home.suspects' AND grain = 'year' AND offence_type = ''"),
    (1688127, "series = 'calls.events' AND grain = 'year' AND area_level = 'country'"),
])
def test_published_totals(total, where):
    assert one(f"SELECT sum(count) FROM o WHERE {where}") == total


def test_no_religion_origin_or_case_number():
    text = outcomes._query("SELECT DISTINCT offence_group FROM o UNION SELECT DISTINCT offence_type FROM o "
                           "UNION SELECT DISTINCT place_raw FROM o", [])
    bad = ("יהודי", "פלסטיני", "דת", "מוצא")
    assert not [t for (t,) in text if t in bad]
    assert one("SELECT count(*) FROM o WHERE regexp_matches(place_raw || offence_type, '[0-9]{5,}/[0-9]{2}')") == 0


def test_every_topic_has_its_series_and_every_series_a_topic():
    have = {r[0] for r in outcomes._query("SELECT DISTINCT series FROM o", [])}
    told = {f"{k}.{m}" for k, t in outcomes.TOPICS.items() for m in t["measures"]}
    assert have == told


# ── what is served ────────────────────────────────────────────────────────────
def walk(x):
    if isinstance(x, dict):
        yield x
        x = list(x.values())
    if isinstance(x, list):
        for v in x:
            yield from walk(v)


def test_small_counts_never_leave(client):
    small = one("SELECT place_raw FROM o WHERE series = 'drugs_home.opened' AND grain = 'year' "
                "AND offence_type = '' AND count BETWEEN 1 AND 4 ORDER BY 1 LIMIT 1")
    for q in ({"topic": "drugs_home", "measure": "opened", "place": small},
              {"topic": "indictments", "measure": "cases"},
              {"topic": "calls", "measure": "events", "place": "1054", "grain": "quarter"}):
        r = client.get("/api/crime/outcomes/series", params=q)
        assert r.status_code == 200, r.text
        cells = [d for d in walk(r.json()) if "small" in d]
        assert cells and not [c for c in cells if c["count"] in (1, 2, 3, 4)]
    assert any(c["small"] for c in cells)


def test_download_is_masked_too(client):
    r = client.get("/api/crime/outcomes/download.csv", params={"topic": "indictments"})
    rows = list(csv.DictReader(io.StringIO(r.content.decode("utf-8-sig"))))
    assert len(rows) == one("SELECT count(*) FROM o WHERE series LIKE 'indictments.%'")
    assert not [x for x in rows if x["count"] in ("1", "2", "3", "4")]
    assert any(x["count_label"] == "פחות מ-5" for x in rows)
    assert all((x["masked"] == "True") == (x["count"] == "") for x in rows)


def test_arrest_years_are_the_quarters_and_2020_is_partial(client):
    d = client.get("/api/crime/outcomes/series", params={"topic": "arrests", "measure": "total"}).json()
    by = {p["period"]: p for p in d["points"]}
    assert by["2017"]["count"] == 59413 and by["2020"]["count"] == 26198
    assert by["2020"]["partial"] and not by["2019"]["partial"]


def test_a_measure_missing_from_a_year_is_not_zero(client):
    d = client.get("/api/crime/outcomes/series", params={"topic": "arrests", "measure": "total"}).json()
    row = next(r for r in d["table"]["rows"] if r["key"] == "up_to_24h")
    assert row["cells"][0]["count"] == 19058 and row["cells"][-1] is None


@pytest.mark.parametrize("q", [
    {"topic": "murder", "measure": "x"},
    {"topic": "arrests", "measure": "x"},
    {"topic": "closure", "measure": "opened", "grain": "quarter"},
    {"topic": "closure", "measure": "opened", "place": "5000"},
    {"topic": "drugs_home", "measure": "opened"},
    {"topic": "calls", "measure": "events", "place": "' OR 1=1 --"},
])
def test_bad_requests_say_so(client, q):
    r = client.get("/api/crime/outcomes/series", params=q)
    assert r.status_code == 400 and r.json()["detail"]


def test_no_murder_topic(client):
    assert "רצח" not in " ".join(t["title"] for t in client.get("/api/crime/outcomes/topics").json()["topics"])
