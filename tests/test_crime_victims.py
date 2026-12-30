"""The survey and severe-violence tabs: the figures, their reliability marks and the API."""
import os

import pytest

os.environ.setdefault("JWT_SECRET_KEY", "test")

from fastapi.testclient import TestClient  # noqa: E402

from app.services.crime import police, severe, victims  # noqa: E402
from app.services.crime import victims_import as imp  # noqa: E402

FIG = {r[:5]: r[5:] for r in victims.rows()}


@pytest.fixture(scope="module")
def client():
    from app.main import app
    return TestClient(app)


@pytest.mark.parametrize("value,fmt,want", [
    (3.51, "0.00", (3.51, "ok")),
    (1.5, "\\(0.0\\)", (1.5, "low")),      # the brackets are only in the number format
    ("(18.9)", "General", (18.9, "low")),
    ("1,234.5", "General", (1234.5, "ok")),
    ("..", "General", (None, "hidden")),
    (None, "General", (None, "hidden")),
    ("-", "General", (None, "none")),
])
def test_read_cell(value, fmt, want):
    assert imp.read_cell(value, fmt) == want


def test_read_cell_refuses_text():
    with pytest.raises(imp.CheckFailed):
        imp.read_cell("אלפים")


def test_figures_are_the_published_ones():
    assert FIG[(2025, "8.2", "cyber", "all", "percent")] == (8.19, "ok")
    assert FIG[(2025, "8.2", "car_theft", "all", "percent")] == (1.5, "low")
    assert FIG[(2025, "8.2", "cyber", "all", "reported_thousands")][1] == "low"
    assert FIG[(2025, "8.2", "harassment", "all", "reported_percent")] == (None, "hidden")
    assert FIG[(2025, "1.1", "any", "all", "percent")] == (14.96, "ok")
    assert FIG[(2023, "1.1", "any", "all", "percent")][0] == pytest.approx(17.5, abs=0.05)


def test_rows_are_whole():
    assert len(FIG) == len(victims.rows())
    for (year, _t, offence, _g, measure), (value, quality) in FIG.items():
        assert quality in imp.QUALITY and (value is None) == (quality in ("hidden", "none"))
        assert offence in victims.OFFENCES or offence == "safe_dark"
        assert measure in victims.MEASURES and year in victims.EDITIONS
    for year in range(2014, 2026):
        for offence in imp.PERSON[1:] + imp.HOUSEHOLD:
            assert (year, "8.2", offence, "all", "percent") in FIG
        assert (year, "1.1", "any", "all", "percent") in FIG


def test_no_publication_contradicts_another():
    imp.check(list(victims.rows()))


def test_aligned_cases():
    assert sum(victims.WEIGHTS.values()) == 4          # twelve months
    flat = {(y, q): 100 for y in (2021, 2022, 2023) for q in (1, 2, 3, 4)}
    assert victims._aligned(2023, flat) == 400
    assert victims._aligned(2022, flat) is None        # needs the last quarter of 2020
    assert victims._aligned(2024, flat) is None


def test_beside_police(monkeypatch):
    asked = []

    def fetch(sql, params=()):
        asked.append(tuple(params))
        return [{"year": y, "quarter": q, "n": 10} for y in range(2021, 2026) for q in (1, 2, 3, 4)]
    monkeypatch.setattr(police, "fetch", fetch)
    out = victims.beside_police()["rows"]
    assert {r["year"] for r in out} == {2023, 2024, 2025}
    assert {r["offence"] for r in out} == {"car_theft", "car_parts", "dwelling_theft"}
    assert (712, 723) in asked and all(r["cases"] == 40 for r in out)
    row = next(r for r in out if r["year"] == 2025 and r["offence"] == "dwelling_theft")
    assert (row["hurt"], row["reported"], row["reported_quality"]) == (105410, 19700, "low")


def test_severe_sums():
    got = {(r["series"], r["year"], r["group"], r["weapon"]): r["value"] for r in severe.rows()}
    assert len(got) == len(severe.rows())
    for year in range(2015, 2026):
        assert sum(got[("hospital", year, g, "all")] for g in ("arabs", "jews", "other")) == got[("hospital", year, "all", "all")]
    for year in (2015, 2024, 2025):
        for g in ("all", "arabs", "jews"):
            assert sum(got[("hospital", year, g, w)] for w in ("gun", "knife", "other")) == got[("hospital", year, g, "all")]
    for year in (2023, 2024, 2025):
        assert sum(got[("homicide_victims", year, g, "all")] for g in ("arabs", "jews", "other")) \
            == got[("homicide_victims", year, "all", "all")]
    assert {r["year"] for r in severe.rows() if r["partial"]} == {2025}


def test_severe_rates():
    got = {(r["series"], r["year"], r["group"], r["weapon"]): r["rate"] for r in severe.rows()}
    near = lambda *k: round(got[k], 2)  # noqa: E731
    assert (near("hospital", 2015, "arabs", "all"), near("hospital", 2015, "jews", "all")) == (38.82, 11.61)
    assert (near("hospital", 2024, "arabs", "all"), near("hospital", 2024, "jews", "all")) == (59.73, 8.24)
    assert near("homicide_victims", 2025, "all", "all") == 3.12
    # Not rounded before the page rounds it: 0.648 is 0.6, and 0.65 would print as 0.7.
    assert f'{got[("homicide_victims", 2025, "jews", "all")]:.1f}' == "0.6"
    for (series, year, group, _), rate in got.items():
        assert (rate is None) == (series == "homicide_events" or group == "other"), (series, year, group)
    for year in range(2015, 2026):
        people = severe.residents()
        assert people[(year, "arabs")] + people[(year, "jews")] < people[(year, "all")]


def test_api(client):
    body = client.get("/api/crime/victims").json()
    assert len(body["rows"]) == len(victims.rows()) and body["notes"] and len(body["sources"]) == 13
    assert client.get("/api/crime/severe").json()["rows"]
    for name in ("victims", "severe"):
        r = client.get(f"/api/crime/{name}/download.csv")
        assert r.status_code == 200 and r.text.startswith("\ufeff") and "filename*=UTF-8''" in r.headers["content-disposition"]
    assert "נמוכה" in client.get("/api/crime/victims/download.csv").text


def test_beside_police_waits_for_the_cases(client, monkeypatch):
    monkeypatch.setattr(police, "is_ready", lambda: False)
    assert client.get("/api/crime/victims/police").status_code == 503
