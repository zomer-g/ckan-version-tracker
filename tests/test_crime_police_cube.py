"""The police cube: cases by distinct id, by place, quarter and offence."""
import csv

import pytest

from app.services.crime import model, police, police_build

PROPERTY, BODY, ORDER = "עבירות כלפי הרכוש", "עבירות נגד גוף", "עבירות סדר ציבורי"
PERSON, SEX = "עבירות נגד אדם", "עבירות מין"
TYPES = {PROPERTY: (1, 11, "גניבה"), BODY: (2, 21, "תקיפה"), ORDER: (4, 41, "איומים"),
         PERSON: (3, 301, "רצח"), SEX: (5, 51, "מעשה מגונה")}


def row(case, group, *, year=2025, q=1, yeshuv=("5000", "תל אביב"), station="67100",
        area="00050000511", municipal=("", ""), typ=None):
    g, t, name = TYPES[group]
    return [case, str(year), f"Q{q}", yeshuv[0], yeshuv[1], "1", "מחוז", "2", "מרחב",
            station, "תחנה כלשהי", municipal[0], municipal[1], area, "אזור" if area else "",
            str(g), group, str(t), typ or name]


def write(path, rows):
    with open(path, "w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(police_build.COLUMNS)
        w.writerows(rows)
    return str(path)


@pytest.fixture
def built(tmp_path, monkeypatch):
    station = next(iter(police.station_areas()))
    y25 = [
        # One case, three offences, two of them in one group.
        row("a", PROPERTY, station=station), row("a", PROPERTY, station=station),
        row("a", BODY, station=station),
        row("b", PROPERTY, station=station, q=2),
        # Leading zeros and a decimal tail are one settlement.
        row("c", ORDER, yeshuv=("00005000", "תל אביב"), station=station),
        row("d", SEX, yeshuv=("5000.0", "תל אביב"), station=station),
        row("e", PERSON, station=station),
        # No settlement: a regional council only, and no area.
        row("f", PROPERTY, yeshuv=("", ""), area="", municipal=("7200", "מטה יהודה"), station="0"),
    ]
    y26 = [row("g", PROPERTY, year=2026, station=station, yeshuv=("5000", "תל אביב -יפו"),
               typ="גניבות")]
    out = str(tmp_path / "police")
    m = police_build.build({2025: {"path": write(tmp_path / "25.csv", y25), "source_id": "over:x"},
                            2026: {"path": write(tmp_path / "26.csv", y26)}}, out)
    monkeypatch.setattr(police, "_state", {"db": None, "manifest": None, "dir": None})
    police.load(out)
    return m


def counts(level, **kw):
    return {(r["area_code"], r["place_raw"], r["period_start"], r["offence_group"], r["offence_type"]):
            r["count"] for r in police.cube(level, **kw)}


def test_shape_is_the_contract(built):
    for level in police.LEVELS:
        rows = police.cube(level)
        assert rows and all(tuple(r) == model.COLUMNS for r in rows)
        assert {r["unit"] for r in rows} == {"case"} and {r["grain"] for r in rows} == {"quarter"}
        assert {r["area_level"] for r in rows} == {level} and level in model.AREA_LEVELS
    assert {r["area_vintage"] for r in police.cube("stat_area")} == {"2011"}
    assert police.cube("country", years=[2025])[0]["source_id"] == "over:x"


def test_a_case_is_counted_once_however_many_offences(built):
    total = counts("country", years=[2025], detail="total")
    assert sorted(total.values()) == [1, 5]
    by_group = counts("country", years=[2025], detail="group")
    assert by_group[("", "כל הארץ", "2025-01-01", PROPERTY, "")] == 2
    # a is in two groups: groups add up to more than the total.
    assert sum(by_group.values()) == 7


def test_settlement_code_is_normalised_and_named_by_the_newest_file(built):
    got = counts("settlement", detail="total")
    assert got[("5000", "תל אביב -יפו", "2025-01-01", "", "")] == 4
    assert got[("", "מטה יהודה", "2025-01-01", "", "")] == 1


def test_area_code_filter_and_periods(built):
    rows = police.cube("settlement", area_code="5000", detail="total")
    assert [(r["period_start"], r["period_end"], r["count"]) for r in rows] == [
        ("2025-01-01", "2025-03-31", 4), ("2025-04-01", "2025-06-30", 1),
        ("2026-01-01", "2026-03-31", 1)]


def test_stat_area_has_only_the_allowed_groups(built):
    groups = {r["offence_group"] for r in police.cube("stat_area")}
    assert groups == {"", PROPERTY, BODY, ORDER}
    # The total still counts every case that has an area.
    got = counts("stat_area", years=[2025], detail="total")
    assert got[("50000511", "אזור", "2025-01-01", "", "")] == 4


def test_no_figures_by_type_for_offences_against_a_person(built):
    assert (PERSON, "") in {(r["offence_group"], r["offence_type"]) for r in police.cube("country")}
    for level in police.LEVELS:
        assert "רצח" not in {r["offence_type"] for r in police.cube(level)}


def test_one_name_per_type_across_years(built):
    names = {r["offence_type"] for r in police.cube("country", detail="type")
             if r["offence_group"] == PROPERTY}
    assert names == {"גניבות"}


def test_station_is_its_area_name(built):
    name = next(iter(police.station_areas().values()))
    got = counts("station", years=[2025], detail="total")
    assert got[(name, "תחנה כלשהי", "2025-01-01", "", "")] == 4


def test_swallowed_rows_are_counted(tmp_path, monkeypatch):
    good = [row(f"c{i}", PROPERTY) for i in range(4)]
    lines = [",".join(r) for r in good]
    # An unclosed quote in the last column of c0 takes in c1 and c2.
    text = ",".join(police_build.COLUMNS) + "\n" + ",".join(good[0][:-1]) + ',"גניבה\n' \
        + lines[1] + "\n" + lines[2] + '"\n' + lines[3] + "\n"
    path = tmp_path / "21.csv"
    path.write_text(text, encoding="utf-8")
    m = police_build.build({2025: {"path": str(path)}}, str(tmp_path / "out"))
    assert (m["years"]["2025"]["rows"], m["years"]["2025"]["cases"]) == (4, 4)


def test_not_ready_and_bad_arguments(built, tmp_path):
    with pytest.raises(police.NotReady):
        police.load(str(tmp_path / "nothing"))
    with pytest.raises(ValueError):
        police.cube("district")
    with pytest.raises(ValueError):
        police.cube("country", detail="all")
