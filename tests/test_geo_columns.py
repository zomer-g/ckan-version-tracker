"""Geographic column types: statistical area, local authority, settlement and
authority codes (app/services/geo_columns.py + the profiler heuristic).

The worked example is the Israel Police crime tables
(append_crime_records_data_*): Yeshuv / YeshuvKod (settlement name + CBS code),
municipalName / municipalKod (regional council name + a police-internal
number), StatisticArea / StatisticAreaKod (stat-area name + code, settlement
* 10000 + area). Before this change StatisticArea was typed as a settlement,
municipalName was not typed at all by the heuristic, and no code column was
ever linked.
"""
from app.services import field_flags as ff
from app.services import geo_columns as g
from app.services import settlement_harvest as sh
from app.services import settlement_index as si
from app.services import table_profiler as p
from app.services.dataset_facets import CONTENT_FIELDS

# A slice of the real reference lists (over_settlements / over_authorities).
SETTLEMENT_CODES = {7, 10, 26, 28, 31, 70, 1161, 2600, 2710, 2730, 3000, 5000,
                    7300, 8800, 8900, 9000}
AUTHORITY_CODES = {26, 28, 31, 70, 3000, 5000, 5512, 5513, 5540, 5571}
AUTHORITY_NAMES = {si.norm(n) for n in (
    "ראש פינה", "אשדוד", "ירושלים", "תל אביב -יפו", "שדות דן", "מועצה אזורית שדות דן",
    "מטה יהודה", "מועצה אזורית מטה יהודה", "זבולון", "מועצה אזורית זבולון",
    "גולן", "מועצה אזורית גולן")}
GEO_REFS = {"settlement_codes": SETTLEMENT_CODES, "authority_codes": AUTHORITY_CODES,
            "authority_names": AUTHORITY_NAMES}
LOCALITY_NAMES = {p._norm_place(n) for n in (
    "תל אביב יפו", "ירושלים", "באר שבע", "חיפה", "רהט", "נצרת", "אשדוד", "ראש פינה")}


def _classify(col, *, numeric=False, top=(), samples=(), distinct_ratio=0.01):
    return p.classify_entity_heuristic(
        col, is_numeric=numeric, date_fmt=None, top_values=list(top),
        distinct_ratio=distinct_ratio, locality_names=LOCALITY_NAMES,
        sample_values=list(samples), geo_refs=GEO_REFS)["guess"]


# ── the crime-table column set ────────────────────────────────────────────────
def test_crime_table_columns_get_their_geographic_types():
    got = {
        "Yeshuv": _classify("Yeshuv", top=["תל אביב יפו", "ירושלים", "באר שבע", "חיפה", "רהט"]),
        "YeshuvKod": _classify("YeshuvKod", numeric=True,
                               samples=["5000", "3000", "9000", "1161", "7300", "5000"]),
        "municipalName": _classify("municipalName", top=[
            "מקום אחר", "ישוב פלסטיני", "מועצה אזורית מטה יהודה", "מועצה אזורית שדות דן",
            "מועצה אזורית זבולון"]),
        "StatisticArea": _classify("StatisticArea", top=[
            "אזורי תעשייה", "העיר העתיקה מרכז אזרחי", "אזור תעשייה"]),
        "StatisticAreaKod": _classify("StatisticAreaKod", numeric=True,
                                      samples=["50000721", "700122", "30000611", "90000012"]),
    }
    assert got == {
        "Yeshuv": "locality",
        "YeshuvKod": "settlement_code",
        "municipalName": "municipality",
        "StatisticArea": "stat_area",
        "StatisticAreaKod": "stat_area",
    }


def test_crime_table_internal_codes_stay_plain_numbers():
    # municipalKod is the police's own numbering (1..78), not the authority
    # code; the other *Kod columns are police districts / stations / offence
    # types. None of them may become a place code.
    police_muni = [str(i) for i in (1, 2, 3, 4, 6, 7, 8, 9, 12, 13, 14, 15, 16, 18, 19, 20,
                                     25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35)]
    for col, samples in [("municipalKod", police_muni),
                         ("PoliceStationKod", [str(i) for i in range(1, 60)]),
                         ("PoliceDistrictKod", ["1", "2", "3", "4", "5", "6", "7"]),
                         ("StatisticTypeKod", ["101", "102", "205", "310", "411"])]:
        guess = _classify(col, numeric=True, samples=samples)
        assert guess not in ("settlement_code", "authority_code", "stat_area"), (col, guess)


def test_statistic_type_and_group_are_not_stat_areas():
    for col in ("StatisticType", "StatisticGroup", "StatisticTypeKod", "status", "סטטיסטיקה",
                "קבוצה סטטיסטית"):
        assert not g.is_stat_area_name(col), col
    for col in ("StatisticArea", "StatisticAreaKod", "YISHUV_STAT11", "YISHUV_STAT_2022",
                "stat_2022", "stat_area", "tat_rova", "אזור סטטיסטי", 'סמל א"ס', "א״ס",
                'אג"ס'):
        assert g.is_stat_area_name(col), col


def test_stat_area_name_column_is_not_a_settlement_even_with_place_values():
    # A stat-area NAME column whose top values happen to be settlement names
    # must still become stat_area, not locality.
    assert _classify("StatisticArea", top=["ירושלים", "חיפה", "באר שבע"]) == "stat_area"


def test_stat_area_code_by_value_shape_without_a_name_hint():
    codes = [str(c * 10000 + a) for c in (5000, 3000, 9000, 7300, 8800) for a in (11, 12)]
    assert _classify("area", numeric=True, samples=codes) == "stat_area"
    # Too few distinct values to call it from the shape alone.
    assert _classify("area", numeric=True, samples=codes[:4]) != "stat_area"


# ── codes need a name hint AND a high match rate ──────────────────────────────
def test_id_column_with_small_ints_is_not_a_settlement_code():
    # 1..60: small settlement codes exist (7, 10, 26, 28, 31) but far below 80%.
    assert _classify("code", numeric=True, samples=[str(i) for i in range(1, 61)]) != "settlement_code"
    # Every value IS a settlement code, but the name gives no hint of a code.
    assert _classify("id", numeric=True, samples=["7", "10", "26", "28", "31"]) == "id"
    assert _classify("count", numeric=True, samples=["7", "10", "26", "28", "31"]) == "number"


def test_settlement_vs_authority_code():
    assert _classify("סמל_יישוב", numeric=True, samples=["5000", "3000", "70", "26"]) == "settlement_code"
    # Regional councils exist only in the authority list.
    assert _classify("סמל_רשות", numeric=True, samples=["5540", "5512", "5513", "5571"]) == "authority_code"
    # City codes are in both lists; the column name decides.
    assert _classify("semel_rashut", numeric=True, samples=["5000", "3000", "70", "26"]) == "authority_code"
    assert _classify("semel_yeshuv", numeric=True, samples=["5000", "3000", "70", "26"]) == "settlement_code"
    # Codes written as floats / with padding still count.
    assert _classify("YeshuvKod", numeric=True, samples=["5000.0", "03000", " 70 "]) == "settlement_code"


def test_codes_without_reference_lists_fall_back_to_the_old_rules():
    r = p.classify_entity_heuristic("YeshuvKod", is_numeric=True, date_fmt=None, top_values=[],
                                    distinct_ratio=0.01, locality_names=None,
                                    sample_values=["5000", "3000"], geo_refs=None)
    assert r["guess"] == "number"


# ── authority names ───────────────────────────────────────────────────────────
def test_authority_names_detected_from_values():
    assert _classify("שם", top=["מועצה אזורית מטה יהודה", "מועצה אזורית שדות דן", "זבולון"]) == "municipality"


def test_city_names_stay_a_locality_unless_the_column_is_an_authority():
    cities = ["ירושלים", "אשדוד", "ראש פינה"]
    assert _classify("עיר", top=cities) == "locality"
    assert _classify("שם רשות", top=cities) == "municipality"


def test_authority_name_regex_extended():
    for col in ("municipalName", "שם_רשות", "מועצה", "rashut_name", "SHEM_RASHUT"):
        assert g.is_authority_name(col), col
    for col in ("לרשות הציבור", "RashutPituach"):
        assert not g.is_authority_name(col), col
    # Name-only fallback, no values: an authority-named column is municipality.
    assert _classify("municipalName") == "municipality"
    assert _classify("שם יישוב") == "locality"


# ── filler values ─────────────────────────────────────────────────────────────
def test_filler_values_are_left_out_of_the_denominator():
    vals = ["מקום אחר", "ישוב פלסטיני", "לא ידוע", "", "מועצה אזורית שדות דן"]
    rate, hits, den = g.name_match_rate(vals, AUTHORITY_NAMES, si.norm)
    assert (rate, hits, den) == (1.0, 1, 1)
    # Mostly filler, the rest authorities: still an authority column.
    assert _classify("municipalName", top=vals) == "municipality"
    # Only filler: no evidence either way.
    assert g.name_match_rate(["מקום אחר", "לא ידוע"], AUTHORITY_NAMES, si.norm) == (0.0, 0, 0)


# ── consumers ─────────────────────────────────────────────────────────────────
def test_effective_entity_lets_strong_guesses_override_the_llm():
    assert g.effective_entity("stat_area", "locality") == "stat_area"
    assert g.effective_entity("settlement_code", "code") == "settlement_code"
    assert g.effective_entity("locality", "municipality") == "municipality"
    assert g.effective_entity("text", None) == "text"


def test_harvest_skips_stat_area_columns():
    assert not sh.is_locality_column("StatisticArea", "text", "locality")
    assert not sh.is_locality_column("StatisticArea", "stat_area", "locality")
    assert not sh.is_locality_column("x", "locality", "stat_area")
    assert sh.is_locality_column("Yeshuv", "locality", "locality")
    assert sh.is_locality_column("municipalName", "text", "municipality")
    assert not sh.is_locality_column("YeshuvKod", "settlement_code", "locality")


def test_stat_area_flag():
    flag = ff.FLAG_PATTERNS["has_stat_area"]
    crime = [{"name": c} for c in ("Yeshuv", "YeshuvKod", "StatisticArea", "StatisticAreaKod",
                                   "StatisticType")]
    assert ff._col_has(crime, flag)
    assert ff._col_has([{"name": "YISHUV_STAT11"}], flag)
    assert not ff._col_has([{"name": c} for c in ("StatisticType", "StatisticGroup", "status")], flag)
    assert "has_stat_area" in ff.ALL_FIELDS
    assert CONTENT_FIELDS["stat_area"][0] == "has_stat_area"


def test_stat_area_sql_function_shape():
    sql = si.STAT_AREA_FUNCTION_SQL
    assert "over_stat_area_code(q text)" in sql and "RETURNS bigint" in sql
    # Validates against the settlement PK, not by scanning a layer per call.
    assert "public.over_settlements" in sql and "append_cbs" not in sql
    assert r"'\.0+$'" in sql


def test_geo_candidate_selection():
    assert p.is_geo_candidate({"sql_profile": {"columns": {"StatisticAreaKod": {}}}})
    assert p.is_geo_candidate({"sql_profile": {"columns": {"x": {"entity_guess": {"guess": "locality"}}}},
                               "llm_enrichment": None})
    assert not p.is_geo_candidate({"sql_profile": {"columns": {"price": {"entity_guess": {"guess": "amount"}}}}})
