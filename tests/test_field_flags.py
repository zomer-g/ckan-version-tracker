"""Unit tests for the content field-flags classifier (app/services/field_flags).

Pure column-name classification — no DB. Guards the regexes against the
recurring Hebrew/English false-friends we audited on the live catalog.
"""
import asyncio

from app.services import field_flags as ff


def _has(flag_key, col):
    return ff._col_has([{"name": col}], ff.FLAG_PATTERNS[flag_key])


def test_locality_matches_real_columns():
    for col in ["שם_ישוב", "שם יישוב", "ישוב", "עיר", "שם עיר", "City", "cityName", "locality"]:
        assert _has("has_locality", col), col


def test_locality_rejects_false_friends():
    # capacity contains "city"; עירוני contains "עיר" but means "urban", not a place.
    for col in ["capacity", "שם אתר טבע עירוני", "מחיר", "שער"]:
        assert not _has("has_locality", col), col


def test_authority_matches_and_excludes():
    for col in ["רשות", "רשות מקומית", "שם מועצה", "authority", "municipal_"]:
        assert _has("has_authority", col), col
    # "עומד לרשותם" (at their disposal) / "ברשות" are not authority names.
    for col in ["אחוז משקי הבית שלא עומד לרשותם כלי", "תוכניות הקיימות ברשות"]:
        assert not _has("has_authority", col), col


def test_ministry_matches_and_excludes_officelineid():
    for col in ["משרד", "משרד אב", "govministryid", "Data.Office", "ministrycategorydesc"]:
        assert _has("has_ministry", col), col
    # OfficeLineId is a GTFS licensing id, not a government office.
    assert not _has("has_ministry", "OfficeLineId")


def test_date_matches_but_not_first_seen():
    for col in ["תאריך פרסום", "שנה", "votedatetime", "submitdate", "trip_year", "data_dt"]:
        assert _has("has_date", col), col
    # first_seen is the ingest timestamp, never counted as a source date.
    assert not _has("has_date", "first_seen")


def test_compute_for_columns_flags_by_any_table():
    cols = {
        "d1": [{"name": "שם_ישוב"}, {"name": "סהכ"}],
        "d2": [{"name": "מספר חברה"}, {"name": "תאריך התאגדות"}],
    }
    out = asyncio.run(ff.compute_for_columns(cols, ("has_locality", "has_date")))
    assert out["d1"] == {"has_locality": True, "has_date": False}
    assert out["d2"] == {"has_locality": False, "has_date": True}


def test_parcel_matches_the_cadastral_keys_that_make_a_join_possible():
    """גוש/חלקה is what lets a dataset be joined to the parcel map and, through
    it, to anything else carrying the same key — Jerusalem's licensing register,
    the block shapefiles, the real-estate transactions. Every spelling below is
    a real column name from the live catalog."""
    for col in ["גוש", "מספר גוש", "תת גוש", "מחלקה", "עד חלקה", "מספר חלקה",
                "gush", "gush_num", "gushnum", "GUSH_NUM", "gush_helka",
                "parcel", "parcel_id", "parcel_1",
                # Missed before: glued prefixes and the block/plot pair.
                "fromhelka", "Data.FromHelka", "Data.Gush", "piscalgush",
                "chelka", "sub_chelka", "chelka_rishona",
                "Data.Block", "Data.Plot", "block", "plot", "block_number",
                "blocknumber", "BlockNumber", "block_no", "block_id"]:
        assert _has("has_parcel", col), col


def test_parcel_rejects_plan_lots_and_block_lookalikes():
    """`lot` in the live catalog is a plan lot (מגרש), joined to a plan, not to
    the parcel map; and block/plot only count as whole words."""
    for col in ["lot", "lot_no", "lotnum", "Lot", "PlanLot", "lotteryid",
                "blockname", "SDE_SDE_diblocksreg_AREA", "blockstatusdesc",
                "plotting", "forest_gush_name"]:
        assert not _has("has_parcel", col), col


def test_parcel_rejects_place_names_and_forest_blocks():
    """The false friends are measured, not imagined: one CBS file carries three
    Hebrew place names containing גוש, and the KKL layer's blocks are forestry,
    not cadastre. Flagging either would send someone joining on a town name."""
    for col in ["אבו גוש", "ג'ש (גוש חלב)", "גוש עציון",
                "מספר גוש יער", "שם הגוש היערני",
                "מחלקת רכש", "המחלקה המשפטית"]:
        assert not _has("has_parcel", col), col


def test_geometry_matches_shapes_and_coordinates():
    for col in ["geom", "geometry_wkt", "the_geom", "lat", "lon", "lng",
                "latitude", "longitude", "נ.צ", "קואורדינטת X"]:
        assert _has("has_geometry", col), col


def test_geometry_rejects_words_that_merely_contain_the_letters():
    # "lat"/"lon" inside a longer word is not a coordinate.
    for col in ["plate_number", "מספר טלפון", "along_route", "translation",
                "latest", "מחיר"]:
        assert not _has("has_geometry", col), col


def test_the_two_spatial_flags_answer_different_questions():
    """has_geometry is "can I draw it"; has_parcel is "can I join it to
    something I can draw". Jerusalem's register is the case that matters: it
    holds no shape at all, and is reachable on the map only through its גוש."""
    jlm = [{"name": c} for c in ["מספר תיק", "גוש", "מחלקה", "רחוב"]]
    flags = asyncio.run(ff.compute_for_columns(
        {"jlm": jlm}, ("has_parcel", "has_geometry")))
    assert flags["jlm"] == {"has_parcel": True, "has_geometry": False}


# ── Transliterated Hebrew column names (measured on the live catalog) ────────

def test_locality_matches_transliterated_yishuv():
    for col in ["SHEM_YISHUV", "SEMEL_YESHUV", "ISV_SHEM_ISHUV", "yeshuvkod",
                "shemyishuv", "Data.TeurYshuv", "zurat_ishuv", "semel_ishuv_pnim"]:
        assert _has("has_locality", col), col


def test_locality_rejects_chishuv_calculation():
    for col in ["CHISHUV_MAS", "shitat_hishuv", "taarich_chishuv"]:
        assert not _has("has_locality", col), col


def test_authority_matches_transliterated_rashut():
    for col in ["SHEM_RASHUT", "Rashut_Mekomit", "RASHUTMEKO", "rashut_semel",
                "eshkol_rashut", "RashutMekomitAtarSvivati"]:
        assert _has("has_authority", col), col


def test_authority_rejects_bodies_that_are_not_local_authorities():
    for col in ["RashutPituach", "rashutnikuz", "codestatusharashut",
                "yachadmutzarashut", "yachadkayamrashut"]:
        assert not _has("has_authority", col), col


def test_address_matches_street_addresses():
    for col in ["Address", "KTOVET_MOSAD", "כתובת", "GeneralAddress", "adress",
                "full_addre", "IesAddress", "mailing_address_", "כתובת - רחוב",
                "כתובת האתר", "KtovetAtarSvivatiMenifa", "Data.Ktovet", "addr_he"]:
        assert _has("has_address", col), col


def test_address_rejects_internet_mail_and_file_addresses():
    for col in ["Internet_Address", "WebAddress", "email_address", "IP_Address",
                "url_address", "mail_addrs", "כתובת מייל", "כתובת באינטרנט",
                "כתובת  אתר האינטרנט", "כתובת דואר אלקטרוני", "כתובת הקובץ",
                "in_address_list", "n_addresses"]:
        assert not _has("has_address", col), col


def test_address_vetoed_in_a_documents_index():
    # שם הקובץ / סוג / גודל (בתים) / כתובת: here "כתובת" is the file's URL.
    doc_index = [{"name": n} for n in ["כותרת", "שם הקובץ", "סוג", "גודל (בתים)", "כתובת"]]
    assert not ff._col_has(doc_index, ff.FLAG_PATTERNS["has_address"])
    # The veto is the address flag's own: the same table may still carry others.
    assert not ff.FLAG_PATTERNS["has_date"].veto_columns


def test_shkifut_bechinuch_datasets_get_their_tags():
    """The Ministry of Education's שקיפות בחינוך source publishes raw columns."""
    out = asyncio.run(ff.compute_for_columns({
        "mosadot": [{"name": "SEMEL_MOSAD"}, {"name": "SHEM_RASHUT"}, {"name": "KTOVET_MOSAD"}],
        "site_list": [{"name": "Name"}, {"name": "Address"}],
    }, ("has_authority", "has_address", "has_locality")))
    assert out["mosadot"] == {"has_authority": True, "has_address": True, "has_locality": False}
    assert out["site_list"] == {"has_authority": False, "has_address": True, "has_locality": False}
