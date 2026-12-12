"""The גוש/חלקה registers of נדל"ן לעם (app/services/nadlan_registers.py).

Column detection is the part that decides whether a register reaches a parcel
at all, so it is tested on column lists copied from the live catalog."""
import asyncio

from app.services import nadlan_layers
from app.services import nadlan_registers as nr


def _d(cols):
    return nr.detect_columns(cols)


def test_govil_collectors_gush_and_from_helka():
    # מאגר החלטות ועדת השגות על שומות רמ"י (gov.il collector)
    cols = ["Data.Title", "Data.OrderNumber", "Data.Meshiv", "Data.Mesig", "Data.Gush",
            "Data.FromHelka", "Data.City", "Data.AvTipus", "Data.EndDate",
            "attachment_filename", "attachment_url", "_row_hash", "_first_seen"]
    assert _d(cols) == {"gush": "Data.Gush", "helka": "Data.FromHelka",
                        "helka_to": None, "combined": None}


def test_supervisors_verdicts_block_and_plot():
    # פסקי דין — המפקחים על רישום מקרקעין
    cols = ["Data.FolderNum", "Data.Office", "Data.Supervisor", "Data.Block", "Data.Plot",
            "Data.Municipality", "Data.Street", "Data.House", "_row_hash"]
    assert _d(cols) == {"gush": "Data.Block", "helka": "Data.Plot",
                        "helka_to": None, "combined": None}


def test_hebrew_from_to_range():
    cols = ["מספר תיק", "גוש", "מחלקה", "עד חלקה", "רחוב", "row_hash"]
    assert _d(cols) == {"gush": "גוש", "helka": "מחלקה", "helka_to": "עד חלקה",
                        "combined": None}


def test_english_from_to_range():
    cols = ["gush", "fromhelka", "tohelka", "_row_hash"]
    assert _d(cols) == {"gush": "gush", "helka": "fromhelka", "helka_to": "tohelka",
                        "combined": None}


def test_prefers_the_number_over_names_suffixes_and_areas():
    cols = ["gush_num", "gush_suffi", "gush_name", "helka", "helka_area",
            "helka_txt", "sub_parcel", "parcel_id", "_row_hash"]
    assert _d(cols)["gush"] == "gush_num"
    assert _d(cols)["helka"] == "helka"


def test_gush_only_is_a_block_level_register():
    out = _d(["blocknumber", "subblocknumber", "statusdesc", "_row_hash"])
    assert out == {"gush": "blocknumber", "helka": None, "helka_to": None,
                   "combined": None}


def test_combined_column_when_there_is_no_separate_gush():
    out = _d(["תיק", "gush_helka", "row_hash"])
    assert out == {"gush": None, "helka": None, "helka_to": None, "combined": "gush_helka"}


def test_no_usable_gush():
    # forest blocks, plan lots and names are not cadastral numbers
    assert _d(["forest_gush_name", "lot_no", "taba_name", "_row_hash"]) is None
    assert _d(["אבו גוש", "_row_hash"]) is None


def test_link_sql_shapes():
    sql = nr.link_select_sql("idx", "t_12345678", {"gush": "Data.Gush", "helka": "Data.FromHelka",
                                                   "helka_to": None, "combined": None},
                             "_row_hash", False)
    assert '"Data.Gush"' in sql and "regexp_matches" in sql and "last_seen" not in sql
    rng = nr.link_select_sql("public", "append_x", {"gush": "גוש", "helka": "מחלקה",
                                                    "helka_to": "עד חלקה", "combined": None},
                             "row_hash", True)
    assert "generate_series" in rng and "l.last_seen IS NULL" in rng
    comb = nr.link_select_sql("public", "append_x", {"gush": None, "helka": None,
                                                     "helka_to": None, "combined": "gush_helka"},
                              "row_hash", True)
    assert "n.a[1]" in comb


def test_candidates_skip_covered_unflagged_and_non_dataset_tables():
    covered_ds = next(d for c in nadlan_layers.registry() for d in c["datasets"])
    recs = [
        {"dataset_id": "a" * 8 + "-0000-0000-0000-000000000000", "schema": "idx",
         "table": "x_aaaaaaaa", "title": "חדש", "field_flags": {"has_parcel": True},
         "columns": [{"name": "Data.Gush"}, {"name": "Data.Plot"}, {"name": "_row_hash"}]},
        {"dataset_id": covered_ds, "schema": "idx", "table": "y", "title": "כבר בקובייה",
         "field_flags": {"has_parcel": True}, "columns": [{"name": "gush"}]},
        {"dataset_id": "b" * 8 + "-0000-0000-0000-000000000000", "schema": "idx",
         "table": "z", "title": "בלי תגית", "field_flags": {"has_parcel": False},
         "columns": [{"name": "gush"}]},
        {"dataset_id": None, "schema": "public", "table": "over_re_parcels",
         "field_flags": {"has_parcel": True}, "columns": [{"name": "gush"}]},
        {"dataset_id": "c" * 8 + "-0000-0000-0000-000000000000", "schema": "public",
         "table": "over_re_thing", "field_flags": {"has_parcel": True},
         "columns": [{"name": "gush"}]},
    ]
    out = nr.candidates(recs)
    assert [c["title"] for c in out] == ["חדש"]
    assert out[0]["row_hash"] == "_row_hash" and out[0]["current_only"] is False
    for ds in nr.DEDICATED:
        assert ds in nr.covered_datasets()


def test_cube_ids_fit_the_api_pattern():
    import re
    cid = nr.cube_id("9628311a-ce45-4d24-8e1f-126f7c4da5e7")
    assert cid == "reg_9628311a" and re.fullmatch(r"^[a-z0-9_]+$", cid) and len(cid) <= 40


def test_register_cubes_join_the_catalog_and_dispatch(monkeypatch):
    rows = [{"dataset_id": "9628311a-ce45-4d24-8e1f-126f7c4da5e7",
             "tbl": "idx.tabu_search_verdict_2c31ede5_9628311a",
             "title": "פסקי דין - המפקחים על רישום מקרקעין", "row_hash_col": "_row_hash",
             "gush_col": "Data.Block", "helka_col": "Data.Plot", "helka_to_col": None,
             "combined_col": None, "links": 1772}]

    async def fake_linked():
        return rows

    monkeypatch.setattr(nr, "_linked_tables", fake_linked)

    async def go():
        c = await nadlan_layers.find_cube("reg_9628311a")
        assert c and c["register"] and c["grain"] == "gush_helka" and c["group"] == nr.GROUP
        assert await nadlan_layers.find_cube("reg_00000000") is None
        assert (await nadlan_layers.find_cube("taba_bounds"))["grain"] == "spatial"
    asyncio.run(go())


def test_combined_column_when_the_gush_column_has_no_helka_beside_it():
    # Jerusalem heritage layer: GUSH_NO and GUSHHELKA ("30044/12"), HELKA_SHOW is display text
    out = _d(["OBJECTID", "GUSH_NO", "LEGAL_AREA", "HELKA_SHOW", "GUSHHELKA", "row_hash"])
    assert out["combined"] == "GUSHHELKA" and out["gush"] is None


def test_whole_row_hash_when_the_table_has_none():
    sql = nr.link_select_sql("idx", "govmap_94_5c6fa8d2_c8e4c05e",
                             {"gush": "מספר גוש", "helka": "חלקות קרקעיות",
                              "helka_to": None, "combined": None}, None, False)
    assert "md5(l::text)" in sql


def test_zero_is_no_number():
    # Data.Plot = "0" is a block-level row, not parcel 0
    sql = nr.link_select_sql("idx", "t", {"gush": "Data.Block", "helka": "Data.Plot",
                                         "helka_to": None, "combined": None}, "_row_hash", False)
    assert "m[1]::int > 0" in sql
    assert ", 0)" in nr._int_sql("x")


def test_numbered_pairs_link_every_parcel_starting_with_the_first():
    # היתרי שריפת גזם: three numbered pairs per row
    cols = ["ישוב", "מס היתר", "גוש ראשון", "חלקה ראשונה", "גוש שני", "חלקה שניה",
            "גוש שלישי", "חלקה שלישית", "row_hash", "last_seen"]
    out = _d(cols)
    assert out["gush"] == "גוש ראשון" and out["helka"] == "חלקה ראשונה"
    assert out["pairs"] == [("גוש ראשון", "חלקה ראשונה"), ("גוש שני", "חלקה שניה"),
                            ("גוש שלישי", "חלקה שלישית")]
    sql = nr.link_select_sql("public", "append_x", out, "row_hash", True)
    assert sql.count("UNION") == 2 and '"גוש שלישי"' in sql


def test_combined_reads_gush_colon_helka_groups():
    sql = nr.link_select_sql("public", "append_x", {"gush": None, "helka": None,
                                                    "helka_to": None, "combined": "gush_helka"},
                             "row_hash", True)
    assert "[:/]" in sql and "regexp_split_to_table" in sql


def test_far_range_end_is_not_linked():
    sql = nr.link_select_sql("public", "append_x", {"gush": "גוש", "helka": "מחלקה",
                                                    "helka_to": "עד חלקה", "combined": None},
                             "row_hash", True)
    assert "UNION" not in sql and f"x.f + {nr.MAX_RANGE}" in sql and nr.MAX_RANGE == 200


def test_row_fetch_uses_the_hash_index(monkeypatch):
    import asyncio
    from app.services import nadlan_query

    async def fake_fetch(sql, *a):
        return [{"t": "uuid"}]
    monkeypatch.setattr(nadlan_query, "_fetch", fake_fetch)
    nr._hash_types.clear()
    w = asyncio.run(nr._fetch_where("public", "append_x", "row_hash", True))
    assert w == 'l."row_hash" = ANY($1::uuid[]) AND l.last_seen IS NULL'
    assert asyncio.run(nr._fetch_where("idx", "t", None, False)) == "md5(l::text) = ANY($1::text[])"


def test_transliterated_numbered_pairs():
    # the English copy of the burning permits
    out = _d(["gush_rishon", "chelka_rishona", "gush_sheni", "chelka_shnia",
              "gush_shlishi", "chelka_shlishit", "row_hash"])
    assert out["pairs"] == [("gush_rishon", "chelka_rishona"), ("gush_sheni", "chelka_shnia"),
                            ("gush_shlishi", "chelka_shlishit")]


def test_a_cell_with_several_links_opens_the_first():
    v = "https://a.gov.il/Documents/Tabu/x=; https://a.gov.il/Documents/TabuSrc/x="
    assert nadlan_layers._link_for("attachment_url", v) == "https://a.gov.il/Documents/Tabu/x="
    assert nadlan_layers._link_for("link", "https://a.gov.il/p?q=1") == "https://a.gov.il/p?q=1"
