"""The גוש/חלקה registers of נדל"ן לעם (app/services/nadlan_registers.py).

Column detection is the part that decides whether a register reaches a parcel
at all, so it is tested on column lists copied from the live catalog."""
import asyncio
import time

import asyncpg

import pytest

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

    async def fake_linked(**_):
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


def test_an_eight_digit_gush_is_read_whole():
    # סוג בעלות writes 8-digit גושי שומה (10031015). Cut to 7 digits it became
    # 1003101; inside "10031015:5" the group pattern skipped a digit and read
    # גוש 31015, a real-looking block. Checked on Postgres: whole, it is
    # 10031015 and matches no parcel.
    assert nr.MAX_DIGITS == 9
    assert "[0-9]{1,9}" in nr._int_sql("x") and "{1,7}" not in nr._int_sql("x")
    comb = nr.link_select_sql("public", "append_x", {"gush": None, "helka": None,
                                                     "helka_to": None, "combined": "gh"},
                              "row_hash", True)
    assert "([0-9]{1,9})\\s*[:/]" in comb and "{1,7}" not in comb
    plain = nr.link_select_sql("public", "append_x", {"gush": "גוש", "helka": "חלקה",
                                                      "helka_to": None, "combined": None},
                               "row_hash", True)
    assert "{1,7}" not in plain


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


def _cand(cols, geom):
    return {"dataset_id": "d", "schema": "idx", "table": "t", "title": "x",
            "cols": nr.detect_columns(cols), "has_geometry": geom}


def test_block_maps_are_not_linked_but_block_registers_are():
    # גושים shape: a block number and a geometry → a map of blocks
    assert nr.planned_status(_cand(["GUSH_NUM", "GUSH_SUFFI", "geom"], True)) == "block_layer"
    # הודעת עדכון קדסטר: a block number, no geometry → a register about blocks
    assert nr.planned_status(_cand(["גוש", "תת גוש", "row_hash"], False)) is None
    # a parcel layer with geometry is still linked
    assert nr.planned_status(_cand(["gush", "helka", "geom"], True)) is None
    assert nr.planned_status(_cand(["name"], False)) == "no_columns"


def test_after_boot_rebuilds_new_failed_and_redetected_tables():
    c = _cand(["gush_rishon", "chelka_rishona", "gush_sheni", "chelka_shnia"], False)
    key = ("d", "idx.t")
    row = {"status": "ok", "gush_col": "gush_rishon", "helka_col": "chelka_rishona",
           "helka_to_col": None, "combined_col": None, "row_hash_col": None,
           "date_col": None, "parcels": 12}
    assert nr.needs_build(c, {}) is True                                   # new
    assert nr.needs_build(c, {key: row}) is False                          # unchanged
    assert nr.needs_build(c, {key: {**row, "parcels": None}}) is True      # no summary yet
    dated = {**c, "date_col": "Data.Date"}
    assert nr.needs_build(dated, {key: row}) is True                       # a date column found
    assert nr.needs_build(dated, {key: {**row, "date_col": "Data.Date"}}) is False
    assert nr.needs_build(c, {key: {**row, "status": "failed"}}) is True   # failed
    assert nr.needs_build(c, {key: {**row, "gush_col": "gush_sheni",
                                    "helka_col": "chelka_shnia"}}) is True  # redetected
    blk = _cand(["GUSH_NUM", "geom"], True)
    assert nr.needs_build(blk, {key: {**row, "gush_col": "GUSH_NUM", "helka_col": None}}) is True
    assert nr.needs_build(blk, {key: {**row, "status": "block_layer"}}) is False


def test_parcel_registers_splits_counts_and_keeps_only_hits(monkeypatch):
    import asyncio
    import datetime as dt
    from app.services import nadlan_query
    t = {"dataset_id": "9628311a-ce45-4d24-8e1f-126f7c4da5e7",
         "tbl": "idx.tabu_search_verdict_2c31ede5_9628311a", "title": "פסקי דין",
         "row_hash_col": "_row_hash", "gush_col": "Data.Block", "helka_col": "Data.Plot",
         "helka_to_col": None, "combined_col": None, "links": 783,
         "built_at": dt.datetime(2026, 12, 13, 2, 53, tzinfo=dt.timezone.utc)}
    # a block register with a map: rows that name the gush, and a חלקה column
    t2 = {**t, "dataset_id": "aa29e909-0000-0000-0000-000000000000",
          "tbl": "idx.green_buildings_aa29e909", "title": "מבנים ירוקים",
          "gush_col": "gush", "helka_col": "helka", "has_geometry": True}
    # a map of blocks (גושים shape): a גוש, a geometry, no חלקה
    t3 = {**t, "dataset_id": "bb29e909-0000-0000-0000-000000000000",
          "tbl": "public.append_subgushallshape_bb29e909", "title": "גושים shape",
          "gush_col": "GUSH_NUM", "helka_col": None, "has_geometry": True}

    async def linked(**_):
        return [t, t2, t3]

    async def fetch(sql, *a):
        assert "FILTER (WHERE helka IS NOT NULL)" in sql
        return [{"dataset_id": t2["dataset_id"], "n": 2, "np": 0},
                {"dataset_id": t3["dataset_id"], "n": 1, "np": 0},
                {"dataset_id": t["dataset_id"], "n": 1, "np": 1}]

    async def no_shared_gate(*a):
        raise AssertionError("/registers never reads through nadlan's shared gate")

    monkeypatch.setattr(nr, "_linked_tables", linked)
    monkeypatch.setattr(nr, "_fetch", fetch)
    monkeypatch.setattr(nadlan_query, "_fetch", no_shared_gate)
    out = asyncio.run(nr.parcel_registers(6638, 372))
    assert [x["id"] for x in out] == ["reg_9628311a", "reg_aa29e909"]   # no block map
    a, b = out
    assert (a["hits"], a["hits_parcel"], a["hits_gush"], a["has_geometry"]) == (1, 1, 0, False)
    assert (b["hits"], b["hits_parcel"], b["hits_gush"], b["has_geometry"]) == (2, 0, 2, True)
    assert a["built_at"].startswith("2026-12-13T02:53")
    assert "features" not in a


def test_bookkeeping_columns_come_from_the_database_not_the_catalog():
    # the /data catalog hides row_hash / last_seen of an append table
    rec = {"dataset_id": "e" * 8 + "-0000-0000-0000-000000000000", "schema": "public",
           "table": "append_x", "title": "t", "field_flags": {"has_parcel": True},
           "columns": [{"name": "gush"}, {"name": "helka"}]}
    blind = nr.candidates([rec], covered=set())[0]
    assert blind["row_hash"] is None and blind["current_only"] is False
    real = {("public", "append_x"): ["gush", "helka", "first_seen", "row_hash", "last_seen"]}
    c = nr.candidates([rec], covered=set(), real_columns=real)[0]
    assert c["row_hash"] == "row_hash" and c["current_only"] is True
    # a table built blind is rebuilt after boot once its hash column is seen
    known = {(c["dataset_id"], "public.append_x"): {
        "status": "ok", "gush_col": "gush", "helka_col": "helka", "helka_to_col": None,
        "combined_col": None, "row_hash_col": None}}
    assert nr.needs_build(c, known) is True


def test_registers_read_through_their_own_gate_with_a_short_timeout(monkeypatch):
    """They used to queue behind /layers' spatial probes in nadlan's gate."""
    from app.services import append_store, nadlan_query
    seen = []

    async def gated(gate, sql, args, timeout_ms, search_path=None):
        seen.append((gate, timeout_ms))
        if "pg_attribute" in sql:
            return [{"tbl": "idx.a"}]
        if "over_re_register_tables" in sql:
            return [{"dataset_id": "d1", "tbl": "idx.a", "title": "א", "helka_col": "h"},
                    {"dataset_id": "d2", "tbl": "public.b", "title": "ב", "helka_col": "h"}]
        return [{"gush": 6106, "parcel": 7, "parcel_key": "6106-0-7"}]

    monkeypatch.setattr(append_store, "gated_fetch", gated)
    monkeypatch.setattr(nr, "_cache", None)
    rows = asyncio.run(nr._linked_tables())
    assert [r["has_geometry"] for r in rows] == [True, False]        # one catalogue read
    assert asyncio.run(nr.parcel_row(6106, 7, None))["parcel_key"] == "6106-0-7"
    assert {g for g, _ in seen} == {nr._gate} and nr._gate is not nadlan_query._gate
    assert all(ms <= 1000 for _, ms in seen)


def test_the_route_answers_within_its_budget(monkeypatch):
    from fastapi import HTTPException  # noqa: F401
    from app.api import nadlan as api
    from app.services.append_store import PublicReadBusy

    async def slow(*a, **k):
        await asyncio.sleep(5)

    async def never_ready():
        raise AssertionError("no readiness probe on /registers")

    monkeypatch.setattr(nr, "parcel_row", slow)
    monkeypatch.setattr(nr, "BUDGET_S", 0.05)
    monkeypatch.setattr(api, "_require_ready", never_ready)
    monkeypatch.setattr(api.limiter, "enabled", False)
    import pytest
    with pytest.raises(PublicReadBusy):
        asyncio.run(api.nadlan_parcel_registers(None, gush=6106, helka=7, suffix=None, rows=0))


def test_the_route_finds_the_parcel_and_its_registers(monkeypatch):
    from app.api import nadlan as api

    async def parcel(g, h, s):
        return {"gush": g, "parcel": h, "parcel_key": f"{g}-0-{h}"}

    async def regs(g, h, rows=0):
        return [{"id": "reg_x", "hits_parcel": 1}]

    monkeypatch.setattr(nr, "parcel_row", parcel)
    monkeypatch.setattr(nr, "parcel_registers", regs)
    monkeypatch.setattr(api.limiter, "enabled", False)
    out = asyncio.run(api.nadlan_parcel_registers(None, gush=6106, helka=7, suffix=None, rows=0))
    assert out == {"parcel_key": "6106-0-7", "data": [{"id": "reg_x", "hits_parcel": 1}],
                   "processed": True}


# ── helka "0", dates, summaries (omap.org.il's requests of 2026-12-18) ──

def test_helka_zero_is_a_block_match_in_every_reading():
    """ "0" in a חלקה is no חלקה: the row links to the block (helka NULL)."""
    plain = nr.link_select_sql("idx", "t", {"gush": "g", "helka": "h", "helka_to": None,
                                            "combined": None}, "_row_hash", False)
    assert "WHERE m[1]::int > 0" in plain and "LEFT JOIN LATERAL" in plain
    rng = nr.link_select_sql("idx", "t", {"gush": "g", "helka": "f", "helka_to": "t",
                                          "combined": None}, "_row_hash", False)
    assert "WHERE x.f IS NOT NULL" in rng and rng.count(", 0)") >= 3   # g, f, t all NULLIF 0
    comb = nr.link_select_sql("idx", "t", {"gush": None, "helka": None, "helka_to": None,
                                           "combined": "gh"}, "_row_hash", False)
    assert "NULLIF(x::int, 0) AS h" in comb and "WHERE x > 0" in comb


@pytest.mark.parametrize("cols,want", [
    # the appeals boards date a decision only by its EndDate: a last resort, but taken
    (["Data.Title", "Data.Gush", "Data.FromHelka", "Data.EndDate", "_first_seen"],
     "Data.EndDate"),
    # tree-felling licences: the approval, never the objection deadline or the expiry
    (["גוש", "חלקה", "תאריך אחרון להגשת השגה", "תאריך אישור", "בתוקף עד"], "תאריך אישור"),
    # burning permits: the start of the permit, not its end
    (["גוש ראשון", "תאריך סיום תוקף", "תאריך תחילת תוקף"], "תאריך תחילת תוקף"),
    (["gush_rishon", "taarich_siyum_tokef", "taarich_tchilat_tokef"], "taarich_tchilat_tokef"),
    # Jerusalem's licensing files: the status, not the day OVER sampled it
    (["גוש", "מחלקה", "תאריך דגימה", "תאריך סטטוס"], "תאריך סטטוס"),
    (["gush", "helka", "date", "d_begin", "d_end"], "date"),
    (["גוש", "חלקה", "תת חלקה", "סוג בעלות", "first_seen", "row_hash", "last_seen"], None),
    (["גוש", "חלקה", "תאריך עדכון", "תאריך החלטה"], "תאריך החלטה"),
    (["block", "plot", "UpdateDate", "Data.PsakDinDate"], "Data.PsakDinDate"),
    (["gush", "helka", "date", "created_date"], "date"),
    (["gush", "helka", "תאריך תוקף", "תאריך"], "תאריך"),
    (["gush", "helka", "last_seen", "first_seen"], None),
    (["gush", "helka", "update_date"], "update_date"),
    (["gush", "helka", "deal_dt"], "deal_dt"),
])
def test_the_date_column(cols, want):
    assert nr.detect_date_column(cols) == want


def test_links_carry_the_parsed_date():
    sql = nr.link_select_sql("public", "append_x", {"gush": "גוש", "helka": "חלקה",
                                                    "helka_to": None, "combined": None},
                             "row_hash", True, "תאריך החלטה")
    assert 'l."תאריך החלטה"' in sql and "make_date" in sql and " AS d" in sql
    none = nr.link_select_sql("public", "append_x", {"gush": "גוש", "helka": "חלקה",
                                                     "helka_to": None, "combined": None},
                              "row_hash", True)
    assert "NULL::date AS d" in none
    pairs = nr.link_select_sql("public", "append_x", nr.detect_columns(
        ["גוש ראשון", "חלקה ראשונה", "גוש שני", "חלקה שניה"]), "row_hash", True, "date")
    assert pairs.startswith("SELECT DISTINCT row_hash, gush, helka, d FROM (")
    assert pairs.count("make_date(m[1]::int") == 2


def test_date_sql_never_casts_unchecked_text():
    d = nr._date_sql("l.x")
    # every cast to a number sits behind the pattern that guarantees it
    assert d.count("::date") == 1                           # only the epoch branch casts
    assert "THEN (CASE WHEN split_part(" in d                # ...after its pattern matched
    assert "make_date(m[1]::int, m[2]::int, 1) + (m[3]::int - 1)" in d      # ISO
    assert "make_date(m[3]::int, m[2]::int, 1) + (m[1]::int - 1)" in d      # DD/MM/YYYY
    assert "(0?[1-9]|1[0-2])" in d and "4102444800000" in d


def test_summary_sql_counts_parcels_matched_and_rows():
    links, rows = nr.summary_sql({"schema": "public", "table": "append_x",
                                  "current_only": True})
    assert "SELECT DISTINCT gush, helka" in links and "helka IS NOT NULL" in links
    assert '"over_re_parcels" p' in links and "p.parcel = x.helka" in links
    assert "d <= current_date" in links and "count(DISTINCT row_hash)" in links
    assert rows == 'SELECT count(*) FROM "public"."append_x" l WHERE l.last_seen IS NULL'
    _, idx = nr.summary_sql({"schema": "idx", "table": "t", "current_only": False})
    assert idx == 'SELECT count(*) FROM "idx"."t" l'


def test_register_summary_adds_up_its_tables():
    import datetime as dt
    s = nr.register_summary([
        {"parcels": 10, "matched": 8, "unplaced_rows": 3, "last_date": dt.date(2024, 5, 1),
         "date_col": "date"},
        {"parcels": 5, "matched": None, "unplaced_rows": 0, "last_date": dt.date(2025, 1, 2),
         "date_col": None},
    ])
    assert s == {"parcels": 15, "matched": 8, "unplaced_rows": 3, "last_date": "2025-01-02",
                 "date_col": "date"}
    assert nr.register_summary([{}])["parcels"] is None


def test_registers_are_sorted_by_their_last_date(monkeypatch):
    import datetime as dt
    base = {"row_hash_col": "_row_hash", "helka_to_col": None, "combined_col": None,
            "links": 1, "built_at": None}
    ts = [{**base, "dataset_id": f"{c * 8}-0000-0000-0000-000000000000", "tbl": f"idx.{c}",
           "title": t, "gush_col": "g", "helka_col": "h", "parcels": 3, "matched": 2,
           "unplaced_rows": 1, "last_date": None, "date_col": None}
          for c, t in (("a", "בלי תאריך"), ("b", "ישן"), ("c", "חדש"))]

    async def linked(**_):
        return ts

    async def fetch(sql, *a):
        assert "max(d) FILTER (WHERE d <= current_date) AS last_date" in sql
        return [{"dataset_id": ts[0]["dataset_id"], "n": 9, "np": 9, "last_date": None},
                {"dataset_id": ts[1]["dataset_id"], "n": 1, "np": 1,
                 "last_date": dt.date(2019, 3, 4)},
                {"dataset_id": ts[2]["dataset_id"], "n": 1, "np": 0,
                 "last_date": dt.date(2026, 11, 30)}]
    monkeypatch.setattr(nr, "_linked_tables", linked)
    monkeypatch.setattr(nr, "_fetch", fetch)
    out = asyncio.run(nr.parcel_registers(6638, 372))
    assert [x["title"] for x in out] == ["חדש", "ישן", "בלי תאריך"]
    assert [x["last_date"] for x in out] == ["2026-11-30", "2019-03-04", None]
    assert out[0]["summary"] == {"parcels": 3, "matched": 2, "unplaced_rows": 1,
                                 "last_date": None, "date_col": None}
    # a deployment whose build has not added the date yet: no date asked for
    for t in ts:
        t.pop("last_date")
    asked = []

    async def fetch_old(sql, *a):
        asked.append(sql)
        return []
    monkeypatch.setattr(nr, "_fetch", fetch_old)
    assert asyncio.run(nr.parcel_registers(6638, 372)) == []
    assert "max(d)" not in asked[0] and "NULL::date AS last_date" in asked[0]
    # without dates, the old order: the parcel's own rows, then the most rows
    assert nr.sort_key({"last_date": None, "hits_parcel": 2, "hits": 2, "title": "x"}) < \
        nr.sort_key({"last_date": None, "hits_parcel": 1, "hits": 9, "title": "a"})


# ── the list of linked tables: never filled inside a request's budget ─────────

_STATE = [{"dataset_id": "d1", "tbl": "public.a", "title": "א", "helka_col": "h"}]


def _fetch_with(monkeypatch, *, delay=0.0, fail=None, calls=None):
    async def fetch(sql, *args):
        if calls is not None:
            calls.append(sql)
        await asyncio.sleep(delay)
        if fail is not None:
            raise fail
        if "pg_attribute" in sql:
            return [{"tbl": "public.a"}]
        return [dict(r) for r in _STATE]
    monkeypatch.setattr(nr, "_fetch", fetch)
    monkeypatch.setattr(nr, "_refresh_task", None)


def test_a_cancelled_request_does_not_cancel_the_fill(monkeypatch):
    """The 2026-12-18 bug: the route's 1 s budget cancelled the fill, the cache
    stayed empty, and the next request started from scratch: 503 on repeat."""
    monkeypatch.setattr(nr, "_cache", None)
    _fetch_with(monkeypatch, delay=0.05)

    async def scenario():
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(nr._linked_tables(), 0.01)
        await nr._refresh_task                     # it went on without the request
        return await asyncio.wait_for(nr._linked_tables(), 0.01)

    rows = asyncio.run(scenario())
    assert [r["tbl"] for r in rows] == ["public.a"] and rows[0]["has_geometry"]


def test_a_stale_list_is_served_at_once_and_refreshed_behind(monkeypatch):
    old = [{"tbl": "public.old", "has_geometry": False}]
    monkeypatch.setattr(nr, "_cache", (float("-inf"), old))
    _fetch_with(monkeypatch, delay=0.05)

    async def scenario():
        first = await asyncio.wait_for(nr._linked_tables(), 0.01)
        await nr._refresh_task
        return first, await nr._linked_tables()

    first, then = asyncio.run(scenario())
    assert first is old
    assert [r["tbl"] for r in then] == ["public.a"]


def test_a_fresh_list_reads_nothing(monkeypatch):
    calls = []
    monkeypatch.setattr(nr, "_cache", (time.monotonic(), [{"tbl": "x"}]))
    _fetch_with(monkeypatch, calls=calls)
    assert asyncio.run(nr._linked_tables()) == [{"tbl": "x"}] and calls == []


def test_a_failed_refresh_keeps_the_last_good_list(monkeypatch):
    from app.services.append_store import PublicReadBusy
    old = [{"tbl": "public.old", "has_geometry": True}]
    monkeypatch.setattr(nr, "_cache", (float("-inf"), old))
    _fetch_with(monkeypatch, fail=PublicReadBusy("registers query ran past its time limit"))
    assert asyncio.run(nr._refresh()) == old
    assert nr._cache[1] == old and nr._cache[0] > 0


def test_a_failed_first_fill_is_not_cached_as_no_registers(monkeypatch):
    """It used to cache [] for ten minutes: every parcel answered "no registers"."""
    from app.services.append_store import PublicReadBusy
    monkeypatch.setattr(nr, "_cache", None)
    _fetch_with(monkeypatch, fail=PublicReadBusy("busy"))
    with pytest.raises(PublicReadBusy):
        asyncio.run(nr._linked_tables(strict=True))    # /registers: 503
    monkeypatch.setattr(nr, "_refresh_task", None)
    assert asyncio.run(nr._linked_tables()) == []      # /layers: goes on without
    assert nr._cache is None


def test_not_built_yet_is_an_empty_list(monkeypatch):
    monkeypatch.setattr(nr, "_cache", None)
    _fetch_with(monkeypatch, fail=asyncpg.exceptions.UndefinedTableError("no table"))
    assert asyncio.run(nr._linked_tables()) == []


def test_a_failed_geometry_read_keeps_what_the_last_list_knew(monkeypatch):
    from app.services.append_store import PublicReadBusy
    monkeypatch.setattr(nr, "_cache", (float("-inf"), [{"tbl": "public.a", "has_geometry": True}]))
    monkeypatch.setattr(nr, "_refresh_task", None)

    async def fetch(sql, *args):
        if "pg_attribute" in sql:
            raise PublicReadBusy("busy")
        return [dict(r) for r in _STATE]
    monkeypatch.setattr(nr, "_fetch", fetch)
    rows = asyncio.run(nr._refresh())
    assert rows[0]["has_geometry"] is True


def test_invalidate_keeps_serving_the_list_while_it_refreshes(monkeypatch):
    monkeypatch.setattr(nr, "_cache", (time.monotonic(), [{"tbl": "x"}]))
    nr.invalidate_cache()
    assert nr._cache[1] == [{"tbl": "x"}]
    assert time.monotonic() - nr._cache[0] >= nr._CACHE_TTL


def test_warm_never_raises(monkeypatch):
    monkeypatch.setattr(nr, "_cache", None)
    _fetch_with(monkeypatch, fail=RuntimeError("no database"))
    asyncio.run(nr.warm())
