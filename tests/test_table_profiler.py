"""Offline unit tests for the table profiler's pure logic.

These never touch a database — they exercise the deterministic building blocks
the SQL profiler relies on: numeric/date classification, date-format detection
(the crux of "detect the format to enable date parsing"), Hebrew keyword
extraction, entity heuristics, the change-signature, and the pilot selector.
The DB-bound paths (aggregate/top-values/upsert) are integration-tested against
a live append DB when APPEND_DATABASE_URL is set — out of scope here.
"""
from app.services import table_profiler as p


# ── numeric detection ─────────────────────────────────────────────────────────
def test_looks_numeric_plain_and_thousands():
    assert p.looks_numeric(["1", "2", "3"]) == 1.0
    assert p.looks_numeric(["1,234", "5,678", "90"]) == 1.0  # thousands sep stripped
    assert p.looks_numeric(["-3.14", "0", "42"]) == 1.0
    assert p.looks_numeric(["abc", "1", "2", "3"]) == 0.75
    assert p.looks_numeric([]) == 0.0


# ── date-format detection ─────────────────────────────────────────────────────
def test_detect_iso_date():
    d = p.detect_date_format(["2020-01-05", "2021-12-31", "2019-06-15"])
    assert d and d["python"] == "%Y-%m-%d" and d["postgres"] == "YYYY-MM-DD"
    assert d["match_rate"] == 1.0


def test_detect_israeli_day_first():
    d = p.detect_date_format(["05/01/2020", "31/12/2021", "15/06/2019"])
    # 31 and 15 can't be months → unambiguously day-first
    assert d and d["python"] == "%d/%m/%Y"
    assert d["ambiguous"] is False


def test_detect_ambiguous_day_month():
    # Every value is valid as both dd/mm and mm/dd → flagged ambiguous.
    d = p.detect_date_format(["01/02/2020", "03/04/2021", "05/06/2019"])
    assert d and d["python"] == "%d/%m/%Y"
    assert d["ambiguous"] is True


def test_detect_datetime_iso_t():
    d = p.detect_date_format(["2020-01-05T10:00:00", "2021-12-31T23:59:59"])
    assert d and d["python"] == "%Y-%m-%dT%H:%M:%S"


def test_detect_non_date_returns_none():
    assert p.detect_date_format(["hello", "world", "foo"]) is None
    assert p.detect_date_format(["123", "456"]) is None  # bare ints aren't dates


def test_detect_below_threshold_none():
    # Only 1/4 parse → below DATE_MIN_MATCH (0.8).
    assert p.detect_date_format(["2020-01-01", "x", "y", "z"]) is None


# ── keyword extraction ────────────────────────────────────────────────────────
def test_extract_keywords_hebrew_and_stopwords():
    samples = ["משרד הבריאות בתל אביב", "משרד הבריאות בירושלים", "עבודת המשרד"]
    kws = {k["token"]: k["count"] for k in p.extract_keywords(samples)}
    assert kws.get("משרד") == 2          # bare form, 2x
    assert kws.get("הבריאות") == 2
    # NOTE: "המשרד" (prefix ה) counts as a DISTINCT token from "משרד" — the exact
    # morphological-inflection problem Phase 2's standardization index will fold.
    assert kws.get("המשרד") == 1
    assert "עם" not in kws               # stopword removed (had it appeared)


def test_tokenize_keeps_geresh_words():
    toks = p.tokenize_he('מנכ"ל ההסתדרות')
    assert 'מנכ"ל' in toks


# ── entity heuristics ─────────────────────────────────────────────────────────
def test_entity_locality_from_gazetteer():
    gz = {p._norm_place(x) for x in ["תל אביב-יפו", "ירושלים", "חיפה"]}
    r = p.classify_entity_heuristic(
        "שם_ישוב", is_numeric=False, date_fmt=None,
        top_values=["תל אביב-יפו", "ירושלים", "חיפה", "באר שבע"],
        distinct_ratio=0.2, locality_names=gz)
    assert r["guess"] == "locality"


def test_entity_corporation_suffix():
    r = p.classify_entity_heuristic(
        "שם_חברה", is_numeric=False, date_fmt=None,
        top_values=['אלפא טכנולוגיות בע"מ', 'בטא ניהול בע"מ'],
        distinct_ratio=0.9, locality_names=set())
    assert r["guess"] == "corporation"


def test_entity_id_high_cardinality_numeric():
    r = p.classify_entity_heuristic(
        "מזהה", is_numeric=True, date_fmt=None, top_values=[],
        distinct_ratio=1.0, locality_names=set())
    assert r["guess"] == "id"


def test_entity_amount_named_numeric():
    r = p.classify_entity_heuristic(
        "סכום_תקציב", is_numeric=True, date_fmt=None, top_values=[],
        distinct_ratio=0.4, locality_names=set())
    assert r["guess"] == "amount"


def test_entity_date_takes_precedence():
    r = p.classify_entity_heuristic(
        "col", is_numeric=False, date_fmt={"python": "%Y-%m-%d", "match_rate": 1.0},
        top_values=[], distinct_ratio=0.5, locality_names=set())
    assert r["guess"] == "date"


# ── column classification (declared type vs sniffed) ─────────────────────────
def test_classify_trusts_declared_timestamp():
    # A real timestamptz column reads as "...+00" when cast to text and would
    # NOT match any text date format — the declared type must win.
    cls = p._classify_columns(
        {"first_seen": ["2026-07-21 18:58:55.359262+00"]},
        {"first_seen": "timestamp"})
    assert cls["first_seen"] == {"kind": "date", "native": True}


def test_classify_trusts_declared_numeric():
    cls = p._classify_columns({"n": ["1", "2"]}, {"n": "int"})
    assert cls["n"]["kind"] == "numeric" and cls["n"]["native"] is True


def test_classify_sniffs_text_columns():
    # append data columns are declared text — fall back to value sniffing.
    cls = p._classify_columns(
        {"d": ["03.01.1993", "19.07.2026"], "amt": ["10", "20"]},
        {"d": "text", "amt": "text"})
    assert cls["d"]["kind"] == "date" and not cls["d"].get("native")
    assert cls["amt"]["kind"] == "numeric" and not cls["amt"].get("native")


def test_native_exprs_have_no_cast():
    assert "::numeric" not in p._numeric_expr("n", native=True)
    assert p._date_expr("t", None, native=True).startswith('MIN("t")')


# ── corrupted-UTF8 column names ───────────────────────────────────────────────
def test_is_encodable():
    assert p.is_encodable("תאריך פרסום") is True
    assert p.is_encodable("objectId") is True
    # lone surrogate (what asyncpg leaves from a bad CP862/CSV decode) → not encodable
    assert p.is_encodable("תא\udc90ריך") is False
    assert p.is_encodable(None) is False
    assert p.is_encodable(123) is False


def test_sanitize_json_replaces_surrogates():
    import json
    bad = json.dumps({"col": "תא\udc90ריך"}, ensure_ascii=False)
    out = p._sanitize_json(bad)
    out.encode("utf-8")  # must not raise
    assert "\udc90" not in out


def test_signature_survives_bad_column_name():
    # A table whose column name has a lone surrogate must still hash (no raise).
    s = p.table_signature(10, [{"name": "תא\udc90ריך", "type": "text"}])
    assert isinstance(s, str) and len(s) == 16


# ── signature ─────────────────────────────────────────────────────────────────
def test_signature_stable_and_sensitive():
    cols = [{"name": "a", "type": "text"}, {"name": "b", "type": "int"}]
    s1 = p.table_signature(100, cols)
    assert s1 == p.table_signature(100, cols)          # stable
    assert s1 != p.table_signature(101, cols)          # row count matters
    assert s1 != p.table_signature(100, cols[::-1])    # column order matters


# ── pilot selection ───────────────────────────────────────────────────────────
def _rec(table, schema="public", source_type="ckan", est_rows=10, kind="dataset"):
    return {"table": table, "schema": schema, "source_type": source_type,
            "est_rows": est_rows, "kind": kind, "title": table, "columns": []}


def test_pilot_spans_all_buckets():
    catalog = (
        [_rec(f"append_ckan_{i}") for i in range(10)]
        + [_rec(f"append_scr_{i}", source_type="scraper") for i in range(10)]
        + [_rec(f"kn_{i}", schema="knesset") for i in range(10)]
        + [_rec(f"idx_{i}", schema="idx") for i in range(10)]
        + [_rec(f"od_{i}", schema="odata") for i in range(10)]
    )
    pilot = p.select_pilot(catalog, n=20)
    assert len(pilot) == 20
    buckets = {p._type_key(r) for r in pilot}
    # All five distinct types are represented.
    assert buckets == {"public:ckan", "public:scraper", "knesset", "idx", "odata"}


def test_pilot_excludes_over_artifacts():
    catalog = [_rec("over_table_profiles"), _rec("append_real")]
    pilot = p.select_pilot(catalog, n=20)
    assert [r["table"] for r in pilot] == ["append_real"]


def test_pilot_prefers_nonempty():
    catalog = [_rec("append_empty", est_rows=0), _rec("append_full", est_rows=500)]
    pilot = p.select_pilot(catalog, n=1)
    assert pilot[0]["table"] == "append_full"


# ── catch-up sweep planning ───────────────────────────────────────────────────
def _cols(*names):
    return [{"name": n, "type": "text"} for n in names]


def _prof(rec, names):
    return {"signature": p.table_signature(rec["est_rows"], rec["columns"]), "columns": set(names)}


def test_sweep_takes_missing_tables_first_then_changed_ones():
    same = {**_rec("append_same"), "columns": _cols("a")}
    grown = {**_rec("append_grown", est_rows=10), "columns": _cols("a")}
    new = {**_rec("idx_new", schema="idx", kind="index"), "columns": _cols("a")}
    existing = {("public", "append_same"): _prof(same, ["a"]),
                ("public", "append_grown"): _prof({**grown, "est_rows": 5}, ["a"])}
    plan = p.plan_sweep([same, grown, new], existing, limit=10)
    # The missing table leads and earns the LLM layer; more rows alone do not.
    assert [(r["table"], e) for r, e in plan] == [("idx_new", True), ("append_grown", False)]
    assert [r["table"] for r, _ in p.plan_sweep([same, grown, new], existing, limit=1)] == ["idx_new"]


def test_sweep_reenriches_on_a_column_change_but_not_on_skipped_columns():
    base = {**_rec("append_t"), "columns": _cols("a", "row_hash", "geometry_wkt")}
    renamed = {**base, "columns": _cols("b", "row_hash")}
    existing = {("public", "append_t"): {"signature": "old", "columns": {"a"}}}
    assert p.plan_sweep([base], existing, 5) == [(base, False)]
    assert p.plan_sweep([renamed], existing, 5) == [(renamed, True)]


def test_sweep_skips_over_artifacts_and_unreadable_schemas():
    catalog = [_rec("over_settlements"), _rec("prices_view", kind="over"),
               _rec("events", schema="ocal", kind="ocal")]
    assert p.plan_sweep(catalog, {}, 10) == []


def test_worker_push_version_refreshes_the_profile():
    """The hook used to live only in poll_job, so versions pushed by fleet
    workers — nearly all of them — never refreshed a profile."""
    import inspect
    from app.api import worker
    assert "table_profiler.kick_profile_after_poll" in inspect.getsource(worker)


# ── a profile is signed with the number the next check uses ───────────────────
def test_signature_rows_prefer_what_the_sweep_checked_with():
    import asyncio
    assert asyncio.run(p._signature_rows("public", "t", 1_305_619, 1_305_358)) == 1_305_358
    assert asyncio.run(p._signature_rows("public", "t", 500)) == 500


def test_signature_rows_without_an_estimate_ask_the_planner(monkeypatch):
    import asyncio

    async def est(table, *, schema="public"):
        return -1 if table == "fresh" else 42

    monkeypatch.setattr(p.append_store, "table_count_estimate", est)
    assert asyncio.run(p._signature_rows("public", "t", None)) == 42
    assert asyncio.run(p._signature_rows("public", "fresh", None)) == 0  # catalog clamps -1 too


def test_a_profiled_table_is_not_planned_again(monkeypatch):
    """The sweep re-profiled the same 100 tables every 30 minutes: the profile
    was signed with the exact count (1,305,619), the check with the estimate
    (1,305,358), and the two never met."""
    import asyncio
    stored = {}
    cols = _cols("name", "city")

    async def sample(schema, table, names, est):
        return {c: ["x"] for c in names}

    async def aggregate(schema, table, names, classes, *, est_rows=None, date_ranges=True):
        return {"total": 1_305_619, "approx": False, "columns": {c: {"non_null": 1} for c in names}}

    async def top(schema, table, c, est):
        return []

    async def ndist(schema, table):
        return {}

    async def upsert(rec):
        stored[(rec["schema_name"], rec["table_name"])] = rec

    monkeypatch.setattr(p, "_sample_column_values", sample)
    monkeypatch.setattr(p, "_aggregate", aggregate)
    monkeypatch.setattr(p, "_top_values", top)
    monkeypatch.setattr(p, "_pg_stats_distinct", ndist)
    monkeypatch.setattr(p, "upsert_profile", upsert)
    rec = {**_rec("append_big", est_rows=1_305_358), "columns": cols}
    asyncio.run(p.profile_table("public", "append_big", columns=cols, est_rows=rec["est_rows"],
                                locality_names=set(), geo_refs={},
                                signature_rows=int(rec["est_rows"] or 0)))
    prof = stored[("public", "append_big")]
    assert prof["row_count"] == 1_305_619                       # the count shown stays exact
    existing = {("public", "append_big"): {"signature": prof["signature"],
                                           "columns": set(prof["sql_profile"]["columns"])}}
    assert p.plan_sweep([rec], existing, 10) == []


def test_the_sweep_and_the_backfill_pass_the_number_they_checked_with():
    import inspect
    src = inspect.getsource(p)
    assert src.count('signature_rows=int(rec.get("est_rows") or 0)') == 2


# ── a summary written before the rows were loaded ─────────────────────────────
_BLIND = {"summary_he": "הטבלה ריקה", "tags": ["x"], "columns": {}}


def test_a_blind_summary_is_not_shown():
    seen = {"a": {"description_he": "שם"}}
    assert p.id_card_of({"llm_enrichment": _BLIND, "summary_he": "הטבלה ריקה"}) is None
    card = p.id_card_of({"llm_enrichment": {**_BLIND, "columns": seen}, "summary_he": "s"})
    assert card["columns"] == [{"name": "a", "description_he": "שם"}]


def test_the_model_is_not_asked_about_a_table_without_columns(monkeypatch):
    import asyncio

    async def prof(schema, table):
        return {"sql_profile": {"columns": {}}}

    async def call(user):
        raise AssertionError("asked")

    monkeypatch.setattr(p, "llm_available", lambda: True)
    monkeypatch.setattr(p, "get_profile", prof)
    monkeypatch.setattr(p, "_llm_call", call)
    assert asyncio.run(p.enrich_profile("public", "t")) == {}


def test_an_answer_without_columns_is_not_saved_as_blind(monkeypatch):
    import asyncio
    saved = []

    async def prof(schema, table):
        return {"sql_profile": {"columns": {"a": {}}}}

    async def call(user):
        return dict(_BLIND)

    async def save(schema, table, enrichment, summary):
        saved.append(enrichment)

    monkeypatch.setattr(p, "llm_available", lambda: True)
    monkeypatch.setattr(p, "get_profile", prof)
    monkeypatch.setattr(p, "_llm_call", call)
    monkeypatch.setattr(p, "save_enrichment", save)
    asyncio.run(p.enrich_profile("public", "t"))
    assert not p.is_blind({"llm_enrichment": saved[0]})
    assert p.is_blind({"llm_enrichment": _BLIND})


def test_sweep_describes_a_table_whose_rows_came_after_its_profile():
    rec = {**_rec("append_t"), "columns": _cols("a")}
    late = {("public", "append_t"): {"signature": "old", "columns": set(), "blind": True}}
    assert p.plan_sweep([rec], late, 5) == [(rec, True)]


def test_sweep_asks_again_for_a_blind_summary_once_a_day():
    rec = {**_rec("append_t"), "columns": _cols("a")}
    same = _prof(rec, ["a"])
    plan = lambda **kw: p.plan_sweep([rec], {("public", "append_t"): {**same, **kw}}, 5)
    assert plan(blind=True, blind_due=True) == [(rec, True)]
    assert plan(blind=True, blind_due=False) == []
    assert plan() == []
    bare = {**rec, "columns": _cols("geometry_wkt")}      # nothing to describe
    assert p.plan_sweep([bare], {("public", "append_t"): {**_prof(bare, []), "blind_due": True}}, 5) == []
