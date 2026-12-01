"""The Hebrew analyser and relevance score behind the home-page search.

Pure functions, no database: app/services/hebrew_search.py. The bug that
started it: someone searched "חלקות" (parcels) and the site's datasets titled
"חלקה" (parcel) did not come up, because the old search was a raw substring
match. These tests pin the morphology (both directions), the prefixes, typos,
and the order of the score tiers.
"""
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import pytest  # noqa: E402

from app.services import hebrew_search as hs  # noqa: E402


# ── normalisation ───────────────────────────────────────────────────────────

def test_normalize_drops_niqqud_geresh_and_final_letters():
    assert hs.normalize("שָׁלוֹם") == "שלומ"
    assert hs.normalize('צה"ל') == "צהל"
    assert hs.normalize("ג׳ בתשרי") == "ג בתשרי"
    assert hs.normalize("ABC") == "abc"


def test_normalize_folds_ktiv_male_doubles():
    assert hs.normalize("וועדת") == hs.normalize("ועדת")
    assert hs.normalize("עירייה") == hs.normalize("עיריה")


def test_tokens_split_file_names_and_punctuation():
    assert hs.tokens("גושים_וחלקות-2024.csv") == ["גושימ", "וחלקות", "2024", "csv"]


@pytest.mark.parametrize("a,b", [
    ("חלקות", "חלקה"),
    ("חלקה", "חלקות"),
    ("חלקת", "חלקה"),         # construct state
    ("תקציבים", "תקציב"),
    ("תקציבי", "תקציב"),       # construct plural
    ("מכרזים", "מכרז"),
    ("נתונים", "נתון"),
    ("עיריות", "עירייה"),
])
def test_singular_and_plural_share_a_stem(a, b):
    assert hs.stem(hs.normalize(a)) == hs.stem(hs.normalize(b))


def test_stem_leaves_short_words_alone():
    # Three letters with a ת: stripping would leave two and merge unrelated words.
    assert hs.stem(hs.normalize("בית")) == "בית"
    assert hs.stem(hs.normalize("עת")) == "עת"


@pytest.mark.parametrize("word", ["החלקות", "והחלקות", "בחלקה", "לחלקות", "שבחלקה", "מהחלקות"])
def test_attached_prefixes_are_peeled(word):
    assert "חלק" in hs.keys(hs.normalize(word))


def test_a_word_that_starts_with_a_prefix_letter_keeps_its_own_stem():
    assert "מכרז" in hs.keys(hs.normalize("מכרזים"))


def test_trigram_similarity_matches_pg_trgm_style():
    assert hs.similarity("תקציב", "תקציב") == 1.0
    assert hs.similarity("תקציוב", "תקציב") >= hs.FUZZY_MIN
    assert hs.similarity("תקציב", "חלקה") == 0.0


# ── data.gov.il variants ─────────────────────────────────────────────────────

def test_solr_variants_stay_in_the_words_family():
    assert hs.solr_variants("חלקות") == ["חלקות", "חלקה", "חלקת"]
    assert hs.solr_variants("תקציבים") == ["תקציבים", "תקציב", "תקציבי"]
    # Not the masculine "חלק" / "חלקי" (part / partial): unrelated, and common.
    assert "חלק" not in hs.solr_variants("חלקה")


def test_solr_variants_peel_vav_and_the_article_only():
    assert "חלקה" in hs.solr_variants("והחלקות")
    # מ is part of the word here, not a prefix: no "כרזים".
    assert not any(v.startswith("כרז") for v in hs.solr_variants("מכרזים"))


def test_solr_variants_leave_latin_and_numbers_alone():
    assert hs.solr_variants("water") == ["water"]
    assert hs.solr_variants("2024") == ["2024"]


# ── scoring ──────────────────────────────────────────────────────────────────

def _rank(q, docs: dict[str, hs.Doc]) -> list[str]:
    vocab = hs.Vocabulary(w for d in docs.values() for f in d.fields.values() for w in f.words)
    query = hs.Query.parse(q, vocab)
    scored = {name: hs.score(query, d).total for name, d in docs.items()}
    return [n for n, s in sorted(scored.items(), key=lambda kv: -kv[1]) if s > 0]


def test_plural_query_finds_the_singular_title_and_the_reverse():
    docs = {"parcel": hs.Doc.build(title="חלקה"),
            "parcels": hs.Doc.build(title="חלקות לא מוסדרות")}
    assert set(_rank("חלקות", docs)) == {"parcel", "parcels"}
    assert set(_rank("חלקה", docs)) == {"parcel", "parcels"}


def test_exact_title_outranks_everything():
    docs = {
        "exact": hs.Doc.build(title="חלקה"),
        "in_title": hs.Doc.build(title="נקודות גבול חלקה"),
        "plural": hs.Doc.build(title="חלקות"),
    }
    assert _rank("חלקה", docs)[0] == "exact"


def test_exact_match_outranks_a_fuzzy_one():
    docs = {"fuzzy": hs.Doc.build(title="תקציוב"), "exact": hs.Doc.build(title="תקציב המדינה")}
    assert _rank("תקציב", docs) == ["exact", "fuzzy"]


def test_a_typo_still_finds_the_word():
    docs = {"budget": hs.Doc.build(title="תקציב המדינה"), "other": hs.Doc.build(title="רישוי עסקים")}
    assert _rank("תקציוב", docs) == ["budget"]


def test_field_tiers_title_then_tags_then_org_then_files_then_fuzzy():
    docs = {
        "title": hs.Doc.build(title="חלקות"),
        "tag": hs.Doc.build(title="מאגר א", tags=["חלקות"]),
        "files": hs.Doc.build(title="מאגר ב", files=["חלקות.csv"]),
        "fuzzy": hs.Doc.build(title="חלקוט"),
    }
    assert _rank("חלקות", docs) == ["title", "tag", "files", "fuzzy"]


def test_a_direct_word_outranks_a_word_only_found_inside_another():
    # "ומחלקות" (and departments) holds "חלקות" only after peeling ו+מ.
    docs = {"departments": hs.Doc.build(title="בתי חולים ומחלקות"),
            "parcels": hs.Doc.build(title="שכבת חלקות שומה")}
    assert _rank("חלקות", docs) == ["parcels", "departments"]


def test_every_word_must_match_somewhere():
    docs = {"both": hs.Doc.build(title="תקציב", org=["משרד האוצר"]),
            "one": hs.Doc.build(title="תקציב")}
    assert _rank("תקציב אוצר", docs) == ["both"]


def test_partial_word_while_typing():
    docs = {"budget": hs.Doc.build(title="תקציב המדינה")}
    assert _rank("תקצ", docs) == ["budget"]


def test_ckan_results_are_reranked_stably():
    results = [
        {"id": "a", "title": "מאגר כללי", "notes": "יש כאן גם חלקות"},
        {"id": "b", "title": "חלקה"},
        {"id": "c", "title": "משהו שסולר מצא בשדה אחר"},
        {"id": "d", "title": "חלקות shape"},
    ]
    ranked = [r["id"] for r in hs.rank_ckan_results("חלקה", results)]
    assert ranked == ["b", "d", "a", "c"]
