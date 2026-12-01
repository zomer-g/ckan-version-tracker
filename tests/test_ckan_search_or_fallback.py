"""A Hebrew search must not come back empty because Solr knows no Hebrew.

CKAN hands ``q`` to Solr, which ANDs the tokens, and its Hebrew analyser neither
strips clitics nor knows a plural from a singular. So "הנחיות משטרה" matches
nothing the moment a dataset writes "המשטרה", and "חלקות" misses every dataset
titled "חלקה". data.gov.il also ignores a bare ``OR`` in ``q`` (verified live:
"חלקה OR חלקות" → 0) but honours one inside a fielded group, ``text:(a OR b)``.

The fix re-asks with each word's forms in ``text:(…)`` groups — every word
required first, then any word — but only when the strict search came up short,
and only for a query that is words and nothing else. These tests pin both
halves: that the widening happens where it should, and — the part that can
quietly break a working search — that it stays out of the way everywhere else.
"""
import asyncio
import os

os.environ.setdefault("JWT_SECRET_KEY", "test")

import pytest

from app.services.ckan_client import ckan_client


def _fake_ckan(monkeypatch, pages):
    """Serve a canned result per query string; record the calls in order."""
    calls: list[dict] = []

    async def _fake_get(action, params=None):
        params = params or {}
        calls.append(params)
        return pages.get(params.get("q"), {"count": 0, "results": []})

    monkeypatch.setattr(ckan_client, "_get", _fake_get)
    return calls


def _hit(i):
    return {"id": f"id{i}", "title": f"ds{i}"}


# "הנחיות" may also be ה + "נחיות": Hebrew cannot tell, so both are asked for.
_H = "הנחיות OR הנחיה OR הנחית OR נחיה OR נחיות OR נחית"
_AND_Q = f"text:({_H}) AND text:(משטרה OR משטרות OR משטרת)"
_OR_Q = f"text:({_H} OR משטרה OR משטרות OR משטרת)"


def test_an_underfilled_hebrew_query_is_retried_with_word_forms(monkeypatch):
    calls = _fake_ckan(monkeypatch, {
        "הנחיות משטרה": {"count": 0, "results": []},
        _AND_Q: {"count": 1, "results": [_hit(1)]},
        _OR_Q: {"count": 2, "results": [_hit(1), _hit(2)]},
    })

    out = asyncio.run(ckan_client.package_search("הנחיות משטרה", rows=20))

    assert [c["q"] for c in calls] == ["הנחיות משטרה", _AND_Q, _OR_Q]
    # All-words matches before any-word matches.
    assert [r["id"] for r in out["results"]] == ["id1", "id2"]


def test_a_plural_finds_the_singular(monkeypatch):
    """The report that started this: "חלקות" found nothing titled "חלקה"."""
    calls = _fake_ckan(monkeypatch, {
        "חלקות": {"count": 1, "results": [_hit(1)]},
        "text:(חלקות OR חלקה OR חלקת)": {"count": 2, "results": [_hit(1), _hit(2)]},
    })

    out = asyncio.run(ckan_client.package_search("חלקות", rows=20))

    assert [c["q"] for c in calls] == ["חלקות", "text:(חלקות OR חלקה OR חלקת)"]
    assert [r["id"] for r in out["results"]] == ["id1", "id2"]


def test_exact_matches_keep_their_place_at_the_top(monkeypatch):
    """The widened results are appended, never interleaved — otherwise a loose
    match could outrank the dataset the user actually typed the name of."""
    _fake_ckan(monkeypatch, {
        "מים ביוב": {"count": 1, "results": [_hit(9)]},
        "text:(מים OR מימים OR מימי) AND text:(ביוב OR ביובים OR ביובי)": {
            "count": 3, "results": [_hit(1), _hit(9), _hit(2)]
        },
    })

    out = asyncio.run(ckan_client.package_search("מים ביוב", rows=20))

    # id9 came from the strict search and is not repeated by the merge.
    assert [r["id"] for r in out["results"]] == ["id9", "id1", "id2"]


def test_the_merge_never_overflows_the_page(monkeypatch):
    _fake_ckan(monkeypatch, {
        "a b": {"count": 1, "results": [_hit(0)]},
        "text:(a OR b)": {"count": 99, "results": [_hit(i) for i in range(1, 9)]},
    })

    out = asyncio.run(ckan_client.package_search("a b", rows=3))

    assert len(out["results"]) == 3


def test_the_count_describes_the_page_not_the_or_query(monkeypatch):
    """Reporting the OR query's site-wide total would promise pages 2..n that the
    page-local merge cannot serve — the user would page into nothing."""
    _fake_ckan(monkeypatch, {
        "a b": {"count": 0, "results": []},
        "text:(a OR b)": {"count": 500, "results": [_hit(1), _hit(2)]},
    })

    out = asyncio.run(ckan_client.package_search("a b", rows=20))

    assert out["count"] == 2


def test_a_full_page_is_left_alone(monkeypatch):
    calls = _fake_ckan(monkeypatch, {
        "a b": {"count": 50, "results": [_hit(i) for i in range(3)]},
    })

    asyncio.run(ckan_client.package_search("a b", rows=3))

    assert len(calls) == 1


def test_later_pages_are_left_alone(monkeypatch):
    """The merge is page-local, so widening page 2 would repeat page 1's extras."""
    calls = _fake_ckan(monkeypatch, {"a b": {"count": 1, "results": []}})

    asyncio.run(ckan_client.package_search("a b", rows=20, start=20))

    assert len(calls) == 1


def test_a_single_word_without_other_forms_is_left_alone(monkeypatch):
    """No AND to defeat and no Hebrew forms to add: nothing to widen."""
    calls = _fake_ckan(monkeypatch, {"water": {"count": 0, "results": []}})

    asyncio.run(ckan_client.package_search("water", rows=20))

    assert len(calls) == 1


def test_no_wildcards_are_sent(monkeypatch):
    """data.gov.il's `חלק*` matches 48 unrelated datasets; forms only."""
    calls = _fake_ckan(monkeypatch, {})

    asyncio.run(ckan_client.package_search("חלקות תקציבים", rows=20))

    assert len(calls) == 3
    assert not any("*" in c["q"] for c in calls)


@pytest.mark.parametrize("query", [
    "title:water res_format:XLSX",   # field queries — colons would be OR'd apart
    "water AND sewage",              # an explicit boolean
    'organization:foo bar',
    '"exact phrase here"',           # a phrase the user quoted on purpose
    "water (sewage)",
    "https://example.com/a b",       # a pasted link, already handled by quoting
])
def test_solr_syntax_is_never_rewritten(monkeypatch, query):
    """These all have >= 2 tokens and return nothing, so only the syntax check
    stands between them and a rewrite that answers a different question."""
    calls = _fake_ckan(monkeypatch, {})

    asyncio.run(ckan_client.package_search(query, rows=20))

    assert len(calls) == 1


def test_a_failing_fallback_does_not_fail_the_search(monkeypatch):
    """The widening is a bonus. If Solr rejects the OR query, the user still gets
    the strict results rather than a 500."""
    async def _fake_get(action, params=None):
        if " OR " in (params or {}).get("q", ""):
            raise RuntimeError("SOLR returned an error running query")
        return {"count": 1, "results": [_hit(1)]}

    monkeypatch.setattr(ckan_client, "_get", _fake_get)

    out = asyncio.run(ckan_client.package_search("a b", rows=20))

    assert [r["id"] for r in out["results"]] == ["id1"]
