"""Flexible Hebrew matching and relevance ranking for the home-page search.

The home search used to keep a dataset only when every query word appeared as a
raw substring of its title / organisation / tags, and listed the survivors
newest-first. Hebrew defeats that twice over: "חלקות" (parcels) is not a
substring of "חלקה" (parcel), and "תקציבים" is not a substring of "תקציב". And
newest-first meant a dataset titled exactly what was typed could sit on page 3.

This module is a small, DB-free analyser in the spirit of a search engine's,
written for the ~2,000 datasets the home catalog already keeps in memory
(app/services/home_catalog.py) — so there is no Elasticsearch service and no new
database index: a query is scored over the cached catalog in a few milliseconds.

Analysis (``tokens`` / ``stem`` / ``keys``)
    * normalise: lower-case, drop niqqud and cantillation, drop geresh /
      gershayim / quote marks, final letters → regular letters (ם→מ …),
      doubled vav / yod → single (ktiv male spelling differences).
    * split on anything that is not a letter or digit — so file names
      ("חלקות_2024.csv") and URLs split into words too.
    * ``stem``: drop ONE plural / feminine / construct suffix
      (ות, ים, ה, ת, י) when enough of the word is left.
    * ``keys``: the stem of the word and of the word with up to three attached
      prefix letters (ו ה ב ל מ ש כ) removed — "והחלקות" → {"והחלק", "חלק", …}.

Matching one query word against one field, best level wins:
    exact word 1.0 > same stem 0.9 > same stem after prefix removal 0.8 >
    word starts with the query (typing in progress) 0.6 > raw substring 0.4
    (the old behaviour, kept so no dataset the old search found is lost) >
    typo (trigram similarity ≥ FUZZY_MIN, like pg_trgm) 0.15 × similarity.

Scoring a dataset (``Index.score``) — documented here because it IS the order:
    every query word must match somewhere (AND, as before), else score 0.
    word score  = max over fields of FIELD_WEIGHT × match level, where
                  title 100, tags 40, organisation 40, description 20,
                  file names 20, identifiers / source URL 10.
    total       = Σ word scores
                  + EXACT_TITLE_BONUS (1000) when the normalised title IS the query
                  + PHRASE_BONUS (50) when the query words appear in the title in
                    order, side by side
                  + START_BONUS (20) when the title starts with them
                  + COVERAGE_WEIGHT (30) × the share of the title's words that
                    the query words matched (not fuzzily) in the title — "שינויי תקציב 2008"
                    is more about "תקציב" than a twelve-word title that
                    mentions it once.
The title extras add up to at most 100 on top of a title hit (≥ 80 a word),
so they order title matches among themselves and never lift a tag-only match
(40 a word) over a title one.
So, roughly: exact title ≫ normalised words in the title > words in tags or
organisation > words in description or file names > fuzzy-only (a typo in the title scores at
most 15 per word, below an exact file-name hit at 20). Callers break ties with
popularity (version count) and then recency.
"""
from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass, field

# ── normalisation ───────────────────────────────────────────────────────────

_FINALS = str.maketrans({"ך": "כ", "ם": "מ", "ן": "נ", "ף": "פ", "ץ": "צ"})
_TO_FINAL = {"כ": "ך", "מ": "ם", "נ": "ן", "פ": "ף", "צ": "ץ"}
# Niqqud, cantillation and the Hebrew punctuation points (U+0591–U+05C7), plus
# geresh / gershayim and the ASCII quotes people type in their place
# (צה"ל, ע'ירית). Removed, not turned into spaces: they sit inside a word.
_MARKS_RE = re.compile(r"[֑-ׇ׳״'\"`’‘”“]")
_WORD_RE = re.compile(r"[0-9a-zא-ת]+")
_DOUBLE_RE = re.compile(r"(וו|יי)")
_HEBREW_RE = re.compile(r"[א-ת]")

PREFIX_LETTERS = frozenset("והבלמשכ")
MAX_PREFIX = 3
# Suffixes dropped by ``stem``, longest first; (suffix, letters that must remain).
# Spelled normalised: final mem is already a regular mem here, so ים is "ימ".
_SUFFIXES = (("ות", 2), ("ימ", 2), ("ה", 3), ("ת", 3), ("י", 3))

EXACT, STEM, CLITIC, PARTIAL, SUBSTRING = 1.0, 0.9, 0.8, 0.6, 0.4
FUZZY_WEIGHT = 0.15
FUZZY_MIN = 0.4          # trigram similarity threshold (pg_trgm's default is 0.3)
FUZZY_MIN_LEN = 4        # shorter words have too few trigrams to be fuzzy-matched

FIELD_WEIGHTS = {"title": 100, "tags": 40, "org": 40, "description": 20, "files": 20, "ids": 10}
EXACT_TITLE_BONUS = 1000
PHRASE_BONUS = 50
START_BONUS = 20
COVERAGE_WEIGHT = 30


def normalize(text: str | None) -> str:
    """Lower-cased, mark-free, final-letter-free text (word boundaries kept)."""
    if not text:
        return ""
    text = unicodedata.normalize("NFKC", str(text)).lower()
    text = _MARKS_RE.sub("", text).translate(_FINALS)
    return _DOUBLE_RE.sub(lambda m: m.group(1)[0], text)


# Words the sources write only in Latin letters, as people type them in Hebrew.
_LATIN_AT_SOURCE = ((re.compile(r"(?<![א-ת])[והבלמשכ]{0,3}נוטא(?:ם|מים)(?![א-ת])"), "NOTAM"),)


def spellings(q: str) -> list[str]:
    """The query, and the query as the source spells it when that differs."""
    other = q
    for pattern, word in _LATIN_AT_SOURCE:
        other = pattern.sub(word, other)
    return [q] if other == q else [q, other]


def tokens(text: str | None) -> list[str]:
    """The normalised words of a text, in order."""
    return _WORD_RE.findall(normalize(text))


def stem(word: str) -> str:
    """``word`` (already normalised) without one plural / feminine / construct
    suffix: חלקות, חלקה, חלקת → חלק; תקציבים, תקציבי → תקציב."""
    for suffix, keep in _SUFFIXES:
        if word.endswith(suffix) and len(word) - len(suffix) >= keep:
            return word[: -len(suffix)]
    return word


def keys(word: str) -> frozenset[str]:
    """Stems of ``word`` with 0..MAX_PREFIX attached prefix letters removed.

    The bare word stays in (a word may itself start with מ or ש — מכרז), and a
    prefix is only removed while at least three letters are left, so short
    words do not collapse into one another."""
    out = {stem(word)}
    for i in range(1, min(MAX_PREFIX, len(word) - 3) + 1):
        if word[i - 1] not in PREFIX_LETTERS:
            break
        rest = stem(word[i:])
        if len(rest) >= 3:
            out.add(rest)
    return frozenset(out)


def trigrams(word: str) -> frozenset[str]:
    """pg_trgm-style trigrams: the word padded with two spaces before, one after."""
    padded = f"  {word} "
    return frozenset(padded[i:i + 3] for i in range(len(padded) - 2))


def similarity(a: str, b: str) -> float:
    """Jaccard similarity of the two words' trigram sets (pg_trgm similarity())."""
    ta, tb = trigrams(a), trigrams(b)
    return len(ta & tb) / len(ta | tb) if ta and tb else 0.0


_FEMININE = ("ה", "ות", "ת")
_MASCULINE = ("", "ימ", "י")


def _endings_of(word: str) -> tuple[str, ...]:
    """The inflection family a word belongs to, judged by the suffix it has."""
    return _FEMININE if word.endswith(("ה", "ות", "ת")) and stem(word) != word else _MASCULINE


def solr_variants(word: str, limit: int = 8) -> list[str]:
    """Surface forms to ask a CKAN/Solr catalog for, for one typed word.

    data.gov.il's Solr does no Hebrew morphology and ignores a bare ``OR``, so
    the caller puts these in ``text:(a OR b …)``. Real words only (final
    letters restored) — a wildcard like ``חלק*`` matches far too much there —
    and only the word's own inflection family: חלקות → חלקה, חלקת (not the
    unrelated חלק / חלקי); תקציבים → תקציב, תקציבי."""
    base = normalize(word).strip()
    if not _WORD_RE.fullmatch(base or "-") or not _HEBREW_RE.search(base):
        return [word]
    forms = [base]
    # Prefixes are peeled for Solr only where they are almost surely clitics:
    # ו and a run ending in the article ה (ה, וה, שה, מה …). Peeling מ / ש / ב
    # off any word would ask for "כרזים" when someone typed "מכרזים".
    for i in range(1, min(MAX_PREFIX, len(base) - 3) + 1):
        prefix = base[:i]
        if any(c not in PREFIX_LETTERS for c in prefix):
            break
        if prefix == "ו" or prefix.endswith("ה"):
            forms.append(base[i:])
    # The barest form first after the typed word's own: it is the one most
    # likely to appear in a title ("והחלקות" → חלקה before החלקה).
    forms = forms[:1] + sorted(forms[1:], key=len)
    out: list[str] = [word]
    for form in forms:
        root = stem(form)
        if len(root) < 2:
            continue
        for ending in _endings_of(form):
            variant = _surface(root + ending)
            if variant not in out:
                out.append(variant)
            if len(out) >= limit:
                return out
    return out


def _surface(word: str) -> str:
    """Restore the final-letter form a real Hebrew word ends with."""
    if word and word[-1] in _TO_FINAL:
        return word[:-1] + _TO_FINAL[word[-1]]
    return word


# ── indexing and scoring ────────────────────────────────────────────────────


@dataclass
class Field:
    """One searchable field of a document, pre-analysed once at build time."""
    text: str                                   # normalised full text
    words: frozenset[str]
    stems: frozenset[str]
    keys: frozenset[str]

    @classmethod
    def of(cls, *texts: str | None) -> "Field":
        norm = " ".join(normalize(t) for t in texts if t)
        words = frozenset(_WORD_RE.findall(norm))
        return cls(
            text=norm,
            words=words,
            stems=frozenset(stem(w) for w in words),
            keys=frozenset(k for w in words for k in keys(w)),
        )


@dataclass
class Doc:
    """A document's analysed fields. ``fields`` maps a FIELD_WEIGHTS name to a Field."""
    fields: dict[str, Field]
    title_words: tuple[str, ...] = ()

    @classmethod
    def build(cls, *, title: str | None, tags=(), org=(), description: str | None = None,
              files=(), ids=()) -> "Doc":
        return cls(
            fields={
                "title": Field.of(title),
                "tags": Field.of(*tags),
                "org": Field.of(*org),
                "description": Field.of(description),
                "files": Field.of(*files),
                "ids": Field.of(*ids),
            },
            title_words=tuple(tokens(title)),
        )


@dataclass
class Query:
    """A query analysed once, with its typo candidates resolved against a vocabulary."""
    raw: str
    words: tuple[str, ...]
    fuzzy: list[dict[str, float]] = field(default_factory=list)

    @classmethod
    def parse(cls, q: str, vocabulary: "Vocabulary | None" = None) -> "Query":
        words = tuple(tokens(q))
        fuzzy = [vocabulary.near(w) if vocabulary else {} for w in words]
        return cls(raw=q, words=words, fuzzy=fuzzy)


class Vocabulary:
    """Every distinct word of the indexed documents, with its trigrams, so a
    typo is resolved to real words once per query instead of once per document."""

    def __init__(self, words=()):
        self._trigrams: dict[str, frozenset[str]] = {}
        self.add(words)

    def add(self, words) -> None:
        for w in words:
            if len(w) >= FUZZY_MIN_LEN - 1 and w not in self._trigrams:
                self._trigrams[w] = trigrams(w)

    def near(self, word: str) -> dict[str, float]:
        """{vocabulary word: similarity} for words close to ``word``."""
        if len(word) < FUZZY_MIN_LEN:
            return {}
        tq = trigrams(word)
        out = {}
        for w, tw in self._trigrams.items():
            inter = len(tq & tw)
            if not inter:
                continue
            sim = inter / (len(tq) + len(tw) - inter)
            if sim >= FUZZY_MIN:
                out[w] = sim
        return out


def match_level(word: str, fuzzy: dict[str, float], f: Field) -> float:
    """How well one normalised query word matches one field (0 = not at all)."""
    if not f.text:
        return 0.0
    if word in f.words:
        return EXACT
    if stem(word) in f.stems:
        return STEM
    if keys(word) & f.keys:
        return CLITIC
    if len(word) >= 2 and any(w.startswith(word) for w in f.words):
        return PARTIAL
    if word in f.text:
        return SUBSTRING
    best = max((sim for w, sim in fuzzy.items() if w in f.words), default=0.0)
    return FUZZY_WEIGHT * best


@dataclass
class Score:
    total: float
    fields: set[str]          # fields where some query word matched


def score(query: Query, doc: Doc) -> Score:
    """The relevance of ``doc`` for ``query`` (see the module docstring)."""
    if not query.words:
        return Score(0.0, set())
    total = 0.0
    hit_fields: set[str] = set()
    title_hits = 0
    for word, fuzzy in zip(query.words, query.fuzzy or [{}] * len(query.words)):
        best, best_field = 0.0, None
        for name, f in doc.fields.items():
            level = match_level(word, fuzzy, f)
            if level and FIELD_WEIGHTS[name] * level > best:
                best, best_field = FIELD_WEIGHTS[name] * level, name
        if not best:
            return Score(0.0, set())        # every word must match somewhere
        total += best
        hit_fields.add(best_field)
        # A typo match does not make the title "about" the query.
        title_hits += best_field == "title" and best >= FIELD_WEIGHTS["title"] * SUBSTRING
    if doc.title_words == query.words:
        total += EXACT_TITLE_BONUS
    elif _contains_run(doc.title_words, query.words):
        total += PHRASE_BONUS
        if doc.title_words[:len(query.words)] == query.words:
            total += START_BONUS
    if title_hits and doc.title_words:
        total += COVERAGE_WEIGHT * min(1.0, title_hits / len(doc.title_words))
    return Score(total, hit_fields)


def rank_ckan_results(q: str, results: list[dict]) -> list[dict]:
    """data.gov.il results re-ordered by ``score`` over their own fields.

    Solr's order is kept among equals (the sort is stable), and a result the
    scorer cannot place — Solr matched it on a field we do not see — goes last
    rather than being dropped."""
    docs = [
        Doc.build(
            title=r.get("title"),
            tags=[t.get("display_name") or t.get("name") for t in r.get("tags") or [] if isinstance(t, dict)],
            org=[(r.get("organization") or {}).get("title"), (r.get("organization") or {}).get("name")],
            description=r.get("notes"),
            files=[res.get("name") for res in r.get("resources") or [] if isinstance(res, dict)],
            ids=[r.get("name")],
        )
        for r in results
    ]
    vocabulary = Vocabulary(w for d in docs for f in d.fields.values() for w in f.words)
    query = Query.parse(q, vocabulary)
    scores = [score(query, d).total for d in docs]
    order = sorted(range(len(results)), key=lambda i: -scores[i])
    return [results[i] for i in order]


def _contains_run(haystack: tuple[str, ...], needle: tuple[str, ...]) -> bool:
    n = len(needle)
    return n > 0 and any(haystack[i:i + n] == needle for i in range(len(haystack) - n + 1))
