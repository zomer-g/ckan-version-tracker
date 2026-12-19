"""Error text that is safe to show the public.

``tracked_datasets.last_error`` is part of every public dataset response, and
its writers store raw exception text: ``f"{type(exc).__name__}: {exc}"``. That
text can carry a presigned R2 URL (its query string is a live credential for
as long as it is valid), a URL with a user:password, or a SQLAlchemy error's
``[SQL: …]`` / ``[parameters: …]`` blocks with the statement and the row it
was writing. The full text stays in the server log, where every writer also
logs it; what is stored and served is the redacted version.
"""
from __future__ import annotations

import re
from urllib.parse import urlsplit, urlunsplit

MAX_PUBLIC_ERROR_CHARS = 2000

_URL_RE = re.compile(r"\b[a-zA-Z][a-zA-Z0-9+.-]*://[^\s'\"<>()\[\]{}]+")
# SQLAlchemy: "... [SQL: <statement>]\n[parameters: <row>]\n(Background on this
# error at: https://sqlalche.me/e/20/xxxx)". The statement itself can hold "]",
# so a block runs to the Background note, or to the end of the text.
_SQL_BLOCK_RE = re.compile(
    r"\[(?:SQL|parameters):.*?(?:\(Background on this error at: [^)]*\)|$)", re.DOTALL)
# Postgres DETAIL lines name the key values that clashed (a row's contents).
_DETAIL_LINE_RE = re.compile(r"^\s*DETAIL:.*$", re.MULTILINE)


class PublicMessageError(RuntimeError):
    """An error whose message was written for the person who will read it
    ("this is not a publication page", "the site did not answer in time").
    Routes may show its message; any other exception's text is logged and
    answered generically."""


def _redact_url(m: re.Match) -> str:
    url = m.group(0)
    try:
        parts = urlsplit(url)
    except ValueError:
        return "[url]"
    netloc = parts.netloc
    if "@" in netloc:
        netloc = "…@" + netloc.rsplit("@", 1)[1]
    query = "…" if parts.query else ""
    if netloc == parts.netloc and not query:
        return url
    return urlunsplit((parts.scheme, netloc, parts.path, query, ""))


def public_error_text(text: str | None, limit: int = MAX_PUBLIC_ERROR_CHARS) -> str | None:
    """``text`` with credentials, query strings and SQL blocks removed, capped
    at ``limit`` characters. ``None`` and ``""`` pass through unchanged."""
    if not text:
        return text
    out = _SQL_BLOCK_RE.sub("[SQL omitted]", str(text))
    out = _DETAIL_LINE_RE.sub("", out)
    out = _URL_RE.sub(_redact_url, out)
    out = out.strip()
    if len(out) > limit:
        out = out[: limit - 1] + "…"
    return out
