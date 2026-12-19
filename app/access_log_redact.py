"""Keep credentials in query strings out of uvicorn's access log.

uvicorn logs every request line with its full query string. Several of ours
carry a secret there: the OAuth callbacks (``/api/mcp/google/callback?code=…
&state=…``, ``/admin/login?code=…``), and any client that puts a key or token
in the URL. The access log is shipped to the host's log store and kept, so
those values are replaced with ``[redacted]`` before the line is formatted.
"""
from __future__ import annotations

import logging
import re

REDACTED_PARAMS = ("code", "state", "token", "access_token", "refresh_token",
                   "key", "api_key")

_PARAM_RE = re.compile(
    r"(?P<lead>[?&;](?:" + "|".join(re.escape(p) for p in REDACTED_PARAMS) + r")=)"
    r"(?P<val>[^&#;\s\"]*)",
    re.IGNORECASE,
)


def redact_query(text: str) -> str:
    """``text`` with the values of the sensitive query parameters replaced."""
    if "?" not in text:
        return text
    return _PARAM_RE.sub(lambda m: m.group("lead") + "[redacted]", text)


class RedactQueryFilter(logging.Filter):
    """Rewrites the request-line argument of an access-log record in place.

    uvicorn.access records carry the path as one of ``record.args`` (format
    ``'%s - "%s %s HTTP/%s" %d'``); the message itself is a constant."""

    def filter(self, record: logging.LogRecord) -> bool:
        args = record.args
        if isinstance(args, tuple) and args:
            record.args = tuple(redact_query(a) if isinstance(a, str) else a for a in args)
        elif isinstance(record.msg, str):
            record.msg = redact_query(record.msg)
        return True


def install() -> None:
    """Attach the filter to ``uvicorn.access`` once. Logger filters survive
    uvicorn's dictConfig (it replaces handlers, not filters)."""
    logger = logging.getLogger("uvicorn.access")
    if not any(isinstance(f, RedactQueryFilter) for f in logger.filters):
        logger.addFilter(RedactQueryFilter())
