"""The script-src policy of the SPA shell, derived from the shell itself.

The built index.html runs three kinds of script: the module bundle from
/assets (``'self'``), gtag.js from www.googletagmanager.com, and two small
inline scripts (the theme-before-first-paint snippet and the gtag bootstrap).
Inline scripts are allowed by hash, and the hashes are computed from the shell
the server actually serves, read once at boot, so editing index.html can never
leave the policy describing an older file.

Sent as Content-Security-Policy-Report-Only for now: the browser reports what
the policy would block (in the console) without blocking it. Once a release
has run without reports it can move into the enforced header in app/main.py.
"""
from __future__ import annotations

import base64
import hashlib
import re

SCRIPT_HOSTS = ("https://www.googletagmanager.com",)

# Inline <script> elements: no src attribute. Data blocks (JSON-LD and other
# non-JavaScript types) are not executed, so CSP does not govern them.
_SCRIPT_RE = re.compile(r"<script(?P<attrs>[^>]*)>(?P<body>.*?)</script>", re.DOTALL | re.IGNORECASE)
_TYPE_RE = re.compile(r"""\btype\s*=\s*["']?([^"'\s>]+)""", re.IGNORECASE)
_JS_TYPES = {"", "text/javascript", "application/javascript", "module"}


def inline_script_hashes(html: str) -> list[str]:
    """CSP source expressions ('sha256-…') for every executable inline script."""
    out: list[str] = []
    for m in _SCRIPT_RE.finditer(html):
        attrs = m.group("attrs")
        if re.search(r"\bsrc\s*=", attrs, re.IGNORECASE):
            continue
        t = _TYPE_RE.search(attrs)
        if (t.group(1).lower() if t else "") not in _JS_TYPES:
            continue
        digest = hashlib.sha256(m.group("body").encode("utf-8")).digest()
        expr = "'sha256-" + base64.b64encode(digest).decode() + "'"
        if expr not in out:
            out.append(expr)
    return out


def spa_script_policy(html: str) -> str:
    sources = ["'self'", *inline_script_hashes(html), *SCRIPT_HOSTS]
    return "script-src " + " ".join(sources) + "; object-src 'none'; base-uri 'self'"
