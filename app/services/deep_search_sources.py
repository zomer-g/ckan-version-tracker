"""The source registry for "שאלות לעם" — the cross-source deep search.

Single source of truth for the חיפוש רוחבי gateway. Each entry describes ONE
searchable corpus: which MCP server holds it, which tool searches it, how to
build that tool's arguments from a free-text query, WHERE in the tool payload
the result array lives, and how to normalize each raw row into the one card
shape the page renders.

Ported from the ``cross-source-search`` package of zomer-g/shomrim-dashboard,
with one structural change: there, every source was a remote MCP server reached
over HTTP. Here the v1 sources are all servers of THIS process, so they are
dispatched in-process (see deep_search.LocalTransport) — no network hop, no
loopback through Cloudflare, no service token, no cold start. The remote
transport still exists so adding TAG-IT / OCOI / BudgetKey later is an entry in
this file plus one env var.

``results_path`` is per-source ON PURPOSE — OVER's five MCP servers do not agree
on the key holding the rows. All four spellings are live:

    search_datasets / search / search_protocols / search_mmm →  "items"
    search_events                                            →  "events"
    list_tables                                              →  "tables"
    query_dataset_rows                                       →  "rows"

Hardcoding "items" would leave the יומנים and טבלאות columns silently empty —
they would look like "no results" rather than like a bug.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

# ── shared helpers ──────────────────────────────────────────────────────────

_WS = re.compile(r"\s+")


def truncate(s: Any, n: int = 220) -> str:
    """Collapse whitespace and cut to n chars with an ellipsis."""
    if s is None:
        return ""
    t = _WS.sub(" ", str(s)).strip()
    return t if len(t) <= n else t[: n - 1].rstrip() + "…"


def join_parts(*parts: Any, sep: str = " · ") -> str:
    """Join the non-empty parts — the standard way we build a card snippet."""
    return sep.join(str(p).strip() for p in parts if p is not None and str(p).strip())


def _balance_marks(s: str) -> str:
    """Drop a highlight marker left dangling by truncation.

    Snippets carry «…» around the match. Cutting one to length can leave an
    opener with no closer, which the client would render as an unterminated
    highlight swallowing the rest of the line.
    """
    if not s or "«" not in s:
        return s
    if s.count("«") > s.count("»"):
        return s[: s.rfind("«")].rstrip() + "…"
    return s


def first_of(row: dict, *keys: str) -> Any:
    """First present, non-empty value among keys. Corpora disagree on column
    names (the corporate registries alone use three different conventions), so
    normalizers name candidates rather than assume one."""
    for k in keys:
        v = row.get(k)
        if v is not None and str(v).strip() != "":
            return v
    return None


def iso_date(v: Any) -> str | None:
    """Best-effort YYYY-MM-DD out of the several date spellings in the corpora.

    Handles ISO strings/timestamps, DD/MM/YYYY (the CKAN registries) and
    M/D/YYYY h:mm:ss AM (the cooperatives registry). Returns None rather than
    guessing — a wrong date on a card is worse than no date.
    """
    if v is None:
        return None
    s = str(v).strip()
    if not s:
        return None
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})", s)
    if m:
        return m.group(0)
    # DOTS are unambiguous here: the מבקר library writes DD.MM.YYYY, so
    # 08.05.2018 is 8 May, never 5 August.
    m = re.match(r"^(\d{1,2})\.(\d{1,2})\.(\d{4})", s)
    if m:
        d, mo, y = int(m.group(1)), int(m.group(2)), int(m.group(3))
        return f"{y:04d}-{mo:02d}-{d:02d}" if 1 <= mo <= 12 else None
    # SLASHES are genuinely mixed across these corpora: the cooperatives feed
    # writes US M/D/YYYY ("3/1/2020 12:00:00 AM"). Read month-first, unless the
    # first number cannot be a month.
    m = re.match(r"^(\d{1,2})/(\d{1,2})/(\d{4})", s)
    if m:
        a, b, y = int(m.group(1)), int(m.group(2)), int(m.group(3))
        mo, d = (b, a) if a > 12 else (a, b)
        return f"{y:04d}-{mo:02d}-{d:02d}" if 1 <= mo <= 12 else None
    return None


def date_args(f: dict, from_key: str = "date_from", to_key: str = "date_to") -> dict:
    """Map the shared date-range filter onto a tool's own argument names."""
    out: dict = {}
    if f.get("date_from"):
        out[from_key] = f["date_from"]
    if f.get("date_to"):
        out[to_key] = f["date_to"]
    return out


def year_args(f: dict) -> dict:
    out: dict = {}
    for k in ("year_from", "year_to"):
        if f.get(k):
            try:
                out[k] = int(f[k])
            except (TypeError, ValueError):
                pass
    return out


# ── types ───────────────────────────────────────────────────────────────────

# The value format each filter type accepts — published by /sources so an API
# or MCP caller can build a valid request without reading this file, and
# enforced by deep_search_filters.validate_value.
FILTER_FORMATS = {
    "text": "free text, up to 100 characters",
    "date": "YYYY-MM-DD",
    "number": "integer",
    "select": "one of options[].value",
}


@dataclass(frozen=True)
class Filter:
    """One user-facing control, declared by the backend and rendered generically.

    ``strict`` applies to selects only: True means the value MUST be one of
    ``options``; False means the options are a suggestion list and any value of
    the same shape is accepted (the מידע לעם publisher list is read from the
    live catalog, so a static list here can never be complete).
    """
    id: str
    label: str
    type: str = "text"                       # text | date | number | select
    options: tuple[dict, ...] = ()           # [{"value","label"}] for select
    strict: bool = True
    help: str = ""

    def as_dict(self, source_id: str | None = None) -> dict:
        d = {"id": self.id, "label": self.label, "type": self.type,
             "format": FILTER_FORMATS.get(self.type, ""),
             "param": f"f_{self.id}"}
        if source_id:
            # The namespaced spelling — needed when one request names several
            # sources that declare the same filter id with different meanings
            # (``dataset`` is a registry on תאגידים and a report type on מבקר).
            d["scoped_param"] = f"f_{source_id}.{self.id}"
        if self.options:
            d["options"] = [dict(o) for o in self.options]
        if self.type == "select":
            d["strict"] = self.strict
        if self.help:
            d["help"] = self.help
        return d


@dataclass(frozen=True)
class Card:
    """The one shape every source normalizes to.

    Length is capped HERE rather than in each normalizer. These corpora contain
    free-text fields with no size discipline — one Ocal event's `participants`
    is a 1,200-character attendee list — and a single such row would otherwise
    blow out the column it lands in. Capping centrally means a new source cannot
    reintroduce the problem by forgetting to truncate.
    """
    title: str
    snippet: str = ""
    url: str | None = None
    date: str | None = None
    badges: tuple[str, ...] = ()

    MAX_TITLE = 180
    # Roomier than the title because this is where the match context lives —
    # the point of a hit inside a 300-page protocol is the sentence around it.
    # The extra headroom over the ~220-char window also absorbs the highlight
    # markers without eating into the text.
    MAX_SNIPPET = 320
    MAX_BADGE = 40

    def __post_init__(self):
        object.__setattr__(self, "title", truncate(self.title, self.MAX_TITLE))
        object.__setattr__(self, "snippet", _balance_marks(
            truncate(self.snippet, self.MAX_SNIPPET)))
        object.__setattr__(
            self, "badges",
            tuple(truncate(b, self.MAX_BADGE) for b in self.badges if b))

    def as_dict(self) -> dict:
        return {"title": self.title, "snippet": self.snippet, "url": self.url,
                "date": self.date, "badges": list(self.badges)}


DATE_RANGE = (
    Filter("date_from", "מתאריך", "date"),
    Filter("date_to", "עד תאריך", "date"),
)
YEAR_RANGE = (
    Filter("year_from", "משנה", "number"),
    Filter("year_to", "עד שנה", "number"),
)
SOURCE_TYPE = Filter("source_type", "סוג מקור", "select", (
    {"value": "", "label": "הכול"},
    {"value": "ckan", "label": "CKAN (data.gov.il)"},
    {"value": "scraper", "label": "סקרייפר"},
    {"value": "govmap", "label": "GovMap"},
))


@dataclass(frozen=True)
class Source:
    """One column on the page.

    Transport is exactly one of ``local`` (a server in this process) or
    ``mcp_url`` (a remote MCP endpoint). ``run`` is the escape hatch for a
    source that needs several tool calls merged into one column; when it is set,
    ``tool``/``results_path``/``normalize`` are unused.
    """
    id: str
    name: str
    color: str
    attribution: dict
    build_args: Callable[[str, int, dict], dict]
    normalize: Callable[[dict], Card | None] | None = None
    tool: str = ""
    results_path: str = "items"
    # transport
    local: str | None = None                 # over | sql | cbs | knesset | ocal
    mcp_url: str | None = None
    token_env: str | None = None
    public: bool = False
    # Session-style MCP server: needs initialize → Mcp-Session-Id before any
    # tools/call. Ours and TAG-IT's are stateless; מפתח התקציב is not.
    handshake: bool = False
    # Held by someone else. Surfaced in the UI as a "מקור חיצוני" marker so a
    # reader is never left thinking OVER produced the row.
    external: bool = False
    # The backend parses "phrases", -exclusions and OR itself (TAG-IT does —
    # measured, see deep_search_query). Such a source gets the user's query
    # verbatim and its results are NOT re-filtered here: it searched full
    # document bodies, so a match may legitimately sit outside the snippet we
    # can see, and filtering on what we can see would drop real hits.
    native_operators: bool = False
    # Per-source ceiling, overriding settings.deep_search_source_timeout.
    #
    # The global 25s was set for OUR in-process servers, which answer in ~1-2s.
    # Measured against TAG-IT on 2026-08-12: a plain AND on the protocols scope
    # is 3.5s, but a PHRASE on the same scope is 21.7s, ממ״מ's AND is 24.5s and
    # a מבקר phrase is 24.2s — the corpus is searched as text, and phrase
    # matching over 22k documents is simply slower. Three of those are inside a
    # second of the ceiling, so the column did not fail, it flickered: the same
    # query returned 234 hits earlier today and "המקור לא הספיק לענות בזמן"
    # three times in a row later. A margin that thin is indistinguishable from
    # an outage to whoever is reading the page.
    timeout_s: float | None = None
    # The cut-off the BACKEND applies to itself, when it has told us of one.
    #
    # This is not our ceiling (timeout_s) — it is the point past which the
    # backend abandons its own query. TAG-IT runs a 25s statement_timeout and,
    # when it trips, answers 200 with zero rows rather than an error. That is
    # indistinguishable from "nothing matched" unless we look at the clock, and
    # measured on 2026-08-14 it mattered: "מכרז" returned 2,103 hits in 1.3s
    # while "ביטחון" returned 0 in 26.1s, and the phrase "תקציב הביטחון"
    # returned 112 while the same two words unquoted returned 0 — an AND cannot
    # find less than the phrase inside it. Both zeros were the timeout.
    #
    # A genuine zero is the CHEAPEST full-text query there is: nothing matches
    # the index, so no candidate document is ever loaded. A slow zero is a
    # contradiction, and run_source reports it as one.
    upstream_timeout_s: float | None = None
    # The settings attribute holding this source's TAG-IT scope id, when it has
    # one. The sources endpoint uses it to ask the service what the corpus
    # actually covers, instead of repeating a hand-written claim that ages.
    scope_setting: str | None = None
    run: Callable[..., Awaitable[dict]] | None = None
    filters: tuple[Filter, ...] = ()
    active: bool = True
    hint: str = ""                           # one line under the column head

    @property
    def server(self) -> str:
        """Grouping key for the client: sources on the SAME server are run one
        after another, different servers concurrently. For local sources that is
        the module key, so פרוטוקולים and ממ״מ (both on the knesset server) do
        not hit the same append-DB pool at once."""
        if self.local:
            return self.local
        if self.mcp_url:
            from urllib.parse import urlparse
            return urlparse(self.mcp_url).netloc or self.id
        return self.id

    def as_dict(self, *, configured: bool) -> dict:
        return {
            "id": self.id, "name": self.name, "color": self.color,
            "attribution": dict(self.attribution), "server": self.server,
            "local": self.local, "public": self.public, "configured": configured,
            "external": self.external, "hint": self.hint,
            "native_operators": self.native_operators,
            "filters": [f.as_dict(self.id) for f in self.filters] or None,
        }


# ── normalizers ─────────────────────────────────────────────────────────────

def _n_dataset(r: dict) -> Card | None:
    title = r.get("title")
    if not title:
        return None
    badges = [b for b in (r.get("source_type"),) if b]
    vc = r.get("version_count")
    if vc:
        badges.append(f"{vc} גרסאות")
    return Card(
        title=truncate(title, 160),
        snippet=join_parts(r.get("organization"), *(r.get("tags") or [])[:3]),
        url=r.get("page_url") or r.get("source_url"),
        badges=tuple(truncate(b, 40) for b in badges),
    )


def _n_table(r: dict) -> Card | None:
    tbl = r.get("table")
    if not tbl:
        return None
    # The table NAME used to lead, on the reasoning that it is the actionable
    # identifier (it is what you type into /data). That was the wrong trade for
    # a search result: "govmap_22_bd519a1c_f6a7046f" tells a reader nothing
    # about whether this row answers their question, and the heading is the one
    # line they scan. The human title leads; the identifier stays a badge, so it
    # is still there the moment they have decided the row is worth using.
    badges = [tbl]
    if r.get("schema"):
        badges.append(r["schema"])
    if r.get("est_rows"):
        badges.append(f"~{int(r['est_rows']):,} שורות")
    matched = r.get("matched_columns") or []
    return Card(
        title=truncate(r.get("title") or tbl, 160),
        snippet=join_parts(
            r.get("organization"),
            ("עמודות תואמות: " + ", ".join(matched[:4])) if matched else None,
        ),
        url=r.get("page_url") or r.get("source_url"),
        badges=tuple(truncate(b, 40) for b in badges),
    )


def _n_cbs(r: dict) -> Card | None:
    title = r.get("title") or r.get("title_en")
    if not title:
        return None
    years = join_parts(r.get("year_start"), r.get("year_end"), sep="–")
    badges = [b for b in (r.get("section"), r.get("item_type")) if b]
    if years:
        badges.append(years)
    return Card(
        title=truncate(title, 160),
        snippet=truncate(r.get("summary") or join_parts(*(r.get("subject_tags") or [])[:4])),
        url=r.get("page_url") or r.get("over_url"),
        badges=tuple(truncate(b, 40) for b in badges),
    )


def _money(v, currency) -> str | None:
    try:
        n = float(v)
    except (TypeError, ValueError):
        return None
    cur = (currency or "").strip().upper()
    sym = {"ILS": "₪", "USD": "$", "EUR": "€"}.get(cur)
    amount = f"{n:,.0f}"
    return f"{sym}{amount}" if sym else (f"{amount} {cur}" if cur else amount)


def _n_engagement(r: dict) -> Card | None:
    """One row of a דוח התקשרויות. The heading is what was bought and from whom
    — the question a reader brings — and the card links to the row's page on
    OVER, which itself links to the Excel file on gov.il and the version."""
    supplier = first_of(r, "supplier_name")
    purpose = first_of(r, "purpose", "budget_item_desc")
    if not (supplier or purpose):
        return None
    title = join_parts(purpose, supplier, sep=" — ") if purpose and supplier else (purpose or supplier)
    period = None
    if r.get("report_year"):
        period = (f"רבעון {r['report_quarter']} {r['report_year']}" if r.get("report_quarter")
                  else str(r["report_year"]))
    return Card(
        title=truncate(title, 160),
        snippet=join_parts(r.get("publisher"), r.get("procurement_method"),
                           r.get("exemption_reason"),
                           f"ח\"פ {r['supplier_id']}" if r.get("supplier_id") else None),
        url=r.get("page_url") or r.get("source_url"),
        date=iso_date(r.get("order_date")),
        badges=tuple(b for b in (
            _money(r.get("order_value"), r.get("currency")),
            f"הדוח האחרון: {period}" if period and (r.get("appearances") or 1) > 1 else period,
            f"ב-{r['appearances']} דוחות" if (r.get("appearances") or 1) > 1 else None,
        ) if b),
    )


def _n_odata(r: dict) -> Card | None:
    """One מידע לעם dataset.

    The badge carries the PUBLISHING organization, which on this catalog is
    whoever filed the freedom-of-information request — not the authority that
    produced the data. Showing it is the honest thing; labelling it "מקור" would
    misattribute a ministry's document to the requester who obtained it.
    """
    title = r.get("title") or r.get("name")
    if not title:
        return None
    n = r.get("num_resources")
    badges = [b for b in (r.get("organization"),) if b]
    if isinstance(n, int) and n:
        badges.append(f"{n} קבצים" if n > 1 else "קובץ אחד")
    fmts = [f for f in dict.fromkeys(
        (res.get("format") for res in (r.get("resources") or []) if isinstance(res, dict))) if f]
    if fmts:
        badges.append(" · ".join(fmts[:3]))
    return Card(
        title=truncate(title, 160),
        snippet=truncate(r.get("notes") or ""),
        url=r.get("url"),
        date=iso_date(r.get("metadata_modified") or r.get("metadata_created")),
        badges=tuple(badges),
    )


def _n_protocol(r: dict) -> Card | None:
    committee = r.get("committee_name")
    knesset = r.get("knessetnum")
    title = committee or (f"ועדה {r.get('committee_id')}" if r.get("committee_id") else None)
    if not title:
        return None
    badges = []
    if knesset:
        badges.append(f"כנסת {knesset}")
    if r.get("file_format"):
        badges.append(str(r["file_format"]))
    return Card(
        title=truncate(title, 160),
        snippet=join_parts("פרוטוקול ועדה", r.get("startdate")),
        # file_url is the protocol itself on the Knesset server; session_url is
        # the sitting's page. Prefer the document.
        url=r.get("file_url") or r.get("session_url") or r.get("over_url"),
        date=iso_date(r.get("startdate")),
        badges=tuple(truncate(b, 40) for b in badges),
    )


def _n_mmm(r: dict) -> Card | None:
    title = r.get("title")
    if not title:
        return None
    badges = [b for b in (r.get("doc_type"), r.get("author")) if b]
    return Card(
        title=truncate(title, 160),
        snippet=truncate(r.get("abstract") or r.get("keywords")),
        url=r.get("pdf_url") or r.get("incident_url"),
        date=iso_date(r.get("date")),
        badges=tuple(truncate(b, 40) for b in badges),
    )


def _n_event(r: dict) -> Card | None:
    title = r.get("title")
    if not title:
        return None
    links = r.get("links") or {}
    badges = [b for b in (r.get("source_name"),) if b]
    return Card(
        title=truncate(title, 160),
        snippet=join_parts(r.get("location"), r.get("participants")),
        url=links.get("ocal_view") or links.get("ckan_dataset") or r.get("dataset_link"),
        date=iso_date(r.get("event_date") or r.get("start_time")),
        badges=tuple(truncate(b, 40) for b in badges),
    )


# ── the תאגידים column: three registries merged ─────────────────────────────
# Each corporate registry uses its OWN column names — the companies register is
# Hebrew, the cooperatives register is English, and the amutot register is
# Hebrew but spelled differently again. Verified against live rows; do not
# "simplify" to one set of names.
CORPORATE_REGISTRIES: tuple[dict, ...] = (
    {"dataset_id": "cc6286ac-5bd5-4930-a7a2-44df22863e77", "label": "רשם החברות",
     "name": ("שם חברה", "שם באנגלית"), "number": ("מספר חברה",),
     "status": ("סטטוס חברה",), "kind": ("סוג תאגיד",), "place": ("שם עיר",)},
    {"dataset_id": "73f3cd78-ef41-4f2e-90c6-64ecbfc6e9a9", "label": "עמותות",
     "name": ("שם עמותה בעברית", "שם עמותה באנגלית"), "number": ("מספר עמותה",),
     "status": ("סטטוס עמותה",), "kind": ("סיווג פעילות ענפי",), "place": ("כתובת - ישוב",)},
    {"dataset_id": "59360419-13ac-4a8e-8dce-f6f6b89a3beb", "label": "אגודות שיתופיות",
     "name": ("Name",), "number": ("Identity",),
     "status": ("StatusDesc",), "kind": ("PrimaryType",), "place": ("TownName",)},
)

CORPORATE_FILTER = Filter("dataset", "מרשם", "select", tuple(
    [{"value": "", "label": "כל המרשמים"}]
    + [{"value": d["dataset_id"], "label": d["label"]} for d in CORPORATE_REGISTRIES]
))


def _corporate_row(row: dict, spec: dict, page_url: str | None) -> Card | None:
    name = first_of(row, *spec["name"])
    if not name:
        return None
    number = first_of(row, *spec["number"])
    badges = [spec["label"]]
    for key in ("status", "kind"):
        v = first_of(row, *spec[key])
        if v:
            badges.append(str(v))
    return Card(
        title=truncate(name, 160),
        snippet=join_parts(
            (f"מספר תאגיד {number}" if number else None),
            first_of(row, *spec["place"]),
        ),
        # Every row links to the dataset's page on OVER rather than to an
        # invented per-entity URL: these registries publish no stable public
        # entity page, and a fabricated link is worse than a correct general one.
        url=page_url,
        badges=tuple(truncate(b, 40) for b in badges),
    )


# dataset_id -> archive table. A registry's table changes only when its layout
# does, so it is read once per process (an hour at most) instead of holding an
# app-DB connection on every search.
_CORPORATE_TABLES: dict[str, tuple[float, str]] = {}
_CORPORATE_TABLE_TTL_S = 3600.0


async def _corporate_table(dataset_id: str) -> str:
    import time
    import uuid

    from sqlalchemy import select

    from app.database import async_session
    from app.models.tracked_dataset import TrackedDataset
    from app.services import append_tables

    hit = _CORPORATE_TABLES.get(dataset_id)
    if hit and time.monotonic() - hit[0] < _CORPORATE_TABLE_TTL_S:
        return hit[1]
    async with async_session() as db:
        d = (await db.execute(select(TrackedDataset).where(
            TrackedDataset.id == uuid.UUID(dataset_id)))).scalar_one_or_none()
        if d is None:
            raise ValueError("מאגר לא נמצא")
        tables = await append_tables.resolve_tables(d, db)
    table = tables[0]["table"]
    _CORPORATE_TABLES[dataset_id] = (time.monotonic(), table)
    return table


async def _run_corporate(call, q: str, limit: int, filters: dict) -> dict:
    """Query the three corporate registries and merge them into one column.

    Ported from the reference's ``over-entities`` entry, including its rule that
    a total failure must RAISE rather than return an empty column — otherwise a
    dead append-DB reads to the user as "no such company".
    """
    import asyncio

    wanted = (filters or {}).get("dataset") or ""
    specs = [d for d in CORPORATE_REGISTRIES if not wanted or d["dataset_id"] == wanted]
    if not specs:
        specs = list(CORPORATE_REGISTRIES)
    per = max(3, -(-limit // len(specs)))

    from app.config import settings
    from app.services.deep_search import append_name_search

    base = (settings.app_base_url or "https://www.over.org.il").rstrip("/")

    async def one(spec: dict) -> list[Card]:
        # Not the query_dataset_rows tool: see append_name_search for the
        # measurements (17-24s and an app-DB connection held, against 1.3s).
        table = await _corporate_table(spec["dataset_id"])
        rows = await append_name_search(table, spec["name"], q, per)
        page_url = f"{base}/versions/{spec['dataset_id']}"
        out = []
        for r in rows[:per]:
            try:
                c = _corporate_row(r, spec, page_url)
            except Exception:  # noqa: BLE001 — one bad row must not empty the column
                c = None
            if c:
                out.append(c)
        return out

    settled = await asyncio.gather(*(one(s) for s in specs), return_exceptions=True)
    ok = [r for r in settled if not isinstance(r, BaseException)]
    if not ok:
        raise next(r for r in settled if isinstance(r, BaseException))
    results = [c for sub in ok for c in sub]
    return {"results": results, "total": len(results)}


# ── TAG-IT corpora: מבקר המדינה + החלטות הממשלה ─────────────────────────────
# Both live on the SAME tag-it.biz workspace as ממ״מ, differing only by scope,
# and reuse the tagit_mcp_token already in the environment. We go through
# tagit_mcp's own _rpc rather than the generic remote transport so this inherits
# its proven cold-start retry and its shape-agnostic normalizer — TAG-IT's
# document rows nest differently per corpus, which is exactly what _normalize
# was written to absorb.

def _n_tagit(d: dict) -> Card | None:
    title = d.get("title")
    if not title:
        return None
    badges = [b for b in (d.get("doc_type"),) if b]
    # The SNIPPET first, not the abstract: TAG-IT returns the text around the
    # match, and that is the whole reason to search document bodies. An abstract
    # describes the document; the snippet shows why THIS document answered THIS
    # query. Offsets are preferred over the pre-marked string — see
    # deep_search_query.mark_from_spans for why parsing «…» cannot be made safe.
    from app.services import deep_search_query as _dsq
    snippet = (_dsq.mark_from_spans(d.get("snippet_text"), d.get("highlights"))
               or d.get("snippet")
               or truncate(d.get("abstract") or ""))
    return Card(
        title=truncate(title, 160),
        snippet=snippet,
        # The publisher's file, not TAG-IT's SSO-gated viewer: this page is
        # anonymous, so a link that demands a login is a dead end.
        url=d.get("source_url") or d.get("link"),
        date=iso_date(d.get("date")),
        badges=tuple(badges),
    )


def _tagit_runner(scope_setting: str):
    async def run(call, q: str, limit: int, filters: dict) -> dict:
        from app.config import settings
        from app.services import tagit_mcp

        args = {"scope": int(getattr(settings, scope_setting)),
                "text_query": q, "page": 1, "size": max(1, min(limit, 50)),
                # Counting the whole match set costs about as much as finding
                # the page: measured by TAG-IT, skipping it took "תקציב הביטחון"
                # from 34.4s to 17.5s and "ועדת הכספים" from 21.1s to 11.0s.
                # A column here shows a handful of cards, and latency is what
                # forced the 60s ceiling — so we buy the speed and show the
                # number of cards instead of a corpus-wide count.
                "total_mode": "skip"}
        args.update(date_args(filters))
        result = await tagit_mcp._rpc(
            "tools/call", {"name": "search_documents", "arguments": args})
        payload = tagit_mcp._tool_payload(result)
        items, total = tagit_mcp._as_items_and_total(payload)
        cards: list[Card] = []
        for it in items:
            if not isinstance(it, dict):
                continue
            try:
                c = _n_tagit(tagit_mcp._normalize(it))
            except Exception:  # noqa: BLE001
                continue
            if c:
                cards.append(c)
        # A missing total is UNKNOWN, never zero. We asked for it to be skipped,
        # and TAG-IT also drops it (total_omitted / timed_out) when counting
        # would blow its budget. Reporting len(cards) there would state the page
        # size as if it were the whole answer — the "2 of 234" lie inverted.
        return {"results": cards, "total": total, "total_unknown": total is None}

    return run


# ── מבקר המדינה: OVER's own catalog of the reports ──────────────────────────
# The TAG-IT column above searches document BODIES; this one is OVER's own
# scrape of the State Comptroller's library — metadata + a link to the PDF
# rather than full text, but every report TYPE rather than the subset TAG-IT
# has imported.
#
# Do not write either one's coverage down here. Both move: TAG-IT re-imports
# (scope 13 went 981 → 6,168 → 6,851 → 9,074 documents in four days, now
# 1949-2026), and this catalog grew by 7,971 rows when the scraper's page walk
# was fixed (govil-scraper ed6db15 — it had been giving up on a 192-page gap
# and publishing a confident weekly version of 387 volumes out of 1,825). The
# live number comes from tagit_meta.coverage_label; a test forbids a year
# literal in any scope-backed hint.

# Addressed by their idx-mirror TABLE, not by dataset_id: these corpora have no
# ``append_`` table, so query_dataset_rows resolves a name that does not exist
# and answers zero rows without erroring. See deep_search.idx_text_search.
MEVAKER_DATASETS: tuple[dict, ...] = (
    {"table": "mevaker_annual_12077e64_930bcb01", "label": "דוחות שנתיים",
     "ds": "930bcb01-26b4-4d3e-a179-eb1a7d7e8e0e"},
    {"table": "mevaker_local_government_55aa6126_7484e444", "label": "ביקורת על השלטון המקומי",
     "ds": "7484e444-d33c-4ecb-8f0b-bb14db2b3b92"},
    {"table": "mevaker_special_0dafb68d_2e052782", "label": "דוחות מיוחדים",
     "ds": "2e052782-7170-4c35-a095-913f92241460"},
    {"table": "mevaker_local_elections_funding_224da9e6_e1caf35f", "label": "מימון בחירות ברשויות",
     "ds": "e1caf35f-24da-440e-8741-432f8201f829"},
    {"table": "mevaker_studies_a22d3742_cc50a099", "label": "עיונים, מאמרים, ספרים",
     "ds": "cc50a099-013a-4639-9531-eaa87fa5dc66"},
    {"table": "mevaker_party_funding_b3a5060d_3c2671aa", "label": "מימון מפלגות",
     "ds": "3c2671aa-1fcc-42bf-afe0-bbb0e3cc1e1b"},
    {"table": "mevaker_ombudsman_25059dda_ace3e717", "label": "דוחות נציב תלונות הציבור",
     "ds": "ace3e717-1924-408c-8fef-311211647099"},
    {"table": "mevaker_unions_eb5d1524_e808abed", "label": "ביקורת על האיגודים",
     "ds": "e808abed-db33-41f9-8423-0557b6c91d9d"},
    {"table": "mevaker_primaries_funding_683675f3_424b6993", "label": "מימון בחירות מקדימות",
     "ds": "424b6993-3ce8-4368-b89b-b1882760ad5c"},
    # Re-listed 2026-08-11 after the enumeration fix proved the type is not
    # empty (it was de-listed on a truncated scan). Small but current: 3 rows,
    # both 2026, including a multi-national audit of government AI readiness.
    {"table": "mevaker_international_9546ba7e_1d7401a7", "label": "דוחות בינלאומיים",
     "ds": "1d7401a7-b91f-4825-ba12-3d79e00e4588"},
)

_MEVAKER_COLUMNS = ("title", "group_name", "main_audit_obj", "publication_name",
                    "publish_date", "report_url", "pdf_url")
_MEVAKER_SEARCH_IN = ("title", "group_name", "publication_name")
# publish_date is TEXT in DD.MM.YYYY, so a plain sort would order by day first.
_MEVAKER_ORDER = ('right("publish_date", 4) DESC NULLS LAST, '
                  'substr("publish_date", 4, 2) DESC, substr("publish_date", 1, 2) DESC')

MEVAKER_FILTER = Filter("dataset", "סוג הדוח", "select", tuple(
    [{"value": "", "label": "כל סוגי הדוחות"}]
    + [{"value": d["table"], "label": d["label"]} for d in MEVAKER_DATASETS]
))


def _mevaker_row(r: dict, spec: dict) -> Card | None:
    title = r.get("title")
    if not title:
        return None
    badges = [spec["label"]]
    pub = r.get("publication_name")
    if pub and pub != spec["label"]:
        badges.append(str(pub))
    return Card(
        title=truncate(title, 160),
        snippet=join_parts(r.get("group_name"), r.get("main_audit_obj")),
        # report_url is the report's page in the library; the PDF is the
        # fallback when a task has no page of its own.
        url=r.get("report_url") or r.get("pdf_url"),
        date=iso_date(r.get("publish_date")),
        badges=tuple(badges),
    )


async def _run_mevaker_catalog(call, q: str, limit: int, filters: dict) -> dict:
    """Search OVER's nine מבקר mirror tables and merge them into one column.

    Ignores ``call``: these corpora live in the idx schema with no append_
    table, so there is no MCP tool that can read them (see
    deep_search.idx_text_search for why, and for the safety argument).
    """
    import asyncio

    from app.services.deep_search import idx_text_search

    wanted = (filters or {}).get("dataset") or ""
    specs = [d for d in MEVAKER_DATASETS if not wanted or d["table"] == wanted] \
        or list(MEVAKER_DATASETS)
    per = max(2, -(-limit // len(specs)))

    async def one(spec: dict) -> list[Card]:
        rows = await idx_text_search(spec["table"], _MEVAKER_COLUMNS,
                                     _MEVAKER_SEARCH_IN, _MEVAKER_ORDER, q, per)
        out = []
        for r in rows:
            try:
                c = _mevaker_row(r, spec)
            except Exception:  # noqa: BLE001
                c = None
            if c:
                out.append(c)
        return out

    settled = await asyncio.gather(*(one(s) for s in specs), return_exceptions=True)
    ok = [r for r in settled if not isinstance(r, BaseException)]
    if not ok:
        raise next(r for r in settled if isinstance(r, BaseException))
    results = [c for sub in ok for c in sub]
    return {"results": results, "total": len(results)}


# ── מפתח התקציב (BudgetKey) — external, public, session-style MCP ───────────
# Four datasets merged into one column. Field names below are verified against
# live DatasetFullTextSearch responses, not inferred.

def _ils(v) -> str | None:
    try:
        n = float(v)
    except (TypeError, ValueError):
        return None
    if n >= 1e9:
        return f"₪{n / 1e9:.1f} מיליארד"
    if n >= 1e6:
        return f"₪{n / 1e6:.0f} מיליון"
    if n >= 1e3:
        return f"₪{n / 1e3:.0f} אלף"
    return f"₪{n:.0f}"


def _n_ob_entity(r: dict) -> Card | None:
    if not r.get("entity_name"):
        return None
    return Card(title=r["entity_name"],
                snippet=join_parts(r.get("entity_kind__he"),
                                   _ils(r.get("received_amount")) and
                                   f"קיבל {_ils(r.get('received_amount'))}"),
                url=r.get("item_url"), badges=("ישויות",))


def _n_ob_budget(r: dict) -> Card | None:
    if not r.get("title"):
        return None
    return Card(title=r["title"],
                snippet=join_parts(r.get("code"), r.get("year-range")),
                url=r.get("item_url"), badges=("סעיפי תקציב",))


def _n_ob_support(r: dict) -> Card | None:
    name = r.get("receiver_entity_name")
    if not name:
        return None
    return Card(title=name,
                snippet=join_parts(r.get("purpose"), r.get("supporting_ministry")),
                url=r.get("item_url"),
                date=(str(r["__approval_year"]) if r.get("__approval_year") else None),
                badges=("תמיכות",))


def _n_ob_contract(r: dict) -> Card | None:
    name = r.get("supplier_entity_name")
    if not name:
        return None
    return Card(title=name,
                snippet=join_parts(r.get("purpose"), r.get("purchasing_ministry"),
                                   _ils(r.get("executed") or r.get("volume"))),
                url=r.get("item_url"),
                date=(str(r["start_year"]) if r.get("start_year") else None),
                badges=("התקשרויות",))


OBUDGET_DATASETS: tuple[dict, ...] = (
    {"id": "entities_data", "label": "ישויות", "norm": _n_ob_entity},
    {"id": "budget_items_data", "label": "סעיפי תקציב", "norm": _n_ob_budget},
    {"id": "supports_transactions_data", "label": "תמיכות", "norm": _n_ob_support},
    {"id": "contracts_data", "label": "התקשרויות", "norm": _n_ob_contract},
)

# FALLBACK ONLY. The live list of publishers comes from the catalog itself
# (odata_meta.organizations, filled in by the /sources endpoint) — there are 44,
# and shipping this shortlist as the whole filter made the other 36 unreachable
# from the UI. These eight remain so that an unreachable odata degrades to a
# smaller menu rather than to an empty control.
ODATA_ORGS: tuple[dict, ...] = (
    {"value": "hatzlacha", "label": "עמותת הצלחה"},
    {"value": "zomer", "label": "גיא זומר"},
    {"value": "freedom-of-information-israel", "label": "התנועה לחופש המידע"},
    {"value": "jerusalem_muni", "label": "עיריית ירושלים"},
    {"value": "transparency-coalition", "label": "קואליציית השקיפות"},
    {"value": "tolaat", "label": "תולעת המשפט"},
    {"value": "haifa_city", "label": "עיריית חיפה"},
    {"value": "keren", "label": "שקוף"},
)

ODATA_ORG_FILTER = Filter("organization", "גוף מפרסם", "select", tuple(
    [{"value": "", "label": "כל הגופים"}] + [dict(o) for o in ODATA_ORGS]
), strict=False, help="מזהה (slug) של הגוף המפרסם. /sources ממלא את הרשימה "
                      "המלאה מהקטלוג החי; ערך שאינו ברשימה מתקבל אף הוא.")

OBUDGET_FILTER = Filter("dataset", "מאגר", "select", tuple(
    [{"value": "", "label": "כל המאגרים"}]
    + [{"value": d["id"], "label": d["label"]} for d in OBUDGET_DATASETS]
))


async def _run_obudget(call, q: str, limit: int, filters: dict) -> dict:
    """Query the four BudgetKey datasets and merge them into one column.

    SEQUENTIALLY, on purpose. This server serves one request at a time per MCP
    session: firing the four concurrently makes the whole column hang until the
    timeout, while one after another costs ~3s in total. Do not "optimise" this
    into a gather without re-measuring against the live endpoint.
    """
    wanted = (filters or {}).get("dataset") or ""
    specs = [d for d in OBUDGET_DATASETS if not wanted or d["id"] == wanted] \
        or list(OBUDGET_DATASETS)
    per = max(2, -(-limit // len(specs)))

    results: list[Card] = []
    failures: list[BaseException] = []
    for spec in specs:
        try:
            payload = await call("DatasetFullTextSearch", {"dataset": spec["id"], "q": q})
        except Exception as e:  # noqa: BLE001 — one dead dataset ≠ a dead column
            failures.append(e)
            continue
        for r in (payload.get("search_results") or [])[:per]:
            try:
                c = spec["norm"](r)
            except Exception:  # noqa: BLE001
                c = None
            if c:
                results.append(c)
    if failures and len(failures) == len(specs):
        # Everything failed — surface it as an error rather than as "no results".
        raise failures[0]
    return {"results": results, "total": len(results)}


# ── the registry ────────────────────────────────────────────────────────────

_OVER_ATTR = {"text": "נתוני מטא-דאטה מעובדים של גרסאות לעם — היסטוריית הגרסאות של מאגרים ממשלתיים.",
              "href": "https://www.over.org.il"}

SOURCES: tuple[Source, ...] = (
    Source(
        id="datasets", name="מאגרי מידע במעקב", color="#044E66",
        attribution=_OVER_ATTR, local="over", tool="search_datasets",
        results_path="items", hint="מאגרים שגרסאות לעם עוקבת אחריהם",
        filters=(SOURCE_TYPE, Filter("tag", "תגית", help="שם תגית מדויק (ללא תלות ברישיות), למשל: כנסת 25")),
        build_args=lambda q, limit, f: {
            "query": q, "limit": limit,
            **({"source_type": f["source_type"]} if f.get("source_type") else {}),
            **({"tag": f["tag"]} if f.get("tag") else {}),
        },
        normalize=_n_dataset,
    ),
    Source(
        id="tables", name="טבלאות במסד הנתונים", color="#0C5468",
        attribution={"text": "קטלוג הטבלאות של קונסולת ה-SQL הציבורית של גרסאות לעם.",
                     "href": "https://www.over.org.il/data"},
        local="sql", tool="list_tables", results_path="tables",
        hint="טבלאות שאפשר לתשאל ב-/data",
        filters=(Filter("schema", "סכימה", "select", (
            {"value": "", "label": "כל הסכימות"},
            {"value": "public", "label": "public — מאגרים במעקב"},
            {"value": "knesset", "label": "knesset — מראת הכנסת"},
            {"value": "idx", "label": "idx — אינדקסי אוספים"},
            {"value": "odata", "label": "odata — מידע לעם"},
            {"value": "ocal", "label": "ocal — יומן לעם"})), SOURCE_TYPE),
        build_args=lambda q, limit, f: {
            "q": q, "limit": limit,
            **({"schema": f["schema"]} if f.get("schema") else {}),
            **({"source_type": f["source_type"]} if f.get("source_type") else {}),
        },
        normalize=_n_table,
    ),
    Source(
        id="cbs", name="הלמ״ס", color="#134E7A",
        attribution={"text": "אינדקס תוכן מעובד של אתר הלמ״ס (cbs.gov.il) — מטא-דאטה בלבד.",
                     "href": "https://www.over.org.il/cbs"},
        local="cbs", tool="search", results_path="items",
        hint="פרסומים ולוחות של הלשכה המרכזית לסטטיסטיקה",
        filters=YEAR_RANGE + (Filter("file_type", "סוג קובץ", help="סיומת קובץ, למשל xlsx או pdf"),),
        build_args=lambda q, limit, f: {
            "q": q, "limit": limit, **year_args(f),
            **({"file_type": f["file_type"]} if f.get("file_type") else {}),
        },
        normalize=_n_cbs,
    ),
    Source(
        id="protocols", name="פרוטוקולי ועדות הכנסת", color="#1F4E79",
        attribution={"text": "מראה מעובדת של נתוני ODATA של הכנסת; תוכן הפרוטוקול נשאר בשרת הכנסת.",
                     "href": "https://www.over.org.il/knesset"},
        local="knesset", tool="search_protocols", results_path="items",
        hint="ישיבות ועדה — מטא-דאטה וקישור לקובץ",
        filters=(Filter("knesset_num", "מספר כנסת", "number", help="למשל 25"),) + DATE_RANGE,
        build_args=lambda q, limit, f: {
            "q": q, "limit": limit, **date_args(f),
            **({"knesset_num": int(f["knesset_num"])} if str(f.get("knesset_num") or "").isdigit() else {}),
        },
        normalize=_n_protocol,
    ),
    Source(
        id="mmm", name="מסמכי ממ״מ", color="#2A4A72",
        attribution={"text": "קטלוג מעובד של מרכז המחקר והמידע של הכנסת; המסמך המלא בשרת הכנסת.",
                     "href": "https://www.over.org.il/knesset?tab=mmm"},
        local="knesset", tool="search_mmm", results_path="items",
        hint="מחקרי מרכז המחקר והמידע של הכנסת",
        filters=YEAR_RANGE + (Filter("author", "מחבר", help="שם מחבר או מאשר (חלקי)"), Filter("doc_type", "סוג מסמך", help="למשל: מסמך רקע")),
        build_args=lambda q, limit, f: {
            "q": q, "limit": limit, **year_args(f),
            **({"author": f["author"]} if f.get("author") else {}),
            **({"doc_type": f["doc_type"]} if f.get("doc_type") else {}),
        },
        normalize=_n_mmm,
    ),
    Source(
        id="ocal", name="יומני בעלי תפקידים", color="#065B76",
        attribution={"text": "נתונים מעובדים (זיהוי ישויות והצלבות) של יומן לעם — יומני פגישות של בעלי תפקידים.",
                     "href": "https://www.over.org.il/projects/ocal"},
        local="ocal", tool="search_events", results_path="events",
        hint="פגישות מיומני נבחרי ציבור",
        filters=DATE_RANGE + (Filter("location", "מיקום", help="מקום הפגישה (חלקי)"), Filter("participants", "משתתפים", help="שם משתתף (חלקי)")),
        build_args=lambda q, limit, f: {
            "q": q, "limit": limit, **date_args(f, "from_date", "to_date"),
            **({"location": f["location"]} if f.get("location") else {}),
            **({"participants": f["participants"]} if f.get("participants") else {}),
        },
        normalize=_n_event,
    ),
    Source(
        id="mevaker_reports", name="מבקר המדינה — קטלוג הדוחות", color="#035887",
        attribution={"text": "סריקה של גרסאות לעם לספריית מבקר המדינה — מטא-דאטה "
                             "וקישור לדוח המלא באתר המבקר.",
                     "href": "https://www.mevaker.gov.il/subjects"},
        # Grouped with the SQL server because that is the store it actually
        # reads (the idx mirror), not the app DB.
        local="sql", hint="כל סוגי הדוחות · מטא-דאטה וקישור ל-PDF",
        filters=(MEVAKER_FILTER,),
        build_args=lambda q, limit, f: {},   # unused — run() drives this source
        run=_run_mevaker_catalog,
    ),
    Source(
        # Deliberately separate from the catalog column: this one searches the
        # document TEXT, but the TAG-IT workspace holds only the 2018-19
        # local-government slice. The hint says so — a user who searches 2023
        # here and gets nothing must know why.
        # The coverage note here was WRONG until 2026-08-12: it said "local
        # government, 2018–2019 only", which described the first page of one
        # query rather than the corpus. Measured: ~981 documents spanning
        # 1989–2019 (78 in 1989-99, 409 in 2000-09, 324 in 2010-17, 74 in
        # 2018-19). What is true is the CEILING — nothing after 24.06.2019,
        # because the import was taken from OVER's own corpus back when the
        # scraper's enumeration bug had frozen it there.
        id="mevaker", name="מבקר המדינה — טקסט מלא", color="#075884",
        attribution={"text": "מקור חיצוני: מסמכי מבקר המדינה כפי שנסרקו ונותחו ב-TAG-IT; "
                             "המסמך המלא באתר המבקר. טווח הכיסוי מוצג לצד שם העמודה "
                             "ונקרא מהשירות עצמו.",
                     "href": "https://tag-it.biz"},
        mcp_url="https://tag-it.biz/mcp", token_env="TAGIT_MCP_TOKEN", external=True,
        native_operators=True, timeout_s=60.0, upstream_timeout_s=25.0,
        hint="חיפוש בגוף המסמך",
        filters=DATE_RANGE,
        build_args=lambda q, limit, f: {},   # unused — run() drives this source
        scope_setting="tagit_mevaker_scope",
        run=_tagit_runner("tagit_mevaker_scope"),
    ),
    Source(
        id="protocols_text", name="פרוטוקולי ועדות — טקסט מלא", color="#294D6B",
        attribution={"text": "מקור חיצוני: פרוטוקולי ועדות הכנסת כפי שנסרקו ונותחו ב-TAG-IT; "
                             "הפרוטוקול המלא בשרת הכנסת. הכיסוי חלקי ואינו כולל את כל הכנסות.",
                     "href": "https://tag-it.biz"},
        mcp_url="https://tag-it.biz/mcp", token_env="TAGIT_MCP_TOKEN", external=True,
        native_operators=True, timeout_s=60.0, upstream_timeout_s=25.0,
        hint="חיפוש בתוך דברי הדיון",
        # Withheld while TAG-IT's date backfill ran (a 2010–2026 range then
        # accounted for ~2,353 of 22,034 documents). Restored 14.08.2026 after
        # re-measuring: 2015–2026 now returns all 22,034. The registry declares
        # the intent; tagit_meta.dates_usable withdraws the filter on its own if
        # the corpus ever stops being able to honour it.
        filters=DATE_RANGE,
        build_args=lambda q, limit, f: {},   # unused — run() drives this source
        scope_setting="tagit_protocols_scope",
        run=_tagit_runner("tagit_protocols_scope"),
    ),
    Source(
        id="mmm_text", name="מסמכי ממ״מ — טקסט מלא", color="#33496A",
        attribution={"text": "מקור חיצוני: מסמכי מרכז המחקר והמידע של הכנסת כפי שנסרקו "
                             "ונותחו ב-TAG-IT; המסמך המלא בשרת הכנסת.",
                     "href": "https://tag-it.biz"},
        mcp_url="https://tag-it.biz/mcp", token_env="TAGIT_MCP_TOKEN", external=True,
        native_operators=True, timeout_s=60.0, upstream_timeout_s=25.0,
        hint="חיפוש בתוך גוף המחקר",
        # Restored 2026-08-12. It was withheld while 59 of 60 hits came back
        # undated; TAG-IT has since populated the field (the values were there
        # all along, written as "02 ביולי 2026", which their numeric parser had
        # been rejecting silently). Re-measured before restoring: 529 hits in
        # 2010-2015, 490 in 2016-2020, 235 in 2024-2026, every date inside the
        # range asked for.
        filters=DATE_RANGE,
        build_args=lambda q, limit, f: {},   # unused — run() drives this source
        scope_setting="tagit_mmm_scope",
        run=_tagit_runner("tagit_mmm_scope"),
    ),
    Source(
        id="gov_decisions", name="החלטות הממשלה", color="#5B21B6",
        attribution={"text": "מקור חיצוני: מאגר החלטות הממשלה כפי שנסרק ונותח ב-TAG-IT; "
                             "ההחלטה המלאה באתר gov.il.",
                     "href": "https://tag-it.biz"},
        mcp_url="https://tag-it.biz/mcp", token_env="TAGIT_MCP_TOKEN", external=True,
        native_operators=True, timeout_s=60.0, upstream_timeout_s=25.0,
        hint="חיפוש בתוך גוף ההחלטות",
        filters=DATE_RANGE,
        build_args=lambda q, limit, f: {},   # unused — run() drives this source
        scope_setting="tagit_gov_decisions_scope",
        run=_tagit_runner("tagit_gov_decisions_scope"),
    ),
    Source(
        id="obudget", name="מפתח התקציב", color="#873E07",
        attribution={
            "text": "מקור חיצוני ומידע מעובד: הנתונים נאספים ומעובדים על-ידי מפתח "
                    "התקציב (obudget.org) — לא על-ידי גרסאות לעם. ישויות, סעיפי "
                    "תקציב, תמיכות והתקשרויות.",
            "href": "https://next.obudget.org",
        },
        mcp_url="https://next.obudget.org/mcp", public=True, handshake=True,
        external=True,
        hint="ישויות · סעיפי תקציב · תמיכות · התקשרויות",
        filters=(OBUDGET_FILTER,),
        build_args=lambda q, limit, f: {},   # unused — run() drives this source
        run=_run_obudget,
    ),
    Source(
        id="odata", name="מידע לעם", color="#0C5E58",
        attribution={
            "text": "מקור חיצוני ומידע מעובד: קטלוג מידע לעם (odata.org.il) — "
                    "ברובו תשובות לבקשות חופש מידע שפורסמו על-ידי המבקשים. "
                    "הקבצים מאוחסנים באתר המקור, לא בגרסאות לעם.",
            "href": "https://www.odata.org.il",
        },
        # Dispatched in-process through OVER's own odata MCP server, which is a
        # pass-through to odata.org.il's public CKAN — so `local` here means
        # "no network hop to reach the TOOL", not "the data is ours".
        local="odata", tool="search_datasets", results_path="items",
        external=True,
        hint="בקשות חופש מידע ומסמכים שהתקבלו בעקבותיהן",
        filters=(ODATA_ORG_FILTER,),
        build_args=lambda q, limit, f: {
            "query": q, "limit": limit,
            **({"organization": f["organization"]} if f.get("organization") else {}),
        },
        normalize=_n_odata,
    ),
    Source(
        id="engagements", name="דוחות התקשרויות", color="#7A3E00",
        attribution={"text": "נתונים מעובדים: דוחות ההתקשרויות הרבעוניים של משרדי הממשלה "
                             "(מאגר התשובות ב-gov.il), מאוחדים לטבלה אחת. כל שורה מקושרת "
                             "לקובץ האקסל המקורי ולגרסה בגרסאות לעם.",
                     "href": "https://www.over.org.il/projects/engagements"},
        local="over", tool="search_engagements", results_path="items",
        hint="מי קיבל כסף ממשרדי הממשלה, על מה, ובאיזה הליך",
        filters=YEAR_RANGE + (Filter("publisher", "משרד מפרסם", help="שם המשרד המפרסם (חלקי), למשל: משרד הבריאות"),
                              Filter("exempt", "רק בפטור ממכרז", "select", (
                                  {"value": "", "label": "הכול"},
                                  {"value": "1", "label": "רק בפטור"}))),
        build_args=lambda q, limit, f: {
            "q": q, "limit": limit, "sort": "value_desc", **year_args(f),
            **({"publisher": f["publisher"]} if f.get("publisher") else {}),
            **({"exempt": True} if f.get("exempt") else {}),
        },
        normalize=_n_engagement,
    ),
    Source(
        id="entities", name="תאגידים", color="#003647",
        attribution={"text": "שורות מתוך מרשמי התאגידים הרשמיים כפי שנשמרו בגרסאות לעם.",
                     "href": "https://www.over.org.il/data"},
        local="over", hint="רשם החברות · עמותות · אגודות שיתופיות",
        filters=(CORPORATE_FILTER,),
        build_args=lambda q, limit, f: {},   # unused — run() drives this source
        run=_run_corporate,
    ),
)

_BY_ID = {s.id: s for s in SOURCES}


def active_sources() -> list[Source]:
    return [s for s in SOURCES if s.active]


def source_by_id(sid: str) -> Source | None:
    s = _BY_ID.get(sid)
    return s if s and s.active else None


def resolve(ids: list[str] | None) -> list[Source]:
    """The requested subset, in registry order; empty/None ⇒ every active source."""
    if not ids:
        return active_sources()
    wanted = {i.strip() for i in ids if i.strip()}
    return [s for s in active_sources() if s.id in wanted]
