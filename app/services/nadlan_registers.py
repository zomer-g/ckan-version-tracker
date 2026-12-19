"""נדל"ן לעם — every גוש/חלקה register on the site, reached from a parcel.

The cubes in ``nadlan_layers`` are a hand-picked list: a GovMap layer joins it
when someone writes its dataset id into the registry. That left most of what
the site holds about a piece of ground out of reach. 88 datasets carry the
גוש/חלקה flag (``field_flags.has_parcel``, computed from column names) — the
appraisal-appeals decisions, the land-registry supervisors' verdicts, the
decisive-appraiser register, Jerusalem's building-licensing files, tree-felling
licences, cadastre notices — and about fifteen of them had a cube.

This module closes that gap without a list. Every flagged dataset whose table
names its גוש and חלקה in columns becomes a cube of its own, matched by the
cadastral NUMBERS (not by location: most of these registers have no geometry
at all). A dataset the hand-picked registry already covers is left to it, so a
layer is never listed twice.

How a parcel reaches the rows, cheaply:

    over_re_register_links   (dataset_id, tbl, row_hash, gush, helka)
                             one row per (source row, parcel) it names;
                             btree on (gush, helka)
    over_re_register_tables  one row per source table: which columns were read
                             as גוש / חלקה (and as its date), how many rows
                             linked, when, and a summary (parcels, matched,
                             unplaced_rows, last_date)

A lookup is one index probe on the links table for all registers at once; the
source rows themselves are fetched by their row hash only when a cube is
opened. Nothing is copied from the source but the hash and the two numbers.

The links are rebuilt nightly, after the field-flags recompute that decides
which datasets qualify, and once after boot for any table not yet built. Each
table is rebuilt inside one transaction (DELETE its links, INSERT the new ones),
so a reader sees either the old links or the new, never half.

Reading the numbers, in SQL, from whatever the source wrote:

* גוש — the first number in the value ("6638", "6638.0", "6638-1", "גוש 6638").
* חלקה — every number in the value, so a list ("12,13,14") links each parcel;
  a ``.0`` float tail is dropped first so "12.0" is 12, not 12 and 0.
* a from/to pair (``FromHelka`` … ``ToHelka``, מחלקה … עד חלקה) links the whole
  range when it is short (``MAX_RANGE``), its two ends otherwise.
* one combined column ("6638/12", "גוש 6638 חלקה 12") — its first number is the
  גוש and the rest are חלקות.
* a row with a גוש and no חלקה links to the whole block (``helka`` NULL), and is
  shown as a block-level match. A חלקה written as "0" is no חלקה: the row is a
  block-level match, never a link to חלקה 0 (in every reading above).

Each link also carries the row's date (``d``), when the table has a date
column (``detect_date_column``: ``*date*``, ``תאריך*``), parsed at build time
(``_date_sql``: ISO, DD/MM/YYYY, epoch milliseconds; anything else NULL, never
an error). It gives every register a ``last_date`` for a parcel, which
``/registers`` sorts by.
"""
from __future__ import annotations

import asyncio
import logging
import re
import time

import asyncpg

from app.services import append_store
from app.services.append_store import _qi

logger = logging.getLogger(__name__)

LINKS_TABLE = "over_re_register_links"
TABLES_TABLE = "over_re_register_tables"
ALL_TABLES = (LINKS_TABLE, TABLES_TABLE)

CUBE_PREFIX = "reg_"
GROUP = "רשומות לפי גוש/חלקה"

#: Rows per register a cube returns.
MAX_FEATURES = 25
#: A from/to חלקה pair wider than this links its start only: a far end is
#: usually a typo or a filler ("עד חלקה" = from + 5000), not a range.
MAX_RANGE = 200
#: חלקות read out of one list-valued cell, at most.
MAX_LIST = 200
#: Digits read as one number. A גוש is at most 6 today (401058); the סוג
#: בעלות register also writes 8-digit גושי שומה, which must stay whole so they
#: match nothing rather than a wrong block. 9 fits an int.
MAX_DIGITS = 9
#: A source table larger than this (by the planner's estimate) is not linked.
#: The largest register today is סוג בעלות בטאבו (~2.9M rows, ~2.9M links); the
#: cap is a guard against a future table that would swamp the links table.
MAX_TABLE_ROWS = 4_000_000
#: A table's rebuild may take this long (server side, and the client waits as
#: long: the pool's own command_timeout is 180 s, which the largest register,
#: ~2.9M rows, outlasts).
BUILD_TIMEOUT = "15min"
BUILD_TIMEOUT_S = 15 * 60

#: Datasets with a dedicated surface in נדל"ן לעם already — the deals register
#: (the envelope's deals block), the רמ"י tenders (their own cube and API), and
#: the parcel layer that IS the spine. Listing them again as registers would
#: show the same rows twice. The hand-picked spatial cubes are excluded on top
#: of these, from their registry (``covered_datasets``).
DEDICATED: frozenset[str] = frozenset({
    "fd06f5ae-8a4f-4120-b275-8a514ad23499",   # עסקאות נדל"ן — רשות המסים
    "9fc5bcdc-1a98-4b66-9c08-1965005216e7",   # מכרזי רמ"י — גושים וחלקות
    "22ec18eb-deda-41b9-85c8-431d85152e9b",   # מכרזי רמ"י — מתחמים
    "b252fc31-29cb-4a17-ac2e-2f22f8fa0878",   # מכרזי רמ"י (קוביית המכרזים)
    "ff3176b1-aafc-49c2-976d-ba25571e3564",   # חלקות shape — the spine
})


#: Registers linked even when the field-flags recompute does not mark them
#: גוש/חלקה (by the first eight hex digits of the dataset id): the land-registry
#: supervisors' verdicts are a map layer of מפה לעם (parcelref), and must not
#: vanish from it because a flag flipped.
ALWAYS: frozenset[str] = frozenset({"9628311a"})


def _always(dataset_id: str) -> bool:
    return dataset_id.replace("-", "")[:8].lower() in ALWAYS


# ── which columns hold the numbers ──
def _norm(col: str) -> str:
    """A column name compared for its meaning: lower-case, without the
    gov.il collectors' ``Data.`` prefix."""
    c = col.strip().lower()
    return c[5:] if c.startswith("data.") else c


_GUSH = re.compile(r"gush|block|גוש")
_HELKA = re.compile(r"helka|chelka|parcel|plot|חלקה|חלקות")
# A column that mentions a גוש or a חלקה but does not hold its NUMBER: a name,
# an area, a sub-block or suffix, a status, a count, an id, a text rendering.
_NOT_A_NUMBER = re.compile(
    r"name|שם|desc|status|type|סוג|area|שטח|forest|יער|sub|תת|suffi|count|"
    r"(^|_)n_|_nu$|show|_dis$|txt|text|key|match|link|taba|unique|lottery|"
    r"(^|[^a-z])id$|_id(_|$)|מספר זהות|יערני|אבו גוש|גוש עציון|גוש חלב|מחלקת|המחלקה")
_FROM = re.compile(r"from|^מ\s*חלק|^מחלקה$|^מ-")
_TO = re.compile(r"(^|[^a-z])to($|[^a-z])|^to_?(helka|chelka|parcel|plot|gush|block)|עד")


def _rank(c: str) -> tuple:
    """Prefer the plainest name: ``gush`` over ``gush_num_s``."""
    n = _norm(c)
    plain = n in {"gush", "block", "גוש", "מספר גוש", "gush_num", "gushnum",
                  "block_number", "blocknumber", "block_no", "helka", "chelka",
                  "parcel", "plot", "חלקה", "מספר חלקה", "parcel_number",
                  "parcelnumber", "helka_num"}
    return (0 if plain else 1, len(n), n)


_ORDINALS = (
    (1, re.compile(r"ראשון|ראשונה|first|rishon|(^|[^0-9])1$")),
    (2, re.compile(r"שני|שניה|שנייה|second|sheni|shni|(^|[^0-9])2$")),
    (3, re.compile(r"שלישי|שלישית|third|shlishi|(^|[^0-9])3$")),
)


def _ordinal(name: str) -> int | None:
    n = _norm(name)
    for k, rx in _ORDINALS:
        if rx.search(n):
            return k
    return None


def _pairs(gush: list[str], helka: list[str]) -> list[tuple[str, str]]:
    """Numbered גוש/חלקה pairs (גוש ראשון/חלקה ראשונה, גוש שני/חלקה שניה, …),
    in order, when a table names several parcels per row."""
    gs = {_ordinal(c): c for c in gush if _ordinal(c)}
    hs = {_ordinal(c): c for c in helka if _ordinal(c)}
    return [(gs[k], hs[k]) for k in sorted(gs) if k in hs]


def detect_columns(columns: list[str]) -> dict | None:
    """Which columns of a table carry its גוש and חלקה, or None when it has
    no usable גוש.

    Returns ``{"gush", "helka", "helka_to", "combined"}`` (each a column name
    or None), plus ``pairs`` when the row names several numbered parcels. ``combined`` is used when there is no separate גוש column, or no
    separate חלקה column beside it."""
    gush, helka, combined = [], [], []
    for c in columns:
        n = _norm(c)
        if _NOT_A_NUMBER.search(n):
            continue
        g, h = bool(_GUSH.search(n)), bool(_HELKA.search(n))
        if g and h:
            combined.append(c)
        elif g:
            if _TO.search(n):
                continue          # a גוש range's end — the start is enough
            gush.append(c)
        elif h:
            helka.append(c)
    if not gush:
        if combined:
            return {"gush": None, "helka": None, "helka_to": None,
                    "combined": sorted(combined, key=_rank)[0]}
        return None
    pairs = _pairs(gush, helka)
    if len(pairs) > 1:
        return {"gush": pairs[0][0], "helka": pairs[0][1], "helka_to": None,
                "combined": None, "pairs": pairs}
    froms = [c for c in helka if _FROM.search(_norm(c))]
    tos = [c for c in helka if _TO.search(_norm(c))]
    plain = [c for c in helka if c not in froms and c not in tos]
    helka_col = helka_to = None
    if plain:
        helka_col = sorted(plain, key=_rank)[0]
    elif froms:
        helka_col = sorted(froms, key=_rank)[0]
        if tos:
            helka_to = sorted(tos, key=_rank)[0]
    elif tos:
        helka_col = sorted(tos, key=_rank)[0]
    if helka_col is None and combined:
        # The חלקה lives only in a combined column (GUSH_NO next to GUSHHELKA
        # "30044/12"): read that one, whose first number is the גוש anyway.
        return {"gush": None, "helka": None, "helka_to": None,
                "combined": sorted(combined, key=_rank)[0]}
    return {"gush": sorted(gush, key=_rank)[0], "helka": helka_col,
            "helka_to": helka_to, "combined": None}


# ── which column holds the row's date ──
_DATE = re.compile(r"date|תאריך|taarich|tarich|(^|_)dt$")
# Not the row's date: bookkeeping stamps of OVER, the end of a validity, a
# deadline, a birth date.
_NOT_THE_DATE = re.compile(
    r"first_seen|last_seen|expir|valid_?(to|until)|סיום תוקף|siyum_tokef|בתוקף עד|"
    r"tokef_ad|תפוגה|אחרון להגשת|deadline|birth|לידה")
# What happened to the row, in the publisher's words: preferred.
_EVENT_DATE = re.compile(
    r"decision|החלטה|verdict|פסק|psak|judg|publi|פרסום|sign|חתימה|approv|אישור|issue|"
    r"הוצאה|הנפקה|נתינה|מתן|deal|עסקה|submit|הגשה|open|פתיחה|meeting|ישיבה|דיון|"
    r"start|begin|תחילת|tchilat")
# A stamp of the publisher's system, or an end: only when nothing else dates the row.
_LAST_RESORT_DATE = re.compile(
    r"update|עדכון|modif|edit|creat|יצירה|insert|enter|load|קליטה|דגימה|sys_|scrap|"
    r"(^|_)end|enddate|סיום|d_end")


def detect_date_column(columns: list[str]) -> str | None:
    """The column that dates a row, or None. ``*date*`` / ``תאריך*`` names
    only; an event's date (decision, publication, signature, deal, start...)
    before a plain one, and a system stamp (update, creation, sampling) or an
    end date last. A validity's end and a deadline never."""
    found = []
    for c in columns:
        n = _norm(c)
        if not _DATE.search(n) or _NOT_THE_DATE.search(n):
            continue
        tier = 2 if _LAST_RESORT_DATE.search(n) else 0 if _EVENT_DATE.search(n) else 1
        if n in ("date", "תאריך"):
            tier = 0
        found.append((tier, len(n), n, c))
    return min(found)[3] if found else None


def _date_sql(expr: str) -> str:
    """The value as a date, or NULL. Never raises: the parts are checked by
    the pattern first, and the day is added to the month's first (31/02 is
    the 3rd of March, not an error)."""
    v = f"btrim(({expr})::text)"
    iso = r"^([12][0-9]{3})-(0?[1-9]|1[0-2])-(0?[1-9]|[12][0-9]|3[01])([^0-9]|$)"
    dmy = r"^(0?[1-9]|[12][0-9]|3[01])[/.-](0?[1-9]|1[0-2])[/.-]([12][0-9]{3})([^0-9]|$)"
    ms = r"^[0-9]{11,13}(\.0+)?$"
    return (f"(CASE WHEN {v} ~ '{iso}' THEN (SELECT make_date(m[1]::int, m[2]::int, 1) "
            f"+ (m[3]::int - 1) FROM regexp_match({v}, '{iso}') AS m) "
            f"WHEN {v} ~ '{dmy}' THEN (SELECT make_date(m[3]::int, m[2]::int, 1) "
            f"+ (m[1]::int - 1) FROM regexp_match({v}, '{dmy}') AS m) "
            # nested, not AND: only CASE promises the pattern is checked first
            f"WHEN {v} ~ '{ms}' THEN (CASE WHEN split_part({v}, '.', 1)::bigint "
            f"BETWEEN 0 AND 4102444800000 "
            f"THEN (to_timestamp(split_part({v}, '.', 1)::bigint / 1000.0) "
            f"AT TIME ZONE 'Asia/Jerusalem')::date END) END)")


# ── the SQL that reads them ──
def _int_sql(expr: str) -> str:
    """The first number in a value, as an int; NULL when there is none or it
    is 0 (the registers write "0" for "no חלקה").

    Up to ``MAX_DIGITS`` digits are read whole: an 8-digit גוש שומה
    (10031015) stays itself and matches no parcel, instead of being cut to a
    7-digit number that only looks like a גוש."""
    return (f"NULLIF(NULLIF(substring(({expr})::text from "
            f"'([0-9]{{1,{MAX_DIGITS}}})'), '')::int, 0)")


def _numbers_sql(expr: str, max_digits: int) -> str:
    """Every number in a value, as rows ``m`` (text[]), a ``.0`` tail dropped."""
    return (f"regexp_matches(regexp_replace(coalesce(({expr})::text, ''), "
            f"'\\.0+(?![0-9])', '', 'g'), '[0-9]{{1,{max_digits}}}', 'g')")


def row_hash_sql(row_hash: str | None) -> str:
    """How a source row is identified: its own hash column, or — for the few
    mirror tables that have none — an md5 of the whole row."""
    return f"l.{_qi(row_hash)}::text" if row_hash else "md5(l::text)"


def link_select_sql(schema: str, table: str, cols: dict, row_hash: str | None,
                    current_only: bool, date_col: str | None = None) -> str:
    """``SELECT DISTINCT row_hash, gush, helka, d`` for one source table
    (``d``: the row's date from ``date_col``, or NULL)."""
    T = f"{_qi(schema)}.{_qi(table)}"
    rh = row_hash_sql(row_hash)
    cur = " AND l.last_seen IS NULL" if current_only else ""
    d = _date_sql(f"l.{_qi(date_col)}") if date_col else "NULL::date"
    if cols.get("pairs"):
        parts = [link_select_sql(schema, table, {"gush": g, "helka": h,
                                                 "helka_to": None, "combined": None},
                                 row_hash, current_only, date_col)
                 for g, h in cols["pairs"]]
        return ("SELECT DISTINCT row_hash, gush, helka, d FROM ("
                + "\n UNION ".join(parts) + "\n) u")
    if cols.get("combined"):
        c = f"l.{_qi(cols['combined'])}"
        txt = f"coalesce(({c})::text, '')"
        # "(3634:139,142,148)", "30086/323", "(1:2),(3:4)": each group is a
        # גוש and its חלקות. Anything else ("גוש 6638 חלקה 12"): the first
        # number is the גוש and the rest are חלקות.
        grp = rf"([0-9]{{1,{MAX_DIGITS}}})\s*[:/]\s*([0-9][0-9,\s]*)"
        return f"""
            SELECT DISTINCT {rh} AS row_hash, p.g AS gush, p.h AS helka, {d} AS d
            FROM {T} l
            CROSS JOIN LATERAL (
              SELECT m[1]::int AS g, NULLIF(x::int, 0) AS h
              FROM regexp_matches({txt}, '{grp}', 'g') AS m
              LEFT JOIN LATERAL (
                SELECT x FROM regexp_split_to_table(btrim(m[2], ' ,'), '[,\\s]+') AS x
                WHERE x ~ '^[0-9]{{1,6}}$' LIMIT {MAX_LIST}) xs ON true
              UNION ALL
              SELECT n.a[1], h.h FROM (SELECT ARRAY(
                  SELECT m[1]::int FROM {_numbers_sql(c, MAX_DIGITS)} AS m LIMIT {MAX_LIST})
                AS a) n
              LEFT JOIN LATERAL (SELECT x FROM unnest(n.a[2:{MAX_LIST}]) AS x
                                 WHERE x > 0) AS h(h) ON true
              WHERE {txt} !~ '[0-9]\\s*[:/]\\s*[0-9]'
            ) p
            WHERE p.g > 0 AND {rh} IS NOT NULL{cur}"""
    g = _int_sql(f"l.{_qi(cols['gush'])}")
    if cols.get("helka") and cols.get("helka_to"):
        f_ = _int_sql(f"l.{_qi(cols['helka'])}")
        t_ = _int_sql(f"l.{_qi(cols['helka_to'])}")
        helka = f"""
            LEFT JOIN LATERAL (
              SELECT generate_series(x.f, CASE WHEN x.t BETWEEN x.f AND x.f + {MAX_RANGE}
                                               THEN x.t ELSE x.f END) AS h
              FROM (SELECT {f_} AS f, {t_} AS t) x WHERE x.f IS NOT NULL
            ) hh ON true"""
    elif cols.get("helka"):
        c = f"l.{_qi(cols['helka'])}"
        helka = f"""
            LEFT JOIN LATERAL (
              SELECT m[1]::int AS h FROM {_numbers_sql(c, 6)} AS m
              WHERE m[1]::int > 0 LIMIT {MAX_LIST}
            ) hh ON true"""
    else:
        helka = " LEFT JOIN LATERAL (SELECT NULL::int AS h) hh ON true"
    return f"""
        SELECT DISTINCT {rh} AS row_hash, gg.g AS gush, hh.h AS helka, {d} AS d
        FROM {T} l
        CROSS JOIN LATERAL (SELECT {g} AS g) gg
        {helka}
        WHERE gg.g > 0 AND {rh} IS NOT NULL{cur}"""


# ── tables ──
_DDL = [
    f"""
    CREATE TABLE IF NOT EXISTS public.{_qi(LINKS_TABLE)} (
        dataset_id  text    NOT NULL,
        tbl         text    NOT NULL,      -- schema.table of the source
        row_hash    text    NOT NULL,
        gush        integer NOT NULL,
        helka       integer,               -- NULL: the row names the block only
        d           date                   -- the row's date (date_col), or NULL
    )
    """,
    f"ALTER TABLE public.{_qi(LINKS_TABLE)} ADD COLUMN IF NOT EXISTS d date",
    f"""CREATE INDEX IF NOT EXISTS {_qi(LINKS_TABLE + '_gh')}
        ON public.{_qi(LINKS_TABLE)} (gush, helka)""",
    f"""CREATE INDEX IF NOT EXISTS {_qi(LINKS_TABLE + '_src')}
        ON public.{_qi(LINKS_TABLE)} (dataset_id, tbl)""",
    f"""
    CREATE TABLE IF NOT EXISTS public.{_qi(TABLES_TABLE)} (
        dataset_id   text NOT NULL,
        tbl          text NOT NULL,
        title        text,
        gush_col     text,
        helka_col    text,
        helka_to_col text,
        combined_col text,
        row_hash_col text,
        source_rows  bigint,
        links        bigint,
        status       text,               -- ok | too_large | no_columns | failed
        note         text,
        built_at     timestamptz,
        duration_ms  bigint,
        PRIMARY KEY (dataset_id, tbl)
    )
    """,
    # the summary of a table's links (``_summary``), and its date column
    *[f"ALTER TABLE public.{_qi(TABLES_TABLE)} ADD COLUMN IF NOT EXISTS {c}"
      for c in ("date_col text", "parcels bigint", "matched bigint",
                "unplaced_rows bigint", "last_date date")],
]


async def ensure_tables() -> None:
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        for stmt in _DDL:
            await conn.execute(stmt)
    from app.services.index_mirror import _readonly_role
    role = _readonly_role()
    if role:
        async with pool.acquire() as conn:
            for t in ALL_TABLES:
                try:
                    await conn.execute(f"GRANT SELECT ON public.{_qi(t)} TO {_qi(role)}")
                except Exception:  # noqa: BLE001 — a missing role must not fail a build
                    logger.debug("registers: grant on %s failed", t, exc_info=True)


# ── which datasets ──
def covered_datasets() -> set[str]:
    """Datasets a hand-picked cube or a dedicated surface already shows."""
    from app.services import nadlan_layers
    return {d for c in nadlan_layers.registry() for d in c["datasets"]} | set(DEDICATED)


async def real_columns() -> dict[tuple[str, str], list[str]]:
    """{(schema, table): [column names]} for public and idx, straight from
    information_schema — every column, bookkeeping included. (The append_store
    column helpers hide ``row_hash``, which is exactly what is needed here.)"""
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT table_schema, table_name, column_name FROM information_schema.columns "
            "WHERE table_schema IN ('public', 'idx') "
            "ORDER BY table_schema, table_name, ordinal_position")
    out: dict[tuple[str, str], list[str]] = {}
    for r in rows:
        out.setdefault((r["table_schema"], r["table_name"]), []).append(r["column_name"])
    return out


def candidates(catalog: list[dict], covered: set[str] | None = None,
               real_columns: dict[tuple[str, str], list[str]] | None = None) -> list[dict]:
    """The source tables to link, from /data catalog records: every table of a
    ``has_parcel`` dataset not otherwise covered, whose גוש can be read.

    ``real_columns`` ({(schema, table): [names]}, from the database) is what
    the row hash, ``last_seen`` and the geometry are read from: the catalog
    hides bookkeeping columns, and without them a table's rows were matched
    by an md5 of the whole row (a full scan per lookup) and its superseded
    rows were linked too.

    Each: ``{dataset_id, schema, table, title, columns, cols, row_hash,
    current_only, est_rows}``."""
    covered = covered_datasets() if covered is None else covered
    out = []
    for rec in catalog:
        ds = rec.get("dataset_id")
        if not ds or ds in covered:
            continue
        if not (rec.get("field_flags") or {}).get("has_parcel") and not _always(ds):
            continue
        schema, table = rec.get("schema"), rec.get("table")
        if schema not in ("public", "idx") or not table:
            continue
        if schema == "public" and not table.startswith("append_"):
            continue
        names = [c["name"] if isinstance(c, dict) else str(c)
                 for c in rec.get("columns") or []]
        if real_columns is not None and (schema, table) in real_columns:
            names = real_columns[(schema, table)]
        row_hash = "_row_hash" if "_row_hash" in names else (
            "row_hash" if "row_hash" in names else None)
        cols = detect_columns(names)
        out.append({"dataset_id": ds, "schema": schema, "table": table,
                    "title": rec.get("title") or table, "columns": names,
                    "cols": cols, "row_hash": row_hash,
                    "date_col": detect_date_column(names),
                    "current_only": "last_seen" in names,
                    "has_geometry": "geom" in names or "geometry_wkt" in names,
                    "est_rows": rec.get("est_rows")})
    return out


# ── building ──
_building = False


def is_building() -> bool:
    return _building


async def _set_table(conn, c: dict, **fields) -> None:
    cols = c.get("cols") or {}
    await conn.execute(f"""
        INSERT INTO public.{_qi(TABLES_TABLE)} AS t
          (dataset_id, tbl, title, gush_col, helka_col, helka_to_col, combined_col,
           row_hash_col, source_rows, links, status, note, built_at, duration_ms,
           date_col, parcels, matched, unplaced_rows, last_date)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12, now(), $13, $14,$15,$16,$17,$18)
        ON CONFLICT (dataset_id, tbl) DO UPDATE SET
          title = EXCLUDED.title, gush_col = EXCLUDED.gush_col,
          helka_col = EXCLUDED.helka_col, helka_to_col = EXCLUDED.helka_to_col,
          combined_col = EXCLUDED.combined_col, row_hash_col = EXCLUDED.row_hash_col,
          source_rows = EXCLUDED.source_rows, links = EXCLUDED.links,
          status = EXCLUDED.status, note = EXCLUDED.note,
          built_at = EXCLUDED.built_at, duration_ms = EXCLUDED.duration_ms,
          date_col = EXCLUDED.date_col, parcels = EXCLUDED.parcels,
          matched = EXCLUDED.matched, unplaced_rows = EXCLUDED.unplaced_rows,
          last_date = EXCLUDED.last_date""",
        c["dataset_id"], f"{c['schema']}.{c['table']}", c["title"][:300],
        cols.get("gush"), cols.get("helka"), cols.get("helka_to"), cols.get("combined"),
        c.get("row_hash"), fields.get("source_rows"), fields.get("links"),
        fields["status"], fields.get("note"), fields.get("duration_ms"),
        c.get("date_col"), fields.get("parcels"), fields.get("matched"),
        fields.get("unplaced_rows"), fields.get("last_date"))


def planned_status(c: dict) -> str | None:
    """A table that will not be linked, and why — decided from its columns
    alone: ``no_columns`` (no readable גוש), ``block_layer`` (a map of blocks:
    a גוש and a geometry but no חלקה — גושים shape, תת"ג, מפתחות גושים — whose
    one row per block would show up on every parcel of it). None: link it."""
    cols = c.get("cols")
    if not cols:
        return "no_columns"
    if (c.get("has_geometry") and not cols.get("helka") and not cols.get("combined")
            and not cols.get("pairs")):
        return "block_layer"
    return None


def _cols_key(cols: dict | None, row_hash: str | None = None,
              date_col: str | None = None) -> tuple:
    cols = cols or {}
    return (cols.get("gush"), cols.get("helka"), cols.get("helka_to"), cols.get("combined"),
            row_hash, date_col)


def needs_build(c: dict, known: dict) -> bool:
    """For the after-boot run: a table never built, one that failed, or one
    whose columns or status the detection now reads differently (a fix to the
    detection reaches the live links on the next boot, not the next night)."""
    k = known.get((c["dataset_id"], f"{c['schema']}.{c['table']}"))
    if k is None or k["status"] == "failed":
        return True
    planned = planned_status(c)
    if planned:
        return k["status"] != planned
    if k["status"] == "ok" and k.get("parcels") is None:
        return True               # built before the summary existed
    return k["status"] != "ok" or _cols_key(c["cols"], c.get("row_hash"),
                                            c.get("date_col")) != (
        k["gush_col"], k["helka_col"], k["helka_to_col"], k["combined_col"],
        k.get("row_hash_col"), k.get("date_col"))


def summary_sql(c: dict) -> tuple[str, str]:
    """The two statements behind a table's summary (pure): over its links
    ($1 dataset, $2 tbl) -- distinct parcels named, how many of them are
    parcels the cadastre knows (over_re_parcels), rows linked and the last
    date not in the future; and the source's rows (current ones only on an
    append table), so ``unplaced_rows`` = rows that name no readable גוש."""
    from app.services.nadlan_index import PARCELS_TABLE
    links = f"""
        SELECT count(*) AS parcels,
               count(*) FILTER (WHERE EXISTS (
                   SELECT 1 FROM public.{_qi(PARCELS_TABLE)} p
                   WHERE p.gush = x.gush AND p.parcel = x.helka)) AS matched,
               (SELECT count(DISTINCT row_hash) FROM public.{_qi(LINKS_TABLE)}
                WHERE dataset_id = $1 AND tbl = $2) AS linked_rows,
               (SELECT max(d) FROM public.{_qi(LINKS_TABLE)}
                WHERE dataset_id = $1 AND tbl = $2 AND d <= current_date) AS last_date
        FROM (SELECT DISTINCT gush, helka FROM public.{_qi(LINKS_TABLE)}
              WHERE dataset_id = $1 AND tbl = $2 AND helka IS NOT NULL) x"""
    cur = " WHERE l.last_seen IS NULL" if c.get("current_only") else ""
    rows = f"SELECT count(*) FROM {_qi(c['schema'])}.{_qi(c['table'])} l{cur}"
    return links, rows


async def _summary(conn, c: dict, tbl: str) -> dict:
    links_sql, rows_sql = summary_sql(c)
    r = await conn.fetchrow(links_sql, c["dataset_id"], tbl, timeout=BUILD_TIMEOUT_S)
    total = await conn.fetchval(rows_sql, timeout=BUILD_TIMEOUT_S)
    return {"parcels": r["parcels"], "matched": r["matched"],
            "unplaced_rows": max(0, (total or 0) - (r["linked_rows"] or 0)),
            "last_date": r["last_date"]}


async def build_table(c: dict) -> dict:
    """Rebuild one source table's links, in one transaction."""
    tbl = f"{c['schema']}.{c['table']}"
    t0 = time.monotonic()
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        status = planned_status(c)
        if status:
            async with conn.transaction():
                await conn.execute(
                    f"DELETE FROM public.{_qi(LINKS_TABLE)} WHERE dataset_id = $1 AND tbl = $2",
                    c["dataset_id"], tbl)
                await _set_table(conn, c, status=status, links=0)
            return {"tbl": tbl, "status": status}
        est = await conn.fetchval(
            "SELECT reltuples::bigint FROM pg_class WHERE oid = to_regclass($1)",
            f"{_qi(c['schema'])}.{_qi(c['table'])}")
        if est is not None and est > MAX_TABLE_ROWS:
            async with conn.transaction():
                await conn.execute(
                    f"DELETE FROM public.{_qi(LINKS_TABLE)} WHERE dataset_id = $1 AND tbl = $2",
                    c["dataset_id"], tbl)
                await _set_table(conn, c, status="too_large", source_rows=est, links=0,
                                 note=f"more than {MAX_TABLE_ROWS:,} rows")
            return {"tbl": tbl, "status": "too_large", "rows": est}
        sel = link_select_sql(c["schema"], c["table"], c["cols"], c["row_hash"],
                              c["current_only"], c.get("date_col"))
        try:
            async with conn.transaction():
                await conn.execute(f"SET LOCAL statement_timeout = '{BUILD_TIMEOUT}'")
                await conn.execute(
                    f"DELETE FROM public.{_qi(LINKS_TABLE)} WHERE dataset_id = $1 AND tbl = $2",
                    c["dataset_id"], tbl)
                res = await conn.execute(
                    f"INSERT INTO public.{_qi(LINKS_TABLE)} "
                    f"(dataset_id, tbl, row_hash, gush, helka, d) "
                    f"SELECT $1, $2, s.row_hash::text, s.gush, s.helka, s.d FROM ({sel}) s",
                    c["dataset_id"], tbl, timeout=BUILD_TIMEOUT_S)
                links = int(res.rsplit(" ", 1)[-1]) if res else 0
                summary = await _summary(conn, c, tbl)
                ms = int((time.monotonic() - t0) * 1000)
                await _set_table(conn, c, status="ok", source_rows=est, links=links,
                                 duration_ms=ms, **summary)
        except Exception as e:  # noqa: BLE001 — one table must not stop the rest
            err = f"{type(e).__name__}: {e}".rstrip(": ")
            logger.warning("registers: %s failed: %s", tbl, err)
            async with conn.transaction():
                await _set_table(conn, c, status="failed", note=err[:500],
                                 duration_ms=int((time.monotonic() - t0) * 1000))
            return {"tbl": tbl, "status": "failed", "error": err[:200]}
    return {"tbl": tbl, "status": "ok", "links": links}


async def build(*, only_missing: bool = False) -> dict:
    """Link every candidate table; drop the links of tables no longer one.

    ``only_missing`` (the after-boot run) builds just the tables that need it:
    new since the last night, failed, or read differently by the detection
    than when they were built (``needs_build``)."""
    global _building
    if _building:
        return {"status": "busy"}
    _building = True
    t0 = time.monotonic()
    try:
        from app.database import async_session
        from app.services import data_catalog
        await ensure_tables()
        async with async_session() as db:
            catalog = await data_catalog.build_catalog(db, use_cache=False)
        try:
            real = await real_columns()
        except Exception:  # noqa: BLE001 — fall back to the catalog's columns
            logger.warning("registers: real columns unavailable", exc_info=True)
            real = None
        cands = candidates(catalog, real_columns=real)
        pool = await append_store.get_pool()
        async with pool.acquire() as conn:
            known_rows = {(r["dataset_id"], r["tbl"]): dict(r) for r in await conn.fetch(
                f"SELECT dataset_id, tbl, status, gush_col, helka_col, helka_to_col, "
                f"combined_col, row_hash_col, date_col, parcels "
                f"FROM public.{_qi(TABLES_TABLE)}")}
        known = set(known_rows)
        wanted = {(c["dataset_id"], f"{c['schema']}.{c['table']}") for c in cands}
        todo = [c for c in cands if not only_missing or needs_build(c, known_rows)]
        results = []
        for c in todo:
            results.append(await build_table(c))
        gone = known - wanted
        if gone and not only_missing:
            async with pool.acquire() as conn:
                async with conn.transaction():
                    for ds, tbl in gone:
                        await conn.execute(
                            f"DELETE FROM public.{_qi(LINKS_TABLE)} "
                            f"WHERE dataset_id = $1 AND tbl = $2", ds, tbl)
                        await conn.execute(
                            f"DELETE FROM public.{_qi(TABLES_TABLE)} "
                            f"WHERE dataset_id = $1 AND tbl = $2", ds, tbl)
        invalidate_cache()
        layers = await _build_layers(bool(todo) or not only_missing)
        by = {}
        for r in results:
            by[r["status"]] = by.get(r["status"], 0) + 1
        stats = {"tables": len(todo), "by_status": by, "dropped": len(gone) if not only_missing else 0,
                 "links": sum(r.get("links") or 0 for r in results),
                 "layers": layers,
                 "seconds": round(time.monotonic() - t0, 1)}
        logger.info("registers build%s: %s", " (missing only)" if only_missing else "", stats)
        return stats
    finally:
        _building = False


async def _build_layers(changed: bool) -> dict | None:
    """The map layers drawn from the links (parcelref), after a build that
    changed links, or when they were never built. Never fails the build."""
    from app.services import parcelref
    try:
        if not changed:
            pool = await append_store.get_pool()
            async with pool.acquire() as conn:
                if await conn.fetchval("SELECT to_regclass($1) IS NOT NULL",
                                       f"public.{parcelref.META_TABLE}"):
                    return None
        return await parcelref.build()
    except Exception as e:  # noqa: BLE001
        logger.exception("registers: parcel layers build failed")
        return {"status": "failed", "error": f"{type(e).__name__}: {e}"[:300]}


async def state() -> list[dict]:
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            f"SELECT * FROM public.{_qi(TABLES_TABLE)} ORDER BY status, title")
    return [dict(r) for r in rows]


# ── reading ──
# /registers reads through a gate of its own, with a short statement timeout:
# its reads are index lookups (the parcel, the links of one gush), and they
# used to queue behind /layers' spatial probes in nadlan's shared gate -- so
# under load /registers waited or answered 503, and omap.org.il fell back to
# /layers (4-33 s), which lists GovMap's block maps on every parcel.
_gate = append_store.ReadGate("registers", 4, 16)
_TIMEOUT_MS = 800
#: the whole answer, cold caches included; past it the route answers 503
BUDGET_S = 1.0


async def _fetch(sql: str, *args) -> list[dict]:
    return await append_store.gated_fetch(_gate, sql, args, _TIMEOUT_MS,
                                          search_path="public")


# The list of linked tables, per process. A request never waits on a refresh
# it does not need, and a refresh never dies with the request that started it:
#
# * fresh: served as is;
# * stale (older than _CACHE_TTL): served as is, and refreshed in the background;
# * none yet: the request awaits the fill under asyncio.shield, so when the
#   route's budget (BUDGET_S) cancels the request the fill still finishes and
#   the next request finds the list.
#
# Until 2026-12-18 the fill ran inside the request: four round trips, each
# taking a connection from the busy read-only pool, under a 1 s budget. When
# the budget ran out the fill was cancelled and the cache stayed empty, so the
# next request started from scratch too. /registers answered 503 until one
# request happened to fit in the second, then 200 for ten minutes, then 503
# again. warm() fills it at boot.
_CACHE_TTL = 600.0
_cache: tuple[float, list[dict]] | None = None
_cache_lock = asyncio.Lock()
_refresh_task: asyncio.Task | None = None


def invalidate_cache() -> None:
    """Mark the list stale (after a build): the next read refreshes it in the
    background and serves the previous list meanwhile."""
    global _cache
    if _cache:
        _cache = (float("-inf"), _cache[1])


def cube_id(dataset_id: str) -> str:
    return CUBE_PREFIX + dataset_id.replace("-", "")[:8].lower()


async def _read_linked_tables(previous: list[dict] | None) -> list[dict] | None:
    """The state table's linked tables, with ``has_geometry``. None when the
    read failed and there is a previous list to keep serving."""
    try:
        rows = await _fetch(
            f"SELECT * FROM public.{_qi(TABLES_TABLE)} "
            f"WHERE status = 'ok' AND links > 0 ORDER BY title, tbl")
    except asyncpg.exceptions.UndefinedTableError:
        return []                            # not built on this deployment yet
    except Exception as e:  # noqa: BLE001 — keep the last good list
        logger.warning("registers: state unavailable: %s", e)
        if previous is not None:
            return None
        raise
    if not rows:
        return []
    # Which of them carry a geometry: one catalogue read, here, rather than an
    # information_schema read per schema inside a request.
    try:
        geo = {r["tbl"] for r in await _fetch(
            "SELECT n.nspname || '.' || c.relname AS tbl FROM pg_catalog.pg_class c "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid "
            "WHERE a.attname IN ('geom', 'geometry_wkt') AND NOT a.attisdropped "
            "AND n.nspname || '.' || c.relname = ANY($1::text[])",
            sorted({r["tbl"] for r in rows}))}
    except Exception as e:  # noqa: BLE001 — a nicety, never the answer
        logger.warning("registers: geometry columns unavailable: %s", e)
        # what the previous list knew, rather than "none has a geometry"
        geo = {r["tbl"] for r in previous or [] if r.get("has_geometry")}
    return [{**r, "has_geometry": r["tbl"] in geo} for r in rows]


async def _refresh() -> list[dict]:
    global _cache
    async with _cache_lock:
        previous = _cache[1] if _cache else None
        rows = await _read_linked_tables(previous)
        if rows is None:                     # read failed: keep the old list
            rows = previous or []
        _cache = (time.monotonic(), rows)
        return rows


def _refresh_soon() -> asyncio.Task:
    """The running refresh, or a new one. One at a time per event loop."""
    global _refresh_task
    loop = asyncio.get_running_loop()
    t = _refresh_task
    if t is None or t.done() or t.get_loop() is not loop:
        t = _refresh_task = loop.create_task(_refresh())
        t.add_done_callback(_log_refresh_failure)
    return t


def _log_refresh_failure(t: asyncio.Task) -> None:
    if not t.cancelled() and t.exception() is not None:
        logger.warning("registers: list refresh failed: %s", t.exception())


async def _linked_tables(*, strict: bool = False) -> list[dict]:
    """Every source table with links, from the state table (cached; see
    _cache above for when a request waits).

    When the first fill fails: ``strict`` raises (/registers answers 503: the
    registers could not be read), otherwise [] for this call only, never
    cached (/layers and the cubes leave the registers out and go on)."""
    if _cache is not None:
        if time.monotonic() - _cache[0] >= _CACHE_TTL:
            _refresh_soon()
        return _cache[1]
    try:
        return await asyncio.shield(_refresh_soon())
    except asyncio.CancelledError:
        raise
    except Exception as e:  # noqa: BLE001
        if strict:
            raise
        logger.info("registers: list unavailable: %s", e)
        return []


async def warm() -> None:
    """Fill the list at boot, so the first request after a deploy is fast."""
    try:
        await _refresh_soon()
    except Exception as e:  # noqa: BLE001 — never break boot on this
        logger.warning("registers: warm-up failed: %s", e)


def _describe(cols: list[dict]) -> str:
    c = cols[0]
    how = (f"עמודה {c['combined_col']}" if c.get("combined_col") else
           f"עמודות {c['gush_col']}" + (f" / {c['helka_col']}" if c.get("helka_col") else "")
           + (f"–{c['helka_to_col']}" if c.get("helka_to_col") else ""))
    return ("רשומות במאגר שבהן מופיעים הגוש והחלקה של הנכס — התאמה לפי המספרים "
            f"({how}), לא לפי מיקום. רשומה שציינה גוש בלבד מוצגת כהתאמה לגוש.")


async def cubes() -> list[dict]:
    """One cube per linked dataset, in the registry's shape."""
    by_ds: dict[str, list[dict]] = {}
    for r in await _linked_tables():
        by_ds.setdefault(r["dataset_id"], []).append(r)
    out = []
    for ds, tables in by_ds.items():
        out.append({"id": cube_id(ds), "group": GROUP, "title": tables[0]["title"],
                    "grain": "gush_helka", "register": True, "radius_m": None,
                    "description": _describe(tables), "datasets": [ds]})
    out.sort(key=lambda c: c["title"])
    return out


async def find_cube(cid: str) -> dict | None:
    if not cid.startswith(CUBE_PREFIX):
        return None
    return next((c for c in await cubes() if c["id"] == cid), None)


_MATCH = "gush = $1 AND (helka = $2 OR helka IS NULL)"


async def probe(parcel: dict) -> dict[str, int]:
    """Rows per register cube for one parcel, in one index probe."""
    if not await _linked_tables():
        return {}
    from app.services import nadlan_query
    try:
        rows = await nadlan_query._fetch(
            f"SELECT dataset_id, count(DISTINCT row_hash)::int AS n "
            f"FROM public.{_qi(LINKS_TABLE)} WHERE {_MATCH} GROUP BY dataset_id",
            int(parcel["gush"]), int(parcel["parcel"]))
    except Exception as e:  # noqa: BLE001 — counts are a nicety
        logger.warning("registers: probe failed: %s", e)
        return {}
    hits = {cube_id(r["dataset_id"]): r["n"] for r in rows}
    # A register with no row on this parcel answers 0, not "not counted".
    return {c["id"]: hits.get(c["id"], 0) for c in await cubes()}


_hash_types: dict[tuple[str, str, str], str] = {}


async def _fetch_where(schema: str, table: str, col: str | None, current: bool) -> str:
    """The WHERE that finds rows by hash ($1, text[]) through the table's own
    index: the hash column compared in its own type (uuid on the mirror and
    append tables — a ``::text`` cast would hide the index), and on an append
    table only open rows, which is what its partial unique index covers."""
    if not col:
        return "md5(l::text) = ANY($1::text[])"
    key = (schema, table, col)
    if key not in _hash_types:
        from app.services import nadlan_query
        rows = await nadlan_query._fetch(
            "SELECT format_type(a.atttypid, a.atttypmod) AS t FROM pg_attribute a "
            "WHERE a.attrelid = to_regclass($1) AND a.attname = $2",
            f"{_qi(schema)}.{_qi(table)}", col)
        t = rows[0]["t"] if rows else "text"
        _hash_types[key] = t if re.fullmatch(r"[a-z ]+", t or "") else "text"
    cur = " AND l.last_seen IS NULL" if current else ""
    return f"l.{_qi(col)} = ANY($1::{_hash_types[key]}[]){cur}"


async def register_cube(c: dict, parcel: dict, limit: int = MAX_FEATURES) -> dict:
    """The rows of one register that name this parcel (or its block), at most
    ``limit`` of them (the parcel's own rows first)."""
    from app.services import column_aliases, nadlan_layers, nadlan_query
    ds = c["datasets"][0]
    tables = [t for t in await _linked_tables() if t["dataset_id"] == ds]
    if not tables:
        return {"available": False}
    g, h = int(parcel["gush"]), int(parcel["parcel"])
    aliases = await column_aliases.load_map()
    features: list[dict] = []
    sources: list[dict] = []
    total = 0
    seen: set[tuple] = set()
    for t in tables:
        schema, table = t["tbl"].split(".", 1)
        T = f"{_qi(schema)}.{_qi(table)}"
        rh = row_hash_sql(t["row_hash_col"])
        try:
            links = await nadlan_query._fetch(
                f"SELECT row_hash, bool_or(helka IS NOT NULL) AS on_parcel "
                f"FROM public.{_qi(LINKS_TABLE)} WHERE dataset_id = $3 AND tbl = $4 "
                f"AND {_MATCH} GROUP BY row_hash "
                f"ORDER BY bool_or(helka IS NOT NULL) DESC, row_hash",
                g, h, ds, t["tbl"])
        except Exception as e:  # noqa: BLE001 — one bad table must not sink the cube
            logger.warning("registers: %s links failed: %s", t["tbl"], e)
            continue
        total += len(links)
        console = (f"SELECT l.* FROM {T} l WHERE {rh} IN (SELECT row_hash FROM "
                   f"public.{_qi(LINKS_TABLE)} WHERE dataset_id = {nadlan_query._lit(ds)} "
                   f"AND gush = {g} AND (helka = {h} OR helka IS NULL))")
        sources.append({"dataset_id": ds, "table": t["tbl"],
                        "page_url": f"{nadlan_query.SITE}/versions/{ds}",
                        "row_url": nadlan_query._console_url(console)})
        want = links[:max(0, limit - len(features))]
        if not want:
            continue
        on_parcel = {r["row_hash"]: r["on_parcel"] for r in want}
        # The table's own column order, which is the order its publisher chose.
        names = (await nadlan_layers._schema_cols(schema)).get(table) or []
        shown = [x for x in names
                 if x.lower() not in nadlan_layers._NOISE_COLS and x != "geom"]
        if not shown:
            continue
        sel = ", ".join(f"l.{_qi(x)}::text AS {_qi(x)}" for x in shown)
        where = await _fetch_where(schema, table, t["row_hash_col"], "last_seen" in names)
        try:
            rows = await nadlan_query._fetch(
                f"SELECT {sel}, {rh} AS \"__rh\" FROM {T} l WHERE {where}",
                list(on_parcel))
        except Exception as e:  # noqa: BLE001
            logger.warning("registers: %s rows failed: %s", t["tbl"], e)
            continue
        labels = aliases.get((schema, table), {})
        order = {k: i for i, k in enumerate(on_parcel)}
        rows.sort(key=lambda r: order.get(r["__rh"], 1 << 30))
        for r in rows:
            fields = []
            if not on_parcel.get(r["__rh"]):
                fields.append({"key": "_match", "label": "התאמה",
                               "value": f"גוש {g} (הרשומה אינה מציינת חלקה)"})
            for k in shown:
                val = nadlan_layers._clean(r.get(k))
                if val is None:
                    continue
                f = {"key": k, "label": nadlan_layers._label(k, labels), "value": val}
                link = nadlan_layers._link_for(k, val)
                if link:
                    f["url"] = link
                fields.append(f)
            sig = (ds, tuple((f["key"], f["value"]) for f in fields))
            if fields and sig not in seen:
                seen.add(sig)
                features.append({"dataset_id": ds, "distance_m": 0.0, "fields": fields})
    return {"available": True, "features": features[:limit], "count": total,
            "sources": sources,
            "notes": ["ההתאמה לפי מספרי הגוש והחלקה כפי שנרשמו במאגר המקור. "
                      "מספור שהשתנה מאז (פרצלציה, הסדר) לא יתאים."]}


# ── the fast path: registers alone, for a parcel card ──
def _has_geometry(tables: list[dict]) -> bool:
    """Whether any of a dataset's linked tables carries a geometry (so the
    dataset is also a map layer on OVER); read with the tables (_linked_tables)."""
    return any(t.get("has_geometry") for t in tables)


def _block_map(tables: list[dict]) -> bool:
    """A map of blocks: every table a geometry with a גוש column and no חלקה.
    planned_status keeps these out of the links (block_layer); this keeps one
    out of the answer even if its links predate that rule."""
    return all(t.get("has_geometry") and not t.get("helka_col") and not t.get("combined_col")
               for t in tables)


def _iso(d) -> str | None:
    return d.isoformat() if d else None


def register_summary(tables: list[dict]) -> dict:
    """A register's summary, from its state rows (one per source table):
    ``parcels`` (distinct parcels it names), ``matched`` (of them, parcels
    the cadastre knows), ``unplaced_rows`` (rows that name no readable גוש),
    ``last_date`` (its latest date, not in the future), ``date_col``."""
    def total(k):
        vals = [t.get(k) for t in tables if t.get(k) is not None]
        return sum(vals) if vals else None
    dates = [t["last_date"] for t in tables if t.get("last_date")]
    cols = [t["date_col"] for t in tables if t.get("date_col")]
    return {"parcels": total("parcels"), "matched": total("matched"),
            "unplaced_rows": total("unplaced_rows"),
            "last_date": _iso(max(dates)) if dates else None,
            "date_col": cols[0] if cols else None}


def sort_key(x: dict) -> tuple:
    """/registers' order: the latest date first (registers without one last),
    then the parcel's own rows, then the most rows, then the title."""
    d = x.get("last_date") or ""
    return (d == "", tuple(-ord(ch) for ch in d), -x["hits_parcel"], -x["hits"], x["title"])


async def parcel_row(gush: int, helka: int, suffix: int | None) -> dict | None:
    """The parcel's key, read through the registers' own gate (one index read)."""
    from app.services.nadlan_index import PARCELS_TABLE
    rows = await _fetch(
        f"SELECT p.gush, p.parcel, p.parcel_key FROM public.{_qi(PARCELS_TABLE)} p "
        f"WHERE p.gush = $1 AND p.parcel = $2 AND ($3::int IS NULL OR p.gush_suffix = $3) "
        f"ORDER BY p.gush_suffix LIMIT 1", int(gush), int(helka), suffix)
    return rows[0] if rows else None


async def parcel_registers(gush: int, helka: int, rows: int = 0) -> list[dict]:
    """The registers that name one parcel, with counts — no spatial probe, one
    index read on the links table. ``hits`` = rows naming the parcel or its
    block; ``hits_parcel`` / ``hits_gush`` split it (a row that names only the
    block counts in ``hits_gush``). ``last_date``: the latest date among those
    rows (not in the future; None when the register has no date column).
    ``summary``: the register as a whole (``register_summary``). Only registers
    with a hit, sorted by ``sort_key``: the latest ``last_date`` first.
    ``rows`` > 0 adds each register's first rows (``features``, as in
    ``register_cube``)."""
    tables = await _linked_tables(strict=True)
    if not tables:
        return []
    # links.d is added by the build's ensure_tables, together with the state
    # table's last_date column (_DDL); until a build has run on this
    # deployment, ask for no date rather than fail.
    dated = any("last_date" in t for t in tables)
    last = ("max(d) FILTER (WHERE d <= current_date)" if dated else "NULL::date")
    counts = await _fetch(
        f"SELECT dataset_id, count(DISTINCT row_hash)::int AS n, "
        f"count(DISTINCT row_hash) FILTER (WHERE helka IS NOT NULL)::int AS np, "
        f"{last} AS last_date "
        f"FROM public.{_qi(LINKS_TABLE)} WHERE {_MATCH} GROUP BY dataset_id",
        int(gush), int(helka))
    by_ds: dict[str, list[dict]] = {}
    for t in tables:
        by_ds.setdefault(t["dataset_id"], []).append(t)
    out = []
    for r in counts:
        ts = by_ds.get(r["dataset_id"])
        if not ts or not r["n"]:
            continue
        if not r["np"] and _block_map(ts):
            continue
        built = max((t["built_at"] for t in ts if t.get("built_at")), default=None)
        out.append({"id": cube_id(r["dataset_id"]), "title": ts[0]["title"],
                    "dataset_id": r["dataset_id"], "hits": r["n"],
                    "hits_parcel": r["np"], "hits_gush": r["n"] - r["np"],
                    "has_geometry": _has_geometry(ts),
                    "last_date": _iso(r.get("last_date")),
                    "summary": register_summary(ts),
                    "built_at": built.isoformat() if built else None})
    out.sort(key=sort_key)
    if rows > 0 and out:
        parcel = {"gush": gush, "parcel": helka}
        cubes_by_id = {c["id"]: c for c in await cubes()}
        sem = asyncio.Semaphore(4)

        async def one(x):
            async with sem:
                body = await register_cube(cubes_by_id[x["id"]], parcel, limit=rows)
            x["features"] = body.get("features", [])
        await asyncio.gather(*(one(x) for x in out if x["id"] in cubes_by_id))
    return out
