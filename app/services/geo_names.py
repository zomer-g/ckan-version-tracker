"""A text index of the names inside OVER's map layers, for /api/tables/geo/search.

A web map (topo-il, omap.org.il) lets its users type a garden, a street or a
spring and find it inside any of the ~1,560 tables that carry a PostGIS
``geom`` (app/api/geo_layers.py). Scanning those tables per keystroke is out of
the question, so this module keeps a small derived index in the append DB:

    over_geo_name_layers  one row per indexed layer: its id, title, the columns
                          taken as names (with their captions), the version
                          stamp it was built from, entry count and timing
    over_geo_names        one row per distinct name per place in a layer:
                          layer, column, the text, a representative point and,
                          for features larger than a point, a bounding box

Indexes: a trigram GIN index and a ``text_pattern_ops`` btree, both on the
EXPRESSION ``public.over_geo_norm(name)`` (no stored normalised column: it
would repeat what the row already says), and a btree on the layer.

Which columns are names. A layer has many text columns (everything in an
``append_*`` table is text) and most are not names: codes, dates, URLs, free
remarks, and categories that repeat on every feature (land use "מגורים").
Per table, at most MAX_COLUMNS columns are taken:

1. Columns are scored by their name and caption (``choose_candidates``): name,
   shem, שם, label, title, address, street, רחוב, כתובת ... score high;
   identifiers, codes, dates, links, remarks and anything about a PERSON
   (manager, owner, contact, appraiser, phone, e-mail) are never taken.
   Administrative containers (city, settlement, district, נפה) only when the
   layer has nothing better and the column is unique per feature.
2. A sample of SAMPLE_ROWS rows measures each candidate (``choose_columns``):
   mostly letters, short, and distinct enough. Categories fail on distinctness.

Dedup: GovMap index tables keep every row ever seen and many features share a
name (a street in 40 segments, a bus stop per history state), so the build
groups by (column, normalised name, a CELL_DEG grid cell). One entry per name
per ~2 km, with the union of the members' boxes.

Refresh: incremental. A layer is rebuilt when its version stamp changed (the
dataset's newest version, or the idx mirror's version number), when the rules
here changed (RULES_VERSION), or on ``force``. Layers that left the catalogue
are dropped. Runs nightly from the scheduler and on demand from
POST /api/admin/geo-names/build.
"""
from __future__ import annotations

import asyncio
import logging
import re
import time

from sqlalchemy.ext.asyncio import AsyncSession

from app.services import append_store, postgis_schema
from app.services.append_store import _qi

logger = logging.getLogger(__name__)

LAYERS_TABLE = "over_geo_name_layers"
NAMES_TABLE = "over_geo_names"
ALL_TABLES = (LAYERS_TABLE, NAMES_TABLE)
NORM_FN = "over_geo_norm"

#: Bump when the column choice or the build changes: every layer is rebuilt.
RULES_VERSION = 1

MAX_COLUMNS = 3            # name columns per layer
MAX_CANDIDATES = 12        # columns sampled per layer
SAMPLE_ROWS = 3000
MIN_LEN, MAX_LEN = 2, 120  # characters of a value worth indexing
CELL_DEG = 0.02            # dedup grid, about 2 km
MAX_ENTRIES = 200_000      # per layer, after dedup
BUILD_TIMEOUT_MS = 10 * 60 * 1000

# ── pacing: the build shares the Neon compute with tile serving ─────────────
#: After each layer, rest for this share of the time the layer took (at least
#: PAUSE_MIN_S), so the build uses the database at most about two thirds of
#: the time and tile queries in between get the CPU.
PAUSE_FACTOR = 0.5
PAUSE_MIN_S = 1.0
PAUSE_MAX_S = 60.0
#: Before each layer, wait while every tile slot of this process is taken
#: (the scheduler runs in the leader web process, as do admin runs), up to
#: this long, then go on anyway so a busy map cannot stall the index forever.
TILE_YIELD_MAX_S = 30.0
#: The nightly run stops starting new layers after this long; the rest are
#: built the next night (they still "need a build"). The first full build,
#: about 1,500 layers, is so spread over a few quiet early mornings.
NIGHTLY_BUDGET_S = 45 * 60

# ── normalisation (one definition, used by the build's SQL function and the
#    query side in Python; tests pin that both carry the same classes) ───────

#: Turned into a space: separators between words (hyphen, maqaf, dashes,
#: punctuation). Written as \\u escapes so the SQL regex reads them too.
SEP_CLASS = r"[-\u05be\u2010-\u2015_.,;:/\\()\[\]{}!?|+*&#@<>=~]"
#: Removed: niqqud and cantillation (U+0591 to U+05C7, except the maqaf, which
#: is a separator and is gone by then), geresh, gershayim and the quotes typed
#: in their place.
MARK_CLASS = r"[\u0591-\u05c7\u05f3\u05f4'\"`\u2018\u2019\u201c\u201d]"
FINALS_FROM, FINALS_TO = "ךםןףץ", "כמנפצ"
_VAV2, _YOD2 = "וו", "יי"

_SEP_RE = re.compile(SEP_CLASS)
_MARK_RE = re.compile(MARK_CLASS)
_SPACE_RE = re.compile(r"\s+")
_FINALS = str.maketrans(FINALS_FROM, FINALS_TO)


def normalize(text: str | None) -> str:
    """Lower-cased, niqqud-free, quote-free, final-letter-free text with
    separators as single spaces; וו and יי folded to one letter. The same
    steps, in the same order, as the SQL function ``over_geo_norm``."""
    if not text:
        return ""
    t = str(text).lower()
    t = _SEP_RE.sub(" ", t)
    t = _MARK_RE.sub("", t)
    t = t.translate(_FINALS)
    t = t.replace(_VAV2, "ו").replace(_YOD2, "י")
    return _SPACE_RE.sub(" ", t).strip()


def norm_function_sql() -> str:
    """CREATE OR REPLACE for ``public.over_geo_norm(text)``. IMMUTABLE so the
    expression indexes can use it; only pg_catalog functions inside."""
    return f"""
    CREATE OR REPLACE FUNCTION public.{NORM_FN}(t text) RETURNS text
    LANGUAGE sql IMMUTABLE PARALLEL SAFE STRICT AS $fn$
      SELECT btrim(regexp_replace(
        replace(replace(
          translate(
            regexp_replace(
              regexp_replace(lower(t), '{SEP_CLASS.replace("'", "''")}', ' ', 'g'),
              '{MARK_CLASS.replace("'", "''")}', '', 'g'),
            '{FINALS_FROM}', '{FINALS_TO}'),
          '{_VAV2}', 'ו'), '{_YOD2}', 'י'),
        '\\s+', ' ', 'g'))
    $fn$"""


def norm_expr(col: str = "name") -> str:
    """The indexed expression. Queries must spell it exactly like this."""
    return f"public.{NORM_FN}({col})"


# ── which columns are names ─────────────────────────────────────────────────

# Lower-cased column name or caption, matched as substrings.
_STRONG = ("name", "shem", "שם", "label", "title", "כותרת", "כינוי", "place",
           "memorial", "tahana", "station", "תחנה")
_ADDRESS = ("address", "adress", "addr", "ktovet", "כתובת", "street", "rechov",
            "rehov", "רחוב")
# Never: identifiers, numbers, dates, links, free text, and anything about a
# person (a layer of schools carries its manager's name; a layer of appraisals
# the appraiser's).
_NEVER = ("objectid", "globalid", "_id", "id_", "code", "קוד", "semel", "סמל",
          "mispar", "מספר", "number", "num", "date", "תאריך", "year", "שנה", "time",
          "month", "חודש",
          "url", "link", "קישור", "http", "photo", "image", "remark", "הער", "note",
          "comment", "desc", "תיאור", "פירוט", "phone", "טלפון", "fax", "פקס",
          "mail", "דוא", "manager", "menahel", "מנהל", "owner", "בעל", "contact",
          "קשר", "person", "איש", "family", "משפחה", "prati", "פרטי", "appraiser",
          "שמאי", "soker", "סוקר", "author", "editor", "user", "שם משתמש",
          "winner", "זוכה", "applicant", "מבקש", "מגיש", "יזם", "developer",
          "layer", "שכבה", "shape", "status", "סטטוס",
          "type", "סוג", "sug", "kind", "category", "קטגור", "source", "מקור",
          "english", "arab", "eng")
_ADMIN = ("city", "settlement", "setl", "yishuv", "ישוב", "יישוב", "עיר", "locality",
          "locname", "muni", "רשות", "region", "county", "district", "mahoz",
          "machoz", "מחוז", "nafa", "נפה", "shuna", "שכונה", "neighbo", "ezor", "אזור")
# Words that make a column a name even if it also says "type" or "english":
# "type_name" is still a category (fails on distinctness), "name_eng" is a name.
_ALWAYS_OK = ("name_eng", "eng_name", "name_en", "שם באנגלית", "name_ar", "arab_name")


def _has(s: str, words) -> bool:
    return any(w in s for w in words)


def choose_candidates(columns: list[dict]) -> list[tuple[str, str, int]]:
    """[(column, caption, score)] worth sampling, best first. ``columns`` are
    catalogue columns ({name, type, alias}). Score 3 = a name, 2 = an address,
    1 = an administrative container, 0 = a plain text column (fallback)."""
    from app.api.geo_layers import HIDDEN
    out = []
    for i, c in enumerate(columns):
        name = c.get("name") or ""
        if not name or name.lower() in HIDDEN or name.startswith("_"):
            continue
        typ = (c.get("type") or "text").lower()
        if typ not in ("text", "varchar", "string", "character varying"):
            continue
        cap = c.get("alias") or ""
        hay = f"{name} {cap}".lower()
        if _has(hay, _ALWAYS_OK):
            score = 3
        elif _has(hay, _NEVER):
            continue
        elif _has(hay, _ADMIN):
            score = 1
        elif _has(hay, _STRONG):
            score = 3
        elif _has(hay, _ADDRESS):
            score = 2
        elif re.fullmatch(r"value\d+", name.lower()) and not cap:
            continue  # an uncaptioned GovMap field says nothing about itself
        else:
            score = 0
        out.append((name, cap or name, score, i))
    out.sort(key=lambda t: (-t[2], t[3]))
    return [(n, cap, s) for n, cap, s, _ in out[:MAX_CANDIDATES]]


def choose_columns(cands: list[tuple[str, str, int]], stats: list[dict]) -> list[tuple[str, str]]:
    """The name columns, from the candidates and their sample ``stats`` (one dict
    per candidate: ``n`` non-empty values, ``d`` distinct, ``avg`` length,
    ``letters`` values with a letter, ``urls``). At most MAX_COLUMNS.

    A value-level column must be mostly letters, short and not URLs. Then:
    names (3) and addresses (2) need some variety (a category repeats on every
    feature); a container (1) or a plain column (0) is taken only when nothing
    scored higher passed, and only when it is close to unique per feature."""
    good: list[tuple[int, str, str]] = []
    for (col, cap, score), st in zip(cands, stats):
        n = st.get("n") or 0
        if n < 1:
            continue
        d, avg = st.get("d") or 0, st.get("avg") or 0
        letters, urls = st.get("letters") or 0, st.get("urls") or 0
        if letters < 0.8 * n or urls > 0.05 * n or not (MIN_LEN <= avg <= 60):
            continue
        ratio = d / n
        if score >= 2:
            ok = d >= 3 and (ratio >= 0.05 or n < 40)
        else:
            ok = d >= 3 and ratio >= 0.5 and avg <= 40
        if ok:
            good.append((score, col, cap))
    if not good:
        return []
    best = max(s for s, _, _ in good)
    if best >= 2:
        picked = [g for g in good if g[0] >= 2]
    else:
        picked = [g for g in good if g[0] == best][:1]
    picked.sort(key=lambda g: -g[0])
    return [(col, cap) for _, col, cap in picked[:MAX_COLUMNS]]


# ── tables ──────────────────────────────────────────────────────────────────

_trgm: dict = {"ok": None, "schema": None}


def _ddl() -> list[str]:
    return [
        f"""
        CREATE TABLE IF NOT EXISTS public.{_qi(LAYERS_TABLE)} (
            lid          integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
            table_id     text NOT NULL UNIQUE,
            title        text,
            cols         text[] NOT NULL DEFAULT '{{}}',
            captions     text[] NOT NULL DEFAULT '{{}}',
            stamp        text,
            rules        integer,
            entries      integer NOT NULL DEFAULT 0,
            capped       boolean NOT NULL DEFAULT false,
            built_at     timestamptz,
            duration_ms  integer,
            error        text
        )
        """,
        # No primary key: nothing reads one row by id, and the key would be an
        # index as large as the btree below.
        f"""
        CREATE TABLE IF NOT EXISTS public.{_qi(NAMES_TABLE)} (
            lid   integer NOT NULL,
            ci    smallint NOT NULL,
            name  text NOT NULL,
            lng   real NOT NULL,
            lat   real NOT NULL,
            w     real, s real, e real, n real
        )
        """,
        norm_function_sql(),
        f"CREATE INDEX IF NOT EXISTS {_qi(NAMES_TABLE + '_lid')} "
        f"ON public.{_qi(NAMES_TABLE)} (lid)",
        f"CREATE INDEX IF NOT EXISTS {_qi(NAMES_TABLE + '_prefix')} "
        f"ON public.{_qi(NAMES_TABLE)} (({norm_expr()}) text_pattern_ops)",
    ]


async def _trgm_schema(conn) -> str | None:
    """Where pg_trgm is installed (``ocal`` on production), or None."""
    return await conn.fetchval(
        "SELECT extnamespace::regnamespace::text FROM pg_extension WHERE extname = 'pg_trgm'")


async def ensure_tables() -> None:
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        for stmt in _ddl():
            await conn.execute(stmt)
        # Substring search needs the trigram index. pg_trgm lives in its own
        # schema, so the operator class is qualified. Without it the search
        # still answers prefix matches from the btree.
        try:
            sch = await _trgm_schema(conn)
            if not sch:
                raise RuntimeError("pg_trgm is not installed")
            await conn.execute(
                f"CREATE INDEX IF NOT EXISTS {_qi(NAMES_TABLE + '_trgm')} "
                f"ON public.{_qi(NAMES_TABLE)} USING gin (({norm_expr()}) {sch}.gin_trgm_ops)")
            _trgm.update(ok=True, schema=sch)
        except Exception as e:  # noqa: BLE001: extension missing or not ours
            _trgm.update(ok=False, schema=None)
            logger.warning("geo_names: no trigram index (%s); substring search is off", e)
        await _grant(conn)


async def _grant(conn) -> bool:
    """SELECT on the index for the read-only role. /api/tables/geo/search reads
    through that role (append_store.get_readonly_pool), so without the grant
    every search answers empty. On 2026-12-18 production had the index built
    (1.6 M names) but no grant, and the failure had been logged at debug only.
    True when every grant went through (or no read-only role is configured)."""
    from app.services.index_mirror import _readonly_role
    role = _readonly_role()
    if not role:
        return True
    ok = True
    for t in ALL_TABLES:
        try:
            await conn.execute(f"GRANT SELECT ON public.{_qi(t)} TO {_qi(role)}")
        except Exception as e:  # noqa: BLE001: a missing role must not fail a build
            ok = False
            logger.warning("geo_names: GRANT SELECT on %s to the read-only role failed: %s", t, e)
    return ok


async def grant_readonly() -> bool:
    """Re-grant SELECT on the index to the read-only role, on the read/write
    pool. The search route calls it when the read-only role is refused."""
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        return await _grant(conn)


async def grant_readonly_at_boot() -> None:
    """Re-assert the read-only role's SELECT on the index on every startup.

    On 2026-12-18 a grant given at 10:18 was gone by 19:48, with deploys in
    between, and nothing in this code revokes it: something outside the app
    (a re-provisioned role, most likely) takes it away. The nightly build and
    the search route's own re-grant restore it, but only later; this restores
    it at boot. Tables not built yet are skipped. Never raises: a missing role
    or table must not stop the site from starting."""
    from app.services.index_mirror import _readonly_role
    if not append_store.is_configured() or not _readonly_role():
        return
    try:
        pool = await append_store.get_pool()
        async with pool.acquire(timeout=10) as conn:
            for t in ALL_TABLES:
                if await conn.fetchval("SELECT to_regclass($1)", f"public.{_qi(t)}") is None:
                    logger.info("geo_names: boot grant skipped, %s is not built yet", t)
                    return
            if await _grant(conn):
                logger.info("geo_names: read-only role granted SELECT on the name index")
    except Exception as e:  # noqa: BLE001
        logger.warning("geo_names: boot grant failed: %s", e)


# ── building one layer ──────────────────────────────────────────────────────

def sample_sql(source: str, cols: list[str]) -> str:
    """Per-candidate statistics over the first SAMPLE_ROWS rows with geometry."""
    qi = _qi
    parts = []
    for i, c in enumerate(cols):
        v = f"nullif(btrim(s.c{i}), '')"
        parts.append(
            f"count({v}) AS n{i}, count(DISTINCT {v}) AS d{i}, "
            f"coalesce(avg(length({v})), 0)::float AS avg{i}, "
            f"count(*) FILTER (WHERE s.c{i} ~ '[A-Za-zא-תؠ-ي]') AS letters{i}, "
            f"count(*) FILTER (WHERE s.c{i} ~* '^(https?:|www[.])') AS urls{i}")
    sel = ", ".join(f"left(t.{qi(c)}::text, 200) AS c{i}" for i, c in enumerate(cols))
    return (f"SELECT {', '.join(parts)} FROM (SELECT {sel} FROM {source} t "
            f"WHERE t.geom IS NOT NULL LIMIT {SAMPLE_ROWS}) s")


def build_sql(source: str, cols: list[str], ext: str, *, robust: bool = False) -> str:
    """INSERT the deduplicated names of one layer. $1 = lid.

    One row per (column, normalised name, CELL_DEG cell): the first spelling,
    the first member's point, the union of the members' boxes (null when
    that union is a point: a MULTIPOINT of one stop is still a point). ``robust`` swaps ST_PointOnSurface, which GEOS can refuse on an
    invalid polygon, for the closest point on the geometry to its centroid."""
    qi = _qi
    vals = ", ".join(f"({i}, t.{qi(c)}::text)" for i, c in enumerate(cols))
    pt = (f"{ext}.ST_ClosestPoint(t.geom, {ext}.ST_Centroid(t.geom))" if robust else
          f"CASE WHEN {ext}.GeometryType(t.geom) = 'POINT' THEN t.geom "
          f"ELSE {ext}.ST_PointOnSurface(t.geom) END")
    return f"""
        INSERT INTO public.{qi(NAMES_TABLE)} (lid, ci, name, lng, lat, w, s, e, n)
        SELECT $1, g.ci, g.name, g.x, g.y,
               CASE WHEN g.big THEN {ext}.ST_XMin(g.b) END,
               CASE WHEN g.big THEN {ext}.ST_YMin(g.b) END,
               CASE WHEN g.big THEN {ext}.ST_XMax(g.b) END,
               CASE WHEN g.big THEN {ext}.ST_YMax(g.b) END
        FROM (
            SELECT f.ci, min(f.name) AS name,
                   (array_agg({ext}.ST_X(f.p)))[1] AS x,
                   (array_agg({ext}.ST_Y(f.p)))[1] AS y,
                   {ext}.ST_Extent(f.g) AS b,
                   ({ext}.ST_XMax({ext}.ST_Extent(f.g)) - {ext}.ST_XMin({ext}.ST_Extent(f.g)) > 1e-6
                    OR {ext}.ST_YMax({ext}.ST_Extent(f.g)) - {ext}.ST_YMin({ext}.ST_Extent(f.g)) > 1e-6
                   ) AS big
            FROM (
                SELECT v.ci, left(btrim(v.val), {MAX_LEN}) AS name,
                       {norm_expr('v.val')} AS k, t.geom AS g, {pt} AS p
                FROM {source} t
                CROSS JOIN LATERAL (VALUES {vals}) AS v(ci, val)
                WHERE t.geom IS NOT NULL
                  AND length(btrim(v.val)) BETWEEN {MIN_LEN} AND {MAX_LEN}
                  AND v.val ~ '[A-Za-zא-תؠ-ي]'
                  AND v.val !~* '^(https?:|www[.])'
            ) f
            WHERE length(f.k) >= {MIN_LEN} AND f.p IS NOT NULL
            GROUP BY f.ci, f.k, floor({ext}.ST_X(f.p) / {CELL_DEG}),
                     floor({ext}.ST_Y(f.p) / {CELL_DEG})
            LIMIT {MAX_ENTRIES}
        ) g
        WHERE g.x IS NOT NULL AND g.y IS NOT NULL
    """


def stamp_of(rec: dict, mirror_versions: dict[str, object]) -> str:
    """What changes when a layer's rows change: the dataset's newest version,
    the idx mirror's version number, else the row estimate."""
    if rec.get("version_id"):
        return f"v:{rec['version_id']}"
    mv = mirror_versions.get(rec["table"])
    if mv is not None:
        return f"m:{mv}"
    return f"n:{rec.get('est_rows')}"


def needs_build(prev: dict | None, stamp: str) -> bool:
    if prev is None:
        return True
    return (prev.get("stamp") != stamp or prev.get("rules") != RULES_VERSION
            or prev.get("error") is not None)


async def _lid(conn, table: str, title: str | None) -> int:
    return await conn.fetchval(
        f"""INSERT INTO public.{_qi(LAYERS_TABLE)} (table_id, title) VALUES ($1, $2)
            ON CONFLICT (table_id) DO UPDATE SET title = EXCLUDED.title
            RETURNING lid""", table, title)


async def build_layer(rec: dict, stamp: str) -> dict:
    """(Re)index one layer: sample, choose columns, replace its entries. One
    transaction: a reader sees the old entries or the new, never a mix."""
    from app.api.geo_layers import _source
    t0 = time.monotonic()
    table = rec["table"]
    title = rec.get("title") or table
    source = _source(rec)
    ext = postgis_schema.qschema()
    cands = choose_candidates(rec.get("columns") or [])
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        lid = await _lid(conn, table, title)
        chosen: list[tuple[str, str]] = []
        if cands:
            async with conn.transaction(readonly=True):
                await conn.execute("SET LOCAL statement_timeout = 60000")
                row = await conn.fetchrow(sample_sql(source, [c[0] for c in cands]))
            stats = [{k: row[f"{k}{i}"] for k in ("n", "d", "avg", "letters", "urls")}
                     for i in range(len(cands))]
            chosen = choose_columns(cands, stats)
        entries = 0
        async with conn.transaction():
            await conn.execute(f"SET LOCAL statement_timeout = {BUILD_TIMEOUT_MS}")
            await conn.execute(f"DELETE FROM public.{_qi(NAMES_TABLE)} WHERE lid = $1", lid)
            if chosen:
                cols = [c for c, _ in chosen]
                try:
                    async with conn.transaction():   # savepoint: retry robustly on a GEOS error
                        status = await conn.execute(build_sql(source, cols, ext), lid)
                except Exception as e:  # noqa: BLE001
                    logger.info("geo_names: %s point-on-surface failed (%s); retrying", table, e)
                    status = await conn.execute(build_sql(source, cols, ext, robust=True), lid)
                entries = int(status.split()[-1]) if status else 0
            ms = int((time.monotonic() - t0) * 1000)
            await conn.execute(
                f"""UPDATE public.{_qi(LAYERS_TABLE)} SET title = $2, cols = $3, captions = $4,
                       stamp = $5, rules = $6, entries = $7, capped = $8, built_at = now(),
                       duration_ms = $9, error = NULL WHERE lid = $1""",
                lid, title, [c for c, _ in chosen], [cap for _, cap in chosen], stamp,
                RULES_VERSION, entries, entries >= MAX_ENTRIES, ms)
    return {"table": table, "cols": [c for c, _ in chosen], "entries": entries,
            "duration_ms": int((time.monotonic() - t0) * 1000)}


async def _mark_failed(table: str, title: str | None, error: str) -> None:
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        lid = await _lid(conn, table, title)
        await conn.execute(
            f"UPDATE public.{_qi(LAYERS_TABLE)} SET error = $2, built_at = now() WHERE lid = $1",
            lid, error[:500])


# ── the run ─────────────────────────────────────────────────────────────────

def pause_after(duration_ms: int) -> float:
    """Seconds to rest after a layer that took ``duration_ms``."""
    return min(PAUSE_MAX_S, max(PAUSE_MIN_S, PAUSE_FACTOR * duration_ms / 1000))


def tiles_busy() -> bool:
    """True while every tile slot of this process is in use."""
    from app.api import geo_layers
    return geo_layers._slots.locked()


async def yield_to_tiles(max_s: float = TILE_YIELD_MAX_S) -> float:
    """Wait while the tile slots are all taken, up to ``max_s``. Returns the
    seconds waited."""
    t0 = time.monotonic()
    while tiles_busy() and time.monotonic() - t0 < max_s:
        await asyncio.sleep(0.5)
    return time.monotonic() - t0


def over_budget(t0: float, max_seconds: float | None, now: float | None = None) -> bool:
    return max_seconds is not None and (now if now is not None else time.monotonic()) - t0 >= max_seconds


_state: dict = {"running": False, "last": None, "progress": None}


async def run(db: AsyncSession, *, force: bool = False, limit: int | None = None,
              tables: list[str] | None = None, max_seconds: float | None = None,
              paced: bool = True) -> dict:
    """Index every map layer that needs it. ``tables`` restricts the run to
    those ids; ``limit`` caps how many layers this run builds and
    ``max_seconds`` how long it keeps starting new ones (the rest wait for
    the next run). ``paced`` rests between layers and yields to tile serving
    (see PAUSE_FACTOR). Incremental, see the module docstring."""
    if not append_store.is_configured():
        return {"skipped": "append DB not configured"}
    if _state["running"]:
        return {"skipped": "a run is already in progress"}
    _state["running"] = True
    t0 = time.monotonic()
    try:
        await ensure_tables()
        from app.api import geo_layers
        from app.services import index_mirror
        geo_layers._list_cache["t"] = 0.0      # read a fresh catalogue
        _, by_table = await geo_layers._layers(db)
        mirror = {m["table"]: m.get("version_number")
                  for m in await index_mirror.list_tables()}
        pool = await append_store.get_pool()
        async with pool.acquire() as conn:
            prev = {r["table_id"]: dict(r) for r in await conn.fetch(
                f"SELECT lid, table_id, stamp, rules, error FROM public.{_qi(LAYERS_TABLE)}")}
            gone = [p["lid"] for t, p in prev.items() if t not in by_table]
            if gone and not tables:
                async with conn.transaction():
                    await conn.execute(
                        f"DELETE FROM public.{_qi(NAMES_TABLE)} WHERE lid = ANY($1::int[])", gone)
                    await conn.execute(
                        f"DELETE FROM public.{_qi(LAYERS_TABLE)} WHERE lid = ANY($1::int[])", gone)
        todo = []
        for t, rec in sorted(by_table.items()):
            if tables and t not in tables:
                continue
            st = stamp_of(rec, mirror)
            if force or needs_build(prev.get(t), st):
                todo.append((rec, st))
        if limit is not None:
            todo = todo[:limit]
        built, failed, entries, stopped, waited = 0, [], 0, False, 0.0
        for i, (rec, st) in enumerate(todo):
            if over_budget(t0, max_seconds):
                stopped = True
                break
            if paced:
                waited += await yield_to_tiles()
            _state["progress"] = {"done": i, "of": len(todo), "table": rec["table"]}
            l0 = time.monotonic()
            try:
                res = await build_layer(rec, st)
                built += 1
                entries += res["entries"]
            except Exception as e:  # noqa: BLE001: one bad layer must not stop the run
                logger.warning("geo_names: %s failed: %s", rec["table"], e)
                failed.append({"table": rec["table"], "error": str(e)[:300]})
                try:
                    await _mark_failed(rec["table"], rec.get("title"), str(e))
                except Exception:  # noqa: BLE001
                    logger.debug("geo_names: mark failed", exc_info=True)
            if paced and i < len(todo) - 1:
                await asyncio.sleep(pause_after(int((time.monotonic() - l0) * 1000)))
        if built:
            async with pool.acquire() as conn:
                await conn.execute(f"ANALYZE public.{_qi(NAMES_TABLE)}")
        out = {"layers": len(by_table), "to_build": len(todo), "built": built,
               "entries_written": entries, "removed": len(gone) if not tables else 0,
               "failed": failed, "trigram_index": _trgm["ok"],
               "stopped_by_budget": stopped, "waited_for_tiles_s": round(waited, 1),
               "duration_ms": int((time.monotonic() - t0) * 1000)}
        logger.info("geo_names.run: %s", {k: v for k, v in out.items() if k != "failed"})
        _state["last"] = out
        return out
    finally:
        _state["running"] = False
        _state["progress"] = None


async def status() -> dict:
    """Counts, sizes and the latest run, for the admin endpoint."""
    out = {"running": _state["running"], "progress": _state["progress"],
           "last_run": _state["last"], "rules": RULES_VERSION}
    if not append_store.is_configured():
        return {**out, "configured": False}
    pool = await append_store.get_pool()
    try:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                f"""SELECT count(*) AS layers,
                           count(*) FILTER (WHERE entries > 0) AS layers_with_names,
                           coalesce(sum(entries), 0) AS entries,
                           count(*) FILTER (WHERE capped) AS capped,
                           count(*) FILTER (WHERE error IS NOT NULL) AS failed,
                           max(built_at) AS built_at
                    FROM public.{_qi(LAYERS_TABLE)}""")
            sizes = await conn.fetchrow(
                f"""SELECT pg_relation_size('public.{NAMES_TABLE}') AS heap,
                           pg_indexes_size('public.{NAMES_TABLE}') AS indexes,
                           pg_total_relation_size('public.{NAMES_TABLE}') AS total""")
            errors = [dict(r) for r in await conn.fetch(
                f"SELECT table_id, error, built_at FROM public.{_qi(LAYERS_TABLE)} "
                f"WHERE error IS NOT NULL ORDER BY built_at DESC LIMIT 20")]
    except Exception as e:  # noqa: BLE001: not built yet
        return {**out, "configured": True, "built": False, "note": str(e)[:200]}
    return {**out, "configured": True, "built": True, **dict(row),
            "bytes": dict(sizes), "errors": errors}
