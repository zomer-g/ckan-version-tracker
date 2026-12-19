"""Declarative analysis recipes compiled to one SQL statement over OVER's PostGIS.

The recipe format is omap.org.il's (topo-il server/analysis.py): ``{"steps": [...]}``
with a fixed set of steps. omap runs it in Python over at most 30,000 rows it
downloaded; here the same recipe runs inside the database, so a layer of any
size can be analysed and two layers can be joined in space (``join_within``).
The route is app/api/analysis.py; the contract is docs/analysis-api.md.

**Nothing a caller sends becomes SQL text.** The statement is assembled from
fixed templates only:

* a table is named by its id in the map-layer catalogue
  (/api/tables/geo/layers); the caller resolves it to a ``Table`` whose
  ``relation`` came from the catalogue, never from the request;
* a field is named by its real column name, looked up in that table's column
  list; only a name found there is written into SQL, and always quoted
  (``_qi``). Every later step refers to the internal aliases c1, c2, ... the
  compiler hands out, not to the caller's names;
* every value (filter values, bbox, polygon, ``per``, sort order lists) is a
  bound parameter ($n), never text in the statement.

Each step becomes one CTE reading the previous one. A CTE referenced once is
inlined by Postgres 12+, so a ``within`` right after ``source`` reaches the
table's GiST index, and so does the lateral probe of ``join_within``.

Tables without geometry (app/services/analysis_sources.py: the police crime
years, the settlements reference) are sources too, ``Table.geo`` False: their
rows have no location, so ``within``, ``near`` and ``join_within`` on them are
refused with a Hebrew message (no_geo), while ``filter``, ``group`` (``distinct``
counts cases), ``join`` by a code, ``ratio`` and ``sort`` work as on any layer.
``join`` with ``"geometry": true`` gives location-less rows the geometry of the
row they joined (a statistical area's outline), so the result can be drawn.

Text columns: most OVER columns are text. Numeric work (sum, avg, >, ratio,
numeric sort) reads a value as a number only when the whole value is one
(``_num``: commas dropped, plain decimal or exponent); anything else is NULL,
never an error.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal

MAX_STEPS = 20
MAX_OUT = 2000            # rows an answer carries
MAX_TABLES = 3            # distinct tables in one recipe
MAX_FIELDS = 200          # columns a source brings
MAX_JOIN_FIELDS = 30
MAX_BY = 5
MAX_AGGS = 12
MAX_CONDS = 20
MAX_LIST = 500            # values in an in / not_in / order list
MAX_VALUE_CHARS = 500
MAX_RING = 2000           # points in a within polygon
LABEL_CHARS = 80
# "geometry": "shape" -- outlines instead of points (polygon rows, no group before)
SHAPE_TOLERANCE = 0.0002  # degrees, ~20 m: omap's own Douglas-Peucker tolerance
SHAPE_DIGITS = 5          # decimals per coordinate (~1 m)
SHAPE_RING_POINTS = 300   # vertices a ring may keep
SHAPE_MAX_BYTES = 1_500_000  # all outlines together; above it the answer falls back to points
GEOMETRY_MODES = ("point", "shape")

N, T, D, B = "number", "text", "date", "bool"
OPS = {"=", "!=", "in", "not_in", ">", ">=", "<", "<=", "contains", "empty", "not_empty"}
AGGS = {"count", "sum", "avg", "median", "min", "max", "distinct"}
STEP_OPS = ("source", "filter", "within", "group", "join", "join_within", "near", "ratio",
            "sort", "limit", "select")
# near: the modes and the largest distance (metres) each takes, as in omap's
# engine (topo-il server/analysis.py).
NEAR_MODES = ("count", "nearest", "none", "any")
NEAR_MAX = {"count": 10000, "none": 10000, "any": 10000, "nearest": 50000}
NEAR_K = 8                 # nearest: KNN candidates per row (one more when it meets itself)
NEAR_PAD = 1.04            # the degree box around a row is widened this much
NAME = re.compile(r"^[a-z][a-z0-9_]{0,39}$")     # names a recipe gives (as, prefix)
TABLE_ID = re.compile(r"^[A-Za-z0-9_]{1,120}$")
DATE_VALUE = re.compile(r"^\d{4}-\d{2}-\d{2}([ T]\d{2}:\d{2}(:\d{2})?)?$")

AGG_LABEL = {"count": "מספר", "sum": "סכום", "avg": "ממוצע", "median": "חציון",
             "min": "מינימום", "max": "מקסימום", "distinct": "ערכים שונים"}


class RecipeError(ValueError):
    """A recipe that cannot run, with a Hebrew message for the person."""


def kind_of(catalog_type: str | None) -> str:
    """The catalogue's column type (append_store._ckan_type) as a field type."""
    t = (catalog_type or "").lower()
    if t in ("int", "numeric"):
        return N
    if t == "timestamp":
        return D
    if t == "bool":
        return B
    return T


@dataclass
class Table:
    """A catalogue table, resolved by the caller (never from the request)."""
    id: str
    relation: str                       # SQL relation, already quoted
    columns: dict[str, tuple[str, str]]  # column name -> (field type, label)
    credit: str = ""
    version: str = ""                   # what the cache key changes with
    # join_within reads this instead of ``relation`` when set: the layer's
    # subdivided, indexed copy at this version (app/services/geo_subdivide.py)
    subdivided: str | None = None
    title: str = ""                     # the catalogue title (near's labels)
    # False for a table without geometry (services/analysis_sources): no
    # ``geom`` column; within / near / join_within refuse it
    geo: bool = True


@dataclass
class Field:
    id: str
    col: str     # internal alias in the current CTE
    type: str
    label: str


@dataclass
class Plan:
    sql: str
    params: list
    fields: list[Field]
    spatial_join: bool = field(default=False, kw_only=True)   # has a join_within step
    geo: str | None
    credits: list[str]
    shape: bool = False                 # the statement returns an outline column (shape)
    shape_fallback: str | None = None   # why "shape" was asked but cannot be given


def no_geo(i: int, op: str, t: Table | None = None) -> str:
    """The Hebrew refusal of a spatial step on rows (or a table) without a location."""
    what = f"ל-{t.id} אין מיקום (geo: null)" if t is not None else "לשורות כאן אין מיקום"
    return (f"שלב {i}: {op} צריך שכבה עם גאומטריה, ו{what}. טבלה כזו מחברים ב-join "
            "לפי קוד (סמל יישוב מול code ב-over_settlements, או סמל אזור סטטיסטי מול "
            "YISHUV_STAT11 בשכבת האזורים הסטטיסטיים 2011); join עם \"geometry\": true "
            "נותן לשורות את הגאומטריה של מה שחוברו אליו")


def _qi(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def table_ids(recipe) -> list[str]:
    """The catalogue ids a recipe reads, in order, deduplicated. Checks the
    recipe's shape first, so a malformed one fails before any lookup."""
    steps = _steps(recipe)
    out: list[str] = []
    for i, st in enumerate(steps, 1):
        if st.get("op") in ("source", "join", "join_within", "near"):
            tid = clean_table_id(st.get("from"), i)
            if tid not in out:
                out.append(tid)
    if len(out) > MAX_TABLES:
        raise RecipeError(f"עד {MAX_TABLES} שכבות בניתוח אחד")
    return out


def clean_table_id(x, i: int) -> str:
    if isinstance(x, str) and x.startswith("over:"):
        x = x[5:]                       # omap's own spelling of an OVER layer
    if not isinstance(x, str) or not TABLE_ID.match(x):
        raise RecipeError(f"שלב {i}: from הוא מזהה שכבה מהקטלוג /api/tables/geo/layers")
    return x


def _steps(recipe) -> list[dict]:
    if not isinstance(recipe, dict) or not isinstance(recipe.get("steps"), list):
        raise RecipeError('מתכון הוא {"steps": [...]}')
    steps = recipe["steps"]
    if not steps or len(steps) > MAX_STEPS:
        raise RecipeError(f"בין 1 ל-{MAX_STEPS} שלבים")
    for i, st in enumerate(steps, 1):
        if not isinstance(st, dict) or st.get("op") not in STEP_OPS:
            raise RecipeError(f"שלב {i}: סוג לא מוכר. יש: {', '.join(STEP_OPS)}")
    if steps[0]["op"] != "source":
        raise RecipeError("השלב הראשון הוא source")
    if any(st["op"] == "source" for st in steps[1:]):
        raise RecipeError("מקור נוסף מצרפים ב-join או ב-join_within")
    return steps


def cache_key(recipe, tables: dict[str, Table]) -> str:
    """Hash of the recipe and of the versions of the tables it reads."""
    blob = json.dumps({"r": recipe, "v": {t: tables[t].version for t in sorted(tables)}},
                      sort_keys=True, ensure_ascii=False, default=str)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


# ── SQL fragments ────────────────────────────────────────────────────────────

_NUM_RE = r"^[-+]?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][-+]?[0-9]{1,3})?$"


def _num(expr: str, typ: str) -> str:
    """``expr`` as numeric, or NULL when it does not read as a number."""
    if typ == N:
        return f"({expr})::numeric"
    s = f"btrim(replace(({expr})::text, ',', ''))"
    return f"(CASE WHEN {s} ~ '{_NUM_RE}' THEN {s}::numeric END)"


def _txt(expr: str) -> str:
    return f"btrim(({expr})::text)"


class _Compiler:
    def __init__(self, tables: dict[str, Table], ext: str):
        self.tables = tables
        self.ext = ext                  # quoted PostGIS schema
        self.params: list = []
        self.ctes: list[tuple[str, str]] = []
        self.n = 0
        self.fields: dict[str, Field] = {}
        self.geo: str | None = None     # "geom" (column g) | "point" (lng, lat) | None
        self.order: list[str] = []
        self.credits: list[str] = []
        self.spatial_join = False
        self.src: Table | None = None   # the source table, and its (column, alias)s,
        self.src_cols: list[tuple[str, str]] = []  # so near can tell a row from itself
        self.grouped = False

    # helpers
    def p(self, v) -> str:
        self.params.append(v)
        return f"${len(self.params)}"

    def alias(self) -> str:
        self.n += 1
        return f"c{self.n}"

    def fn(self, name: str) -> str:
        return f"{self.ext}.{name}"

    @property
    def cur(self) -> str:
        return self.ctes[-1][0]

    def add(self, body: str) -> None:
        self.ctes.append((f"s{len(self.ctes) + 1}", body))

    def need(self, f, i: int, what: str = "") -> Field:
        if not isinstance(f, str) or f not in self.fields:
            have = ", ".join(list(self.fields)[:40])
            raise RecipeError(f"שלב {i}{what}: אין שדה {str(f)[:60]!r}. יש: {have}")
        return self.fields[f]

    def geo_cols(self, prefix: str = "") -> list[str]:
        if self.geo == "geom":
            return [f"{prefix}g"]
        if self.geo == "point":
            return [f"{prefix}lng", f"{prefix}lat"]
        return []

    def point(self, prefix: str = "") -> str:
        """The row's point (a geometry), for geom rows."""
        return f"{self.fn('ST_Centroid')}({prefix}g)"

    def table(self, tid) -> Table:
        return self.tables[clean_table_id(tid, 0)]

    def credit(self, t: Table) -> None:
        if t.credit and t.credit not in self.credits:
            self.credits.append(t.credit)

    # steps
    def source(self, st: dict, i: int) -> None:
        t = self.table(st.get("from"))
        cols = list(t.columns.items())[:MAX_FIELDS]
        sel = []
        for name, (typ, label) in cols:
            a = self.alias()
            self.fields[name] = Field(name, a, typ, label or name)
            sel.append(f"t.{_qi(name)} AS {a}")
        if t.geo:
            sel.append("t.geom AS g")
        self.geo = "geom" if t.geo else None
        self.src = t
        self.src_cols = [(name, self.fields[name].col) for name, _ in cols]
        self.add(f"SELECT {', '.join(sel)} FROM {t.relation} t")
        self.credit(t)

    def cond(self, c, i: int, fields: dict[str, Field] | None = None) -> str:
        if not (isinstance(c, list) and 2 <= len(c) <= 3) or c[1] not in OPS:
            raise RecipeError(f"שלב {i}: תנאי הוא [שדה, פעולה, ערך]. פעולות: {', '.join(sorted(OPS))}")
        if fields is None:
            f = self.need(c[0], i)
        elif isinstance(c[0], str) and c[0] in fields:
            f = fields[c[0]]
        else:
            have = ", ".join(list(fields)[:40])
            raise RecipeError(f"שלב {i} (where): אין שדה {str(c[0])[:60]!r}. יש: {have}")
        op, v = c[1], (c[2] if len(c) > 2 else None)
        e = f.col
        if op == "empty":
            return f"({e} IS NULL OR {_txt(e)} = '')"
        if op == "not_empty":
            return f"({e} IS NOT NULL AND {_txt(e)} <> '')"
        if op in ("in", "not_in"):
            vals = v if isinstance(v, list) else [v]
            if not 1 <= len(vals) <= MAX_LIST:
                raise RecipeError(f"שלב {i}: בין 1 ל-{MAX_LIST} ערכים ב-{op}")
            texts = [_scalar_text(x, i) for x in vals]
            arr = self.p(texts)
            hit = f"{_txt(e)} = ANY({arr}::text[])"
            if fields is not None and all(t == t.strip() for t in texts):
                hit = f"({e} = ANY({arr}::text[]) OR {hit})"   # see the note at = below
            return hit if op == "in" else f"({e} IS NULL OR NOT ({hit}))"
        if op == "contains":
            return f"strpos(lower(({e})::text), lower({self.p(_scalar_text(v, i))}::text)) > 0"
        if op in ("=", "!="):
            if _is_number(v):
                eq = f"{_num(e, f.type)} = {self.p(_decimal(v))}::numeric"
            else:
                tv = _scalar_text(v, i)
                ph = self.p(tv)
                eq = f"{_txt(e)} = {ph}::text"
                if fields is not None and tv == tv.strip():
                    # near's where, inside a KNN: the plain comparison next to
                    # the trimmed one gives the planner the column's real
                    # statistics (btrim(col) = v alone is guessed at 0.5% of
                    # the rows, and a seq scan per row follows). Same result:
                    # col = v implies btrim(col) = v when v has no edge spaces.
                    eq = f"({e} = {ph}::text OR {eq})"
            return eq if op == "=" else f"({e} IS NULL OR NOT ({eq}))"
        # > >= < <=
        if f.type == D:
            if not (isinstance(v, str) and DATE_VALUE.match(v)):
                raise RecipeError(f"שלב {i}: השוואת תאריך צריכה ערך כמו 2024-01-31")
            return f"{e} {op} {self.p(v)}::text::timestamp"
        if not (_is_number(v) or (isinstance(v, str) and re.match(_NUM_RE, v.strip()))):
            raise RecipeError(f"שלב {i}: {op} צריך ערך מספרי")
        return f"{_num(e, f.type)} {op} {self.p(_decimal(v))}::numeric"

    def filter(self, st: dict, i: int) -> None:
        conds = st.get("where")
        if not isinstance(conds, list) or not 1 <= len(conds) <= MAX_CONDS:
            raise RecipeError(f"שלב {i}: where הוא [[שדה, פעולה, ערך], ...]")
        where = " AND ".join(self.cond(c, i) for c in conds)
        self.add(f"SELECT * FROM {self.cur} WHERE {where}")

    def within(self, st: dict, i: int) -> None:
        if self.geo is None:
            raise RecipeError(no_geo(i, "within"))
        if "bbox" in st:
            b = st["bbox"]
            if not (isinstance(b, list) and len(b) == 4 and all(_is_number(x) for x in b)):
                raise RecipeError(f"שלב {i}: bbox הוא [מערב, דרום, מזרח, צפון]")
            w, s, e, n = (float(x) for x in b)
            if not (-180 <= w <= e <= 180 and -90 <= s <= n <= 90):
                raise RecipeError(f"שלב {i}: bbox לא תקין")
            if self.geo == "point":
                cond = (f"lng BETWEEN {self.p(w)}::float8 AND {self.p(e)}::float8 "
                        f"AND lat BETWEEN {self.p(s)}::float8 AND {self.p(n)}::float8")
            else:
                env = (f"{self.fn('ST_MakeEnvelope')}({self.p(w)}::float8, {self.p(s)}::float8, "
                       f"{self.p(e)}::float8, {self.p(n)}::float8, 4326)")
                cond = f"g OPERATOR({self.ext}.&&) {env} AND {self.fn('ST_Intersects')}(g, {env})"
        else:
            ring = st.get("polygon")
            poly = self.polygon(ring, i)
            if self.geo == "point":
                pt = f"{self.fn('ST_SetSRID')}({self.fn('ST_MakePoint')}(lng, lat), 4326)"
                cond = f"{self.fn('ST_Intersects')}({poly}, {pt})"
            else:
                cond = f"g OPERATOR({self.ext}.&&) {poly} AND {self.fn('ST_Intersects')}(g, {poly})"
        self.add(f"SELECT * FROM {self.cur} WHERE {cond}")

    def polygon(self, ring, i: int) -> str:
        ok = (isinstance(ring, list) and 3 <= len(ring) <= MAX_RING
              and all(isinstance(p, list) and len(p) == 2 and all(_is_number(x) for x in p)
                      for p in ring))
        if not ok:
            raise RecipeError(f"שלב {i}: polygon הוא רשימה של 3 עד {MAX_RING:,} נקודות [lng, lat]")
        pts = [[float(p[0]), float(p[1])] for p in ring]
        if any(not (-180 <= x <= 180 and -90 <= y <= 90) for x, y in pts):
            raise RecipeError(f"שלב {i}: נקודה מחוץ לתחום קווי האורך והרוחב")
        if pts[0] != pts[-1]:
            pts.append(pts[0])
        gj = json.dumps({"type": "Polygon", "coordinates": [pts]})
        return (f"{self.fn('ST_MakeValid')}({self.fn('ST_SetSRID')}("
                f"{self.fn('ST_GeomFromGeoJSON')}({self.p(gj)}::text), 4326))")

    def group(self, st: dict, i: int) -> None:
        by = st.get("by") or []
        by = [by] if isinstance(by, str) else by
        if not isinstance(by, list) or len(by) > MAX_BY:
            raise RecipeError(f"שלב {i}: by הוא עד {MAX_BY} שדות")
        keys = [self.need(f, i, " (by)") for f in by]
        if len({k.id for k in keys}) != len(keys):
            raise RecipeError(f"שלב {i}: שדה כפול ב-by")
        aggs = st.get("agg") or [{"fn": "count", "as": "count"}]
        if not isinstance(aggs, list) or not 1 <= len(aggs) <= MAX_AGGS:
            raise RecipeError(f"שלב {i}: agg הוא רשימה של עד {MAX_AGGS} חישובים")
        sel, out = [], {}
        for k in keys:
            a = self.alias()
            sel.append(f"{k.col} AS {a}")
            out[k.id] = Field(k.id, a, k.type, k.label)
        for spec in aggs:
            fn = spec.get("fn") if isinstance(spec, dict) else None
            if fn not in AGGS:
                raise RecipeError(f"שלב {i}: פונקציות: {', '.join(sorted(AGGS))}")
            src = None if fn == "count" else self.need(spec.get("field"), i)
            name = spec.get("as") or (fn if src is None else f"{fn}_{src.id}")
            if spec.get("as") is not None:
                _name(name, i, "as")
            if name in out:
                raise RecipeError(f"שלב {i}: השם {name} כבר בשימוש. תנו as אחר")
            a = self.alias()
            typ = N
            if fn == "count":
                expr = "count(*)"
            elif fn == "distinct":
                expr = f"count(DISTINCT NULLIF({_txt(src.col)}, ''))"
            elif fn == "median":
                expr = f"percentile_cont(0.5) WITHIN GROUP (ORDER BY {_num(src.col, src.type)})"
            elif fn in ("min", "max") and src.type == D:
                expr, typ = f"{fn}({src.col})", D
            else:
                expr = f"{fn}({_num(src.col, src.type)})"
            sel.append(f"{expr} AS {a}")
            out[name] = Field(name, a, typ, _label(spec.get("label")) or
                              AGG_LABEL[fn] + (f" {src.label}" if src else ""))
        if self.geo == "geom":
            sel += [f"avg({self.fn('ST_X')}({self.point()})) AS lng",
                    f"avg({self.fn('ST_Y')}({self.point()})) AS lat"]
        elif self.geo == "point":
            sel += ["avg(lng) AS lng", "avg(lat) AS lat"]
        gb = f" GROUP BY {', '.join(k.col for k in keys)}" if keys else ""
        self.add(f"SELECT {', '.join(sel)} FROM {self.cur}{gb}")
        self.fields = out
        self.geo = "point" if self.geo else None
        self.order = []
        self.grouped = True

    def _take(self, st: dict, i: int, other: Table, skip: set[str]) -> list[tuple[str, str, Field]]:
        """[(column of other, new alias, new field)] for a join's fields."""
        want = st.get("fields")
        if want is None:
            want = [c for c in other.columns if c not in skip][:MAX_JOIN_FIELDS]
        if not isinstance(want, list) or not 1 <= len(want) <= MAX_JOIN_FIELDS:
            raise RecipeError(f"שלב {i}: fields הוא רשימה של 1 עד {MAX_JOIN_FIELDS} שדות")
        pre = st.get("prefix") or ""
        if pre:
            _name(pre + "x", i, "prefix")
        elif any(c in self.fields for c in want):
            pre = "j_"
        out = []
        for c in want:
            if not isinstance(c, str) or c not in other.columns:
                have = ", ".join(list(other.columns)[:40])
                raise RecipeError(f"שלב {i}: אין שדה {str(c)[:60]!r} ב-{other.id}. יש: {have}")
            name = pre + c
            if name in self.fields or any(name == f.id for _, _, f in out):
                raise RecipeError(f"שלב {i}: השם {name} כבר בשימוש. תנו prefix")
            typ, label = other.columns[c]
            out.append((c, self.alias(), Field(name, "", typ, label or c)))
        return out

    def join(self, st: dict, i: int) -> None:
        other = self.table(st.get("from"))
        on = st.get("on")
        if not (isinstance(on, list) and len(on) == 2):
            raise RecipeError(f"שלב {i}: on הוא [שדה כאן, שדה במקור]")
        left = self.need(on[0], i)
        right = on[1]
        if not isinstance(right, str) or right not in other.columns:
            raise RecipeError(f"שלב {i}: אין שדה {str(right)[:60]!r} ב-{other.id}")
        geometry = st.get("geometry", False)
        if not isinstance(geometry, bool):
            raise RecipeError(f"שלב {i}: geometry הוא true או false")
        if geometry and not other.geo:
            raise RecipeError(f"שלב {i}: geometry: true צריך שכבה עם גאומטריה, ול-{other.id} אין")
        if geometry and self.geo is not None:
            raise RecipeError(f"שלב {i}: geometry: true רק לשורות בלי מיקום (לשורות כאן יש)")
        take = self._take(st, i, other, {right})
        rk = _txt(f"o.{_qi(right)}")
        inner = ", ".join(f"o.{_qi(c)} AS {a}" for c, a, _ in take)
        outer = [f"j.{a}" for _, a, _ in take]
        inner_g = ""
        if geometry:
            # the joined row's geometry becomes the row's: an area's count drawn
            # on the area. Rows that found no match keep no location.
            inner_g, outer = ", o.geom AS g", outer + ["j.g AS g"]
        self.add(
            f"SELECT p.*, {', '.join(outer)} FROM {self.cur} p "
            f"LEFT JOIN (SELECT DISTINCT ON ({rk}) {rk} AS k, {inner}{inner_g} "
            f"FROM {other.relation} o "
            f"WHERE o.{_qi(right)} IS NOT NULL ORDER BY {rk}) j ON j.k = {_txt('p.' + left.col)}")
        for _, a, f in take:
            f.col = a
            self.fields[f.id] = f
        if geometry:
            self.geo = "geom"
        self.credit(other)

    def join_within(self, st: dict, i: int) -> None:
        other = self.table(st.get("from"))
        if self.geo is None:
            raise RecipeError(no_geo(i, "join_within"))
        if not other.geo:
            raise RecipeError(no_geo(i, "join_within", other))
        if self.geo != "geom":
            raise RecipeError(f"שלב {i}: join_within צריך שורות עם גאומטריה, לפני group")
        take = self._take(st, i, other, set())
        self.spatial_join = True
        pt = self.point("p.")
        inner = ", ".join(f"o.{_qi(c)} AS {a}" for c, a, _ in take)
        kind = "JOIN" if st.get("inside_only") is True else "LEFT JOIN"
        # The subdivided copy when there is one: every piece carries its area's
        # columns, so the first piece the point falls in answers as the area would.
        rel = other.subdivided or other.relation
        self.add(
            f"SELECT p.*, {', '.join(f'j.{a}' for _, a, _ in take)} FROM {self.cur} p "
            f"{kind} LATERAL (SELECT {inner} FROM {rel} o "
            f"WHERE o.geom OPERATOR({self.ext}.&&) {pt} "
            f"AND {self.fn('ST_Intersects')}(o.geom, {pt}) LIMIT 1) j ON true")
        for _, a, f in take:
            f.col = a
            self.fields[f.id] = f
        self.credit(other)

    def _hav(self, x1: str, y1: str, x2: str, y2: str) -> str:
        """Haversine metres on a 6,371 km sphere: omap's own formula, so the two
        engines round to the same metre."""
        return (f"(12742000.0 * asin(least(1.0, sqrt(power(sin(radians(({y2}) - ({y1})) / 2), 2) "
                f"+ cos(radians({y1})) * cos(radians({y2})) "
                f"* power(sin(radians(({x2}) - ({x1})) / 2), 2)))))")

    def near(self, st: dict, i: int) -> None:
        """For every row, the features of another layer within ``within`` metres:
        how many (count, and ``sum`` of a field of theirs), the distance to the
        nearest (nearest, and ``take`` a field of it), or only the rows with none
        / some (none / any).

        Distances are measured to each feature's centroid (a point layer: the
        point itself), from the row:

        * a Polygon / MultiPolygon row (an area, before any group): from its
          edge, in metres on the spheroid (``ST_DWithin`` / ``ST_Distance`` on
          geography). A feature inside the area is at 0 m;
        * any other row (a point, a line, a group's mean point): haversine
          metres from the row's point (the centroid of its geometry, or the
          group's mean point), omap's own formula.

        The GiST index of ``from`` finds the candidates: a degree box around
        the row's geometry (``&&``) for count, none and any, KNN (``<->``,
        NEAR_K candidates) for nearest; the distance then decides. KNN orders by
        the distance to the feature's geometry, so on a polygon ``from`` layer
        a feature whose centroid is nearer but whose outline is farther than
        the 8 found can be missed.

        A row never counts itself: when ``from`` is the source and no group came
        before, a feature with the row's geometry and every source column equal
        to the row's is skipped (omap's rule)."""
        if self.geo is None:
            raise RecipeError(no_geo(i, "near"))
        mode = st.get("mode", "count")
        if mode not in NEAR_MODES:
            raise RecipeError(f"שלב {i}: mode הוא count, nearest, none או any")
        r = st.get("within")
        if not _is_number(r) or not 1 <= r <= NEAR_MAX[mode]:
            raise RecipeError(f"שלב {i}: within הוא מרחק במטרים, 1 עד {NEAR_MAX[mode]:,}")
        r = float(r)
        other = self.table(st.get("from"))
        if not other.geo:
            raise RecipeError(no_geo(i, "near", other))
        ofields = {name: Field(name, f"o.{_qi(name)}", typ, label or name)
                   for name, (typ, label) in other.columns.items()}
        conds = st.get("where") or []
        if not isinstance(conds, list) or len(conds) > MAX_CONDS:
            raise RecipeError(f"שלב {i}: where הוא [[שדה, פעולה, ערך], ...]")
        where = [self.cond(c, i, ofields) for c in conds]

        def other_field(key: str) -> Field | None:
            v = st.get(key)
            if v is None or v == "":
                return None
            if not isinstance(v, str) or v not in ofields:
                have = ", ".join(list(ofields)[:40])
                raise RecipeError(f"שלב {i} ({key}): אין שדה {str(v)[:60]!r} ב-{other.id}. יש: {have}")
            return ofields[v]
        sum_f = other_field("sum") if mode == "count" else None
        take = other_field("take") if mode == "nearest" else None
        as_ = _name(st.get("as") or ("near_m" if mode == "nearest" else "near_n"), i, "as")
        new = [as_] if mode in ("count", "nearest") else []
        if sum_f:
            new.append(as_ + "_sum")
        if take:
            new.append(as_ + "_v")
        for name in new:
            if name in self.fields:
                raise RecipeError(f"שלב {i}: השם {name} כבר בשימוש. תנו as אחר")

        # The row's point, once, as two columns the candidates read; and for
        # geometry rows whether the row is an area (its edge is measured) and
        # the latitude its degree box is widened for.
        ax, ay = self.alias(), self.alias()
        geom = self.geo == "geom"
        if geom:
            aa, al = self.alias(), self.alias()
            pt = self.point("p.")
            gt = f"{self.fn('GeometryType')}(p.g)"
            self.add(f"SELECT p.*, {self.fn('ST_X')}({pt}) AS {ax}, {self.fn('ST_Y')}({pt}) AS {ay}, "
                     f"coalesce({gt} IN ('POLYGON', 'MULTIPOLYGON'), false) AS {aa}, "
                     f"greatest(abs({self.fn('ST_YMin')}(p.g)), abs({self.fn('ST_YMax')}(p.g))) AS {al} "
                     f"FROM {self.cur} p")
        else:
            self.add(f"SELECT p.*, p.lng AS {ax}, p.lat AS {ay} FROM {self.cur} p")
        ppt = f"{self.fn('ST_SetSRID')}({self.fn('ST_MakePoint')}(p.{ax}, p.{ay}), 4326)"
        oc = f"{self.fn('ST_Centroid')}(o.geom)"
        geog = f"{self.ext}.geography"
        d = self._hav(f"p.{ax}", f"p.{ay}", f"{self.fn('ST_X')}({oc})", f"{self.fn('ST_Y')}({oc})")
        rp = self.p(r)
        cw = list(where)
        same = (self.src is not None and other.id == self.src.id and not self.grouped
                and self.geo == "geom")
        if same:
            eq = [f"p.g OPERATOR({self.ext}.=) o.geom"]
            eq += [f"p.{a} IS NOT DISTINCT FROM o.{_qi(c)}" for c, a in self.src_cols]
            cw.append(f"NOT ({' AND '.join(eq)})")
        cw.append("o.geom IS NOT NULL")
        if mode == "nearest":
            k = NEAR_K + (1 if same else 0)
            tv = f", {take.col} AS v" if take else ""
            # The KNN picks k candidates by the index alone; the distance is
            # computed on those k only, outside it.
            dk = self._hav(f"p.{ax}", f"p.{ay}", "c0.cx", "c0.cy")
            near_to = ppt
            if geom:
                cg = (f"{self.fn('ST_SetSRID')}({self.fn('ST_MakePoint')}(c0.cx, c0.cy), 4326)")
                dk = (f"(CASE WHEN p.{aa} THEN {self.fn('ST_Distance')}(p.g::{geog}, {cg}::{geog}) "
                      f"ELSE {dk} END)")
                near_to = f"(CASE WHEN p.{aa} THEN p.g ELSE {ppt} END)"
            body = (f"SELECT {dk} AS d{', c0.v' if take else ''} FROM ("
                    f"SELECT {self.fn('ST_X')}({oc}) AS cx, {self.fn('ST_Y')}({oc}) AS cy{tv} "
                    f"FROM {other.relation} o WHERE {' AND '.join(cw)} "
                    f"ORDER BY o.geom OPERATOR({self.ext}.<->) {near_to} LIMIT {k}) c0")
            cols = [f"round(j.d)::bigint AS {self.alias_for(as_, N, st, other, r, 'nearest')}"]
            if take:
                cols.append(f"j.v AS {self.alias_for(as_ + '_v', take.type, st, other, r, 'take', take)}")
            self.add(f"SELECT p.*, {', '.join(cols)} FROM {self.cur} p LEFT JOIN LATERAL "
                     f"(SELECT d{', v' if take else ''} FROM ({body}) c WHERE d <= {rp}::float8 "
                     f"ORDER BY d LIMIT 1) j ON true")
        else:
            pad = self.p(r * NEAR_PAD)
            if geom:
                # The box around the whole geometry (a point's is the point's),
                # widened by the radius at its farthest latitude.
                deg = f"({pad}::float8 / (111320.0 * cos(radians(least(p.{al}, 89.0)))))"
                box = f"{self.fn('ST_Expand')}(p.g, {deg}, {pad}::float8 / 110574.0)"
                # An area: a planar ST_DWithin in degrees first (the radius as
                # degrees of longitude at the area's farthest latitude, so never
                # short of it), cheap on the area's cached tree; the geography
                # distance only for what is left. Measured on production: the
                # 3,857 areas of 2022 against 10,754 schools, without it over
                # 10 s, with it well under.
                dist = (f"(CASE WHEN p.{aa} THEN ({self.fn('ST_DWithin')}(p.g, {oc}, {deg}) "
                        f"AND ({self.fn('ST_Intersects')}(p.g, {oc}) "
                        f"OR {self.fn('ST_DWithin')}(p.g::{geog}, {oc}::{geog}, {rp}::float8))) "
                        f"ELSE {d} <= {rp}::float8 END)")
            else:
                box = (f"{self.fn('ST_Expand')}({ppt}, {pad}::float8 / (111320.0 * cos(radians(p.{ay}))), "
                       f"{pad}::float8 / 110574.0)")
                dist = f"{d} <= {rp}::float8"
            cand = (f"FROM {other.relation} o WHERE o.geom OPERATOR({self.ext}.&&) {box} "
                    f"AND {' AND '.join(cw)} AND {dist}")
            if mode in ("none", "any"):
                neg = "NOT " if mode == "none" else ""
                self.add(f"SELECT p.* FROM {self.cur} p WHERE {neg}EXISTS (SELECT 1 {cand})")
            else:
                cols = [f"j.n AS {self.alias_for(as_, N, st, other, r, 'count')}"]
                agg = "count(*) AS n"
                if sum_f:
                    agg += f", coalesce(sum({_num(sum_f.col, sum_f.type)}), 0) AS s"
                    cols.append(f"j.s AS {self.alias_for(as_ + '_sum', N, st, other, r, 'sum', sum_f)}")
                self.add(f"SELECT p.*, {', '.join(cols)} FROM {self.cur} p CROSS JOIN LATERAL "
                         f"(SELECT {agg} {cand}) j")
        self.credit(other)

    def alias_for(self, name: str, typ: str, st: dict, other: Table, r: float, kind: str,
                  src: Field | None = None) -> str:
        """A new field of near: its alias, registered with its Hebrew label."""
        a = self.alias()
        title = (other.title or other.id).split("(")[0].strip()
        dist = near_distance(r)
        given = _label(st.get("label"))
        if kind == "count":
            label = given or f"{title}: מספר עד {dist}"
        elif kind == "nearest":
            label = given or f"מרחק ל{title} הקרוב (מ')"
        elif kind == "sum":
            label = f"{src.label} בטווח {dist}"
        else:
            label = f"{src.label} (הקרוב)"
        self.fields[name] = Field(name, a, typ, label[:60])
        return a

    def ratio(self, st: dict, i: int) -> None:
        num, den = self.need(st.get("num"), i), self.need(st.get("den"), i)
        per = st.get("per", 1)
        if not _is_number(per) or per == 0:
            raise RecipeError(f"שלב {i}: per הוא מספר")
        name = _name(st.get("as") or "ratio", i, "as")
        if name in self.fields:
            raise RecipeError(f"שלב {i}: השם {name} כבר בשימוש")
        a = self.alias()
        d = _num(den.col, den.type)
        self.add(f"SELECT *, CASE WHEN {d} <> 0 THEN {_num(num.col, num.type)} * "
                 f"{self.p(_decimal(per))}::numeric / {d} END AS {a} FROM {self.cur}")
        label = _label(st.get("label")) or f"{num.label} ל-{_fmt(per)} {den.label}"
        self.fields[name] = Field(name, a, N, label)

    def sort(self, st: dict, i: int) -> None:
        f = self.need(st.get("by"), i)
        d = "ASC" if st.get("dir", "desc") == "asc" else "DESC"
        order = st.get("order")
        if order is not None:
            if not isinstance(order, list) or not 1 <= len(order) <= MAX_LIST:
                raise RecipeError(f"שלב {i}: order הוא רשימה של עד {MAX_LIST} ערכים")
            arr = self.p([_scalar_text(x, i) for x in order])
            expr = f"array_position({arr}::text[], {_txt(f.col)})"
        elif f.type == N:
            expr = _num(f.col, f.type)
        elif f.type == D:
            expr = f.col
        else:
            expr = _txt(f.col)
        self.order = [f"{expr} {d} NULLS LAST"] + self.order

    def limit(self, st: dict, i: int) -> None:
        n = st.get("n")
        if not isinstance(n, int) or isinstance(n, bool) or not 1 <= n <= MAX_OUT:
            raise RecipeError(f"שלב {i}: n בין 1 ל-{MAX_OUT}")
        self.add(f"SELECT * FROM {self.cur}{self.order_by()} LIMIT {int(n)}")

    def select(self, st: dict, i: int) -> None:
        keep = st.get("fields")
        if not isinstance(keep, list) or not keep:
            raise RecipeError(f"שלב {i}: fields ריק")
        fs = [self.need(f, i) for f in keep]
        self.fields = {f.id: f for f in fs}

    def order_by(self) -> str:
        return f" ORDER BY {', '.join(self.order)}" if self.order else ""

    def finish(self, shape: bool = False) -> str:
        cols = [f"{f.col}" for f in self.fields.values()]
        if self.geo == "geom":
            cols += [f"{self.fn('ST_X')}({self.point()}) AS lng",
                     f"{self.fn('ST_Y')}({self.point()}) AS lat"]
            if shape:
                # the row's outline, simplified to ~20 m in the database so a
                # detailed polygon never crosses the wire whole; only areal rows
                simple = f"{self.fn('ST_SimplifyPreserveTopology')}(g, {SHAPE_TOLERANCE!r}::float8)"
                cols.append(f"CASE WHEN {self.fn('ST_Dimension')}(g) = 2 THEN "
                            f"{self.fn('ST_AsGeoJSON')}({simple}, {SHAPE_DIGITS}) END AS shape")
        elif self.geo == "point":
            cols += ["lng", "lat"]
        cols.append("count(*) OVER () AS _n")
        withs = ",\n".join(f"{name} AS ({body})" for name, body in self.ctes)
        return (f"WITH {withs}\nSELECT {', '.join(cols)} FROM {self.cur}"
                f"{self.order_by()} LIMIT {MAX_OUT}")


def near_distance(r: float) -> str:
    """500 → "500 מ'", 1500 → "1.5 ק"מ" (near's labels)."""
    if r < 1000:
        return f"{int(round(r)):,} מ'"
    return f"{r / 1000:g} ק\"מ"


def compile_recipe(recipe, tables: dict[str, Table], ext: str, shape: bool = False) -> Plan:
    """The recipe as one SELECT with bound parameters. ``tables`` holds every
    id ``table_ids(recipe)`` returned. Raises RecipeError.

    ``shape``: return each row's outline as well as its point, when the rows
    still carry their own geometry (no ``group`` before). After a group the
    plan says why not (``shape_fallback``) and points are returned."""
    steps = _steps(recipe)
    c = _Compiler(tables, ext)
    for i, st in enumerate(steps, 1):
        getattr(c, st["op"])(st, i)
    if not c.fields:
        raise RecipeError("לתוצאה אין שדות")
    with_shape = shape and c.geo == "geom"
    fallback = None
    if shape and not with_shape:
        fallback = "grouped" if c.geo == "point" else "no_geometry"
    return Plan(c.finish(with_shape), c.params, list(c.fields.values()), c.geo, c.credits,
                shape=with_shape, shape_fallback=fallback, spatial_join=c.spatial_join)


def geometry_mode(v) -> bool:
    """The request's ``geometry`` field: True for "shape"; "point" or absent is False."""
    if v is None or v == "point":
        return False
    if v == "shape":
        return True
    raise RecipeError('geometry הוא "point" (ברירת מחדל) או "shape"')


# ── values ───────────────────────────────────────────────────────────────────

def _is_number(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def _decimal(v) -> Decimal:
    return Decimal(str(v).strip().replace(",", ""))


def _scalar_text(v, i: int) -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, int):
        return str(v)
    if isinstance(v, float) and math.isfinite(v):
        return str(int(v)) if v.is_integer() else repr(v)
    if isinstance(v, str) and len(v) <= MAX_VALUE_CHARS:
        return v.strip()
    raise RecipeError(f"שלב {i}: ערך הוא טקסט (עד {MAX_VALUE_CHARS} תווים) או מספר")


def _name(x, i: int, what: str) -> str:
    if not isinstance(x, str) or not NAME.match(x):
        raise RecipeError(f"שלב {i} ({what}): שם באותיות לטיניות קטנות, ספרות ו-_ (עד 40)")
    return x


def _label(x) -> str | None:
    return x.strip()[:LABEL_CHARS] if isinstance(x, str) and x.strip() else None


def _fmt(v) -> str:
    return f"{int(v):,}" if float(v).is_integer() else str(v)


def out_value(v):
    """A database value as JSON: numbers rounded as omap rounds them."""
    if isinstance(v, Decimal):
        v = float(v)
    if isinstance(v, float):
        if not math.isfinite(v):
            return None
        r = round(v, 2) if abs(v) < 1000 else round(v)
        return int(r) if float(r).is_integer() and abs(r) < 2**53 else r
    if isinstance(v, (datetime, date)):
        return v.isoformat()
    if v is None or isinstance(v, (int, str, bool)):
        return v
    return str(v)


def answer(plan: Plan, records: list) -> dict:
    """The JSON answer from the rows a plan's statement returned."""
    cols = [{"id": f.id, "type": f.type, "label": f.label} for f in plan.fields]
    rows, feats = [], []
    total = int(records[0]["_n"]) if records else 0
    shapes: dict[int, dict] = {}
    for k, r in enumerate(records):
        row = {f.id: out_value(r[f.col]) for f in plan.fields}
        rows.append(row)
        if plan.geo and r["lng"] is not None and r["lat"] is not None:
            if plan.shape:
                o = outline(r["shape"])
                if o is not None:
                    shapes[len(feats)] = o
            feats.append({"type": "Feature",
                          "geometry": {"type": "Point",
                                       "coordinates": [round(float(r["lng"]), 5),
                                                       round(float(r["lat"]), 5)]},
                          "properties": {**row, "_i": k}})
    out = {"columns": cols, "rows": rows,
           "geo": {"type": "FeatureCollection", "features": feats} if plan.geo else None,
           "credits": plan.credits, "n": total, "truncated": total > len(rows)}
    fallback = plan.shape_fallback
    if plan.shape and records:
        if not shapes:
            fallback = "not_polygon"
        elif sum(len(json.dumps(g, separators=(",", ":"))) for g in shapes.values()) \
                > SHAPE_MAX_BYTES:
            fallback = "too_large"
        else:
            for j, g in shapes.items():
                feats[j]["geometry"] = g
    if fallback:
        out["geometry_fallback"] = fallback
    return out


# ── outlines ("geometry": "shape") ───────────────────────────────────────────

def _dp(pts: list, tol: float) -> list:
    """Douglas-Peucker on an open polyline (first and last points kept)."""
    if len(pts) < 3:
        return list(pts)
    keep = [False] * len(pts)
    keep[0] = keep[-1] = True
    stack = [(0, len(pts) - 1)]
    t2 = tol * tol
    while stack:
        a, b = stack.pop()
        ax, ay = pts[a]
        bx, by = pts[b]
        dx, dy = bx - ax, by - ay
        L = dx * dx + dy * dy
        best, at = -1.0, -1
        for i in range(a + 1, b):
            px, py = pts[i]
            if L == 0:
                d = (px - ax) ** 2 + (py - ay) ** 2
            else:
                t = max(0.0, min(1.0, ((px - ax) * dx + (py - ay) * dy) / L))
                d = (px - ax - t * dx) ** 2 + (py - ay - t * dy) ** 2
            if d > best:
                best, at = d, i
        if at > 0 and best > t2:
            keep[at] = True
            stack += [(a, at), (at, b)]
    return [p for p, k in zip(pts, keep) if k]


def _ring(ring: list) -> list | None:
    """A closed ring of at most SHAPE_RING_POINTS vertices, coordinates at
    SHAPE_DIGITS decimals, without repeated points; None when it collapses."""
    pts = []
    for p in ring:
        q = [round(float(p[0]), SHAPE_DIGITS), round(float(p[1]), SHAPE_DIGITS)]
        if not pts or q != pts[-1]:
            pts.append(q)
    if len(pts) > 1 and pts[0] == pts[-1]:
        pts.pop()
    if len(pts) < 3:
        return None
    if len(pts) + 1 > SHAPE_RING_POINTS:
        # split the ring at its farthest point so neither half is degenerate,
        # then widen the tolerance until it fits
        far = max(range(len(pts)), key=lambda i: (pts[i][0] - pts[0][0]) ** 2
                  + (pts[i][1] - pts[0][1]) ** 2)
        tol = SHAPE_TOLERANCE
        while True:
            a = _dp(pts[:far + 1], tol)
            b = _dp(pts[far:] + [pts[0]], tol)
            out = a + b[1:-1]
            if len(out) + 1 <= SHAPE_RING_POINTS:
                break
            tol *= 1.5
        pts = out
    if len(pts) < 3:
        return None
    return pts + [pts[0]]


def _polygon(rings: list) -> list | None:
    if not rings:
        return None
    outer = _ring(rings[0])
    if outer is None:
        return None
    return [outer] + [h for h in (_ring(r) for r in rings[1:]) if h is not None]


def outline(gj) -> dict | None:
    """The database's simplified outline (GeoJSON text) as a Polygon or
    MultiPolygon, holes kept, rings capped; None for anything else."""
    if not gj:
        return None
    try:
        g = json.loads(gj) if isinstance(gj, str) else gj
        if g.get("type") == "Polygon":
            p = _polygon(g.get("coordinates") or [])
            return {"type": "Polygon", "coordinates": p} if p else None
        if g.get("type") == "MultiPolygon":
            ps = [p for p in (_polygon(x) for x in g.get("coordinates") or []) if p]
            if not ps:
                return None
            if len(ps) == 1:
                return {"type": "Polygon", "coordinates": ps[0]}
            return {"type": "MultiPolygon", "coordinates": ps}
    except (ValueError, TypeError, AttributeError, IndexError):
        return None
    return None


# ── real column kinds (geo-info) ─────────────────────────────────────────────

_NUM_PY = re.compile(_NUM_RE)
_DATE_PY = re.compile(r"^(\d{4}-\d{1,2}-\d{1,2}([ T].*)?|\d{1,2}[/.]\d{1,2}[/.]\d{2,4}( .*)?)$")
CATEGORY_MAX = 100


def classify(values: list, *, distinct: int | None, catalog_type: str | None) -> dict:
    """``{k, nd[, year]}`` for one column from a sample of its values.

    k: number | date | category | text | empty. A text column is a number (or
    a date) when at least 95% of its non-empty sampled values read as one.
    ``nd`` is the distinct count (the planner's estimate when there is one,
    else the sample's). ``year`` marks a number column whose values are all
    whole years between 1900 and 2100."""
    vals = [str(v).strip() for v in values if v is not None and str(v).strip() != ""]
    nd = distinct if distinct is not None else len(set(vals))
    base = kind_of(catalog_type)
    if not vals:
        return {"k": "empty", "nd": 0}
    if base == D:
        return {"k": "date", "nd": nd}
    nums = [v for v in vals if _NUM_PY.match(v.replace(",", ""))]
    if base == N or len(nums) >= 0.95 * len(vals):
        out = {"k": "number", "nd": nd}
        try:
            xs = [float(v.replace(",", "")) for v in nums]
            if xs and all(x.is_integer() and 1900 <= x <= 2100 for x in xs):
                out["year"] = True
        except ValueError:
            pass
        return out
    if sum(1 for v in vals if _DATE_PY.match(v)) >= 0.95 * len(vals):
        return {"k": "date", "nd": nd}
    if base == B or nd <= CATEGORY_MAX:
        return {"k": "category", "nd": nd}
    return {"k": "text", "nd": nd}


def distinct_estimate(n_distinct: float | None, rows: int | None) -> int | None:
    """pg_stats.n_distinct as a count: negative means a fraction of the rows."""
    if n_distinct is None:
        return None
    if n_distinct >= 0:
        return int(n_distinct)
    if rows is None or rows <= 0:
        return None
    return max(1, int(round(-n_distinct * rows)))
