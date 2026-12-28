"""עסקאות נדל"ן — the read path over the מיסוי מקרקעין deal register.

One source, one table, and the table is FOUND rather than named: its physical
name carries the tracked dataset's id, and the corpus was published as one file
per settlement before being merged, so the name has already changed once.
``nadlan_index.deals_table()`` resolves it by column signature (largest wins) and
memoises the answer; every query here goes through it, and a deployment that
does not track the corpus answers 503 rather than erroring on a missing table.

3.84 M reported deals back to 1998, scraped from nadlan.taxes.gov.il and kept in
the append DB like every other tracked dataset. Nothing here derives or corrects it — the project's
job is to make a register that the publisher only lets you read one גוש at a
time queryable as a whole, and to say plainly where it disagrees with
nadlan.gov.il (the "פערים" report that shares the page).

Three shapes of question, three shapes of query:

* **browse** — :func:`search`, filtered and paged, newest first;
* **shape** — :func:`series` (deals and median price per year) and
  :func:`breakdown` (per deal type), both under the SAME filters as the browse
  so a chart can never describe a different population than the table under it;
* **pick lists** — :func:`settlements` and :func:`natures`, cached, because both
  are whole-table aggregates that only move when the scraper appends.

**Every column in the register is text.** Dates are DD/MM/YYYY and ``to_date``
is only STABLE, so ordering and range filters go through
:data:`nadlan_index.DEAL_SORT_KEY` — the same immutable ``substr`` expression
the index is built on, imported rather than retyped so the two cannot drift.

**The settlement key is the NAME.** 674,340 rows (17.5%) carry an empty
``settlement_code`` while only 2,171 lack a name, so the code is an optional
extra here, never the filter.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time

from app.services import append_store
from app.services import nadlan_index
from app.services import nadlan_text
from app.services import stored_aggregates
from app.services.nadlan_index import DEAL_SORT_KEY, _t
from app.services.nadlan_query import _console_url, _deal_row, _iso, _lit

logger = logging.getLogger(__name__)

# The dataset this whole project reads, so the UI and the API can link to its
# version history rather than describing it.
DATASET_ID = "fd06f5ae-8a4f-4120-b275-8a514ad23499"
# Raised by every read when the corpus is not tracked on this deployment. The
# API turns it into the same 503 as "not built yet", which is what it is.
class DealsUnavailable(RuntimeError):
    pass


async def _src() -> tuple[str, str]:
    src = await nadlan_index.deals_table()
    if not src:
        raise DealsUnavailable("מאגר עסקאות הנדל\"ן אינו נטען בסביבה הזו")
    return src
SOURCE_URL = "https://nadlan.taxes.gov.il/svinfonadlan2010/startpage.aspx"

# Same budget as the nadlan lookup: a browse that needs longer is a missing
# index, and should fail loudly rather than hold a Neon compute open.
_TIMEOUT_MS = 8000
# The cached whole-table aggregates get their own, longer ceiling. Measured in
# production: the browse, the series and the per-settlement list all answer in
# 1-5s, but stats() counts DISTINCT (gush||'-'||chelka) over 3.84 M rows and
# came in just over 8s — it 500'd on the first deploy. It is cached, so it runs
# a few times an hour rather than per page load, and the page renders without
# it either way; the ceiling is here to bound it, not to make it fail.
_AGGREGATE_TIMEOUT_MS = 25000
MAX_LIMIT = 200
# An exact COUNT over a settlement's whole history is a real cost for a number
# nobody reads past the first page, so the total is counted to here and then
# reported as "more than". 10,001 rows is a few milliseconds on the index.
COUNT_CAP = 10_000

# Price per sqm actually bought: amount / (whole-asset area × share sold). The
# register's area is the whole asset's while the amount pays for the share only,
# so the raw amount/area of a 50% sale reads as half the market price (measured:
# 19.3k vs 33.3k median for flats in the three big cities, 2024-25, same median
# area). NULL when the area or the share is zero — never a division by zero.
PPSQM_NORM = ("nullif(deal_amount, '')::numeric / nullif(nullif(asset_area, '')::numeric"
              " * nullif(portion, '')::numeric, 0)")

SORT_MODES = {
    "date_desc": f"{DEAL_SORT_KEY} DESC",
    "date_asc": f"{DEAL_SORT_KEY} ASC",
    "amount_desc": "nullif(deal_amount, '')::bigint DESC NULLS LAST",
    "amount_asc": "nullif(deal_amount, '')::bigint ASC NULLS LAST",
    "area_desc": "nullif(asset_area, '')::bigint DESC NULLS LAST",
}


# Shared with deals_govmap: both read the deals corpora (see append_store.ReadGate).
DEALS_CONCURRENCY = 4
DEALS_QUEUE = 8
gate = append_store.ReadGate("deals", DEALS_CONCURRENCY, DEALS_QUEUE)


async def _fetch(sql: str, *args, timeout_ms: int = _TIMEOUT_MS) -> list[dict]:
    return await append_store.gated_fetch(gate, sql, args, timeout_ms)


def _int(v):
    # numeric medians come back as Decimal; hand JSON a plain int.
    return int(v) if v is not None else None


def _num(v):
    return float(v) if v is not None else None


# ── the filter, in one place ──────────────────────────────────────────────────
# search(), series() and breakdown() all build from this, so the table and the
# charts above it always describe the same rows. A filter the caller did not set
# is not in the WHERE clause at all, rather than a `$n IS NULL OR …` that would
# defeat the index.
def _where(f: dict) -> tuple[str, list]:
    clauses: list[str] = []
    args: list = []

    def arg(v) -> str:
        args.append(v)
        return f"${len(args)}"

    if f.get("settlement"):
        clauses.append(f"settlement = {arg(f['settlement'])}")
    if f.get("settlement_code"):
        clauses.append(f"settlement_code = {arg(str(f['settlement_code']))}")
    if f.get("gush"):
        clauses.append(f"gush = {arg(str(f['gush']))}")
    if f.get("helka"):
        clauses.append(f"chelka = {arg(str(f['helka']))}")
    if f.get("sub_parcel"):
        clauses.append(f"sub_chelka = {arg(str(f['sub_parcel']).zfill(3))}")
    if f.get("nature"):
        clauses.append(f"deal_nature = {arg(f['nature'])}")
    # Dates arrive as ISO and are compared against the sortable YYYYMMDD form,
    # which is a plain text comparison on the indexed expression.
    if f.get("date_from"):
        clauses.append(f"{DEAL_SORT_KEY} >= {arg(f['date_from'].replace('-', ''))}")
    if f.get("date_to"):
        clauses.append(f"{DEAL_SORT_KEY} <= {arg(f['date_to'].replace('-', ''))}")
    if f.get("min_amount"):
        clauses.append(f"nullif(deal_amount, '')::bigint >= {arg(int(f['min_amount']))}")
    if f.get("max_amount"):
        clauses.append(f"nullif(deal_amount, '')::bigint <= {arg(int(f['max_amount']))}")
    if f.get("min_rooms"):
        clauses.append(f"nullif(room_num, '')::numeric >= {arg(float(f['min_rooms']))}")
    if f.get("max_rooms"):
        clauses.append(f"nullif(room_num, '')::numeric <= {arg(float(f['max_rooms']))}")
    # An address, already resolved to the גוש/חלקה pairs it stands on (see
    # resolve_address). Checked by presence, not truthiness: an address that
    # resolved to NO parcel must answer nothing, not drop out of the filter
    # and answer the whole settlement.
    if "parcels" in f:
        gs, hs = f["parcels"]
        clauses.append(f"(gush, chelka) IN (SELECT g, h FROM unnest({arg(list(gs))}::text[], "
                       f"{arg(list(hs))}::text[]) AS t(g, h))")
    return (" AND ".join(clauses) or "true"), args


# ── address → parcels ─────────────────────────────────────────────────────────
# The register has no address column at all: it is published per גוש/חלקה. An
# address therefore reaches it only through the נדל"ן לעם crosswalk, where each
# address in the national address list is linked to the parcel its point falls
# in. That link exists for a minority of the register (measured 2026-09-27 on a
# 2025 sample: 37% of the parcels that had a deal carry any address), because
# the address list covers the big cities and the geocoded remainder. A miss is
# therefore usually coverage, and resolve_address says which of the three
# failures it was rather than just "nothing found".
MAX_ADDRESS_PARCELS = 1000
# A whole street, pairs and all, is too long for the /data deep-link; the link
# carries the resolution as a subquery instead, which also shows HOW it was done.
_ADDR_T = f"public.{nadlan_index._qi(nadlan_index.ADDRESSES_TABLE)}"
_PARCEL_T = f"public.{nadlan_index._qi(nadlan_index.PARCELS_TABLE)}"


async def resolve_address(settlement: str, street: str, house: str | None) -> dict:
    """The גוש/חלקה pairs under an address (or a whole street), with how it went.

    ``house`` may carry a letter (12א); the letter is ignored, so 12א finds every
    entrance of 12 — the register could not tell them apart anyway, it has no
    address to tell them apart by."""
    num, _sfx = nadlan_text.parse_house_number(house) if house else (None, None)
    rows = await _fetch(f"""
        WITH sc AS (SELECT public.over_settlement_code($1) AS code),
             sk AS (SELECT sc.code, public.over_street_key(sc.code, $2) AS key FROM sc),
             a AS (
               SELECT a.parcel_key FROM {_ADDR_T} a, sk
               WHERE a.settlement_code = sk.code AND a.street_key = sk.key
                 AND ($3::int IS NULL OR a.house_num = $3)
             )
        SELECT sk.code, sk.key,
               (SELECT count(*) FROM a) AS addresses,
               (SELECT count(*) FROM a WHERE a.parcel_key IS NOT NULL) AS linked,
               (SELECT coalesce(array_agg(DISTINCT p.gush::text || '-' || p.parcel::text), '{{}}')
                  FROM a JOIN {_PARCEL_T} p ON p.parcel_key = a.parcel_key) AS pairs
        FROM sk
    """, settlement, street, num)
    r = rows[0] if rows else {}
    pairs = sorted(r.get("pairs") or [])[:MAX_ADDRESS_PARCELS]
    if not r.get("code"):
        status = "settlement_unknown"
    elif not r.get("key"):
        status = "street_unknown"
    elif not r.get("addresses"):
        status = "house_unknown" if num is not None else "street_not_located"
    elif not pairs:
        status = "not_linked"
    else:
        status = "ok"
    return {
        "status": status, "settlement": settlement, "street": street,
        "house": house or None, "addresses": r.get("addresses") or 0,
        "linked": r.get("linked") or 0, "parcels": pairs,
        "_pairs": ([p.split("-")[0] for p in pairs], [p.split("-")[1] for p in pairs]),
    }


def _address_console_where(f: dict) -> str:
    num, _ = nadlan_text.parse_house_number(f["house"]) if f.get("house") else (None, None)
    sc = f"public.over_settlement_code({_lit(f['settlement'])})"
    house = f" AND a.house_num = {int(num)}" if num is not None else ""
    return (f"(gush, chelka) IN (SELECT p.gush::text, p.parcel::text\n"
            f"  FROM {_ADDR_T} a JOIN {_PARCEL_T} p ON p.parcel_key = a.parcel_key\n"
            f"  WHERE a.settlement_code = {sc}\n"
            f"    AND a.street_key = public.over_street_key({sc}, {_lit(f['street'])}){house})")


async def addresses_for(pairs: list[tuple[str, str]], per_parcel: int = 3) -> dict[str, dict]:
    """``"gush-helka"`` -> the addresses the crosswalk links to that parcel.

    For DISPLAY beside a deal. A parcel is often a building with several
    entrances, or a block with several buildings, so it can carry many; the
    first few are shown and the rest counted. Best-effort: a deployment without
    the נדל"ן לעם tables still serves the register, just without the column."""
    keys = sorted({f"{g}-{h}" for g, h in pairs if g and h})
    if not keys:
        return {}
    try:
        rows = await _fetch(f"""
            SELECT DISTINCT p.gp_key, a.street_name, a.house_num, coalesce(a.house_suffix, '') AS sfx
            FROM {_PARCEL_T} p JOIN {_ADDR_T} a ON a.parcel_key = p.parcel_key
            WHERE p.gp_key = ANY($1::text[])
            ORDER BY p.gp_key, a.street_name, a.house_num, sfx
        """, keys)
    except Exception as e:  # noqa: BLE001
        logger.info("deals: address lookup unavailable: %s", e)
        return {}
    out: dict[str, dict] = {}
    for r in rows:
        name = (r.get("street_name") or "").strip()
        if not name or name == "?" or not r.get("gp_key"):
            continue
        house = r.get("house_num")
        label = name + (f" {house}{r.get('sfx') or ''}" if house is not None else "")
        slot = out.setdefault(r["gp_key"], {"addresses": [], "total": 0})
        slot["total"] += 1
        if len(slot["addresses"]) < per_parcel:
            slot["addresses"].append(label)
    return out


# ── neighbourhood / statistical area → parcels ────────────────────────────────
# The register has no neighbourhood and no statistical area either, so both
# reach it the way an address does: resolved to the גוש/חלקה pairs they cover,
# and filtered on those pairs.
#
# * **Statistical area (א"ס)** — the CBS 2022 division, the same layer נדל"ן לעם
#   shows on a property. A parcel belongs to the area its centroid falls in
#   (point-in-polygon), as in nadlan_query.stat_areas(). National coverage: every
#   settlement CBS divides into areas.
# * **Neighbourhood** — no national neighbourhood map is published. Two sources
#   name one per parcel: GovMap's deal layer (nadlan.gov.il, ``govmap_deals``,
#   80 settlements, 2,591 names) and the address list's ``neighbourhood`` column
#   (86 settlements, written "שכונת X"). Measured 2026-11-15: after dropping the
#   "שכונת" prefix 1,291 of 1,409 address-list names are spelled exactly as
#   GovMap spells them, so the two are merged by that name and a parcel counts
#   in a neighbourhood if EITHER source puts it there. Together: 88 settlements,
#   the big cities. Elsewhere the list is empty and the page says so.
MAX_AREA_PARCELS = 5000  # the biggest neighbourhood (הדר, חיפה) is 2,402 parcels
_GOVMAP_DEALS_T = "public.govmap_deals"
_STAT_T = _t(nadlan_index.STAT_AREA_SRC)
_STAT_POP_T = _t(nadlan_index.STAT_AREA_POP_SRC)
# The address list writes "שכונת רמת אביב"; GovMap writes "רמת אביב".
_HOOD_NORM_SQL = r"btrim(regexp_replace(btrim({col}), '^שכונת\s+', ''))"


# The settlement code as a parameter, typed. Left bare, asyncpg types $1 from
# its first use, and in a statement that also compares it with a ::numeric
# column (the statistical areas) $1 became numeric: then ``settlement_id = $1``
# is integer = numeric, the index on settlement_id cannot answer it, and
# govmap_deals was read whole — /api/deals/areas for one small village ran
# past 25s and was asked again (190 full reads an hour, 2026-12-21).
_CODE_ARG = "$1::int"


def _pg() -> str:
    return nadlan_index.postgis_schema.qschema()


def _stat_area_pairs_sql(code: str, area: str) -> str:
    """Parcels whose centroid is inside one statistical area. ``code`` and
    ``area`` are SQL expressions (placeholders, or literals for the deep-link)."""
    pg = _pg()
    return (f"SELECT DISTINCT p.gush::text AS g, p.parcel::text AS h\n"
            f"  FROM {_STAT_T} a JOIN {_PARCEL_T} p\n"
            f"    ON p.centroid OPERATOR({pg}.&&) a.geom AND {pg}.ST_Contains(a.geom, p.centroid)\n"
            f"  WHERE nullif(btrim(a.\"SEMEL_YISHUV\"), '')::numeric = {code}\n"
            f"    AND nullif(btrim(a.\"STAT_2022\"), '')::numeric = {area}")


def _hood_pairs_sql(code: str, hood: str, with_govmap: bool) -> str:
    """Parcels named as being in one neighbourhood, by either source."""
    addr = (f"SELECT p.gush::text AS g, p.parcel::text AS h\n"
            f"  FROM {_ADDR_T} a JOIN {_PARCEL_T} p ON p.parcel_key = a.parcel_key\n"
            f"  WHERE a.settlement_code = {code}\n"
            f"    AND {_HOOD_NORM_SQL.format(col='a.neighbourhood')} = {hood}")
    if not with_govmap:
        return addr
    return (f"SELECT gush::text AS g, parcel::text AS h FROM {_GOVMAP_DEALS_T}\n"
            f"  WHERE settlement_id = {code} AND btrim(neighborhood) = {hood}\n"
            f"    AND gush IS NOT NULL AND parcel IS NOT NULL\n"
            f"UNION\n{addr}")


async def _has_govmap_deals() -> bool:
    async def produce():
        try:
            rows = await _fetch(f"SELECT to_regclass('{_GOVMAP_DEALS_T}') IS NOT NULL AS ok")
            return bool(rows and rows[0]["ok"])
        except Exception:  # noqa: BLE001
            return False
    return await _cached("has_govmap_deals", produce)


async def _settlement_code(settlement: str) -> int | None:
    async def produce():
        rows = await _fetch("SELECT public.over_settlement_code($1) AS code", settlement)
        return rows[0]["code"] if rows else None
    return await _cached(f"sc:{settlement}", produce)


async def areas(settlement: str) -> dict:
    """The neighbourhoods and statistical areas of one settlement, for the pickers.

    Each statistical area carries its population, its main function and the
    neighbourhood most of its parcels are in, so "אזור 113" reads as a place."""
    async def produce():
        code = await _settlement_code(settlement)
        if code is None:
            return {"settlement": settlement, "settlement_code": None,
                    "neighbourhoods": [], "stat_areas": []}
        govmap = await _has_govmap_deals()
        hood_src = (f"SELECT {_HOOD_NORM_SQL.format(col='a.neighbourhood')} AS hood, "
                    f"p.gush::text AS g, p.parcel::text AS h\n"
                    f"  FROM {_ADDR_T} a JOIN {_PARCEL_T} p ON p.parcel_key = a.parcel_key\n"
                    f"  WHERE a.settlement_code = $1::int AND nullif(btrim(a.neighbourhood), '') IS NOT NULL")
        if govmap:
            hood_src = (f"SELECT btrim(neighborhood) AS hood, gush::text AS g, parcel::text AS h\n"
                        f"  FROM {_GOVMAP_DEALS_T}\n"
                        f"  WHERE settlement_id = $1::int AND nullif(btrim(neighborhood), '') IS NOT NULL\n"
                        f"    AND gush IS NOT NULL AND parcel IS NOT NULL\n"
                        f"UNION\n{hood_src}")
        pg = _pg()
        hoods, stats = await asyncio.gather(
            _fetch(f"""
                WITH x AS ({hood_src})
                SELECT hood, count(DISTINCT (g, h)) AS parcels FROM x
                WHERE hood <> '' AND hood <> 'שכונת'
                GROUP BY hood ORDER BY hood
            """, code, timeout_ms=_AGGREGATE_TIMEOUT_MS),
            _fetch(f"""
                WITH a AS (
                  SELECT nullif(btrim(a."STAT_2022"), '')::numeric::int AS area,
                         nullif(btrim(a."ROVA"), '')::numeric::int AS rova,
                         nullif(btrim(a."TAT_ROVA"), '')::numeric::int AS tat_rova,
                         btrim(a."YISHUV_STAT_2022") AS ys, a.geom
                  FROM {_STAT_T} a
                  WHERE nullif(btrim(a."SEMEL_YISHUV"), '')::numeric = $1::int
                ),
                pa AS (
                  SELECT a.area, p.gush::text AS g, p.parcel::text AS h
                  FROM a JOIN {_PARCEL_T} p
                    ON p.centroid OPERATOR({pg}.&&) a.geom AND {pg}.ST_Contains(a.geom, p.centroid)
                ),
                hp AS ({hood_src}),
                top AS (
                  SELECT DISTINCT ON (pa.area) pa.area, hp.hood
                  FROM pa JOIN hp ON hp.g = pa.g AND hp.h = pa.h
                  WHERE hp.hood <> '' AND hp.hood <> 'שכונת'
                  GROUP BY pa.area, hp.hood
                  ORDER BY pa.area, count(*) DESC, hp.hood
                )
                SELECT a.area, a.rova, a.tat_rova,
                       (SELECT count(*) FROM pa WHERE pa.area = a.area) AS parcels,
                       nullif(btrim(pop."Pop_Total"), '')         AS population,
                       nullif(btrim(pop."Main_Function_Txt"), '') AS main_function,
                       top.hood
                FROM a
                LEFT JOIN {_STAT_POP_T} pop ON btrim(pop."YISHUV_STAT22") = a.ys
                LEFT JOIN top ON top.area = a.area
                WHERE a.area IS NOT NULL
                ORDER BY a.area
            """, code, timeout_ms=_AGGREGATE_TIMEOUT_MS),
        )

        def _pop(v):
            try:
                return int(float(v))
            except (TypeError, ValueError):
                return None

        return {
            "settlement": settlement, "settlement_code": code,
            "neighbourhoods": [{"name": r["hood"], "parcels": r["parcels"]} for r in hoods],
            "stat_areas": [{
                "code": r["area"], "rova": r["rova"], "tat_rova": r["tat_rova"],
                "parcels": r["parcels"], "population": _pop(r.get("population")),
                "main_function": r.get("main_function"), "neighbourhood": r.get("hood"),
            } for r in stats],
        }
    return await _cached(f"areas:{settlement}", produce, back_off=True)


async def resolve_area(settlement: str, neighbourhood: str | None,
                       stat_area: int | None) -> dict:
    """The גוש/חלקה pairs under a neighbourhood and/or a statistical area.

    Both given → the parcels in both. Like resolve_address, the status says why
    nothing was found rather than leaving an empty table to explain itself."""
    async def produce():
        code = await _settlement_code(settlement)
        if code is None:
            return {"status": "settlement_unknown", "settlement": settlement,
                    "neighbourhood": neighbourhood, "stat_area": stat_area,
                    "parcels": 0, "_pairs": ([], [])}
        parts, args = [], [code]
        if neighbourhood:
            args.append(neighbourhood.strip())
            parts.append(_hood_pairs_sql(_CODE_ARG, f"${len(args)}", await _has_govmap_deals()))
        if stat_area is not None:
            args.append(int(stat_area))
            parts.append(_stat_area_pairs_sql(_CODE_ARG, f"${len(args)}"))
        body = "\nINTERSECT\n".join(f"({p})" for p in parts)
        rows = await _fetch(f"SELECT g, h FROM ({body}) x ORDER BY g, h "
                            f"LIMIT {MAX_AREA_PARCELS}", *args)
        pairs = [(r["g"], r["h"]) for r in rows]
        return {
            "status": "ok" if pairs else "not_found",
            "settlement": settlement, "neighbourhood": neighbourhood,
            "stat_area": stat_area, "parcels": len(pairs),
            "_pairs": ([g for g, _ in pairs], [h for _, h in pairs]),
        }
    return dict(await _cached(f"area:{settlement}\u0001{neighbourhood}\u0001{stat_area}", produce))


def _area_console_where(f: dict, with_govmap: bool) -> list[str]:
    sc = f"public.over_settlement_code({_lit(f['settlement'])})"
    out = []
    if f.get("neighbourhood"):
        out.append("(gush, chelka) IN (\n" + _hood_pairs_sql(sc, _lit(f["neighbourhood"]), with_govmap) + ")")
    if f.get("stat_area") is not None:
        out.append("(gush, chelka) IN (\n" + _stat_area_pairs_sql(sc, str(int(f["stat_area"]))) + ")")
    return out


def _console_sql(src: tuple[str, str], f: dict, with_govmap: bool = True) -> str:
    """The same filter as one runnable statement, for the /data deep-link.

    Literals rather than parameters because the console is handed text, not a
    prepared statement — this string is never executed here."""
    parts = []
    for col, key in (("settlement", "settlement"), ("settlement_code", "settlement_code"),
                     ("gush", "gush"), ("chelka", "helka"), ("deal_nature", "nature")):
        if f.get(key):
            parts.append(f"{col} = {_lit(f[key])}")
    if f.get("date_from"):
        parts.append(f"{DEAL_SORT_KEY} >= {_lit(f['date_from'].replace('-', ''))}")
    if f.get("date_to"):
        parts.append(f"{DEAL_SORT_KEY} <= {_lit(f['date_to'].replace('-', ''))}")
    if f.get("street") and f.get("settlement"):
        parts.append(_address_console_where(f))
    if f.get("settlement") and (f.get("neighbourhood") or f.get("stat_area") is not None):
        parts += _area_console_where(f, with_govmap)
    where = " AND ".join(parts) or "true"
    return (f'SELECT * FROM {_t(src)}\nWHERE {where}\n'
            f'ORDER BY {DEAL_SORT_KEY} DESC\nLIMIT 200')


# ── browse ────────────────────────────────────────────────────────────────────
_SEARCH_COLS = ("settlement_code", "settlement", "gush", "chelka", "sub_chelka", "deal_date",
                "deal_amount", "declared_amount", "deal_nature", "portion", "year_built",
                "asset_area", "room_num")


def _search_sql(table: str, where: str, order: str, sort: str, limit: int, offset: int) -> str:
    """The page of deals. A date sort rides an index straight to the page.

    A price or area sort cannot: it has to see every row the filter matches
    before it knows the first 200, and when those are tens of thousands of rows
    spread over the table Postgres read all of it (a deal type sorted by price:
    2.94 M rows, 3.9s, 2026-12-20). So the page is chosen first from the
    covering index alone (nadlan_index ``_nature_cov`` carries the amount, the
    area and the row's key), and only its rows are then fetched, through the
    (gush, chelka) index. row_hash is the row's content hash, so the join cannot
    pick a different deal."""
    if sort.startswith("date"):
        return f"""
            SELECT {", ".join(_SEARCH_COLS)}
            FROM {table}
            WHERE {where}
            ORDER BY {order}
            LIMIT {limit} OFFSET {offset}
        """
    return f"""
        WITH page AS MATERIALIZED (
          SELECT gush, chelka, row_hash FROM {table}
          WHERE {where}
          ORDER BY {order}
          LIMIT {limit} OFFSET {offset}
        )
        SELECT {", ".join("d." + c for c in _SEARCH_COLS)}
        FROM page p
        JOIN {table} d ON d.gush = p.gush AND d.chelka = p.chelka AND d.row_hash = p.row_hash
        ORDER BY {order.replace("deal_amount", "d.deal_amount").replace("asset_area", "d.asset_area")}
    """


async def search(filters: dict, limit: int = 50, offset: int = 0,
                 sort: str = "date_desc") -> dict:
    limit = max(1, min(int(limit), MAX_LIMIT))
    offset = max(0, int(offset))
    order = SORT_MODES.get(sort, SORT_MODES["date_desc"])
    where, args = _where(filters)
    src = await _src()

    rows, counted = await asyncio.gather(
        _fetch(_search_sql(_t(src), where, order, sort, limit, offset), *args),
        _fetch(f"""
            SELECT count(*) AS n FROM (
              SELECT 1 FROM {_t(src)} WHERE {where} LIMIT {COUNT_CAP + 1}
            ) capped
        """, *args),
    )
    total = counted[0]["n"] if counted else 0
    pairs = [((r.get("gush") or "").strip(), (r.get("chelka") or "").strip()) for r in rows]
    addrs = await addresses_for(pairs)
    console = _console_sql(src, filters, await _has_govmap_deals())
    return {
        "data": [_deal_row(r) | {
            "settlement": (r.get("settlement") or "").strip() or None,
            "settlement_code": (r.get("settlement_code") or "").strip() or None,
            "gush": g or None,
            "helka": h or None,
            "addresses": addrs.get(f"{g}-{h}", {}).get("addresses", []),
            "addresses_total": addrs.get(f"{g}-{h}", {}).get("total", 0),
        } for r, (g, h) in zip(rows, pairs)],
        "total": min(total, COUNT_CAP),
        "total_capped": total > COUNT_CAP,
        "limit": limit, "offset": offset, "sort": sort,
        "console_sql": console,
        "row_url": _console_url(console),
    }


async def series(filters: dict) -> list[dict]:
    """Deals and the MEDIAN reported price, per year, under the same filter.

    Median rather than mean: the register mixes a single flat with the sale of a
    whole building, and one such row moves an average by millions."""
    # No settlement or gush filter means no index narrows the rows: the page's
    # default, unfiltered view is three medians per year over all 3.84 M deals,
    # which fits under 10s with one median and not with three. It 500'd 85
    # times in the first 20 minutes after the deals indexes were restored. Such a
    # view is the same for everyone until the next sampling, so it is cached for
    # an hour, gets the aggregate ceiling, and concurrent callers share one query.
    if not any(filters.get(k) for k in ("settlement", "settlement_code", "gush")):
        key = "series:" + repr(sorted((k, v) for k, v in filters.items() if v))
        if sum(k.startswith("series:") for k in _cache) >= 200:
            for k in [k for k in _cache if k.startswith("series:")]:
                _cache.pop(k, None)
                _locks.pop(k, None)
                _marks.pop(k, None)
        return await _cached(key, lambda: _series(filters, _AGGREGATE_TIMEOUT_MS),
                             until_changed=True)
    return await _series(filters, _TIMEOUT_MS)


async def _series(filters: dict, timeout_ms: int) -> list[dict]:
    where, args = _where(filters)
    src = await _src()
    rows = await _fetch(f"""
        SELECT substr(deal_date, 7, 4) AS year, count(*) AS deals,
               percentile_disc(0.5) WITHIN GROUP (ORDER BY nullif(deal_amount, '')::bigint)
                 AS median_amount,
               percentile_disc(0.5) WITHIN GROUP (ORDER BY nullif(asset_area, '')::bigint)
                 AS median_area,
               round(percentile_disc(0.5) WITHIN GROUP (ORDER BY {PPSQM_NORM}))
                 AS median_ppsqm_normalized
        FROM {_t(src)}
        WHERE {where} AND deal_date ~ '^[0-9]{{2}}/[0-9]{{2}}/[0-9]{{4}}$'
        GROUP BY 1 ORDER BY 1
    """, *args, timeout_ms=timeout_ms)
    return [{"year": int(r["year"]), "deals": r["deals"],
             "median_amount": r["median_amount"], "median_area": r["median_area"],
             "median_ppsqm_normalized": _int(r["median_ppsqm_normalized"])}
            for r in rows if (r["year"] or "").isdigit()]


async def breakdown(filters: dict, limit: int = 20) -> list[dict]:
    """The deal types present under the filter, biggest first.

    Unfiltered this is a whole-table group-by (measured at 4.7s in production),
    which is why natures() caches it and why it gets the aggregate ceiling."""
    where, args = _where(filters)
    src = await _src()
    rows = await _fetch(f"""
        SELECT nullif(btrim(deal_nature), '') AS nature, count(*) AS deals,
               percentile_disc(0.5) WITHIN GROUP (ORDER BY nullif(deal_amount, '')::bigint)
                 AS median_amount,
               round(percentile_disc(0.5) WITHIN GROUP (ORDER BY {PPSQM_NORM}))
                 AS median_ppsqm_normalized
        FROM {_t(src)}
        WHERE {where}
        GROUP BY 1 ORDER BY deals DESC LIMIT {max(1, min(int(limit), 60))}
    """, *args, timeout_ms=_AGGREGATE_TIMEOUT_MS if not filters else _TIMEOUT_MS)
    return [dict(r) | {"median_ppsqm_normalized": _int(r["median_ppsqm_normalized"])}
            for r in rows]


async def compare_settlements(year_from: int, year_to: int, *, nature: str | None = None,
                              min_deals: int = 30, limit: int = 30,
                              order: str = "change_desc") -> list[dict]:
    """Two years, every settlement, side by side: deals and median price in each.

    This is the question the register is most often asked and least able to
    answer one גוש at a time — "where did prices move, and by how much". It is
    one pass over the table rather than a query per settlement, and it is
    deliberately opinionated about honesty in three ways:

    * **Median, not mean**, for the reason stated at the top of this module.
    * **``min_deals`` on BOTH years.** A settlement with four sales in 2019 can
      show a 90% "rise" that is one unusual house. The floor applies to each
      year separately, so a place that stopped selling drops out rather than
      being compared against a handful.
    * **The change is reported alongside both raw medians and both counts**, so
      a caller can see what the percentage is made of.

    ``nature`` is almost always worth passing: comparing all deal types mixes a
    flat with a field, and the mix differs by settlement, which turns a
    composition change into a price change.
    """
    y1, y2 = str(int(year_from)), str(int(year_to))
    floor = max(1, min(int(min_deals), 10_000))
    cap = max(1, min(int(limit), 200))
    orders = {
        "change_desc": "change_pct DESC NULLS LAST",
        "change_asc": "change_pct ASC NULLS LAST",
        "median_desc": "median_to DESC NULLS LAST",
        "deals_desc": "deals_to DESC",
    }
    order_sql = orders.get(order, orders["change_desc"])
    src = await _src()

    # The two years as two index ranges, not one range from the first to the
    # last: 2015 against 2025 used to read eleven years of deals to keep two.
    where = [f"(({DEAL_SORT_KEY} BETWEEN $1 || '0101' AND $1 || '1231') OR "
             f"({DEAL_SORT_KEY} BETWEEN $2 || '0101' AND $2 || '1231'))",
             "btrim(settlement) <> ''"]
    args: list = [y1, y2]
    if nature:
        args.append(nature)
        where.append(f"deal_nature = ${len(args)}")

    # One pass over a whole year pair is the same for every caller until the
    # next sampling, so it is cached for an hour like the other whole-table
    # aggregates, with the same bound as series() on how many it keeps.
    key = f"compare:{y1}:{y2}:{nature}:{floor}:{cap}:{order_sql}"
    if key not in _cache and sum(k.startswith("compare:") for k in _cache) >= 200:
        for k in [k for k in _cache if k.startswith("compare:")]:
            _cache.pop(k, None)
            _locks.pop(k, None)
            _marks.pop(k, None)
    rows = await _cached(key, lambda: _fetch(f"""
        WITH f AS (
          SELECT btrim(settlement) AS settlement,
                 substr(deal_date, 7, 4) AS yr,
                 nullif(deal_amount, '')::bigint AS amt,
                 {PPSQM_NORM} AS ppsqm
          FROM {_t(src)}
          WHERE {' AND '.join(where)}
            AND substr(deal_date, 7, 4) IN ('{y1}', '{y2}')
        ), g AS (
          SELECT settlement,
                 count(*) FILTER (WHERE yr = '{y1}') AS deals_from,
                 count(*) FILTER (WHERE yr = '{y2}') AS deals_to,
                 percentile_disc(0.5) WITHIN GROUP (ORDER BY amt)
                   FILTER (WHERE yr = '{y1}') AS median_from,
                 percentile_disc(0.5) WITHIN GROUP (ORDER BY amt)
                   FILTER (WHERE yr = '{y2}') AS median_to,
                 round(percentile_disc(0.5) WITHIN GROUP (ORDER BY ppsqm)
                   FILTER (WHERE yr = '{y1}')) AS ppsqm_from,
                 round(percentile_disc(0.5) WITHIN GROUP (ORDER BY ppsqm)
                   FILTER (WHERE yr = '{y2}')) AS ppsqm_to
          FROM f GROUP BY 1
        )
        SELECT *, round(100.0 * (median_to - median_from)
                        / nullif(median_from, 0), 1) AS change_pct,
               round(100.0 * (ppsqm_to - ppsqm_from)
                     / nullif(ppsqm_from, 0), 1) AS ppsqm_change_pct
        FROM g
        WHERE deals_from >= {floor} AND deals_to >= {floor}
        ORDER BY {order_sql}
        LIMIT {cap}
    """, *args, timeout_ms=_AGGREGATE_TIMEOUT_MS), until_changed=True)
    return [dict(r) | {"ppsqm_from": _int(r["ppsqm_from"]), "ppsqm_to": _int(r["ppsqm_to"]),
                       "ppsqm_change_pct": _num(r["ppsqm_change_pct"]),
                       "change_pct": _num(r["change_pct"]),
                       "year_from": int(y1), "year_to": int(y2)} for r in rows]


# ── pick lists and counters, cached ───────────────────────────────────────────
# Each is a whole-table aggregate over 3.84 M rows. They only move when the
# scraper appends a new sampling, so they are served from a process-local cache
# on the same rationale (and with the same shape) as nadlan_query.stats().
_TTL_SECONDS = 3600.0
_cache: dict[str, tuple[float, object]] = {}
_locks: dict[str, asyncio.Lock] = {}
# A whole-table aggregate that failed is not tried again for this long.
# Nothing was cached when one ran past its timeout, so the next request ran
# it again: every /api/deals/search with a settlement asks for settlements()
# (for its notes), and a crawler sweeping neighbourhoods every few seconds
# turned two timeouts into a full read of the register, again and again
# (13 an hour, 2026-12-20). Within the window the last good value is served,
# however old, or the call fails at once without touching the table.
_RETRY_AFTER_S = 600.0
_failed_at: dict[str, float] = {}


class AggregateUnavailable(append_store.PublicReadBusy):
    """A whole-table aggregate failed a moment ago and is not retried yet."""


# ── recompute only when the register changed ──────────────────────────────────
# The whole-table aggregates above used to be recomputed every hour whether or
# not a single row had arrived, and each recompute is several full reads of the
# register (stats() alone is four). Measured 2026-12-21: the register was the
# biggest disk reader of the database, 26.6 GB an hour, while the scraper had
# added nothing. Postgres already counts every row written to a table, in a
# catalog row that costs one lookup to read; when that count has not moved
# since a value was computed, the value is still right, and an expired entry
# is renewed instead of recomputed. A crash resets the counters, which only
# costs one recompute.
_MARK_TTL_S = 60.0
_mark: list = [0.0, None]       # [read at, mark]
_marks: dict[str, tuple] = {}   # cache key → the mark its value was computed under


async def _data_mark() -> tuple | None:
    """What the register's contents are, as cheaply as Postgres can say it:
    the table, plus its insert/update/delete counters. None when unreadable,
    which simply means "recompute as before"."""
    now = time.monotonic()
    if _mark[1] is not None and now - _mark[0] < _MARK_TTL_S:
        return _mark[1]
    try:
        src = await _src()
        rows = await _fetch(
            "SELECT n_tup_ins, n_tup_upd, n_tup_del FROM pg_stat_user_tables "
            "WHERE schemaname = $1 AND relname = $2", src[0], src[1])
        r = rows[0]
        mark = (src, int(r["n_tup_ins"] or 0), int(r["n_tup_upd"] or 0),
                int(r["n_tup_del"] or 0))
    except Exception:  # noqa: BLE001 — no mark is never worse than the old behaviour
        logger.info("deals: change counters unreadable, recomputing", exc_info=True)
        return None
    _mark[0], _mark[1] = now, mark
    return mark


# ── the last result outlives the process ─────────────────────────────────────
# The cache above starts empty with the process, so after every deploy the first
# visitor to /projects/deals ran the whole-table read while the boot warm-ups
# were running too. It passed 25s, and _RETRY_AFTER_S then answered 503 for ten
# minutes without touching a database that by then could answer in 6s
# (2026-12-28: four deploys, up to 18 minutes of 503 each). The keys below are
# kept in app.stored_aggregates with the mark they were computed under. A new
# process answers from there at once; the register is read again only when the
# mark has moved, by warm_aggregates() after boot or at the hourly expiry.
#
# settlements() is not stored: it also depends on the settlement aliases, which
# change without the register changing.
#
# Raise the number when stats() or natures() change what they return: a stored
# value from the older code is then ignored.
_STORED_SHAPE = 1
# warm_aggregates() runs in the background with nobody waiting on it.
_BACKGROUND_TIMEOUT_MS = 120_000


def _stored_key(key: str) -> str:
    return f"deals:{key}:{_STORED_SHAPE}"


async def _restore(key: str, mark: tuple | None) -> tuple[float, object] | None:
    """Put the stored value in the empty cache. Its mark is kept only when the
    register has not changed since, so a changed one is still recomputed."""
    found = await stored_aggregates.load(_stored_key(key))
    if found is None:
        return None
    value, stored_mark = found
    _cache[key] = (time.monotonic(), value)
    if mark is not None and stored_mark == json.loads(json.dumps(mark)):
        _marks[key] = mark
    return _cache[key]


async def warm_aggregates() -> None:
    """A boot warm-up (app/main.py): bring the stored aggregates up to date.

    With an unchanged register this is a catalog lookup and a primary-key read
    per key. Otherwise one whole-table read at a time, not cut off at the
    request's 25s, and whether or not a request failed a moment ago."""
    if not append_store.is_configured():
        return
    for key, produce in (("stats", _stats), ("natures", _natures)):
        try:
            mark = await _data_mark()
            if key not in _cache:
                await _restore(key, mark)
            if key in _cache and mark is not None and _marks.get(key) == mark:
                continue
            value = await produce(_BACKGROUND_TIMEOUT_MS)
        except Exception:  # noqa: BLE001 — one key must not stop the other
            logger.warning("deals %s: warm-up failed", key, exc_info=True)
            continue
        await _keep(key, value, mark, stored=True)


async def _keep(key: str, value, mark: tuple | None, *, stored: bool) -> None:
    _failed_at.pop(key, None)
    _cache[key] = (time.monotonic(), value)
    # The mark read BEFORE the producer ran: rows that land while it runs
    # move the counters past it, so the next expiry recomputes.
    if mark is not None:
        _marks[key] = mark
    else:
        _marks.pop(key, None)
    if stored:
        await stored_aggregates.save(_stored_key(key), value, mark)


def invalidate_cache() -> None:
    _cache.clear()
    _failed_at.clear()
    _marks.clear()
    _mark[0], _mark[1] = 0.0, None
    _ready_at[0] = 0.0


async def _cached(key: str, producer, *, back_off: bool = False,
                  until_changed: bool = False, stored: bool = False):
    """``until_changed``: the producer reads only the register, so an expired
    value whose register has not changed since is renewed, not recomputed.
    ``stored``: the last result is kept across restarts, and an empty cache is
    filled from it (see _restore)."""
    hit = _cache.get(key)
    if hit and time.monotonic() - hit[0] < _TTL_SECONDS:
        return hit[1]
    lock = _locks.setdefault(key, asyncio.Lock())
    async with lock:
        hit = _cache.get(key)
        if hit and time.monotonic() - hit[0] < _TTL_SECONDS:
            return hit[1]
        mark = await _data_mark() if until_changed else None
        if hit is None and stored:
            restored = await _restore(key, mark)
            if restored:
                return restored[1]
        if hit and mark is not None and _marks.get(key) == mark:
            _cache[key] = (time.monotonic(), hit[1])
            _failed_at.pop(key, None)
            return hit[1]
        if back_off:
            failed = _failed_at.get(key)
            if failed is not None and time.monotonic() - failed < _RETRY_AFTER_S:
                if hit:
                    return hit[1]
                raise AggregateUnavailable(key)
        try:
            value = await producer()
        except Exception as e:
            if not back_off:
                raise
            _failed_at[key] = time.monotonic()
            if hit:
                logger.warning("deals %s: refresh failed, serving the previous value", key,
                               exc_info=True)
                return hit[1]
            logger.warning("deals %s: failed with nothing to serve, not retried for %ds: %s",
                           key, int(_RETRY_AFTER_S), e)
            raise
        await _keep(key, value, mark, stored=stored)
        return value


async def _stats(timeout_ms: int = _AGGREGATE_TIMEOUT_MS) -> dict:
    src = await _src()
    # Each distinct count is its own subquery: four count(DISTINCT …) in one
    # pass are four sorts of 3.84 M rows, which ran past even the 25s
    # ceiling on 2026-09-27, while a DISTINCT subquery hashes (and min/max
    # ride the date index) — 1.8s measured for the same numbers.
    t = _t(src)
    rows = await _fetch(f"""
        SELECT (SELECT count(*) FROM {t}) AS deals,
               (SELECT min({DEAL_SORT_KEY}) FROM {t}) AS first_deal,
               (SELECT max({DEAL_SORT_KEY}) FROM {t}) AS last_deal,
               (SELECT count(*) FROM (SELECT DISTINCT settlement FROM {t}
                 WHERE settlement IS NOT NULL) s) AS settlements,
               (SELECT count(*) FROM (SELECT DISTINCT gush, chelka FROM {t}
                 WHERE gush IS NOT NULL AND chelka IS NOT NULL) p) AS parcels,
               (SELECT count(*) FROM (SELECT DISTINCT deal_nature FROM {t}
                 WHERE deal_nature IS NOT NULL) n) AS natures,
               (SELECT max(scraped_at) FROM {t}) AS scraped_at
    """, timeout_ms=timeout_ms)
    s = dict(rows[0]) if rows else {}
    s["first_deal"] = _iso(s.get("first_deal"))
    s["last_deal"] = _iso(s.get("last_deal"))
    # The table is discovered, so the dataset link is only offered when the
    # table we actually read is the one that id names — an append table
    # carries the dataset id's first segment in its name. A link to the
    # wrong version history is worse than none.
    if DATASET_ID.split("-")[0] in src[1]:
        s["dataset_id"] = DATASET_ID
        s["source_url"] = SOURCE_URL
    s["table"] = f"{src[0]}.{src[1]}"
    return s


async def stats() -> dict:
    return await _cached("stats", _stats, back_off=True, until_changed=True,
                         stored=True)


# A field the register left empty: blank, or a zero it prints for "none".
_MISSING = "(nullif(btrim({c}), '') IS NULL OR {c} ~ '^0+(\\.0*)?$')"


async def settlements() -> list[dict]:
    """Every settlement the register names, with its deal count.

    Grouped by NAME and not by code, and the name is handed back verbatim: it is
    the exact string :func:`search` filters on, so a picker built from this list
    can never produce an empty result through a spelling difference."""
    async def produce():
        src = await _src()
        # The name is resolved AFTER the group-by, once per distinct name
        # (~1,300) rather than once per row. ``resolved_*`` is OVER's reading
        # of the published name, beside it and never instead of it: צור יגאל
        # stays צור יגאל here, and says it is part of כוכב יאיר today.
        rows = await _fetch(f"""
            WITH g AS (
              SELECT btrim(settlement) AS settlement,
                     max(nullif(btrim(settlement_code), '')) AS settlement_code,
                     count(*) AS deals,
                     max({DEAL_SORT_KEY}) AS last_deal
              FROM {_t(src)}
              WHERE btrim(settlement) <> ''
              GROUP BY 1
            )
            SELECT g.*, public.over_settlement_code(g.settlement) AS resolved_code,
                   public.over_settlement(g.settlement) AS resolved_name,
                   public.over_authority(g.settlement) AS authority
            FROM g ORDER BY deals DESC
        """, timeout_ms=_AGGREGATE_TIMEOUT_MS)
        return [{"settlement": r["settlement"], "settlement_code": r["settlement_code"],
                 "deals": r["deals"], "last_deal": _iso(r["last_deal"]),
                 "resolved_code": r.get("resolved_code"),
                 "resolved_name": r.get("resolved_name"),
                 "authority": r.get("authority")} for r in rows]

    return await _cached("settlements", produce, back_off=True, until_changed=True)


async def _natures(timeout_ms: int = _AGGREGATE_TIMEOUT_MS) -> list[dict]:
    src = await _src()
    rows = await _fetch(f"""
        SELECT nullif(btrim(deal_nature), '') AS nature, count(*) AS deals,
               percentile_disc(0.5) WITHIN GROUP (ORDER BY nullif(deal_amount, '')::bigint)
                 AS median_amount,
               round(100.0 * count(*) FILTER (WHERE {_MISSING.format(c='asset_area')})
                     / count(*)) AS pct_no_area,
               round(100.0 * count(*) FILTER (WHERE {_MISSING.format(c='room_num')})
                     / count(*)) AS pct_no_rooms
        FROM {_t(src)}
        GROUP BY 1 ORDER BY deals DESC LIMIT 60
    """, timeout_ms=timeout_ms)
    return [dict(r) | {"pct_no_area": _int(r.get("pct_no_area")),
                       "pct_no_rooms": _int(r.get("pct_no_rooms"))} for r in rows]


async def natures() -> list[dict]:
    """Every deal type with its count, median, and how complete its rows are.

    ``pct_no_area`` / ``pct_no_rooms`` are measured, not asserted: they are what
    lets the site say that "מגורים" is mostly not flats (99% of its rows carry
    no room count) instead of leaving a user to find out from the medians."""
    return await _cached("natures", _natures, back_off=True, until_changed=True,
                         stored=True)


_READY_TTL_S = 60.0
_ready_at: list[float] = [0.0]


async def is_ready() -> bool:
    """True once the register has rows; the API 503s until the scraper has run.

    Asked before every MCP tool call: uncached it was ~47 sequential scans a
    minute on the deals table (one row each, measured 2026-12-20). A register
    that has rows does not empty within a minute, so a True is kept for one;
    a False is not kept, so a fresh load is seen at once."""
    if time.monotonic() - _ready_at[0] < _READY_TTL_S:
        return True
    try:
        ok = bool(await _fetch(f"SELECT 1 FROM {_t(await _src())} LIMIT 1"))
    except Exception:  # noqa: BLE001 — untracked here, or not loaded yet
        return False
    if ok:
        _ready_at[0] = time.monotonic()
    return ok
