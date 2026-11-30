"""The price map's working table: home deals, one compact row each.

``over_re_ppsqm`` holds, for every home deal of the last ten years in the Tax
Authority register, its גוש, חלקה, kind, date and normalised price per sqm,
ordered by (gush, chelka) so the deals of one block sit together on disk.

Why a table and not the register itself: a tile of blocks in central Tel Aviv
touches 137 k register rows (all years, all kinds), scattered across 817 MB,
and took 11 to 15 s however the query was written (measured 30.11.2026). The
register is indexed on (gush, chelka) only, so the date and kind filters run
after every row is fetched. Here the same tile reads a few MB of rows that lie
together.

Built in the background on first use and rebuilt once a day, into a new table
that is swapped in by rename, so readers never see it half built. A Postgres
advisory lock keeps two processes from building at once.
"""
from __future__ import annotations

import asyncio
import datetime
import logging
import time

from app.services import append_store, nadlan_index
from app.services.deals_query import PPSQM_NORM
from app.services.nadlan_index import DEAL_SORT_KEY, _qi

logger = logging.getLogger(__name__)

TABLE = "over_re_ppsqm"
YEARS = 10
MIN_PPSQM, MAX_PPSQM, MIN_AREA = 3000, 300000, 20
REFRESH_S = 24 * 3600
_LOCK_KEY = 7_302_411_905  # pg_advisory_lock id for this build
_BUILD_TIMEOUT = 1800

# kind codes stored in the table; the API's kinds are sets of these
KIND_OF_NATURE: dict[str, int] = {
    "דירה בבית קומות": 1, "דירת גן": 1, "דירת גג": 1,
    "קוטג' חד משפחתי": 2, "קוטג' דו משפחתי": 2, "קוטג' טורי": 2, "בית בודד": 2,
    "מגורים": 3,
}

_state = {"checked": 0.0, "built_at": None, "task": None}


def _kind_case() -> str:
    whens = " ".join(f"WHEN '{n.replace(chr(39), chr(39) * 2)}' THEN {k}"
                     for n, k in KIND_OF_NATURE.items())
    return f"CASE deal_nature {whens} END"


def build_sql(deals_table: str, since: str) -> str:
    natures = ", ".join("'" + n.replace("'", "''") + "'" for n in KIND_OF_NATURE)
    return f"""
        CREATE TABLE public.{_qi(TABLE + '_new')} AS
        SELECT gush, chelka, kind::smallint AS kind, d::int AS d, v::real AS v FROM (
            SELECT gush, chelka, {_kind_case()} AS kind,
                   {DEAL_SORT_KEY} AS d, {PPSQM_NORM} AS v
            FROM {deals_table}
            WHERE deal_nature IN ({natures})
              AND deal_date ~ '^[0-9]{{2}}/[0-9]{{2}}/[0-9]{{4}}$'
              AND {DEAL_SORT_KEY} >= '{since}'
              AND nullif(asset_area, '')::numeric >= {MIN_AREA}
              AND nullif(gush, '') IS NOT NULL
        ) q
        WHERE v BETWEEN {MIN_PPSQM} AND {MAX_PPSQM}
        ORDER BY gush, chelka"""


async def _build() -> None:
    src = await nadlan_index.deals_table()
    if not src:
        return
    deals_t = f"{_qi(src[0])}.{_qi(src[1])}"
    since = (datetime.date.today() - datetime.timedelta(days=365 * YEARS + 3)).strftime("%Y%m%d")
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        got = await conn.fetchval("SELECT pg_try_advisory_lock($1)", _LOCK_KEY)
        if not got:
            return  # another process is building
        try:
            t0 = time.monotonic()
            await conn.execute(f"DROP TABLE IF EXISTS public.{_qi(TABLE + '_new')}")
            await conn.execute(build_sql(deals_t, since), timeout=_BUILD_TIMEOUT)
            await conn.execute(
                f"CREATE INDEX ON public.{_qi(TABLE + '_new')} (gush, chelka)",
                timeout=_BUILD_TIMEOUT)
            stamp = datetime.datetime.now(datetime.timezone.utc).isoformat()
            async with conn.transaction():
                await conn.execute(f"DROP TABLE IF EXISTS public.{_qi(TABLE)}")
                await conn.execute(
                    f"ALTER TABLE public.{_qi(TABLE + '_new')} RENAME TO {_qi(TABLE)}")
                await conn.execute(f"COMMENT ON TABLE public.{_qi(TABLE)} IS '{stamp}'")
            await conn.execute(f"ANALYZE public.{_qi(TABLE)}", timeout=_BUILD_TIMEOUT)
            _state["built_at"] = stamp
            logger.info("price_map: built %s in %.1fs", TABLE, time.monotonic() - t0)
        except Exception:  # noqa: BLE001
            logger.exception("price_map: build of %s failed", TABLE)
        finally:
            await conn.execute("SELECT pg_advisory_unlock($1)", _LOCK_KEY)


def _start_build() -> None:
    t = _state.get("task")
    if t and not t.done():
        return
    _state["task"] = asyncio.create_task(_build())


async def ready() -> bool:
    """True when the table can be read. Starts a build when it is missing or
    a day old; a missing table answers False until the build lands."""
    now = time.monotonic()
    if _state["built_at"] and now - _state["checked"] < 600:
        return True
    _state["checked"] = now
    pool = await append_store.get_readonly_pool()
    async with pool.acquire() as conn:
        stamp = await conn.fetchval(
            "SELECT obj_description(to_regclass($1), 'pg_class')", f"public.{TABLE}")
    exists = stamp is not None
    if exists:
        _state["built_at"] = stamp
        try:
            age = (datetime.datetime.now(datetime.timezone.utc)
                   - datetime.datetime.fromisoformat(stamp)).total_seconds()
        except ValueError:
            age = REFRESH_S + 1
        if age > REFRESH_S:
            _start_build()
        return True
    _start_build()
    return False
