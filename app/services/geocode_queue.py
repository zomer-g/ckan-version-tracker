"""נדל"ן לעם — geocoding the addresses that have no coordinates, via the queue.

617,876 addresses in ``over_re_addresses``; only ~358k carry a point. An address
without a point gets no parcel (the link is point-in-polygon), so ~260k are
stranded. GovMap's search service geocodes them one at a time — verified against
40 of our own confirmed addresses at a **median 1.5 m** from the point we already
had, i.e. effectively the same MAPI source.

**Why this rides the scrape queue rather than a scheduler loop.** The work runs
on the WORKER, not on Render: a residential IP, which is the whole reason the
worker exists. And putting it in the queue is what makes the priority promise
expressible — a GovMap layer entering the queue must be claimed before the next
geocoding batch, which is exactly ``PRIORITY_GEOCODE < PRIORITY_COVERAGE``.

**The batch selection is IDEMPOTENT, and that is load-bearing.** The worker
deliberately keeps no checkpoint: a batch that aborts sends back whatever it
finished, and the rest simply reappear because the selection re-runs against
``point IS NULL``. That only holds if this module never hands out a "reserved"
batch it then has to reconcile — a second copy of the truth that can disagree
with the first is precisely how work silently goes missing. So: no reservation,
re-select every call.

**The three outcomes are not the same thing** (the worker splits them and the
distinction matters):

* ``results``   — geocoded. Recorded with the point.
* ``not_found`` — GovMap says no such address. Recorded as a TERMINAL miss, so
  the address stops being offered; otherwise ``point IS NULL`` would hand it
  back forever.
* ``failed``    — we never got an answer (transient error, or the batch aborted
  before reaching it). Recorded NOWHERE, so it returns on its own next time.
  Treating this as absence would quietly drop an address that was available.

A fourth state sits above the three: GovMap REFUSING us (403/429/5xx/HTML, see
``govmap_refusal``). It is not an outcome for any one address. A batch that
reports one has its misses requeued rather than recorded, and no new batch is
queued until the refusal is ``govmap_refusal.BACKOFF`` old.
"""
from __future__ import annotations

import logging
import uuid as _uuid

from sqlalchemy import select

from app.models.scrape_task import PRIORITY_GEOCODE, ScrapeTask
from app.models.tracked_dataset import TrackedDataset
from app.services import append_store, govmap_refusal
from app.services.append_store import _qi
from app.services.nadlan_index import ADDRESSES_TABLE

logger = logging.getLogger(__name__)

GEOCODE_TABLE = "over_re_geocode"
KIND = "govmap_geocode"
DATASET_SLUG = "govmap-geocode"
BATCH_SIZE = 10_000
# A miss is terminal, but not on a single word: GovMap can answer "no" for a
# transient reason of its own. Three separate refusals is a real absence.
MAX_ATTEMPTS = 3
#: A miss is only worth re-asking once GovMap's index could plausibly have
#: changed. Their answer is deterministic within a day: re-asking immediately
#: returned 0 hits on 1,800 addresses, because all 1,800 were already-refused
#: rows that a plain key order had parked at the head of the queue.
RETRY_AFTER_DAYS = 30

_DDL = f"""
CREATE TABLE IF NOT EXISTS public.{_qi(GEOCODE_TABLE)} (
    address_key   text PRIMARY KEY,
    status        text NOT NULL,          -- 'hit' | 'not_found'
    lat           double precision,
    lon           double precision,
    govmap_id     text,
    matched_text  text,
    score         double precision,
    attempts      integer NOT NULL DEFAULT 1,
    merged        boolean NOT NULL DEFAULT false,
    fetched_at    timestamptz DEFAULT now()
)
"""
#: Added after the table shipped, so it is its own statement: CREATE TABLE IF
#: NOT EXISTS does nothing to a table that already exists. True once the hit
#: has been held against the address it was asked for (see _MATCH_AGREES) —
#: the ~94k points merged before that check existed start at false and are
#: judged once each, not on every tick.
_ALTERS = [
    f"ALTER TABLE public.{_qi(GEOCODE_TABLE)} "
    f"ADD COLUMN IF NOT EXISTS address_checked boolean NOT NULL DEFAULT false",
]
_INDEXES = [
    f"CREATE INDEX IF NOT EXISTS {_qi(GEOCODE_TABLE + '_status_idx')} "
    f"ON public.{_qi(GEOCODE_TABLE)} (status)",
    f"CREATE INDEX IF NOT EXISTS {_qi(GEOCODE_TABLE + '_unmerged_idx')} "
    f"ON public.{_qi(GEOCODE_TABLE)} (merged) WHERE status = 'hit'",
    f"CREATE INDEX IF NOT EXISTS {_qi(GEOCODE_TABLE + '_unchecked_idx')} "
    f"ON public.{_qi(GEOCODE_TABLE)} (address_key) "
    f"WHERE status = 'hit' AND merged AND NOT address_checked",
]


async def ensure_tables() -> None:
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        await conn.execute(_DDL)
        for stmt in _ALTERS + _INDEXES:
            await conn.execute(stmt)
    from app.services.nadlan_index import _grant_readonly
    await _grant_readonly()          # grants the nine PUBLISHED tables, not this one
    await _revoke_from_public_console()


async def _revoke_from_public_console() -> None:
    """Keep this table out of reach of the public SQL console.

    Removing it from the /data catalog (`data_catalog._OVER_HIDDEN`) hides the
    signpost, but the console runs free-form SQL, so the table still answers a
    direct `SELECT` — verified: 111,908 rows to an anonymous caller. The
    console's read-only role never gets an explicit grant here; it inherits one
    from `ALTER DEFAULT PRIVILEGES IN SCHEMA public` in the role's provisioning
    script, which re-applies on any recreate. So the revoke is re-asserted on
    every `ensure_tables()` rather than run once by hand.

    Admin and worker paths read this table on the READ-WRITE pool for exactly
    this reason (`stats`, `batch_for_task`, `remaining_count`, `recent_hit_rate`)
    — they are never anonymous-facing.
    """
    from app.services.index_mirror import _readonly_role
    role = _readonly_role()
    if not role:
        return
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        try:
            await conn.execute(
                f"REVOKE ALL ON public.{_qi(GEOCODE_TABLE)} FROM {_qi(role)}")
        except Exception:  # noqa: BLE001 — a missing role must not fail a build
            logger.debug("geocode: revoke on %s failed", GEOCODE_TABLE, exc_info=True)


# ── the queue side (main DB) ──────────────────────────────────────────────────
async def ensure_dataset(db) -> TrackedDataset:
    """The tracked_dataset the geocoding tasks hang off.

    A ScrapeTask needs one (the FK is NOT NULL) and the worker dispatches on
    ``scraper_config["kind"]`` — so this row IS the switch that turns the
    feature on. The worker ships inert until it exists."""
    ds = (await db.execute(
        select(TrackedDataset).where(TrackedDataset.ckan_name == DATASET_SLUG)
    )).scalar_one_or_none()
    if ds is not None:
        return ds
    ds = TrackedDataset(
        ckan_id=f"over-{DATASET_SLUG}",
        ckan_name=DATASET_SLUG,
        title='נדל"ן לעם — גיאוקודינג כתובות מול GovMap',
        organization="govmap.gov.il",
        source_type="scraper",
        source_url="https://www.govmap.gov.il/",
        # Unpublished on purpose (migration 063): tracked and polled, but kept
        # out of the public list and the SQL console. This is a working ledger,
        # not a dataset — the finished points live in over_re_addresses.
        status="hidden",
        scraper_config={
            "kind": KIND,
            # Read by the worker. 2/s was chosen deliberately over the ~4.4/s
            # measured: this is an internal, unannounced endpoint and the point
            # is not to lean on it.
            "rate_per_second": 2.0,
            "max_results": 5,
            # Off on purpose — the real guard against a wrong match is the
            # locality check in merge_into_addresses(), which rejects a point
            # that lands outside the address's own town. A score threshold set
            # from 40 samples would be a guess.
            "min_score": 0,
        },
    )
    db.add(ds)
    await db.commit()
    await db.refresh(ds)
    logger.info("geocode: created tracked dataset %s", ds.id)
    return ds


async def pending_task(db) -> ScrapeTask | None:
    ds = (await db.execute(
        select(TrackedDataset).where(TrackedDataset.ckan_name == DATASET_SLUG)
    )).scalar_one_or_none()
    if ds is None:
        return None
    return (await db.execute(
        select(ScrapeTask)
        .where(ScrapeTask.tracked_dataset_id == ds.id,
               ScrapeTask.status.in_(("pending", "running")))
        .limit(1)
    )).scalar_one_or_none()


async def enqueue_next_batch(db, *, size: int = BATCH_SIZE, force: bool = False) -> dict:
    """Queue ONE batch, and only if none is outstanding.

    One at a time on purpose: the queue is shared, and a thousand queued
    geocoding rows would bury every other job's visibility even though the
    priority band keeps them from being *claimed* first."""
    if govmap_refusal.active() and not force:
        # Queuing now would send 10,000 requests to a service that has just
        # told us no, and every one would come back the same. `force` is for
        # an admin who has reason to believe the block has lifted.
        return {"queued": False, "reason": "GovMap is refusing us",
                "last_refusal": govmap_refusal.last_refusal()}
    if force:
        govmap_refusal.clear()
    remaining = await remaining_count()
    if not remaining:
        return {"queued": False, "reason": "nothing left to geocode", "remaining": 0}
    existing = await pending_task(db)
    if existing is not None:
        return {"queued": False, "reason": f"batch {existing.id} still {existing.status}",
                "remaining": remaining}
    ds = await ensure_dataset(db)
    task = ScrapeTask(
        tracked_dataset_id=ds.id, status="pending", priority=PRIORITY_GEOCODE,
        phase="queued", params={"batch_size": size},
        message=f"גיאוקודינג GovMap — עד {size:,} כתובות ({remaining:,} נותרו)"[:500],
    )
    db.add(task)
    await db.commit()
    await db.refresh(task)
    logger.info("geocode: queued batch task %s (%d remaining)", task.id, remaining)
    return {"queued": True, "task_id": str(task.id), "size": size, "remaining": remaining}


# ── the data side (append DB) ─────────────────────────────────────────────────
#: The work list, as one predicate. `remaining_count()` and `_selection_sql()`
#: MUST agree: they drifted once, and the state endpoint then reported 130,096
#: pending against a real work list of 100,475 — counting settled
#: `wrong_locality` rows and misses that were not yet due for a retry.
_ELIGIBLE = """
          a.point IS NULL
          AND a.street_name IS NOT NULL
          AND a.house_num IS NOT NULL
          AND a.settlement_name IS NOT NULL
          AND (g.address_key IS NULL
               OR (g.status NOT IN ('hit', 'wrong_locality', 'wrong_address')
                   AND g.attempts < {max_attempts}
                   AND g.fetched_at < now() - interval '{retry_days} days'))
"""


def _eligible() -> str:
    return _ELIGIBLE.format(max_attempts=MAX_ATTEMPTS, retry_days=RETRY_AFTER_DAYS)


def _selection_sql(limit: int) -> str:
    """Addresses still worth asking about.

    Re-evaluated on every call — no reservation, no stored batch (see the module
    docstring). Ordered by address_key so two concurrent readers would see the
    same head rather than interleaving, though only one batch is ever in flight.
    """
    return f"""
        SELECT a.address_key,
               a.settlement_name, a.street_name, a.house_num, a.house_suffix
        FROM public.{_qi(ADDRESSES_TABLE)} a
        LEFT JOIN public.{_qi(GEOCODE_TABLE)} g ON g.address_key = a.address_key
        WHERE {_eligible()}
        -- Never-asked first. Misses cluster at low address_keys from earlier
        -- passes, so a plain key order parks them permanently at the head.
        ORDER BY (g.address_key IS NOT NULL), a.address_key
        LIMIT {int(limit)}
    """


def build_query(settlement: str | None, street: str | None,
                house: int | None, suffix: str | None) -> str:
    """The free-text the worker sends to GovMap: 'רחוב מספר יישוב'."""
    num = f"{house}{suffix or ''}" if house is not None else ""
    return " ".join(p for p in ((street or "").strip(), num, (settlement or "").strip()) if p)


async def batch_for_task(limit: int = BATCH_SIZE) -> list[dict]:
    pool = await append_store.get_pool()   # not the console role: see _revoke_from_public_console
    async with pool.acquire() as conn:
        rows = await conn.fetch(_selection_sql(limit))
    return [{"address_key": r["address_key"],
             "query": build_query(r["settlement_name"], r["street_name"],
                                  r["house_num"], r["house_suffix"])}
            for r in rows]


async def remaining_count() -> int:
    pool = await append_store.get_pool()   # not the console role: see _revoke_from_public_console
    async with pool.acquire() as conn:
        return await conn.fetchval(f"""
            SELECT count(*) FROM public.{_qi(ADDRESSES_TABLE)} a
            LEFT JOIN public.{_qi(GEOCODE_TABLE)} g ON g.address_key = a.address_key
            WHERE {_eligible()}
        """) or 0


# When a batch with almost no hits is worth questioning at all.
#
# The story this constant was born from was wrong, and the correction is the
# reason it is set so low. A batch of 1,075 came back empty and was read as a
# soft block — GovMap does answer one with HTTP 200 and an empty list, which is
# byte-identical to "no such address". It was not a block. Two independent
# checks, ours and GOVSCRAPER's, found the endpoint answering its control
# addresses before and after; the misses were real, and the empty batch was
# simply one drawn entirely from addresses GovMap had already refused.
#
# Measured hit rates per locality run 6.9% (קריית שמונה) to 64.4% (מזכרת בתיה),
# so no threshold on the RATE can separate a refusal from thin coverage. Only
# the canary can. This number decides when to spend three requests asking it.
_IMPLAUSIBLE_MIN_ASKED = 200
_IMPLAUSIBLE_HIT_RATE = 0.01

#: Addresses GovMap is known to resolve. If these come back empty the endpoint
#: is refusing us; if they resolve, a batch of misses is simply a batch of
#: misses. This replaced a hit-rate threshold, which cannot tell the two apart:
#: measured per-locality rates run 6.9% (קריית שמונה) to 64.4% (מזכרת בתיה),
#: so any threshold high enough to catch a block also stalls the periphery.
CANARIES = ("אבימלך 8 פתח תקווה", "הרצל 1 תל אביב", "דיזנגוף 100 תל אביב יפו")


async def govmap_is_answering() -> bool | None:
    """Ask GovMap about addresses it certainly knows. None = could not tell.

    Three requests, only on a batch that already looks wrong, so this costs
    GovMap nothing in the normal case."""
    import uuid
    import httpx
    ok = 0
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            for q in CANARIES:
                r = await client.post(
                    "https://www.govmap.gov.il/api/search-service/autocomplete",
                    json={"searchText": q, "language": "he", "filterType": "address",
                          "isAccurate": True, "maxResults": 10},
                    headers={"Referer": "https://www.govmap.gov.il/",
                             "User-Agent": "Mozilla/5.0",
                             "x-fingerprint-id": str(uuid.uuid4()),
                             "x-user-id": str(uuid.uuid4()),
                             "x-trace-id": str(uuid.uuid4())})
                refused = govmap_refusal.classify_response(r)
                if refused:
                    # A refusal is the answer to the question this function
                    # asks ("is GovMap answering?") — no need to collect the
                    # same 403 for the other two control addresses.
                    govmap_refusal.note(refused, "canary")
                    return False
                if r.json().get("results") or []:
                    ok += 1
    except Exception as exc:                                  # network, shape, anything
        logger.warning("geocode: canary check failed to run: %s", exc)
        return None
    logger.info("geocode: canary %d/%d control addresses resolved", ok, len(CANARIES))
    return ok >= 2


def _looks_implausible(hits, not_found, payload) -> str | None:
    """Whether a payload is worth spending three canary requests on.

    Deliberately narrow. GovMap's address index is sparse at the house-number
    level outside the metro core — "חטיבת הנגב 10 שדרות" returns nothing while
    "חטיבת הנגב שדרות" returns 2,184 — so a low hit rate is normal and only a
    near-total zero over a large ask is odd enough to question."""
    asked = hits + not_found
    if asked < _IMPLAUSIBLE_MIN_ASKED:
        return None
    if hits == 0:
        return f"{asked} addresses asked, zero found"
    if hits / asked < _IMPLAUSIBLE_HIT_RATE:
        return f"{hits}/{asked} found ({100 * hits / asked:.1f}%)"
    return None


#: How many refusal-coded ``failed`` entries make a batch a refused one. One
#: HTTP 500 in 10,000 is a hiccup, and the misses around it are real answers;
#: three is GovMap saying no on purpose. An explicit refusal (or an abort for
#: one) needs no count.
REFUSAL_MIN_FAILED = 3


def refusal_in_payload(payload: dict) -> str | None:
    """Whether the worker's batch was refused by GovMap, and how, or None.

    Read from three places, most explicit first, because the worker's report
    has grown over time and an older worker only sends the last two:

    * ``refusal`` — ``{"status": 403}`` / ``"HTTP 403"`` / ``true``: the worker
      saying so outright (the contract this server now asks for);
    * ``abort_reason`` of an aborted batch that names a refusal status;
    * ``failed`` entries whose reason names one, at least REFUSAL_MIN_FAILED.
    """
    explicit = payload.get("refusal") or payload.get("refused")
    if explicit:
        if isinstance(explicit, dict):
            code = explicit.get("status") or explicit.get("status_code")
            return f"HTTP {code}" if isinstance(code, int) else str(code or "refused")
        if explicit is True:
            return "refused"
        return govmap_refusal.refusal_in_text(explicit) or str(explicit)[:40]
    if payload.get("aborted"):
        hit = govmap_refusal.refusal_in_text(payload.get("abort_reason"))
        if hit:
            return hit
    seen: dict[str, int] = {}
    for f in payload.get("failed") or []:
        if isinstance(f, dict):
            code = f.get("status") or f.get("status_code")
            hit = (govmap_refusal.refusal_in_text(f"HTTP {code}") if code
                   else govmap_refusal.refusal_in_text(f.get("reason")))
        else:
            hit = None
        if hit:
            seen[hit] = seen.get(hit, 0) + 1
    if seen and sum(seen.values()) >= REFUSAL_MIN_FAILED:
        return max(seen, key=seen.get)
    return None


async def record_results(payload: dict) -> dict:
    """Persist one batch's outcome.

    ``failed`` is deliberately NOT written: the worker could not ask, so the
    address must reappear in the next selection. Writing it would make an
    available address look like a settled miss.

    Two further protections against burning an address's limited attempts on an
    answer GovMap never really gave:

    * a payload with almost no hits is checked against GovMap directly, using
      addresses it is known to resolve, and only quarantined if those control
      addresses fail too — a low hit rate on its own is normal;
    * an ``aborted`` payload never increments ``attempts``, because the run that
      triggered the abort is exactly the run whose answers are least trustworthy.
    """
    results = payload.get("results") or []
    # not_found and misses are the same list; the worker sends both for
    # backwards compatibility. Union them so either spelling works.
    not_found = list({*(payload.get("not_found") or []), *(payload.get("misses") or [])})
    failed = payload.get("failed") or []
    aborted = bool(payload.get("aborted"))

    # A refused batch first, and it settles the question without a canary:
    # we already know GovMap is not answering, and asking it three more times
    # to confirm would be exactly the leaning-on-it a refusal asks us to stop.
    # Its misses are requeued, not recorded -- some were probably real, but
    # re-asking a real miss costs one query later, while recording a refusal
    # as a miss spends one of the address's MAX_ATTEMPTS on nothing. Hits are
    # still recorded: a point is evidence whatever happened after it.
    refused = refusal_in_payload(payload)
    if refused:
        govmap_refusal.note(refused, "worker")
        failed = list(failed) + [{"address_key": k, "reason": f"refused: {refused}"}
                                 for k in not_found]
        not_found = []

    quarantine = None if refused else _looks_implausible(len(results), len(not_found), payload)
    if quarantine:
        # Suspicion is not evidence. Ask GovMap about addresses it is known to
        # answer: if it answers them, this batch really did miss.
        answering = await govmap_is_answering()
        if answering:
            logger.info("geocode: batch looked odd (%s) but GovMap answers its "
                        "control addresses — recording the misses as real", quarantine)
            quarantine = None
        elif answering is None:
            logger.warning("geocode: batch looked odd (%s) and the canary could not "
                           "run — requeuing rather than guessing", quarantine)
    if quarantine:
        logger.error(
            "geocode: QUARANTINED a batch — %s, and GovMap failed its own control "
            "addresses. Treating its %d misses as failed (they return to the "
            "queue) rather than recording them. samples=%s",
            quarantine, len(not_found), (payload.get("samples") or [])[:5])
        failed = list(failed) + [{"address_key": k, "reason": f"quarantined: {quarantine}"}
                                 for k in not_found]
        not_found = []

    await ensure_tables()
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            if results:
                await conn.executemany(
                    f"""INSERT INTO public.{_qi(GEOCODE_TABLE)}
                        (address_key, status, lat, lon, govmap_id, matched_text, score,
                         attempts, merged, fetched_at)
                        VALUES ($1,'hit',$2,$3,$4,$5,$6,1,false,now())
                        ON CONFLICT (address_key) DO UPDATE SET
                          status='hit', lat=EXCLUDED.lat, lon=EXCLUDED.lon,
                          govmap_id=EXCLUDED.govmap_id, matched_text=EXCLUDED.matched_text,
                          score=EXCLUDED.score, merged=false, fetched_at=now()""",
                    [(r.get("address_key"), r.get("lat"), r.get("lon"), r.get("govmap_id"),
                      r.get("matched_text"), r.get("score")) for r in results
                     if r.get("address_key") and r.get("lat") is not None])
            if not_found:
                # attempts+1 so a repeated refusal eventually becomes terminal
                # (MAX_ATTEMPTS) instead of cycling through every batch forever.
                await conn.executemany(
                    f"""INSERT INTO public.{_qi(GEOCODE_TABLE)}
                        (address_key, status, attempts, fetched_at)
                        VALUES ($1,'not_found',$2,now())
                        ON CONFLICT (address_key) DO UPDATE SET
                          status='not_found',
                          -- An aborted batch's answers are the least trustworthy
                          -- ones there are; do not spend an attempt on them.
                          attempts = public.over_re_geocode.attempts + $2,
                          fetched_at=now()""",
                    [(k, 0 if aborted else 1) for k in not_found if k])
    out = {"recorded_hits": len(results), "recorded_not_found": len(not_found),
           "requeued_failed": len(failed), "quarantined": quarantine,
           "refused": refused,
           "attempted": payload.get("attempted"), "batch_size": payload.get("batch_size"),
           "aborted": bool(payload.get("aborted")),
           "abort_reason": payload.get("abort_reason")}
    # One line per batch either way; the refusal itself was logged once by
    # govmap_refusal.note, not once per address.
    logger.info("geocode: batch recorded %s", out)
    return out


async def reset_misses(*, only_burned: bool = False, since=None) -> dict:
    """Give back every address a soft block retired.

    On the first night 30,450 misses were recorded, 25,548 of them at
    ``attempts = 3`` — permanently out of the selection — while GovMap was
    answering HTTP 200 with an empty list. The hourly hit rate ran 100% → 6% →
    64% → 15% with the first two hours showing ZERO misses, so a real absence
    cannot be told from a refusal after the fact.

    The asymmetry decides it: re-asking an address that genuinely is not in
    GovMap costs one query, while leaving a false miss in place costs that
    address permanently. So the misses are deleted rather than sifted, and the
    addresses simply return to ``point IS NULL``.

    Hits are never touched — they are evidence, not guesses.

    ``since`` (an aware datetime) limits the reset to misses whose LAST answer
    came at or after it — for undoing one known episode, such as the GovMap
    403s that began 2026-09-18, without re-asking every miss from the months
    before it. ``fetched_at`` is re-stamped on every re-ask, so an address
    missed in August and again during the episode is included, which is right:
    its latest attempt is the one in doubt."""
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        where = "status = 'not_found'" + (" AND attempts >= 3" if only_burned else "")
        args = []
        if since is not None:
            where += " AND fetched_at >= $1"
            args.append(since)
        tag = await conn.execute(
            f"DELETE FROM public.{_qi(GEOCODE_TABLE)} WHERE {where}", *args, timeout=600)
    freed = int(str(tag).rsplit(" ", 1)[-1]) if tag else 0
    logger.warning("geocode: reset %d recorded misses back into the work list", freed)
    return {"reset": freed, "only_burned": only_burned,
            "since": since.isoformat() if since is not None else None,
            "remaining": await remaining_count()}


async def recent_hit_rate(hours: int = 2) -> float | None:
    """Hit rate over the last N hours, or None if too little to judge.

    The circuit breaker: a fresh batch is pointless while GovMap is refusing
    us, and every one queued in that state is another chance to burn attempts."""
    pool = await append_store.get_pool()   # not the console role: see _revoke_from_public_console
    async with pool.acquire() as conn:
        row = await conn.fetchrow(f"""
            SELECT count(*) FILTER (WHERE status='hit')       AS hits,
                   count(*)                                    AS total
            FROM public.{_qi(GEOCODE_TABLE)}
            WHERE fetched_at > now() - make_interval(hours => {int(hours)})
        """)
    if not row or (row["total"] or 0) < 200:
        return None
    return (row["hits"] or 0) / row["total"]


#: GovMap's matched text, split into the street and the house number it names:
#: '<street> <number>[letter] <locality>'. The street is GREEDY so a street
#: whose name is a number keeps it ('רח 3694 6 תל אביב -יפו' → 'רח 3694', 6),
#: and the locality is the digit-free tail. Anything else does not parse, and
#: an answer we cannot read is not an answer we can vouch for.
MATCHED_TEXT_RE = r"^(.*\S)\s+([0-9]+)[א-ת]?\s+[^0-9]*$"

#: Whether the address GovMap answered with is the one we asked about, as SQL
#: over a row carrying ``g.matched_text``, ``a.settlement_code``,
#: ``a.street_key`` and ``a.house_num``.
#:
#: The locality check below cannot catch this, because the wrong answer is
#: next door: 'ציפורי 1 רחובות' came back as 'טוב צפורה 1 רחובות' (a parcel of
#: its own, 6 deals, and every deal on it then showed up under ציפורי), and
#: 'טבנקין 21 גבעתיים' as 'שינקין 21'. GovMap's search is fuzzy even with
#: isAccurate, and its score does not tell a near-miss from a hit. Measured
#: 2026-09-27 by re-asking 150 merged points: 21 (14%) were another address —
#: הירמוך→הירקון, הנביאים→הנשיאים, רות→רום, 102→103 — and every one of the
#: 21 was a real mismatch, none a spelling this check misread.
#:
#: Street is compared as a KEY, through the same alias ladder every other
#: lookup uses, so a spelling GovMap writes differently ('רמת-גן', 'לוי
#: אשכול' for 'אשכול לוי') still agrees. The letter is ignored: 6 and 6ג are
#: one building, and the register cannot tell them apart anyway.
_MATCH_AGREES = f"""
    coalesce((
      SELECT public.over_street_key(a.settlement_code, m[1]) = a.street_key
             AND m[2]::int = a.house_num
      FROM regexp_match(g.matched_text, '{MATCHED_TEXT_RE}') AS m
    ), false)
"""


#: How many already-merged points one tick re-judges. The backlog is every
#: point merged before the address check existed; a bounded slice per 15-minute
#: tick clears it in hours without making any one tick long.
UNMERGE_BATCH = 20_000


async def unmerge_wrong_addresses(limit: int = UNMERGE_BATCH) -> dict:
    """Take back the points already merged from an answer about another address.

    Before ``_MATCH_AGREES`` existed a hit was merged on locality alone, so a
    point GovMap gave for the street next door sits in ``over_re_addresses``
    with a parcel pip derived from it, and every deal on that parcel then shows
    under the wrong street. This judges those merged hits once each and, for
    the ones that disagree:

    * clears the point, but only where ``point_source = 'govmap'``: a point the
      register or the parcel sweep supplied is not ours to take back;
    * clears the parcel only where pip derived it from that point
      (``parcel_match`` 'pip' or 'none'). A ``govmap_parcel`` link came from
      GovMap's own parcel answer and stands on its own;
    * marks the ledger row ``wrong_address``, which the selection excludes, so
      the address is not handed straight back to GovMap for the same answer.
    """
    pool = await append_store.get_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(f"""
                CREATE TEMP TABLE _geo_recheck ON COMMIT DROP AS
                SELECT g.address_key, {_MATCH_AGREES} AS agrees
                FROM public.{_qi(GEOCODE_TABLE)} g
                JOIN public.{_qi(ADDRESSES_TABLE)} a USING (address_key)
                WHERE g.status = 'hit' AND g.merged AND NOT g.address_checked
                LIMIT {int(limit)}
            """, timeout=1800)
            tag = await conn.execute(f"""
                UPDATE public.{_qi(ADDRESSES_TABLE)} a
                   SET lat = NULL, lon = NULL, point = NULL, point_source = NULL,
                       parcel_key = CASE WHEN a.parcel_match IN ('pip', 'none')
                                         THEN NULL ELSE a.parcel_key END,
                       parcel_match = CASE WHEN a.parcel_match IN ('pip', 'none')
                                           THEN NULL ELSE a.parcel_match END
                FROM _geo_recheck r
                WHERE r.address_key = a.address_key AND NOT r.agrees
                  AND a.point_source = 'govmap'
            """, timeout=1800)
            cleared = int(str(tag).rsplit(" ", 1)[-1]) if tag else 0
            tag = await conn.execute(f"""
                UPDATE public.{_qi(GEOCODE_TABLE)} g
                   SET address_checked = true,
                       status = CASE WHEN r.agrees THEN g.status ELSE 'wrong_address' END,
                       merged = r.agrees
                FROM _geo_recheck r
                WHERE r.address_key = g.address_key
            """, timeout=1800)
            checked = int(str(tag).rsplit(" ", 1)[-1]) if tag else 0
    if cleared:
        logger.warning("geocode: took back %d merged points that GovMap gave for "
                       "a different address (%d re-judged)", cleared, checked)
    return {"rechecked": checked, "unmerged_wrong_address": cleared}


async def merge_into_addresses() -> dict:
    """Fill missing points from the geocoder — never overwrite an existing one.

    A geocoded point is accepted only if it lands within 3 km of a parcel in the
    address's OWN locality. This is not a formality: asked for גדרה, GovMap
    answers חדרה — one letter apart, 69 km away — with full confidence and a
    high score. 196 of those were caught in one locality alone. No score
    threshold separates them; locality does.

    Two cases the first version got wrong, both fixed here:

    * a locality with **no parcels at all** (אחוזת ברק) could never satisfy the
      guard, so every point in it was rejected for lack of anything to check
      against. Absence of evidence is not evidence — those are accepted.
    * a rejected point stayed ``status='hit', merged=false`` forever: it could
      not be used, could not be retried, and still counted as a hit. It now
      goes to the terminal status ``wrong_locality``, which the selection
      excludes — re-asking is pointless, GovMap will answer חדרה again.
    """
    await ensure_tables()
    pool = await append_store.get_pool()
    from app.services import postgis_schema
    from app.services.nadlan_index import GEOM_SRID, PARCELS_TABLE, near_prefilter
    x = postgis_schema.qschema()
    point = (f"{x}.ST_SetSRID({x}.ST_MakePoint(c.lon, c.lat), {GEOM_SRID})"
             f"::{x}.geography")
    unmerged = await unmerge_wrong_addresses()
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(f"""
                CREATE TEMP TABLE _geo_judged ON COMMIT DROP AS
                WITH cand AS (
                  SELECT g.address_key, g.lat, g.lon, a.settlement_code,
                         {_MATCH_AGREES} AS agrees
                  FROM public.{_qi(GEOCODE_TABLE)} g
                  JOIN public.{_qi(ADDRESSES_TABLE)} a USING (address_key)
                  WHERE g.status = 'hit' AND NOT g.merged AND a.point IS NULL
                )
                SELECT c.address_key, c.lat, c.lon, c.agrees,
                       EXISTS (SELECT 1 FROM public.{_qi(PARCELS_TABLE)} p
                                WHERE p.settlement_code = c.settlement_code)
                         AS checkable,
                       EXISTS (SELECT 1 FROM public.{_qi(PARCELS_TABLE)} p
                                WHERE p.settlement_code = c.settlement_code
                                  AND {near_prefilter("p.centroid", "c.lon", "c.lat", "3000")}
                                  AND {x}.ST_DWithin(
                                        p.centroid::{x}.geography, {point}, 3000))
                         AS near
                FROM cand c
                WHERE c.settlement_code IS NOT NULL
                UNION ALL
                SELECT c.address_key, c.lat, c.lon, c.agrees, false, true
                FROM cand c WHERE c.settlement_code IS NULL
            """, timeout=1800)
            # Accepted: near a parcel of its own locality, or nothing to check.
            tag = await conn.execute(f"""
                UPDATE public.{_qi(ADDRESSES_TABLE)} a
                SET lat = j.lat, lon = j.lon,
                    point = {x}.ST_SetSRID({x}.ST_MakePoint(j.lon, j.lat), {GEOM_SRID}),
                    -- Stamped by the only code that knows: over_re_geocode is
                    -- not readable by the console role, so a reader can never
                    -- work out afterwards which points are ours and which are
                    -- the register's own — and the two differ in accuracy by
                    -- more than an order of magnitude (~1.5 m vs exact).
                    point_source = 'govmap'
                FROM _geo_judged j
                WHERE j.address_key = a.address_key AND a.point IS NULL
                  AND j.agrees
                  AND (j.near OR NOT j.checkable)
            """, timeout=1800)
            merged = int(str(tag).rsplit(" ", 1)[-1]) if tag else 0
            # Rejected: GovMap answered with a different address. Judged ahead
            # of the locality, because a neighbouring street IS in the
            # locality. Terminal like wrong_locality: re-asking gets the same
            # answer.
            tag = await conn.execute(f"""
                UPDATE public.{_qi(GEOCODE_TABLE)} g
                   SET status = 'wrong_address', address_checked = true
                FROM _geo_judged j
                WHERE j.address_key = g.address_key AND NOT j.agrees
            """)
            wrong_address = int(str(tag).rsplit(" ", 1)[-1]) if tag else 0
            # Rejected: we could check, and it was somewhere else entirely.
            tag = await conn.execute(f"""
                UPDATE public.{_qi(GEOCODE_TABLE)} g SET status = 'wrong_locality'
                FROM _geo_judged j
                WHERE j.address_key = g.address_key AND j.agrees
                  AND j.checkable AND NOT j.near
            """)
            rejected = int(str(tag).rsplit(" ", 1)[-1]) if tag else 0
            # A hit merged in this tick passed the address check on the way in,
            # so it is born checked and the re-judging pass never reads it.
            # Only the hits not yet merged: without ``NOT g.merged`` this
            # rewrote every merged hit on every 15-minute tick (8.9 M updates
            # on a 212 k-row ledger by 2026-12-21, and a join over all of
            # over_re_addresses each time) to set the values they already had.
            # _geo_judged holds unmerged hits only, so nothing else changes.
            await conn.execute(
                f"""UPDATE public.{_qi(GEOCODE_TABLE)} g
                       SET merged = true,
                           address_checked = g.address_checked OR EXISTS (
                             SELECT 1 FROM _geo_judged j
                              WHERE j.address_key = g.address_key AND j.agrees)
                    FROM public.{_qi(ADDRESSES_TABLE)} a
                    WHERE a.address_key = g.address_key
                      AND g.status = 'hit' AND NOT g.merged
                      AND a.point IS NOT NULL""")
    from app.services import nadlan_query
    nadlan_query.invalidate_stats_cache()
    if rejected or wrong_address:
        logger.info("geocode: rejected %d as wrong locality, %d as a different "
                    "address (terminal)", rejected, wrong_address)
    return {"merged": merged, "rejected_outside_locality": rejected,
            "rejected_wrong_address": wrong_address, **unmerged}


async def merge_and_link() -> dict:
    """Merge the geocoder's points, then give them a parcel.

    ``merge_into_addresses`` fills a POINT and nothing else, and only ``pip``
    writes ``parcel_key``. pip had no schedule of its own, so an address the
    worker geocoded arrived in נדל"ן לעם with a coordinate and no גוש-חלקה, and
    stayed that way until someone rebuilt — the same half-pipeline that left
    the municipal layers at 0% linked on 2026-09-20.

    Measured before writing this, 2026-09-22: zero geocoded points were waiting
    (all 4,085 unlinked ones had been TRIED and sit outside every polygon,
    ``parcel_match = 'none'``). So this closes a gap that is latent, not one
    that is open — the next address the geocoder finds is the first it saves.

    Only when the merge placed something: pip scans for untried rows and counts
    the spine, and doing that every fifteen minutes to link nothing would be a
    cost with no answer attached. pip is idempotent and touches only rows with
    ``parcel_match IS NULL``, so it is safe beside a rebuild's own pip pass.
    """
    res = await merge_into_addresses()
    if res.get("merged"):
        from app.services import nadlan_index
        linked = await nadlan_index.build(["pip"])
        res["pip"] = linked.get("pip")
        from app.services import nadlan_query
        nadlan_query.invalidate_stats_cache()
    return res


async def stats() -> dict:
    pool = await append_store.get_pool()   # not the console role: see _revoke_from_public_console
    async with pool.acquire() as conn:
        row = await conn.fetchrow(f"""
            SELECT
              (SELECT count(*) FROM public.{_qi(GEOCODE_TABLE)} WHERE status='hit')       AS hits,
              (SELECT count(*) FROM public.{_qi(GEOCODE_TABLE)} WHERE status='not_found') AS not_found,
              (SELECT count(*) FROM public.{_qi(GEOCODE_TABLE)}
                 WHERE status='hit' AND NOT merged)                                       AS unmerged,
              (SELECT count(*) FROM public.{_qi(GEOCODE_TABLE)}
                 WHERE status='wrong_locality')                                           AS wrong_locality,
              (SELECT count(*) FROM public.{_qi(GEOCODE_TABLE)}
                 WHERE status='wrong_address')                                            AS wrong_address,
              (SELECT count(*) FROM public.{_qi(GEOCODE_TABLE)}
                 WHERE status='hit' AND merged AND NOT address_checked)                   AS awaiting_address_check
        """)
    return {**dict(row or {}), "remaining": await remaining_count()}
