"""Per-dataset content field-flags: boolean metadata about what KINDS of columns
a tracked dataset's table holds (a locality name, a local-authority name, a
government-ministry name, a date). Stored in ``tracked_datasets.field_flags``
(JSONB) as dataset METADATA — alongside title/source — not as rows and not as
tag objects.

Design:
  * One regex per flag, matched against COLUMN NAMES (Hebrew + English), with a
    small exclusion list per flag to kill the recurring false-friends
    (capacity→city, עירוני→עיר, "עומד לרשותם"→רשות, OfficeLineId→office).
  * ``recompute`` reads the live column list per dataset from data_catalog
    (the same source the /data console uses, covering the public, idx and
    knesset-backed dataset tables) and MERGES the computed keys into field_flags
    — it never clobbers keys it did not compute, so callers can enable one flag
    at a time (start with has_locality, expand later).

To add a new flag: add an entry to FLAG_PATTERNS and pass its key in ``fields``.
Nothing else changes — no migration, no clobber.
"""
from __future__ import annotations

import logging
import re

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.tracked_dataset import TrackedDataset
from app.services import data_catalog
from app.services.geo_columns import STAT_AREA_NAME_PATTERN

logger = logging.getLogger(__name__)


class _Flag:
    """A column-name classifier: match if any pattern hits and no exclusion does."""

    def __init__(self, include: str, exclude: str | None = None,
                 column_types: tuple[str, ...] = (),
                 veto_columns: tuple[str, ...] = ()):
        self.include = re.compile(include)
        self.exclude = re.compile(exclude) if exclude else None
        # A column of one of these SQL types matches whatever its name.
        self.column_types = column_types
        # A table holding any of these exact column names never has the flag:
        # it marks a table shape where the matching name means something else.
        self.veto_columns = frozenset(veto_columns)

    def matches(self, col: str) -> bool:
        if not self.include.search(col):
            return False
        if self.exclude and self.exclude.search(col):
            return False
        return True


# key -> classifier. Hebrew is case-flat; the English alternatives are lowercased
# before matching (see _col_has). Mirrors the audited /data detection query.
FLAG_PATTERNS: dict[str, _Flag] = {
    # Transliterated Hebrew is matched too: many sources publish raw column
    # names like SHEM_YISHUV / SEMEL_YESHUV / ISV_SHEM_ISHUV / teuryshuv. Every
    # spelling below was measured on the live catalog (information_schema,
    # 2026-12). chishuv/hishuv ("calculation") contain "ishuv" — excluded.
    "has_locality": _Flag(
        r"יישוב|ישוב|עיר|(^|[^a-z])(city|town|locality)|ishuv|yeshuv|yshuv",
        exclude=r"עירוני|capacity|chishuv|hishuv",
    ),
    # rashut: SHEM_RASHUT, Rashut_Mekomit, RASHUTMEKO, rashut_semel. Measured
    # false friends: RashutPituach (a developing body in רמ"י tenders),
    # rashutnikuz (a drainage authority), and a planning layer's
    # codestatusharashut / yachad*rashut (plan status and housing units, not a
    # named authority).
    "has_authority": _Flag(
        r"רשות|מועצה|(^|[^a-z])(authority|municipal)|rashut",
        exclude=r"לרשות|ברשות|רשותם|pituach|nikuz|statusharashut|yachad",
    ),
    # A statistical area (אזור סטטיסטי, א"ס): StatisticArea/StatisticAreaKod in
    # the police crime tables, YISHUV_STAT11/YISHUV_STAT_2022 in the CBS layers.
    # Its code is settlement_code*10000 + area, finer than a settlement — the
    # pattern is shared with the profiler's stat_area entity (geo_columns).
    "has_stat_area": _Flag(STAT_AREA_NAME_PATTERN),
    "has_ministry": _Flag(
        r"משרד|ministry|(^|[^a-z])office($|[^a-z])",
    ),
    "has_date": _Flag(
        r"תאריך|שנה|שנת|date|datetime|(^|_)dt($|_)|(^|_)yr($|_)|year",
        exclude=r"אחוז",
    ),
    # A CADASTRAL key — גוש/חלקה — which is what lets a dataset be joined to the
    # parcel map, and through it to every other dataset carrying the same key.
    # Jerusalem's building-licensing register holds it on 88% of its ~100k files;
    # מבא"ת holds none at all (its layers publish no cadastral field), which is
    # exactly the kind of thing this flag exists to make visible without opening
    # each table.
    #
    # The exclusions are measured, not imagined. A bare גוש matches three place
    # names in one CBS file — אבו גוש, גוש עציון, ג'ש (גוש חלב) — and the KKL
    # layer's forest blocks (גוש יער / הגוש היערני), none of which is cadastral.
    # מחלקת/המחלקה is the department sense; the from-parcel column that reads
    # "מחלקה" survives on its table's גוש column anyway, which is the one a join
    # actually starts from.
    #
    # English spellings. gush/helka/chelka/parcel match anywhere in the name: a
    # word boundary in front of them missed real cadastral keys glued to a
    # prefix — `fromhelka`, `piscalgush` (fiscal block), `chelka`, `sub_chelka`.
    # block/plot are the other common English pair (`Data.Block`/`Data.Plot` in
    # gov.il's appraisal-decisions collectors, `blocknumber` in the GovMap block
    # layers), so they need a boundary — `blockname`, `diblocksreg` and the like
    # are not keys. `lot` is deliberately left out: in the live catalog it is
    # the plan lot (מגרש — `lot_no` next to `taba_name`, `lotnum` next to
    # `cdpnum`), which joins to a plan, not to the parcel map.
    "has_parcel": _Flag(
        r"גוש|חלקה|חלקות|gush|parcel|helka|chelka|"
        r"(^|[^a-z])(block|plot)(s|_?(num|no|number|id))?($|[^a-z])",
        exclude=r"אבו גוש|גוש עציון|גוש חלב|גוש יער|היערני|מחלקת|המחלקה|forest",
    ),
    # A SHAPE, or the coordinates of one. Separate from has_parcel because the
    # two answer different questions: this one is "can I draw it", that one is
    # "can I join it to something I can draw".
    "has_geometry": _Flag(
        # (^|_)geom($|_) rather than ^geom$: PostGIS's own default column is
        # `the_geom`, and a layer that renames it usually keeps the word.
        r"(^|_)geom($|_)|geometry|_wkt$|קואורדינט|נ\.צ|"
        r"(^|[^a-z])(lat|lon|lng|latitude|longitude|easting|northing)($|[^a-z])",
        # A PostGIS column is spatial by definition — the /data console's
        # "מרחבי" chip is exactly this test, and the idx mirror names it `geom`
        # anyway, but a renamed one must not fall through.
        column_types=("geometry",),
    ),
    # A street ADDRESS: address / adress / addr / ktovet / כתובת (KTOVET_MOSAD,
    # GeneralAddress, full_addre, IesAddress, mailing_address_). The exclusions
    # were measured on the live catalog: internet / web / e-mail / URL / IP
    # addresses (Internet_Address, "כתובת באינטרנט", "כתובת מייל",
    # "כתובת דואר אלקטרוני", mail_addrs next to street_nam/house_num), a file's
    # link ("כתובת הקובץ"), and the address index's own bookkeeping columns
    # (in_address_list, n_addresses). A postal mailing address IS an address
    # (a GovMap layer's mailing_address_ holds street addresses), so it stays.
    # "כתובת האתר" stays too: in the cellular-antennas register it is the
    # antenna site's street address.
    "has_address": _Flag(
        r"כתובת|addr|adress|ktovet",
        exclude=r"אינטרנט|מייל|דואר אלקטרוני|דוא\"ל|הקובץ|קישור|"
                r"internet|web|e_?mail|(^|[^a-z])mail_?addr|(^|[^a-z])ip_?addr|url|"
                r"(^|_)(in|n)_address",
        # A documents index (שם הקובץ, סוג, גודל (בתים), כתובת) calls the
        # file's URL just "כתובת": in such a table no column is a street address.
        veto_columns=("גודל (בתים)",),
    ),
}

DEFAULT_FIELDS = ("has_locality",)
# What the scheduled recompute refreshes: every flag, since the search facets
# (app/services/dataset_facets.py) filter on all of them.
ALL_FIELDS = tuple(FLAG_PATTERNS)


def _col_has(columns: list, flag: _Flag) -> bool:
    """True if any column name in this table matches the flag."""
    if flag.veto_columns and any(
        (c["name"] if isinstance(c, dict) else str(c)) in flag.veto_columns for c in columns
    ):
        return False
    for c in columns:
        name = c["name"] if isinstance(c, dict) else str(c)
        if flag.column_types and isinstance(c, dict) and c.get("type") in flag.column_types:
            return True
        # `first_seen` is the ingest timestamp, not source data — never a date flag.
        if name == "first_seen":
            continue
        if flag.matches(name) or flag.matches(name.lower()):
            return True
    return False


async def compute_for_columns(columns_by_dataset: dict[str, list], fields) -> dict[str, dict]:
    """Pure classification step: {dataset_id: {flag: bool}} for the given fields.

    Kept separate from the DB write so it is unit-testable without a database.
    A dataset spanning several tables is flagged True if ANY of its tables match.
    """
    out: dict[str, dict] = {}
    for did, cols in columns_by_dataset.items():
        out[did] = {k: _col_has(cols, FLAG_PATTERNS[k]) for k in fields}
    return out


async def recompute(db: AsyncSession, fields=DEFAULT_FIELDS) -> dict:
    """Recompute the given flag keys for every dataset and MERGE them into
    field_flags (existing keys outside ``fields`` are preserved). Returns stats.

    ``fields`` defaults to just ('has_locality',) — the first flag we enable —
    so this can be rolled out one field at a time.
    """
    for k in fields:
        if k not in FLAG_PATTERNS:
            raise ValueError(f"unknown field flag: {k}")

    # Gather live columns per dataset from the same catalog the console uses.
    catalog = await data_catalog.build_catalog(db, use_cache=False)
    cols_by_ds: dict[str, list] = {}
    for rec in catalog:
        did = rec.get("dataset_id")
        if not did:
            continue  # knesset/odata helper tables aren't datasets
        cols_by_ds.setdefault(did, []).extend(rec.get("columns") or [])

    computed = await compute_for_columns(cols_by_ds, fields)

    datasets = (await db.execute(select(TrackedDataset))).scalars().all()
    changed = 0
    true_counts = {k: 0 for k in fields}
    for ds in datasets:
        flags = computed.get(str(ds.id))
        if flags is None:
            # No physical table yet → the flags are definitively False for now.
            flags = {k: False for k in fields}
        current = dict(ds.field_flags or {})
        merged = {**current, **flags}          # additive: only touch `fields` keys
        for k in fields:
            if flags[k]:
                true_counts[k] += 1
        if merged != current:
            ds.field_flags = merged            # reassign so SQLAlchemy tracks the JSONB change
            changed += 1

    await db.commit()
    # The /data catalog caches its records (incl. field_flags) for ~5 min per
    # process; drop this process's copy so the change shows at once. Other worker
    # processes converge on their own TTL — that's the documented backstop.
    data_catalog.invalidate_catalog_cache()
    stats = {
        "fields": list(fields),
        "datasets_total": len(datasets),
        "datasets_updated": changed,
        "true_counts": true_counts,
    }
    logger.info("field_flags.recompute: %s", stats)
    return stats
