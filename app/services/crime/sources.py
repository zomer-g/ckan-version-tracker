"""The library of crime sources: one table, loaded from a checked-in list.

``app/data/crime_sources.csv`` is the source of truth. It was generated from the
rows of docs/crime-project/crime-inventory.xlsx (which already leaves some sheets
out; do not add them back) and is edited by hand from here on: change the CSV in
a PR, then load it. Nothing in this module reads a source file itself.

One row is a sheet of a file in מידע לעם, a dataset or map layer in OVER, or a
package that holds only documents. ``source_id`` is what the other stages write
(``over:<dataset_id>``, ``odata:<resource_id>``; ``datagov:`` for the police
files OVER does not track yet; ``odata:<package_id>`` for a documents package).
One file can hold several sheets, so ``key`` is source_id plus the sheet.

``checked`` says who set unit, geography, time and classification: "hand" for
rows whose own headers were read, "rule" for the automatic guess.

Load:  POST /api/crime/sources/load (admin), or python -m app.services.crime.sources
"""
import asyncio
import csv
import re
import time
from pathlib import Path

from sqlalchemy import Integer, String, Text, delete, insert, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base

SEED = Path(__file__).resolve().parents[2] / "data" / "crime_sources.csv"
# How far מידע לעם had got when the list was last reviewed (UTC). The monthly
# check looks at what was created after it; move it when the CSV is updated.
REVIEWED = "2026-12-28T00:31:16"

KINDS = {"sheet": "גיליון", "dataset": "מאגר ב-OVER", "documents": "מסמכים"}
TIERS = {"core": "ליבה", "adjacent": "משיק"}
PREFERENCES = {"preferred": "מועדף", "partial": "מועדף לחלק", "superseded": "הוחלף"}
CHECKED = {"hand": "נבדק ידנית", "rule": "לפי כלל אוטומטי"}


class CrimeSource(Base):
    __tablename__ = "crime_sources"

    key: Mapped[str] = mapped_column(String(200), primary_key=True)
    source_id: Mapped[str] = mapped_column(String(80), index=True)
    kind: Mapped[str] = mapped_column(String(16))
    tier: Mapped[str] = mapped_column(String(16))
    title: Mapped[str] = mapped_column(Text)
    file: Mapped[str | None] = mapped_column(Text)
    sheet: Mapped[str | None] = mapped_column(Text)
    link: Mapped[str] = mapped_column(Text)
    body: Mapped[str | None] = mapped_column(Text)        # who answered
    uploader: Mapped[str | None] = mapped_column(Text)    # who put it in מידע לעם
    years: Mapped[str | None] = mapped_column(String(40))
    year_from: Mapped[int | None] = mapped_column(Integer)
    year_to: Mapped[int | None] = mapped_column(Integer)
    rows: Mapped[int | None] = mapped_column(Integer)
    units: Mapped[str | None] = mapped_column(Text)       # joined by " + "
    areas: Mapped[str | None] = mapped_column(Text)       # joined by " + "
    grain: Mapped[str | None] = mapped_column(String(40))
    classification: Mapped[str | None] = mapped_column(Text)
    format: Mapped[str | None] = mapped_column(Text)      # joined by ", "
    coverage: Mapped[str | None] = mapped_column(Text)
    preference: Mapped[str | None] = mapped_column(String(16))
    preference_reason: Mapped[str | None] = mapped_column(Text)
    copy_of: Mapped[str | None] = mapped_column(String(200))
    notes: Mapped[str | None] = mapped_column(Text)
    checked: Mapped[str] = mapped_column(String(8))
    file_modified: Mapped[str | None] = mapped_column(String(32))  # as CKAN wrote it
    files: Mapped[int | None] = mapped_column(Integer)
    sql_table: Mapped[str | None] = mapped_column(Text)


COLUMNS = tuple(c.name for c in CrimeSource.__table__.columns)
_INTS = {"year_from", "year_to", "rows", "files"}


def read_seed(path: Path = SEED) -> list[dict]:
    with open(path, encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        if tuple(sorted(reader.fieldnames or ())) != tuple(sorted(COLUMNS)):
            raise ValueError("crime_sources.csv does not have the expected columns")
        out = [{k: (int(v) if k in _INTS else v) if v else None for k, v in r.items()}
               for r in reader]
    keys = {r["key"] for r in out}
    if len(keys) != len(out):
        raise ValueError("crime_sources.csv repeats a key")
    mains = {r["key"] for r in out if not r["copy_of"]}
    lost = [r["key"] for r in out if r["copy_of"] and r["copy_of"] not in mains]
    if lost:
        raise ValueError(f"copies without a main row: {lost[:5]}")
    return out


async def load(db: AsyncSession, rows: list[dict] | None = None) -> int:
    """Replace the table with the checked-in list, in one transaction."""
    rows = read_seed() if rows is None else rows
    await db.execute(delete(CrimeSource))
    await db.execute(insert(CrimeSource), rows)
    await db.commit()
    forget()
    return len(rows)


# ── reading ──────────────────────────────────────────────────────────────
# About 1,100 short rows that change with a PR: kept in memory, filtered here.
_TTL = 600.0
_cache: tuple[float, list[dict]] | None = None


def forget() -> None:
    global _cache
    _cache = None


async def all_rows(db: AsyncSession) -> list[dict]:
    global _cache
    if _cache and time.monotonic() - _cache[0] < _TTL:
        return _cache[1]
    got = (await db.execute(select(*CrimeSource.__table__.columns))).mappings().all()
    rows = [dict(r) for r in got]
    if rows:  # an unloaded table is asked again, not remembered as empty
        _cache = (time.monotonic(), rows)
    return rows


def parts(value: str | None) -> list[str]:
    return [x for x in re.split(r" \+ |, ", value or "") if x]


def _norm(s: str) -> str:
    s = re.sub(r"[״”“„]", '"', s.lower())
    s = re.sub(r"[׳’‘]", "'", s)
    return re.sub(r"[\s\-־–—_]+", " ", s).strip()


_TEXT = ("title", "file", "sheet", "body", "uploader", "notes", "classification", "units",
         "areas", "source_id", "sql_table")


def _haystack(r: dict) -> str:
    return _norm(" ".join(str(r[k]) for k in _TEXT if r.get(k)))


# filter name -> the values a row has for it
FACETS = {
    "body": lambda r: [r["body"]] if r["body"] else [],
    "unit": lambda r: parts(r["units"]),
    "area": lambda r: parts(r["areas"]),
    "format": lambda r: parts(r["format"]),
    "tier": lambda r: [r["tier"]],
    "kind": lambda r: [r["kind"]],
    "preference": lambda r: [r["preference"]] if r["preference"] else [],
    "checked": lambda r: [r["checked"]],
}


def used_ids() -> set[str]:
    """The sources behind the page's own maps and charts, as the other stages declare them."""
    from app.services.crime import outcomes_import, police, series, victims
    out = {f"odata:{s[1]}" for s in outcomes_import.SOURCES.values()}
    out |= {"odata:" + f["url"].rsplit("/", 1)[1] for f in series.source_files()}
    out |= {f"over:{i}" for i in victims.DATASETS.values()}
    years = (police.manifest() or {}).get("years", {}) if police.is_ready() else {}
    return out | {f"over:{y['dataset_id']}" for y in years.values() if y.get("dataset_id")}


_TIER_ORDER = {"core": 0, "adjacent": 1}
_PREF_ORDER = {"preferred": 0, "partial": 1, None: 2, "superseded": 3}


def _order(r: dict):
    return (_TIER_ORDER.get(r["tier"], 9), r["kind"] == "documents",
            _PREF_ORDER.get(r["preference"], 2), _norm(r["title"]), r["file"] or "", r["key"])


def search(rows: list[dict], *, q: str | None = None, year_from: int | None = None,
           year_to: int | None = None, source: str | None = None,
           only: set[str] | None = None, **chosen: str | None) -> tuple[list[dict], dict]:
    """The main rows that match, each with its ``copies``, and the facet counts.

    ``only`` keeps the families that hold one of these source_ids.
    A copy is never a result of its own: text (or a source_id) found only in a
    copy brings up the main row. A facet is counted under all the other
    filters, so its options say what choosing them would give.
    """
    copies: dict[str, list[dict]] = {}
    for r in rows:
        if r["copy_of"]:
            copies.setdefault(r["copy_of"], []).append(r)
    words = _norm(q or "").split()
    picked = []
    for r in rows:
        if r["copy_of"]:
            continue
        family = [r, *copies.get(r["key"], [])]
        if source and all(x["source_id"] != source for x in family):
            continue
        if only is not None and all(x["source_id"] not in only for x in family):
            continue
        if words and not any(all(w in h for w in words) for h in map(_haystack, family)):
            continue
        if year_from or year_to:
            if r["year_from"] is None:
                continue
            if (year_from and r["year_to"] < year_from) or (year_to and r["year_from"] > year_to):
                continue
        picked.append(r)

    chosen = {k: v for k, v in chosen.items() if v}
    out = []
    counts: dict[str, dict[str, int]] = {k: {} for k in FACETS}
    for r in picked:
        values = {k: fn(r) for k, fn in FACETS.items()}
        misses = [k for k, v in chosen.items() if v not in values[k]]
        if not misses:
            out.append({**r, "copies": sorted(copies.get(r["key"], []), key=_order)})
        for k, vs in values.items():
            if not misses or misses == [k]:
                for v in vs:
                    counts[k][v] = counts[k].get(v, 0) + 1
    out.sort(key=_order)
    facets = {k: [{"value": v, "count": n} for v, n in
                  sorted(c.items(), key=lambda x: (-x[1], x[0]))] for k, c in counts.items()}
    return out, facets


async def _main() -> None:
    from app.database import async_session
    async with async_session() as db:
        print(f"loaded {await load(db)} crime sources")


if __name__ == "__main__":
    asyncio.run(_main())
