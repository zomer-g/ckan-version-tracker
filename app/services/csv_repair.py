"""Rows swallowed by an unclosed quote, put back.

A publisher that writes a value such as ``בתי ספר "שער רחמים"`` into a CSV
without escaping it opens a quoted field that ends only at the next stray
quote, hundreds of lines later. Every RFC 4180 parser then returns ONE record
whose cell holds the text of all the lines between. data.gov.il's own datastore
did this to the police files of 2021 and 2022: 271 and 276 such records held
188,865 and 219,266 rows of a table of 414,782 and 413,387, and OVER stored
what the datastore answered, in SQL and in its R2 snapshot alike.

A cell with a line break is usually legitimate (an address, a decision's text),
so a record is split only when all of this holds:

* exactly one of its cells has line breaks, and the record has every column;
* cut at the line breaks and at the commas, EVERY line is a whole record:
  the first completes the cells before the quote, the last completes the cells
  after it, each line between has exactly the header's number of columns;
* the pieces look like the columns they would land in: where the record itself
  has a number, the piece is a number or empty, and at least two pieces per
  line are such numbers.

Prose with commas fails the last test, and then the record is returned
untouched: nothing is ever dropped or guessed.
"""
from __future__ import annotations

import csv
import logging
from typing import Iterable, Iterator

logger = logging.getLogger(__name__)

MIN_WIDTH = 4        # narrower tables give too little evidence to split on
MIN_NUMBERS = 2


def _is_number(v) -> bool:
    return str(v).strip().lstrip("-").isdigit()


def _looks_alike(piece: list, like: dict[int, bool]) -> bool:
    """``like``: column -> True when the record holds a number there."""
    numbers = 0
    for i, wants_number in like.items():
        v = str(piece[i]).strip()
        if not wants_number or not v:
            continue
        if not _is_number(v):
            return False
        numbers += 1
    return numbers >= MIN_NUMBERS


def split_swallowed(row: list, width: int, delimiter: str = ",") -> list[list] | None:
    """The rows a swallowed record holds, or None when it is not one. Pure."""
    if width < MIN_WIDTH or len(row) != width:
        return None
    multi = [i for i, v in enumerate(row) if isinstance(v, str) and "\n" in v]
    if len(multi) != 1:
        return None
    at = multi[0]
    lines = [ln.rstrip("\r") for ln in row[at].split("\n")]
    out = [row[:at] + lines[0].split(delimiter)]
    out += [ln.split(delimiter) for ln in lines[1:-1]]
    out.append(lines[-1].split(delimiter) + row[at + 1:])
    if any(len(r) != width for r in out):
        return None
    like = {i: _is_number(v) for i, v in enumerate(row) if i != at and str(v or "").strip()}
    if not all(_looks_alike(r, like) for r in out):
        return None
    return out


def reader(fh, **kwargs) -> Iterator[list[str]]:
    """``csv.reader`` whose swallowed records come out as their rows. The
    header, the first row, sets the width."""
    rows = csv.reader(fh, **kwargs)
    header = next(rows, None)
    if header is None:
        return
    yield header
    width, delimiter, found = len(header), kwargs.get("delimiter", ","), 0
    for row in rows:
        parts = split_swallowed(row, width, delimiter)
        if parts is None:
            yield row
        else:
            found += len(parts) - 1
            yield from parts
    if found:
        logger.warning("csv repair: %d rows were inside unclosed quotes", found)


def records(rows: Iterable[dict], cols: list[str], numeric: Iterable[str] = ()) -> Iterator[dict]:
    """The same for dict rows (a DictReader, a CKAN datastore page).

    ``numeric``: columns the datastore types as numbers. A row it parsed well
    has 7900 there and None for an empty cell; a row recovered from text has
    "00007900" and "", so these are brought to the same form, or the same row
    would get two identities."""
    numeric = set(numeric)
    for rec in rows:
        parts = None
        if any(isinstance(v, str) and "\n" in v for v in rec.values()):
            parts = split_swallowed([rec.get(c) for c in cols], len(cols))
        if parts is None:
            yield rec
            continue
        logger.warning("csv repair: one record held %d rows", len(parts))
        for part in parts:
            yield {c: _typed(v) if c in numeric else v for c, v in zip(cols, part)}


def _typed(v):
    s = "" if v is None else str(v).strip()
    if not s:
        return None
    return int(s) if _is_number(s) else v
