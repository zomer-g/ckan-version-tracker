"""The last run failed: kept on the dataset until a good run.

A failed run was already recorded twice, and both records fade: the scrape task
(the admin queue lists 24 hours of them) and the activity log. A dataset polled
monthly therefore looked healthy from the second day of a failure on. The
dataset has a field for this, ``last_error``, which the server-side pollers
write and the admin list shows; worker runs never wrote it. They do now, with
``last_error_at`` saying when.

The text starts with ``PREFIX`` so that a run which found nothing new
(``skip_version``) clears a failed run and nothing else: ``last_error`` also
holds "this version is missing two files", which an unchanged source does not
repair.
"""
from __future__ import annotations

import re

from sqlalchemy import and_

PREFIX = "האיסוף האחרון נכשל: "

# scraper_config key, set by an admin: this source really can be empty.
ALLOW_EMPTY = "allow_empty"

EMPTY_REASON = ("האיסוף לא החזיר אף שורה ואף קובץ, ולכן לא נוצרה גרסה. ייתכן "
                "שהעמוד השתנה, שהגישה נחסמה או שהמקור התרוקן")

# The worker signs its reports with the machine's name. The admin queue shows
# it; last_error is part of the public dataset response, so it stays out.
_WORKER_TAG = re.compile(r"\s*\[worker: [^\]]*\]")


def is_failed_run(text: str | None) -> bool:
    return (text or "").startswith(PREFIX)


def record(ds, reason: str | None) -> None:
    text = _WORKER_TAG.sub("", reason or "").strip() or "לא נמסרה סיבה"
    ds.last_error = (PREFIX + text)[:2000]


def clear(ds) -> None:
    if is_failed_run(ds.last_error):
        ds.last_error = None


def open_problem():
    """SQL: datasets with a real problem standing (a note, marked ℹ, is not)."""
    from app.models.tracked_dataset import TrackedDataset as D
    return and_(D.last_error.isnot(None), D.last_error != "",
                D.last_error.notlike("ℹ%"))


def push_is_empty(body) -> bool:
    """A push that carries no row and no file. Files without rows are a normal
    source; a CSV of zero rows is not a file worth a version."""
    if any((r.row_count or 0) > 0 or r.records for r in body.resources):
        return False
    return not (body.attachments or body.zip_file or body.zip_resource_id
                or body.zip_resource_ids or body.geojson_resource_ids
                or body.gpkg_resource_ids or body.parquet_resource_ids)
