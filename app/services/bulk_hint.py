"""Point every row-paging answer at the whole file.

Most callers who page through ``/api/append/{id}/rows`` (or the MCP tool
``query_dataset_rows``) want the whole dataset. They are usually an AI agent
that found the JSON API first and never saw the download button. The whole
table is already a file in the object store, one GET away, so paging it out
50 rows at a time is slow for them and load for us.

``bulk_download_hint`` builds a small block that goes on every such answer:
the files of the latest version, a one-request CSV export of the current
rows, the version list and the dataset page, plus one sentence that says
when to use which. ``link_header`` is the same pointer as an HTTP ``Link``
header, for clients that read headers rather than bodies.

It never fails the answer it decorates: any error returns ``None``.
"""
from __future__ import annotations

import logging

from sqlalchemy import select

logger = logging.getLogger(__name__)

# Shown to the caller. English first (agents), Hebrew for people.
ADVICE = (
    "Need the whole dataset, or most of it? Do not page through this endpoint. "
    "Download the file of the latest version from `files` (one request, the "
    "complete table), or `csv_export` for the rows in force now. Paging is for "
    "looking up a few rows."
)
ADVICE_HE = (
    "צריך את כל המאגר או את רובו? אל תעבור עליו עמוד אחר עמוד. "
    "הורד את הקובץ של הגרסה האחרונה מ-files (בקשה אחת, הטבלה המלאה), "
    "או את csv_export לשורות שבתוקף עכשיו. העימוד מיועד לשליפה של שורות בודדות."
)

# Files that are not the data itself.
_SKIP_NAMES = ("_symbology",)
_MAX_FILES = 12


async def bulk_download_hint(ds, db, base: str) -> dict | None:
    """The pointer block for one dataset, or None if it cannot be built."""
    try:
        from app.api.v1 import _extract_version_resources
        from app.models.version_index import VersionIndex

        base = base.rstrip("/")
        v = (
            await db.execute(
                select(VersionIndex)
                .where(VersionIndex.tracked_dataset_id == ds.id)
                .order_by(VersionIndex.version_number.desc())
                .limit(1)
            )
        ).scalar_one_or_none()
        files = []
        if v is not None:
            for r in _extract_version_resources(ds, v.resource_mappings):
                if any(r.name.startswith(s) for s in _SKIP_NAMES):
                    continue
                files.append({"name": r.name, "format": r.format,
                              "download_url": r.download_url})
                if len(files) >= _MAX_FILES:
                    break
        return {
            "advice": ADVICE,
            "advice_he": ADVICE_HE,
            "latest_version": v.version_number if v is not None else None,
            "latest_version_detected_at": v.detected_at.isoformat() if v is not None else None,
            "files": files,
            "csv_export": f"{base}/api/append/{ds.id}/download.csv?current=true",
            "versions_url": f"{base}/api/v1/datasets/{ds.id}/versions",
            "page_url": f"{base}/versions/{ds.id}",
        }
    except Exception:  # noqa: BLE001 — a hint must never break the answer
        logger.warning("bulk_download_hint failed for %s", getattr(ds, "id", "?"),
                       exc_info=True)
        return None


def link_header(hint: dict | None) -> str | None:
    """``Link`` header value: the first data file, the CSV export, the page."""
    if not hint:
        return None
    parts = []
    if hint.get("files"):
        parts.append(f'<{hint["files"][0]["download_url"]}>; rel="alternate"; '
                     'title="whole dataset, latest version"')
    parts.append(f'<{hint["csv_export"]}>; rel="alternate"; type="text/csv"; '
                 'title="current rows as one CSV"')
    parts.append(f'<{hint["versions_url"]}>; rel="version-history"')
    return ", ".join(parts)
