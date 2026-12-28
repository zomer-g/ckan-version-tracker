"""Independent object-storage backend (Cloudflare R2 / any S3-compatible).

Why this exists
---------------
Historically every file OVER archives — attachment ZIPs (hundreds of GB of
documents), GeoJSON, CSVs — is pushed to the CKAN mirror at odata.org.il via
``resource_create`` (see ``odata_client.upload_resource``). That couples our
file storage to a third-party CKAN instance and means every public download
flows through it.

This module is the first step of decoupling: a thin async wrapper around an
S3-compatible object store (Cloudflare R2 by default — zero egress fees, so a
public download site stays cheap and predictable regardless of traffic).

Key design points
------------------
* **Direct downloads.** Files are served straight from the store's public
  custom domain (``S3_PUBLIC_BASE_URL``, e.g. ``https://files.over.org.il``).
  The OVER backend only ever issues a 302 redirect to that URL — the file
  bytes never proxy through our dyno (no egress cost, no load).
* **Default backend = R2.** ``STORAGE_BACKEND`` defaults to ``r2`` — every
  dataset not explicitly pinned otherwise is archived as a full independent
  snapshot on R2. ``is_enabled()`` is True once the S3 credentials are present;
  if they're missing, ``is_configured()`` is False and callers fall back to the
  ODATA path rather than erroring. Set ``STORAGE_BACKEND=odata`` to revert the
  global default.
* **Marker convention.** A resource stored here is recorded in a version's
  ``resource_mappings`` as the string ``"r2:<object-key>"`` (see
  ``mark`` / ``is_storage_value`` / ``key_of``). That lets the download,
  delete and size paths tell an R2 object apart from a legacy ODATA
  resource_id (a bare UUID) without a schema change.

boto3 is synchronous; every network call is wrapped in ``asyncio.to_thread``
so it never blocks the event loop.
"""
import asyncio
import logging
import re
import uuid
from typing import Any
from urllib.parse import quote

from app.config import settings
from app.services.archive_state import ROW_ARCHIVE_KEYS

logger = logging.getLogger(__name__)

# Marker prefix stamped onto resource_mappings values that point at an object
# in this store (rather than at an ODATA resource_id). Kept deliberately short
# and distinctive — a legacy ODATA value is a bare UUID, never starts with
# "r2:".
STORAGE_PREFIX = "r2:"

# urllib3 connection-pool size for the one shared boto3 client.
#
# botocore's default is 10, and production logged "Connection pool is full,
# discarding connection" 19 times in 15 hours (2026-10-31). Each of those is a
# finished request whose keep-alive TLS connection could not be returned to
# the pool and was closed, so the next request pays a fresh handshake to R2.
#
# Ten is simply below what this process runs at once on that client:
#   * every single-request call (HEAD, GET, PUT, DELETE, multipart
#     create/complete) goes through asyncio.to_thread, i.e. the loop's default
#     executor — min(32, cpu + 4) threads — and the fan-outs that feed it are
#     capped at 4 (health-check R2 HEADs, the admin dataset-sizes HEADs) and 6
#     (r2_backfill), and can overlap each other and the request path;
#   * upload_file / download_file are boto3 MANAGED transfers: s3transfer runs
#     each multipart transfer on its own pool of up to 10 threads (the default
#     TransferConfig.max_concurrency), every one wanting a connection — so one
#     large upload alone fills a pool of 10, and two (poll_max_concurrency is
#     2) need 20 before anything else asks;
#   * readers on worker threads (nadlan_layer_links' streamed GET, the ranged
#     reads of R2RangeFile for pyarrow) hold a connection while they stream.
# 32 covers two concurrent managed transfers plus a full executor-load of
# single calls. A pooled idle connection is a socket and a TLS session, a few
# tens of KB, so the headroom costs nothing like the memory a fan-out does.
# Presigning (presign_part / presign_download) signs locally and opens no
# connection, so it is not counted.
MAX_POOL_CONNECTIONS = 32


def mark(key: str) -> str:
    """Wrap an object key as a resource_mappings value (``r2:<key>``)."""
    return f"{STORAGE_PREFIX}{key}"


def is_storage_value(value: Any) -> bool:
    """True if ``value`` is an R2-marked mapping value (``r2:...``)."""
    return isinstance(value, str) and value.startswith(STORAGE_PREFIX)


def key_of(value: str) -> str:
    """Strip the ``r2:`` marker, returning the bare object key."""
    return value[len(STORAGE_PREFIX):] if is_storage_value(value) else value


_SAFE_KEY_PART = re.compile(r"[^A-Za-z0-9._\-]+")

# Suffixes worth preserving, longest first so ".geojson.gz" wins over ".gz".
# Only these: an arbitrary "last dot onwards" rule would treat a dotted layer
# name ("מגרשים 1.2") as having an extension and truncate it.
_KNOWN_SUFFIXES = (
    ".geojson.gz", ".csv.gz", ".json.gz",
    ".gpkg", ".parquet", ".geojson", ".json", ".csv", ".zip", ".gz",
    ".pdf", ".xlsx", ".xls", ".shp", ".kml", ".kmz", ".txt", ".xml",
)


def _split_suffix(name: str) -> tuple[str, str]:
    """``("מעג\"ל מבנים", ".gpkg")`` — stem and a KNOWN extension, or ``(name, "")``."""
    lowered = name.lower()
    for suf in _KNOWN_SUFFIXES:
        if lowered.endswith(suf) and len(name) > len(suf):
            return name[: -len(suf)], name[-len(suf):]
    return name, ""


def _safe_filename(filename: str) -> str:
    """Make a filename safe to embed in an object key, WITHOUT eating its
    extension.

    Object keys are also URL path segments served from the public domain, so
    non-ASCII collapses to ``_``; the human-readable name lives in the DB/UI,
    not the storage key. But sanitizing the whole string and then stripping
    ``._-`` off the ends destroyed the extension of every layer whose title is
    entirely Hebrew: "מעג\"ל מבנים.gpkg" collapsed to "_.gpkg", the strip ate
    the underscore AND the dot separating it, and the stored key ended up
    "…_gpkg". A title carrying any ASCII at all — "חופות עצים 2024" — kept its
    dot and came out "2024.gpkg", which is why the behaviour looked random.

    It matters most where it hurts most: heavy GovMap layers publish the
    GeoPackage and the GeoParquet INSTEAD of a CSV, so those extensionless
    files are the data, and a reader has to guess the format and rename before
    any GIS tool will open them.

    Splitting the extension off FIRST means the stem can collapse to nothing
    without taking the extension with it.
    """
    name = (filename or "file").strip().replace("/", "_").replace("\\", "_")
    stem, suffix = _split_suffix(name)
    stem = _SAFE_KEY_PART.sub("_", stem).strip("._-")
    if not stem:
        # Every character was unsafe. Better a generic stem with a correct
        # extension than an extension masquerading as the whole filename.
        stem = "file"
    return stem + suffix if suffix else (stem or "file")


def build_key(dataset_id: str, version_number: int, filename: str) -> str:
    """Canonical object-key scheme:
    ``datasets/<dataset>/v<n>/<rand8>_<filename>``.

    The ``v<n>`` segment groups a dataset's history under one prefix (handy
    for listing / lifecycle rules / a future bulk migration). The random
    8-char component guarantees uniqueness: the worker pre-uploads ZIP/CSV/
    GeoJSON with a *placeholder* ``version_number=1`` (it can't know the real
    next_version yet), so without it two different versions would derive the
    same key and the later upload would silently overwrite the earlier
    version's file. Each object is recorded by its full key in
    ``resource_mappings``, so a fresh random key per upload is exactly right.
    """
    unique = uuid.uuid4().hex[:8]
    return f"datasets/{dataset_id}/v{version_number}/{unique}_{_safe_filename(filename)}"


# Mapping keys that are internal bookkeeping, not downloadable files. The NEON
# row-archive markers are in there because their values are TABLE NAMES, long
# enough to pass the "len >= 30 ⇒ a stored file" test in _is_file below — a
# Drive export would then try to fetch a table as if it were an object.
_NON_FILE_KEYS = {"_hashes", "_resource_ids", "_filedates", "_probes",
                  *ROW_ARCHIVE_KEYS}
# A staged-object key's tail looks like ``<8 hex>_<original-name>`` (see
# build_key). This strips the random prefix back to a human filename.
_KEY_PREFIX_RE = re.compile(r"^[0-9a-f]{8}_(.+)$")


def _filename_from_value(value: str, fallback: str) -> str:
    """Best-effort human filename for a stored file. For an R2 value we
    recover the original name from the object key tail; for a bare ODATA
    resource_id (a UUID, no name available here) we use ``fallback``."""
    if is_storage_value(value):
        tail = key_of(value).rsplit("/", 1)[-1]
        m = _KEY_PREFIX_RE.match(tail)
        name = (m.group(1) if m else tail) or fallback
        # Keys written before _safe_filename stopped eating extensions have an
        # extension AS their whole name — a layer titled entirely in Hebrew
        # collapsed to "_.gpkg" and then to "gpkg". Those keys are permanent
        # (resource_mappings and every existing link point at them), so repair
        # the NAME here, where we hand a filename to Drive and to the UI.
        bare = name.lower().lstrip(".")
        if bare and "." not in bare and f".{bare}" in _KNOWN_SUFFIXES:
            name = f"data.{bare}"
        return name
    return fallback


# Stems that carry no information about the file — either a placeholder the key
# builder fell back to, or (for keys written before the extension fix) the
# extension standing in as the whole name. When the stem is one of these, the
# dataset's own title is a far better filename.
_ANONYMOUS_STEMS = {"file", "data", "download", "resource", ""}


def download_filename(value: str, *, dataset_title: str = "",
                      fallback: str = "file") -> str:
    """The name a BROWSER should save this object under.

    An object key is an ASCII URL path segment, so it long ago stopped carrying
    a usable filename: a layer titled entirely in Hebrew collapses to
    ``<8 hex>_file.geojson.gz`` today, and keys written before the extension fix
    (2026-08-05) to ``<8 hex>_geojson.gz``. Redirecting straight at the object
    store hands that string to the user as the filename, and the second form is
    the one that actually breaks things: strip the ``.gz`` and nothing named
    ``.geojson`` remains, so GDAL/QGIS/ArcGIS cannot identify the driver and the
    file the site calls "GeoJSON" will not open in any GIS tool. Downloading it
    and finding it unreadable is indistinguishable from us having archived it
    badly.

    So: keep the EXTENSION the key records (it is the one true thing in there)
    and put the dataset's title in front of it whenever the stem says nothing.
    """
    name = _filename_from_value(value, fallback)
    stem, suffix = _split_suffix(name)
    # A key whose whole name IS the extension: "geojson.gz" splits to stem
    # "geojson" + ".gz", and that stem is not a name at all — it is the rest of
    # the extension. Promote it only when doing so yields a suffix we actually
    # know, so a genuinely-named "zip.geojson" is left alone.
    if stem and f".{stem.lower()}{suffix}" in _KNOWN_SUFFIXES:
        stem, suffix = "", f".{stem}{suffix}"
    if not suffix:
        # No extension we recognise — inventing one would be a lie about the
        # format, so hand back whatever the key had.
        return name
    title = (dataset_title or "").strip().replace("/", "-").replace("\\", "-")
    if title and stem.strip().lower() in _ANONYMOUS_STEMS:
        stem = title
    return (stem or fallback) + suffix


def enumerate_files(mappings: dict | None) -> list[tuple[str, str]]:
    """Flatten a version's ``resource_mappings`` into an ordered, de-duplicated
    list of ``(filename, storage_value)`` pairs — every downloadable file in
    the version, ready to be pushed to Drive.

    ``storage_value`` is either an ``r2:<key>`` marker or a bare ODATA
    resource_id (UUID). Internal bookkeeping keys (``_hashes`` etc.) and
    non-file scalars are skipped. Named resources are walked before the
    underscore-prefixed aggregate lists (``_zip_parts`` …) so a file that
    appears in both keeps its nicer name; the dedupe drops the second copy.
    """
    if not mappings:
        return []
    out: list[tuple[str, str]] = []
    seen: set[str] = set()

    def _is_file(v: object) -> bool:
        return isinstance(v, str) and bool(v) and (
            is_storage_value(v) or len(v) >= 30
        )

    # Named (human) keys first, then the underscore aggregates.
    ordered = sorted(mappings.items(), key=lambda kv: kv[0].startswith("_"))
    for key, value in ordered:
        if key in _NON_FILE_KEYS:
            continue
        if isinstance(value, list):
            idx = 0
            for v in value:
                if not _is_file(v) or v in seen:
                    continue
                seen.add(v)
                idx += 1
                out.append((_filename_from_value(v, f"{key.lstrip('_')}-{idx}"), v))
        elif _is_file(value):
            if value in seen:
                continue
            seen.add(value)
            out.append((_filename_from_value(value, key.lstrip("_") or "file"), value))
    return out


class StorageClient:
    """Async wrapper around an S3-compatible object store (Cloudflare R2)."""

    def __init__(self) -> None:
        self._client = None  # lazily created boto3 S3 client

    # ── configuration ───────────────────────────────────────────────────

    def is_configured(self) -> bool:
        """True when R2 credentials are fully present — i.e. R2 *can* be used,
        regardless of the global default. Per-dataset routing decides whether a
        given dataset actually goes to R2; this only answers "are we able to?".
        Used by the read/delete/size paths (which must work for any object
        already stored in R2) and by per-dataset upload routing.
        """
        return (
            bool(settings.s3_endpoint)
            and bool(settings.s3_bucket)
            and bool(settings.s3_access_key)
            and bool(settings.s3_secret_key)
            and bool(settings.s3_public_base_url)
        )

    def is_enabled(self) -> bool:
        """True when R2 is the *global default* backend AND configured. This is
        the fallback for datasets that don't pin a per-dataset choice. Missing
        any credential ⇒ disabled (fall back to ODATA rather than erroring).
        """
        return settings.storage_backend == "r2" and self.is_configured()

    def public_url(self, key_or_value: str) -> str:
        """Public download URL for an object key (or an ``r2:``-marked value).

        Built from ``S3_PUBLIC_BASE_URL`` so downloads hit the store's CDN/
        custom domain directly, never the OVER backend.
        """
        key = key_of(key_or_value)
        base = settings.s3_public_base_url.rstrip("/")
        return f"{base}/{key.lstrip('/')}"

    # ── lazy boto3 client ───────────────────────────────────────────────

    def _get_client(self):
        if self._client is None:
            # Imported lazily so the dependency is only needed when the R2
            # backend is actually used (keeps `odata`-only deploys and the
            # unit tests free of a hard boto3 import).
            import boto3
            from botocore.config import Config

            self._client = boto3.client(
                "s3",
                endpoint_url=settings.s3_endpoint,
                aws_access_key_id=settings.s3_access_key,
                aws_secret_access_key=settings.s3_secret_key,
                region_name=settings.s3_region or "auto",
                config=Config(
                    signature_version="s3v4",
                    retries={"max_attempts": 4, "mode": "standard"},
                    max_pool_connections=MAX_POOL_CONNECTIONS,
                    # botocore's defaults are 60s each, times 4 attempts, on the
                    # shared thread pool. Connect fails fast; read is per socket
                    # read (not the whole transfer), so big objects still stream.
                    connect_timeout=10,
                    read_timeout=60,
                ),
            )
        return self._client

    # ── operations ──────────────────────────────────────────────────────

    async def upload_object(
        self,
        key: str,
        *,
        file_content: bytes | None = None,
        file_path: str | None = None,
        content_type: str | None = None,
    ) -> str:
        """Upload bytes (``file_content``) or a file on disk (``file_path``)
        to ``key``. Returns the bare object key on success.

        ``file_path`` is preferred for large files — boto3's managed transfer
        streams from disk in parts (constant memory even for multi-GB ZIPs).
        """
        if file_content is None and file_path is None:
            raise ValueError("upload_object: need file_content or file_path")
        if not self.is_configured():
            raise RuntimeError("R2 storage is not configured")

        extra: dict[str, Any] = {}
        if content_type:
            extra["ContentType"] = content_type

        def _do() -> None:
            client = self._get_client()
            if file_path is not None:
                client.upload_file(
                    file_path, settings.s3_bucket, key,
                    ExtraArgs=extra or None,
                )
            else:
                client.put_object(
                    Bucket=settings.s3_bucket, Key=key, Body=file_content,
                    **extra,
                )

        await asyncio.to_thread(_do)
        logger.info("Uploaded object to R2: %s", key)
        return key

    # ── presigned multipart (direct worker→R2 uploads) ──────────────────
    # Multi-GB scraper outputs (GovMap heavy layers: 3.6GB CSV, 3.9GB GeoJSON)
    # cannot travel through the OVER dyno: over.org.il sits behind Cloudflare
    # and the giant POST destabilises the dyno (502s that also starve task
    # heartbeats). Instead the server only ORCHESTRATES: it creates an S3
    # multipart upload and presigns per-part PUT URLs against the R2 S3
    # endpoint — the worker PUTs the bytes straight to R2, then asks the
    # server to complete. The file bytes never touch OVER.

    async def create_multipart(self, key: str, content_type: str | None = None) -> str:
        """Start a multipart upload for ``key``; returns the S3 UploadId."""
        if not self.is_configured():
            raise RuntimeError("R2 storage is not configured")

        def _do() -> str:
            client = self._get_client()
            kwargs: dict[str, Any] = {"Bucket": settings.s3_bucket, "Key": key}
            if content_type:
                kwargs["ContentType"] = content_type
            return client.create_multipart_upload(**kwargs)["UploadId"]

        return await asyncio.to_thread(_do)

    async def presign_part(self, key: str, upload_id: str, part_number: int,
                           expires_s: int = 7200) -> str:
        """Presigned PUT URL for one part (1-based part_number)."""
        if not self.is_configured():
            raise RuntimeError("R2 storage is not configured")

        def _do() -> str:
            client = self._get_client()
            return client.generate_presigned_url(
                "upload_part",
                Params={
                    "Bucket": settings.s3_bucket, "Key": key,
                    "UploadId": upload_id, "PartNumber": part_number,
                },
                ExpiresIn=expires_s,
            )

        return await asyncio.to_thread(_do)

    async def presign_upload(self, key: str, *, content_type: str, size: int,
                             expires_s: int = 3600) -> str:
        """Presigned PUT URL for one whole object (up to 5 GB on S3/R2). Type
        and length are signed: a client must send exactly these headers."""
        if not self.is_configured():
            raise RuntimeError("R2 storage is not configured")

        def _do() -> str:
            return self._get_client().generate_presigned_url(
                "put_object",
                Params={"Bucket": settings.s3_bucket, "Key": key,
                        "ContentType": content_type, "ContentLength": size},
                ExpiresIn=expires_s)

        return await asyncio.to_thread(_do)

    async def presign_download(self, key_or_value: str, *,
                               filename: str | None = None,
                               expires_s: int = 3600) -> str | None:
        """A time-limited GET URL that tells the browser what to call the file.

        The public object URL cannot: the filename a browser saves comes from
        the URL path, and an object key is a sanitised ASCII segment with a
        random prefix (see `download_filename`). R2 honours the S3
        ``response-content-disposition`` override on a presigned GET — verified
        live against the bucket — so this is the one way to serve the archived
        bytes straight from the store AND hand over a usable filename.

        `filename` may be non-ASCII (dataset titles are Hebrew): both spellings
        of the header are sent, RFC 6266 style, so a browser that understands
        ``filename*`` gets the real name and any other falls back to the ASCII
        one. Returns None when it cannot be produced, so the caller keeps the
        plain public URL rather than failing a download.
        """
        if not self.is_configured():
            return None
        disposition = None
        if filename:
            # `_safe_filename`, not a bare substitute-and-strip: sanitising the
            # whole string collapses an all-Hebrew name to "_" and then the
            # strip eats the underscore AND the dot before the extension, so
            # the ASCII fallback for "רשות העתיקות.geojson.gz" came out
            # "geojson.gz" — reintroducing, for any client that ignores
            # `filename*`, the exact unopenable name this method exists to fix.
            ascii_name = _safe_filename(filename)
            disposition = (
                f'attachment; filename="{ascii_name}"; '
                f"filename*=UTF-8''{quote(filename)}"
            )
        key = key_of(key_or_value)

        def _do() -> str:
            params: dict[str, Any] = {"Bucket": settings.s3_bucket, "Key": key}
            if disposition:
                params["ResponseContentDisposition"] = disposition
            return self._get_client().generate_presigned_url(
                "get_object", Params=params, ExpiresIn=expires_s)

        try:
            return await asyncio.to_thread(_do)
        except Exception as e:  # noqa: BLE001 — a download must not 500 on this
            logger.warning("presign_download failed for %s: %s", key, e)
            return None

    async def complete_multipart(self, key: str, upload_id: str,
                                 parts: list[dict]) -> None:
        """Finish a multipart upload. ``parts`` = [{"PartNumber": n, "ETag": e}]."""
        if not self.is_configured():
            raise RuntimeError("R2 storage is not configured")

        def _do() -> None:
            client = self._get_client()
            client.complete_multipart_upload(
                Bucket=settings.s3_bucket, Key=key, UploadId=upload_id,
                MultipartUpload={"Parts": parts},
            )

        await asyncio.to_thread(_do)
        logger.info("Completed multipart upload to R2: %s (%d parts)",
                    key, len(parts))

    async def abort_multipart(self, key: str, upload_id: str) -> None:
        """Abort a multipart upload (frees R2's stored parts). Best-effort."""
        if not self.is_configured():
            return

        def _do() -> None:
            client = self._get_client()
            try:
                client.abort_multipart_upload(
                    Bucket=settings.s3_bucket, Key=key, UploadId=upload_id)
            except Exception:  # noqa: BLE001
                logger.warning("abort_multipart failed for %s", key, exc_info=True)

        await asyncio.to_thread(_do)

    async def delete_object(self, key_or_value: str) -> None:
        """Delete an object by key (or ``r2:``-marked value). Idempotent —
        deleting a missing key is not an error on S3."""
        if not self.is_configured():
            raise RuntimeError("R2 storage is not configured")
        key = key_of(key_or_value)

        def _do() -> None:
            client = self._get_client()
            client.delete_object(Bucket=settings.s3_bucket, Key=key)

        await asyncio.to_thread(_do)
        logger.info("Deleted object from R2: %s", key)

    async def download_to_file(self, key_or_value: str, dest_path: str) -> bool:
        """Stream an object straight to a file on disk (constant memory via
        boto3's managed transfer). Returns True on success, False if the
        object is missing / unreachable. Used by the Drive-export runner to
        stage one file at a time before uploading it to Google Drive."""
        if not self.is_configured():
            return False
        key = key_of(key_or_value)

        def _do() -> bool:
            client = self._get_client()
            try:
                client.download_file(settings.s3_bucket, key, dest_path)
                return True
            except Exception:
                logger.exception("R2 download_to_file failed for key %s", key)
                return False

        return await asyncio.to_thread(_do)

    async def get_object_bytes(self, key_or_value: str) -> bytes | None:
        """Download an object's full content as bytes, or None if missing /
        unreachable. Used by the append-only path to read the current
        cumulative CSV before appending new rows and re-uploading it."""
        if not self.is_configured():
            return None
        key = key_of(key_or_value)

        def _do() -> bytes | None:
            client = self._get_client()
            try:
                resp = client.get_object(Bucket=settings.s3_bucket, Key=key)
                return resp["Body"].read()
            except Exception:
                return None

        return await asyncio.to_thread(_do)

    async def iter_object_chunks(self, key_or_value: str, chunk_size: int = 1024 * 1024):
        """Yield an object's bytes in chunks of up to ``chunk_size``, holding
        one chunk in memory at a time. Raises FileNotFoundError when the
        object is missing or storage is not configured."""
        if not self.is_configured():
            raise FileNotFoundError("object storage is not configured")
        key = key_of(key_or_value)

        def _open():
            try:
                return self._get_client().get_object(Bucket=settings.s3_bucket, Key=key)["Body"]
            except Exception as e:  # noqa: BLE001
                raise FileNotFoundError(f"object missing from storage ({type(e).__name__})") from e

        body = await asyncio.to_thread(_open)
        try:
            while True:
                chunk = await asyncio.to_thread(body.read, chunk_size)
                if not chunk:
                    return
                yield chunk
        finally:
            try:
                await asyncio.to_thread(body.close)
            except Exception:  # noqa: BLE001
                pass

    async def object_size(self, key_or_value: str) -> int | None:
        """Return the object's size in bytes via HEAD, or None if it's
        missing / unreachable (callers treat None as 'unknown size')."""
        if not self.is_configured():
            return None
        key = key_of(key_or_value)

        def _do() -> int | None:
            client = self._get_client()
            try:
                head = client.head_object(Bucket=settings.s3_bucket, Key=key)
                return int(head.get("ContentLength", 0))
            except Exception:
                return None

        return await asyncio.to_thread(_do)


# Module-level singleton, mirroring `odata_client`.
storage_client = StorageClient()


# ── per-dataset storage routing ─────────────────────────────────────────
# A dataset's file destination is resolved from its ``scraper_config`` (an
# admin choice made at approval / in the panel) falling back to the global
# ``STORAGE_BACKEND`` default. These two helpers are the single source of
# truth for that decision, shared by the worker path (scraper/govmap) AND
# the CKAN poll path (snapshot_service / poll_job) so every backend routes
# identically. Kept here, rather than in app.api.worker, to avoid an import
# cycle (poll_job / snapshot_service must not import the worker API module).

def dataset_storage_target(ds) -> str:
    """Resolve a dataset's FILE-snapshot destination:
    ``'odata'`` | ``'r2'`` | ``'local'`` | ``'neon'``.

    A per-dataset choice (``scraper_config.storage_backend``) overrides the
    global ``STORAGE_BACKEND`` default. ``'local'`` is the legacy
    ``upload_mode='local_only'`` (worker keeps files, no upload). ``'neon'``
    means NEON-only: tabular rows are streamed to the append DB and NO file
    snapshot is written (see ``dataset_stores_files``).
    """
    sc = getattr(ds, "scraper_config", None) or {}
    if sc.get("upload_mode") == "local_only":
        return "local"
    return sc.get("storage_backend") or settings.storage_backend


def dataset_uses_r2(ds) -> bool:
    """True if THIS dataset's files should be written to R2 (and R2 is usable).
    Routes each dataset independently of the global default; requires the R2
    credentials to actually be present (else falls back to the ODATA path
    rather than erroring)."""
    return dataset_storage_target(ds) == "r2" and storage_client.is_configured()


def is_parquet_only(scraper_config: dict | None) -> bool:
    """True for a dataset whose rows are stored ONLY as a Parquet file on R2.

    ``scraper_config.parquet_only`` is stamped by the source's manifest pattern
    (jerusalem_gis: the layers too large for the append DB). It is a promise
    that no row of the dataset is ever written to SQL, and it wins over every
    way a dataset can opt in to a row table: ``archive_neon``, the ``neon``
    storage plans, a seed from the archived files, the idx mirror and the
    parcel links."""
    v = (scraper_config or {}).get("parquet_only")
    return v is True or str(v).strip().lower() == "true"


def dataset_archives_neon(ds) -> bool:
    """True if THIS dataset should stream its tabular rows to the NEON append
    DB — either as the sole archive (``storage_backend='neon'``) or alongside a
    file snapshot (the ``r2+neon`` / ``odata+neon`` combos set
    ``scraper_config.archive_neon``). Independent of ``storage_mode``: an admin
    can opt a full-snapshot dataset into a queryable NEON mirror."""
    sc = getattr(ds, "scraper_config", None) or {}
    if is_parquet_only(sc):
        return False
    return sc.get("storage_backend") == "neon" or bool(sc.get("archive_neon"))


def dataset_stores_files(ds) -> bool:
    """True if THIS dataset writes a file snapshot at all. False only for the
    NEON-only plan (``storage_backend='neon'``), where the archive is the
    queryable row table and there is no per-version CSV/ZIP object."""
    return dataset_storage_target(ds) != "neon"
