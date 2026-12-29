"""Keep the police figures of this process at the newest edition in OVER.

The yearly files are ordinary tracked datasets (``crime_records_data``, one per
year), so a year OVER starts to track joins by itself, and one the source drops
stays: OVER's table is what is read.

``refresh()``: which datasets and versions are there -> a signature. The build
of a signature is made once and kept in R2 (``derived/crime-police/``), so a
restart downloads 40 MB instead of reading 2.3 million rows again. Without R2
it is built on every start. A failure keeps what is loaded.

At boot the stored build is loaded at once (``boot_stored``): it is one small
query and a download, and until it is in memory /api/crime answers 503. The
rest (a build when none is stored, the map layers) waits for its turn among the
boot warm-ups (``boot``). Checked again when a request finds the last check
older than ``CHECK_S``.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import shutil
import sys
import tarfile
import time

from app.services.crime import police, police_build, police_geo

logger = logging.getLogger(__name__)

CKAN_NAME = "crime_records_data"
BUILD_VERSION = 1          # raise it when the build's output changes shape
CHECK_S = 6 * 3600
RETRY_S = 15 * 60
MIN_ROWS = 50_000          # the 2020 dataset holds a 200-row sample, not the year
_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
R2_PREFIX = "derived/crime-police"
_state: dict = {"next": 0.0, "task": None, "signature": None, "layers": None}
_lock = asyncio.Lock()     # one load at a time: they share the edition's directory


def signature(editions: list[dict]) -> str:
    key = sorted((e["dataset_id"], e["version_id"]) for e in editions)
    return hashlib.sha256(json.dumps([BUILD_VERSION, key]).encode()).hexdigest()[:16]


async def editions() -> list[dict]:
    """The tracked yearly files and their newest versions."""
    from sqlalchemy import select

    from app.database import background_session
    from app.models.tracked_dataset import TrackedDataset
    from app.models.version_index import VersionIndex
    from app.services import append_store

    out = []
    async with background_session() as db:
        datasets = (await db.execute(select(TrackedDataset).where(
            TrackedDataset.ckan_name == CKAN_NAME))).scalars().all()
        for ds in datasets:
            v = (await db.execute(
                select(VersionIndex).where(VersionIndex.tracked_dataset_id == ds.id)
                .order_by(VersionIndex.version_number.desc()).limit(1))).scalar_one_or_none()
            if v is None:
                continue
            for t in append_store.tables_from_mappings(ds, v.resource_mappings):
                out.append({"dataset_id": str(ds.id), "version_id": str(v.id), "table": t["table"],
                            "edition": (v.metadata_modified or "")[:10] or None,
                            "detected": v.detected_at.isoformat() if v.detected_at else ""})
    return out


def pick_years(found: list[dict]) -> dict[int, dict]:
    """One table per year: whole files only, the newest when two datasets hold
    the same year."""
    years: dict[int, dict] = {}
    for e in sorted(found, key=lambda e: e["detected"]):
        if e.get("year") and e.get("whole"):
            years[int(e["year"])] = e
    return years


async def _export(found: list[dict], work: str) -> dict[int, dict]:
    """The rows in force of each year's table -> one CSV per year."""
    from app.services import append_store

    qi = append_store._qi
    wait = append_store.RO_BACKGROUND_ACQUIRE_S
    for e in found:
        async with append_store.readonly_txn("60s", acquire_timeout=wait) as conn:
            # The same package also holds the list of offences: a table without the
            # yearly file's columns is not a year. No table at all has no columns.
            have = {r["attname"] for r in await conn.fetch(
                "SELECT attname FROM pg_attribute WHERE attrelid = to_regclass($1) "
                "AND attnum > 0 AND NOT attisdropped", f"public.{qi(e['table'])}")}
            if not {*police_build.COLUMNS, "last_seen"} <= have:
                continue
            src = f"FROM public.{qi(e['table'])} WHERE last_seen IS NULL"
            year = await conn.fetchval(f'SELECT "Year" {src} LIMIT 1')
            e["year"] = police_geo.population(year)
            e["whole"] = MIN_ROWS <= await conn.fetchval(
                f"SELECT count(*) FROM (SELECT 1 {src} LIMIT {MIN_ROWS}) s")
    years = pick_years(found)
    if not years:
        raise RuntimeError("no yearly police file in the archive")
    spec = {}
    for year, e in years.items():
        path = os.path.join(work, f"{year}.csv")
        async with append_store.readonly_txn("170s", acquire_timeout=wait) as conn:
            await conn.copy_from_query(
                f"SELECT {', '.join(qi(c) for c in police_build.COLUMNS)} "
                f"FROM public.{qi(e['table'])} WHERE last_seen IS NULL",
                output=path, format="csv", header=True)
        spec[year] = {"path": path, "source_id": f"over:{e['dataset_id']}",
                      "dataset_id": e["dataset_id"], "edition": e["edition"]}
    return spec


async def _shapes(out: str) -> dict:
    from app.services import append_store, postgis_schema

    pg, got = postgis_schema.qschema(), []
    for sql in (police_geo.stat_area_sql(pg), police_geo.settlement_sql(pg), police_geo.station_sql(pg)):
        async with append_store.readonly_txn(
                "170s", acquire_timeout=append_store.RO_BACKGROUND_ACQUIRE_S) as conn:
            got.append([dict(r) for r in await conn.fetch(sql)])
    return await asyncio.to_thread(police_geo.write, out, *got)


async def _build(found: list[dict], sig: str, out: str) -> None:
    work = out + ".work"
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work)
    try:
        spec = await _export(found, work)
        spec_path = os.path.join(work, "spec.json")
        with open(spec_path, "w", encoding="utf-8") as fh:
            json.dump(spec, fh)
        built = os.path.join(work, "built")
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "app.services.crime.police_build", spec_path, built, cwd=_ROOT,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
        text, _ = await asyncio.wait_for(proc.communicate(), timeout=1800)
        if proc.returncode != 0:
            raise RuntimeError(f"build exited {proc.returncode}: {text.decode('utf-8', 'replace')[-1500:]}")
        shapes = await _shapes(built)
        path = os.path.join(built, "manifest.json")
        with open(path, encoding="utf-8") as fh:
            manifest = json.load(fh)
        manifest.update(signature=sig, shapes=shapes)
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(manifest, fh, ensure_ascii=False, indent=1)
        shutil.rmtree(out, ignore_errors=True)
        os.replace(built, out)
    finally:
        shutil.rmtree(work, ignore_errors=True)


def _pack(directory: str, path: str) -> None:
    with tarfile.open(path, "w") as tar:   # parquet is compressed already
        for name in sorted(os.listdir(directory)):
            tar.add(os.path.join(directory, name), arcname=name)


def _unpack(path: str, directory: str) -> None:
    shutil.rmtree(directory, ignore_errors=True)
    os.makedirs(directory)
    with tarfile.open(path) as tar:
        tar.extractall(directory, filter="data")


async def _from_r2(sig: str, out: str) -> bool:
    from app.services.storage_client import storage_client

    if not storage_client.is_configured():
        return False
    tar = out + ".tar"
    try:
        if not await storage_client.download_to_file(f"{R2_PREFIX}/{sig}.tar", tar):
            return False
        await asyncio.to_thread(_unpack, tar, out)
        return os.path.exists(os.path.join(out, "manifest.json"))
    except Exception:  # noqa: BLE001: then it is built
        logger.warning("crime police: stored build unusable", exc_info=True)
        return False
    finally:
        if os.path.exists(tar):
            os.remove(tar)


async def _to_r2(sig: str, out: str) -> None:
    from app.services.storage_client import storage_client

    if not storage_client.is_configured():
        return
    tar = out + ".tar"
    try:
        await asyncio.to_thread(_pack, out, tar)
        await storage_client.upload_object(f"{R2_PREFIX}/{sig}.tar", file_path=tar,
                                           content_type="application/x-tar")
    except Exception:  # noqa: BLE001: the next start builds again
        logger.warning("crime police: build not stored", exc_info=True)
    finally:
        if os.path.exists(tar):
            os.remove(tar)


async def refresh(*, stored_only: bool = False) -> str:
    """Bring this process to the newest edition. Returns what it did.

    ``stored_only``: only what is on disk or in R2, and no writing to the
    database; ``"not_stored"`` when that would take a build."""
    async with _lock:
        return await _refresh(stored_only)


async def _refresh(stored_only: bool) -> str:
    from app.services import append_store

    if not append_store.is_configured():
        # A laptop: a build put in CRIME_POLICE_DIR by hand.
        if os.path.exists(os.path.join(police.data_dir(), "manifest.json")):
            await asyncio.to_thread(police.load)
            return "local files"
        return "no_database"
    found = await editions()
    if not found:
        return "no_datasets"
    sig = signature(found)
    if _state["signature"] == sig and police.is_ready():
        if not stored_only:
            await _layers(sig)
        return "current"
    # A directory per edition: requests may still be reading the previous one.
    out = os.path.join(police.data_dir(), sig)
    did = "local"
    if not os.path.exists(os.path.join(out, "manifest.json")):
        did = "stored"
        os.makedirs(police.data_dir(), exist_ok=True)
        if not await _from_r2(sig, out):
            if stored_only:
                return "not_stored"
            did = "built"
            t0 = time.monotonic()
            await _build(found, sig, out)
            logger.info("crime police: built %s in %.0fs", sig, time.monotonic() - t0)
            await _to_r2(sig, out)
    before = _state["signature"]
    await asyncio.to_thread(police.load, out)
    _state["signature"] = sig
    for name in os.listdir(police.data_dir()):   # keep this one and the one before
        if name not in (sig, before):
            shutil.rmtree(os.path.join(police.data_dir(), name), ignore_errors=True)
    if not stored_only:
        await _layers(sig)
    return did


async def _layers(sig: str) -> None:
    """The map layers of this edition, once per process."""
    if _state["layers"] == sig:
        return
    from app.services.crime import police_layers
    await police_layers.ensure(sig)
    _state["layers"] = sig


async def refresh_safely() -> None:
    """Never raises; a failure is tried again after ``RETRY_S``."""
    _state["next"] = time.monotonic() + CHECK_S
    try:
        logger.info("crime police: %s", await refresh())
    except Exception:  # noqa: BLE001
        _state["next"] = time.monotonic() + RETRY_S
        logger.warning("crime police: refresh failed", exc_info=True)


def check_soon() -> None:
    """From a request: start a check in the background when one is due."""
    if time.monotonic() < _state["next"]:
        return
    task = _state["task"]
    if task is not None and not task.done():
        return
    loop = _state.get("loop")
    if loop is None or not loop.is_running():
        return
    _state["next"] = time.monotonic() + RETRY_S
    loop.call_soon_threadsafe(_start)


def _start() -> None:
    _state["task"] = asyncio.create_task(refresh_safely())


async def boot_stored() -> None:
    """The stored build, right when the app starts. Never raises: ``boot``
    comes later and does whatever is missing."""
    t0 = time.monotonic()
    try:
        did = await refresh(stored_only=True)
        logger.info("crime police at start: %s in %.1fs", did, time.monotonic() - t0)
    except Exception:  # noqa: BLE001
        logger.warning("crime police: not loaded at start", exc_info=True)


async def boot() -> None:
    """The full check, awaited in the boot warm-ups (crime_index.warm)."""
    _state["loop"] = asyncio.get_running_loop()
    await refresh_safely()
