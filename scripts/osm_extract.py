"""Download Geofabrik's Israel extract and split it into one CSV per OSM theme.

Run by app/services/osm_layers.run_weekly in a child process (its own memory),
and by the OSM check workflow in CI. Prints progress lines, then ONE JSON line
last: {"tables": {table: rows}, "timestamp": ..., "seconds": ..., "bytes": ...}.

    python scripts/osm_extract.py --out /tmp/over_osm [--url URL | --pbf FILE] [--keep-pbf]

Needs pyosmium (``osmium`` in requirements.txt). Linux only in practice: the
Windows machines that run the GOVSCRAPER workers block its DLLs.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.services import osm_layers  # noqa: E402


def download(url: str, dest: str, tries: int = 4) -> int:
    """download_once, retried with a growing pause (a network blip, a busy mirror)."""
    for attempt in range(1, tries + 1):
        try:
            return download_once(url, dest)
        except OSError as e:
            if attempt == tries:
                raise
            print(f"download failed ({e}); retry {attempt} in {30 * attempt}s", flush=True)
            time.sleep(30 * attempt)
    return 0


def download_once(url: str, dest: str) -> int:
    req = urllib.request.Request(url, headers={"User-Agent": "over.org.il OSM loader (weekly)"})
    size = 0
    t0 = time.monotonic()
    with urllib.request.urlopen(req, timeout=120) as r, open(dest + ".part", "wb") as f:
        while True:
            chunk = r.read(1 << 20)
            if not chunk:
                break
            f.write(chunk)
            size += len(chunk)
    os.replace(dest + ".part", dest)
    print(f"downloaded {size / 1e6:.1f} MB in {time.monotonic() - t0:.0f}s", flush=True)
    return size


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--url", default=osm_layers.PBF_URL)
    ap.add_argument("--pbf", help="use this file instead of downloading")
    ap.add_argument("--keep-pbf", action="store_true")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    pbf = a.pbf or os.path.join(a.out, "source.osm.pbf")
    size = os.path.getsize(pbf) if a.pbf else download(a.url, pbf)
    res = osm_layers.extract(pbf, a.out)
    if not a.pbf and not a.keep_pbf:
        os.remove(pbf)
    res["bytes"] = size
    try:
        import resource  # noqa: PLC0415: Linux/macOS only
        res["max_rss_mb"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024)
    except ImportError:
        pass
    for t, n in res["tables"].items():
        print(f"{t}: {n} rows", flush=True)
    print(json.dumps(res), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
