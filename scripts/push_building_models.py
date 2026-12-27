"""Upload building models and their permit plans to OVER (/projects/models).

    python scripts/push_building_models.py MANIFEST.json [--dry-run] [--only ID,ID] [--parallel 3]

The key (scope ``models``) is read from OVER_MODELS_KEY; OVER_URL changes the
server. MANIFEST.json, with paths relative to its own folder:

    {"city": "haifa", "models": [{
        "model": {"id": "hfa-...", "name": ..., "tik": ..., "at": [lng, lat], "zero": ..., "f": [...], "url": ...},
        "plans": [{"path": "plans/hfa-1/a.pdf", "source_url": "https://...", "doc_no": "12",
                   "source_id": ..., "name": ..., "doc_date": "31/10/2019", "pages": 4,
                   "used_pages": [2], "role": "תוכנית קומה, חתך", "tik": <the model's when left out>}],
        "missing_plan": "<why, only for a Jerusalem model with no file>",
        "catalog": {"use": ["education"], "permit": "issued"}}],
     "files": [{"tik": ..., "name": ..., "source_url": "https://...", "place": ..., "at": [lng, lat],
                "gush": ..., "helka": ..., "plans": [as above]}]}

``catalog`` is what is known of the model's categories: basis, system, use, permit, period,
storeys, with the values of app/services/building_model_catalog.FACETS. All of it may be left
out: the server derives what is not stated, by the same rules as this script's dry run, which
prints how many models have each category unknown.

``files`` are building files with no model yet: their plans are kept and open to all.

Safe to stop and run again: a file the server already holds is not sent twice,
and a model is written only after all its files were verified there. A failure
stops that model only; the run ends with code 1 and names what failed.
"""
import argparse
import hashlib
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from app.services import building_model_catalog as catalog  # noqa: E402
from app.services import building_models as B  # noqa: E402

FILE = ("tik", "name", "place", "at", "gush", "helka", "source_url")
FIELDS = ("doc_no", "source_id", "source_url", "name", "doc_date", "pages")


def digest(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(4 * 1024 * 1024):
            h.update(chunk)
    return h.hexdigest()


class Refused(Exception):
    pass


class Client:
    def __init__(self, base: str, key: str, transport=None, put_transport=None, wait=time.sleep):
        self.api = httpx.Client(base_url=base + "/api/building-models", timeout=300, transport=transport,
                                headers={"X-API-Key": key, "User-Agent": "over-building-models/1"})
        self.put = httpx.Client(timeout=httpx.Timeout(60, write=600, read=600), transport=put_transport)
        self.wait = wait

    def call(self, method: str, path: str, **kw) -> dict:
        """Tries again after a busy or unreachable server; a refusal is final."""
        for turn in range(5):
            try:
                r = self.api.request(method, path, **kw)
            except httpx.TransportError as e:
                why = type(e).__name__
            else:
                if r.status_code < 300:
                    return r.json()
                why = f"{r.status_code} {r.text[:300]}"
                if r.status_code not in (429, 502, 503, 504):
                    raise Refused(why)
            if turn < 4:
                self.wait(15 * (turn + 1))
        raise Refused(why)

    def plan(self, city: str, tik: str, root: Path, p: dict) -> str:
        path = root / p["path"]
        body = {"city": city, "tik": p.get("tik") or tik, "ext": path.suffix.lstrip(".").lower(),
                "size": path.stat().st_size, "sha256": digest(path), **{k: p.get(k) for k in FIELDS}}
        for turn in range(3):
            row = self.call("POST", "/plans", json=body)
            if row["ready"]:
                return row["id"]
            try:
                with path.open("rb") as f:
                    r = self.put.put(row["upload"]["url"], content=f, headers=row["upload"]["headers"])
                if r.status_code < 300:
                    self.call("POST", f"/plans/{row['id']}/complete")
                    return row["id"]
                why = f"storage answered {r.status_code}"
            except httpx.TransportError as e:
                why = type(e).__name__
            if turn < 2:
                self.wait(10 * (turn + 1))
        raise Refused(f"{path.name}: {why}")

    def model(self, city: str, root: Path, item: dict) -> dict:
        m = item["model"]
        ids, links = {}, []
        for p in item.get("plans") or []:
            pid = self.plan(city, m["tik"], root, p)
            if pid in ids:          # the same file listed twice: one link, all its pages
                was = links[ids[pid]]
                was["pages"] = sorted({*(was["pages"] or []), *(p.get("used_pages") or [])}) or None
                continue
            ids[pid] = len(links)
            links.append({"plan_id": pid, "pages": p.get("used_pages") or None, "role": p.get("role")})
        return self.call("PUT", f"/{m['id']}", json={
            "city": city, "model": m, "plans": links, "missing_plan": item.get("missing_plan"),
            **({"catalog": item["catalog"]} if item.get("catalog") is not None else {})})


    def file(self, city: str, root: Path, item: dict) -> dict:
        for p in item["plans"]:
            self.plan(city, item["tik"], root, p)
        return self.call("POST", "/files", json={"city": city, **{k: item.get(k) for k in FILE}})


def label(item: dict) -> str:
    return str((item.get("model") or {}).get("id") or item.get("tik"))


def problems(city: str, root: Path, items: list[dict]) -> list[str]:
    """Everything that can be found wrong before anything is sent."""
    out, seen = [], set()
    for item in items:
        m, name = item.get("model") or {}, label(item)
        if "model" in item:
            try:
                B.check_model(city, m)
                if not B.source_url(city, m):
                    raise B.BadModel("url: the building file's https page is missing")
                catalog.check_stated(m, item.get("catalog") or {})
            except B.BadModel as e:
                out.append(f"{name}: {e}")
        elif not (city in B.CITIES and item.get("tik") and item.get("name") and B.https(item.get("source_url"))):
            out.append(f"{name}: a building file needs tik, name and source_url")
        if name in seen:
            out.append(f"{name}: twice in the manifest")
        seen.add(name)
        plans = item.get("plans") or []
        if not plans and not ("model" in item and B.may_miss_plan(city, m, item.get("missing_plan"))):
            out.append(f"{name}: no plan file")
        for p in plans:
            path = root / str(p.get("path"))
            ext = path.suffix.lstrip(".").lower()
            if not path.is_file():
                out.append(f"{name}: no file {p.get('path')}")
            elif ext not in B.FILE_TYPES:
                out.append(f"{name}: {path.name} is not {', '.join(B.FILE_TYPES)}")
            else:
                with path.open("rb") as f:
                    if B.FILE_TYPES[ext][1] not in f.read(1024):
                        out.append(f"{name}: {path.name} is not really a {ext} file")
            if not B.https(p.get("source_url")):
                out.append(f"{name}: {p.get('path')} has no https source_url")
    return out


def main(argv=None) -> int:
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("manifest", type=Path)
    a.add_argument("--dry-run", action="store_true")
    a.add_argument("--only", default="")
    a.add_argument("--parallel", type=int, default=3)
    o = a.parse_args(argv)
    d = json.loads(o.manifest.read_text(encoding="utf-8"))
    city, root, items = d["city"], o.manifest.resolve().parent, [*d.get("models", []), *d.get("files", [])]
    if o.only:
        items = [i for i in items if label(i) in set(o.only.split(","))]
    bad = problems(city, root, items)
    for line in bad:
        print("BAD ", line)
    files = {root / p["path"] for i in items for p in i.get("plans") or []}
    print(f"{sum('model' in i for i in items)} models, {sum('model' not in i for i in items)} building files, {len(files)} files, "
          f"{sum(f.stat().st_size for f in files if f.is_file()) / 1e9:.2f} GB, {len(bad)} problems")
    if not bad:
        told = [{**catalog.derive(city, i["model"]), **(i.get("catalog") or {})} for i in items if "model" in i]
        lack = {k: sum(catalog.UNKNOWN in (t[k] or [catalog.UNKNOWN]) for t in told) for k in catalog.STATED}
        if any(lack.values()):
            print("category not known: " + ", ".join(f"{k} in {n}" for k, n in lack.items() if n))
    if bad or o.dry_run:
        return 1 if bad else 0
    key = os.environ.get("OVER_MODELS_KEY", "")
    if not key:
        print("OVER_MODELS_KEY is not set")
        return 1
    c = Client(os.environ.get("OVER_URL", "https://www.over.org.il").rstrip("/"), key)

    def one(item):
        try:
            c.model(city, root, item) if "model" in item else c.file(city, root, item)
            return None
        except (Refused, OSError) as e:
            return f"{label(item)}: {e}"

    failed = []
    with ThreadPoolExecutor(max(1, min(o.parallel, 6))) as pool:
        for n, why in enumerate(pool.map(one, items), 1):
            if why:
                failed.append(why)
                print("FAIL", why, flush=True)
            if n % 10 == 0 or n == len(items):
                print(f"{n}/{len(items)}", flush=True)
    print(f"done: {len(items) - len(failed)} up, {len(failed)} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
