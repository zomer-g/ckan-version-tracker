"""פשיעה לעם, stage 2: build data/crime/ from the police's FOI answers.

    python scripts/crime_series_import.py build --raw DIR [--out data/crime] [--months DIR]
    python scripts/crime_series_import.py places --raw DIR [--out data/crime]

``build`` downloads each source file once into --raw (kept as published; a file
already there is not fetched again), parses it, checks it against the published
grand totals, resolves the place names and writes:

* ``cases_settlement.parquet``: cases by place, offence group and year (2020: by
  the span each answer covers), 2010-2020
* ``burglary_home_settlement.parquet``: home burglaries by settlement, 2011-2019
* ``burglary_station.parquet``: burglaries by station and type, 2011-2019
* ``report.json``: files with their sha256, totals against the published ones,
  coverage, and every name left unresolved
* with --months, ``cases_settlement_month.parquet`` in that directory. It is not
  committed: the page shows sensitive groups per year at the finest.

Names are resolved with the same code and seeds the site loads into
over_settlement_code() / over_authority_code() (app/services/settlement_index.py),
then with ``place_aliases.json``, reviewed by hand, for spellings those miss.

``layers --out DIR`` writes the two summary layers (services/crime/series_layers.py).

``places`` writes population per settlement and year (the CBS files of statistical areas),
the socio-economic cluster (CBS 2021) and a point inside each place (GovMap's layers of that
index). It needs pyogrio and shapely, and checks every file against its recorded sha256.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import io
import json
import os
import re
import sys
import time
import urllib.request
import zipfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.services import settlement_index as si  # noqa: E402
from app.services.crime import series_import as imp  # noqa: E402
from app.services.crime.model import COLUMNS  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (compatible; crime-series-import)"}
RESOURCE_SHOW = "https://www.odata.org.il/api/3/action/resource_show?id={rid}"
FILES = (imp.CASES, imp.BURGLARY, imp.BURGLARY_STATION)

# The files behind places.json, as their publishers put them out: OVER's version that keeps
# each file, and the file's sha256. On 28.12.2026 the fourteen CBS files were byte for byte
# the ones on cbs.gov.il, which refuses programs, so they are taken from OVER's public copy.
CBS_FILE = ("https://www.cbs.gov.il/he/publications/DocLib/2022/קטלוג/"
            "1. יישובים וחלוקות גאוגרפיות/statisticalareas_demography{year}.gdb.zip")
OVER_FILE = "https://www.over.org.il/api/versions/{version}/download/{kind}"
# Statistical areas with residents per year; summed to the settlement.
POPULATION = {
    2011: ("2cdfa48d-68a0-4d7f-8148-4f14022fa16d",
           "57d63b567e0c187ee089167524c8e83cb870dd9ffd70a8fb65dbc2f3e114074c"),
    2012: ("f9f24017-cac5-419d-a385-e20586a06a48",
           "15b43a43ca854dce8e21dcbc611cd6d4029c74db9f8264b09b6bb8f07c48ae7d"),
    2013: ("3e2a25d4-aafb-4467-8f5a-94bb10001f88",
           "ed8501a4a590e69564e91b7bd6acafeac19f1114a6a080f025f9827bdd36fa53"),
    2014: ("79e2933f-c89c-494b-a236-da467726ced5",
           "05445e5cff3c09cf5b480d542316185e9275afdaf0751846ee51adc6c5bc3231"),
    2015: ("884fe2f7-10f0-42e0-839d-7a5b6d4c61ae",
           "133e841bb86f9e702225fd538bf87314d7437d5ae6f8020ebe24b8fcd936d529"),
    2016: ("d809df53-819a-4554-adf8-16cd2c22fe23",
           "5956ae5bd9c9a481558f47d4b6045b3d2d5817b77ff063b97ff6015ea4a9c547"),
    2017: ("816bbe34-f3e5-46ce-a49a-1609b1f52d3d",
           "bf4eeaabd31d199319179e3b28fff7e8830661c76ac3d76cd0813919d99e55b1"),
    2018: ("272618ae-fc70-4923-a5a3-9b2d3c8f2bd6",
           "1a691a7261061d05415cdc8414c13179dc90aab59274077ce4ba174cb792b753"),
    2019: ("585ceeef-c824-4200-8bcf-6f9674003e65",
           "c4bffd5917fd388c2d33539411cfb14d539ac9016dc8a536a07c4c37fce967f5"),
    2020: ("0523dcd9-f792-413a-b5dd-f47248b4ef4b",
           "ef0bb63fc504dd58d6bd088d4b79d93a8211997278d9a3fe3e3a8cf998b94b62"),
    2021: ("3be7df3c-5185-482a-bbff-0f3ef7006cc9",
           "238cee19c582e2e46ad725e44d479ac54fca55bba93bddd4a34f71ef11a7c165"),
    2022: ("89e19375-2069-4a34-8d27-1233130bd03a",
           "a6679b6bdd82f8c73eb4a500ddf09ed0a99b2a18cb3a15d9dfa1ae1cdab23174"),
    2023: ("f507fc90-7794-4269-80b8-1fe95b664ec9",
           "70c3567e1c61afb1fcee84861c2c302a726da61a34c0384e7c2ea604de953d91"),
    2024: ("ceb52574-ed13-4786-aae0-77d89a7360b4",
           "807f75ae2b17f0fb9808a003a5347e05a707329bd2e3b5c1c14c7c6784c0337d"),
}
# GovMap's (Atlas of Israel) layers of the CBS socio-economic index of 2021.
CLUSTER_SETTLEMENT = ("cc5ab561-531a-4063-a24e-d854d0abe1ef",
                      "96ea4254b332d1fb6d68a4aaded44da652767212cebf584c7f779703a33702ce")
CLUSTER_AUTHORITY = ("a2264240-f43f-4eef-8858-e61ba0dff25a",
                     "ee78c8a1ee10697ffa8b4e5e0af6c454f722bdbec2960cd647da436dd6fa00a1")


def _get(url: str, data: bytes | None = None, headers: dict | None = None) -> bytes:
    req = urllib.request.Request(url, data, {**UA, **(headers or {})})
    with urllib.request.urlopen(req, timeout=90) as r:
        return r.read()


def fetch(src: imp.Source, raw: str) -> str:
    """The file as published, from --raw or, once, from מידע לעם."""
    for name in os.listdir(raw):
        if name.startswith(src.rid):
            return os.path.join(raw, name)
    meta = json.loads(_get(RESOURCE_SHOW.format(rid=src.rid)))["result"]
    path = os.path.join(raw, f"{src.rid}.{(meta.get('format') or 'xlsx').lower().strip('.')}")
    body = _get(meta["url"])
    with open(path, "wb") as fh:
        fh.write(body)
    time.sleep(1)
    return path


def resolver():
    """name -> (settlement code, authority code), as the site's SQL functions answer."""
    recs, auth = si.load_seed(), si._load_json(si.AUTH_SEED_PATH)
    crosswalk = si._load_json(si.AUTH_MANUAL_PATH)
    pop = {r["code"]: r.get("population") or -1 for r in recs}

    def index(records, manual, order):
        rows = [(k, r["code"], s, kind, w) for r in records for k, s, kind, w in si.aliases_for(r)]
        rows = si.dedupe_aliases(rows + manual)
        best: dict[str, tuple] = {}
        for key, code, _s, _k, weight in rows + si.ktiv_swap_rows(rows):
            rank = (weight, order.get(code, 0))
            if key not in best or rank > best[key][0]:
                best[key] = (rank, code)
        return {k: v[1] for k, v in best.items()}

    s = index(recs, si.manual_alias_rows(recs) + si.manual_rows(crosswalk, recs, quiet=True), pop)
    a = index(auth, si.manual_rows(crosswalk, auth), {})
    return lambda name: (s.get(si.norm(name)), a.get(si.norm(name)))


def write_parquet(rows: list[dict], path: str) -> None:
    """DuckDB writes it: sorted, so the same input gives the same table."""
    import duckdb
    import tempfile
    rows = sorted(rows, key=lambda r: tuple(str(r[c]) for c in COLUMNS))
    kinds = {"count": "INTEGER", "masked": "BOOLEAN", "period_start": "DATE", "period_end": "DATE"}
    cols = ", ".join(f"'{c}': '{kinds.get(c, 'VARCHAR')}'" for c in COLUMNS)
    with tempfile.TemporaryDirectory() as tmp:
        src = os.path.join(tmp, "rows.jsonl").replace("\\", "/")
        with open(src, "w", encoding="utf-8") as fh:
            for r in rows:
                fh.write(json.dumps({c: r[c] for c in COLUMNS}, ensure_ascii=False) + "\n")
        con = duckdb.connect()
        con.execute(f"COPY (SELECT * FROM read_json('{src}', format='newline_delimited', "
                    f"columns={{{cols}}})) TO '{path.replace(chr(92), '/')}' "
                    "(FORMAT parquet, COMPRESSION zstd)")
        con.close()


def build(raw: str, out: str, months: str | None) -> dict:
    os.makedirs(raw, exist_ok=True)
    os.makedirs(out, exist_ok=True)
    kept: list[dict] = []
    files, by_year, overlap = [], {}, {}
    for src in imp.SOURCES:
        path = fetch(src, raw)
        got = imp.parse(imp.read_sheet(path, src.sheet), src)
        for key, want in src.expected.items():
            if got["totals"].get(key) != want:
                raise SystemExit(f"{src.title}: {key} is {got['totals'].get(key)}, published {want}")
        with open(path, "rb") as fh:
            sha = hashlib.sha256(fh.read()).hexdigest()
        files.append({"source_id": f"odata:{src.rid}", "title": src.title, "url": src.url,
                      "sha256": sha, "rows": len(got["rows"]),
                      "totals": {k: v for k, v in got["totals"].items() if k[0] != "_"},
                      "total_row": "_from_places" not in got["totals"]})
        if src.kind in ("years", "span") or src.span:
            for key, n in got["totals"].items():
                if len(key) == 4 and key < "2021":
                    by_year[key] = by_year.get(key, 0) + n
        for r in got["rows"]:                    # January-March 2021, against the police file
            if r["series"] == imp.MONTHLY and r["offence_group"] == "" \
                    and "2021-01" <= r["period_start"][:7] <= "2021-03" \
                    and not (src.span and r["period_start"] == "2021-03-01"):
                m = r["period_start"][:7]
                overlap[m] = overlap.get(m, 0) + r["count"]
        kept += [r for r in got["rows"] if imp.contributes(r, src)]
        print(f"{src.title}: {len(got['rows']):,} rows")

    names = {r["place_raw"] for r in kept}
    site = resolver()
    with open(os.path.join(out, "place_aliases.json"), encoding="utf-8") as fh:
        aliases = json.load(fh)
    main = lambda s: [r for r in kept if r["series"] == s]  # noqa: E731
    before = [dict(r) for r in main(imp.CASES)]
    imp.apply_places(before, {n: site(n) for n in names})
    imp.apply_places(kept, {n: site(aliases.get(n, n)) for n in names})
    cov = {"site_resolver_only": imp.coverage(before)}
    cov["site_resolver_only"].pop("unresolved")
    spans = {"2010-2013": ("2010", "2014"), "2014-2020": ("2014", "2021")}
    for label, (a, b) in spans.items():
        cov[label] = imp.coverage([r for r in main(imp.CASES) if a <= r["period_start"] < b])
    cov["all"] = imp.coverage(main(imp.CASES))
    cov[imp.BURGLARY] = imp.coverage(main(imp.BURGLARY))
    for s in FILES:
        write_parquet(main(s), os.path.join(out, f"{s}.parquet"))
    if months:
        os.makedirs(months, exist_ok=True)
        write_parquet(main(imp.MONTHLY), os.path.join(months, f"{imp.MONTHLY}.parquet"))
    report = {"files": files, "national": dict(sorted(by_year.items())),
              "overlap_2021_q1": {**overlap, "total": sum(overlap.values())},
              "rows": {s: len(main(s)) for s in (*FILES, imp.MONTHLY)}, "coverage": cov}
    with open(os.path.join(out, "report.json"), "w", encoding="utf-8", newline="\n") as fh:
        json.dump(report, fh, ensure_ascii=False, indent=1)
    return report


def _published(raw: str, name: str, version: str, sha: str, kind: str) -> str:
    """One source file of places.json, from --raw or, once, from OVER's public copy."""
    path = os.path.join(raw, name)
    if not os.path.exists(path):
        body = _get(OVER_FILE.format(version=version, kind=kind))
        if kind == "_zip_parts":         # OVER's bundle: the published file and a list of it
            with zipfile.ZipFile(io.BytesIO(body)) as z:
                body = z.read(next(n for n in z.namelist() if n.endswith(name)))
        with open(path, "wb") as fh:
            fh.write(body)
        time.sleep(1)
    with open(path, "rb") as fh:
        if hashlib.sha256(fh.read()).hexdigest() != sha:
            raise SystemExit(f"{name}: not the file this was written for")
    return path


def residents(path: str) -> dict[str, int]:
    """Settlement code -> residents, summed over the areas of one CBS file."""
    import pyogrio
    fields = pyogrio.read_info(path)["fields"]
    code = "SEMEL_YISHUV" if "SEMEL_YISHUV" in fields else "SEMEL_YESHUV"   # 2022 spells it so
    meta, _, _, data = pyogrio.raw.read(path, columns=[code, "Pop_Total"], read_geometry=False)
    cols = dict(zip(meta["fields"], data))
    out: dict[str, float] = {}
    for c, n in zip(cols[code], cols["Pop_Total"]):
        if n is not None and n == n and str(n).strip():
            key = str(int(float(c)))
            out[key] = out.get(key, 0) + float(n)
    return out


def places(raw: str, out: str) -> dict:
    """data/crime/places.json: population by year, cluster and a point inside, for every
    settlement and (without population, which is its settlements') every regional council
    by authority code."""
    from shapely.geometry import shape
    from shapely.validation import make_valid

    os.makedirs(raw, exist_ok=True)
    res: dict[str, dict] = {}
    for year, (version, sha) in POPULATION.items():
        name = os.path.basename(CBS_FILE.format(year=year))
        got = residents(_published(raw, name, version, sha, "_zip_parts"))
        unit = 1000 if year == 2011 else 1           # that file is in thousands of residents
        for code, n in got.items():
            if (n := round(unit * n)) > 0:
                res.setdefault(code, {"pop": {}})["pop"][str(year)] = n

    def features(name: str, src: tuple[str, str]) -> list[tuple[dict, object]]:
        with gzip.open(_published(raw, name, *src, "_geojson"), "rt", encoding="utf-8") as fh:
            return [(f["properties"], make_valid(shape(f["geometry"])))
                    for f in json.load(fh)["features"] if f["geometry"]]

    def inside(geom) -> list[float]:
        p = geom.representative_point()
        return [round(p.x, 5), round(p.y, 5)]

    def cluster(v) -> int | None:
        return int(float(v)) if v not in (None, "") else None

    size: dict[str, float] = {}
    for props, geom in features("cluster_settlement_2021.geojson.gz", CLUSTER_SETTLEMENT):
        code = str(int(float(props["setl_code"])))
        c = cluster(props["cluster_2021"])
        if c or code in res:
            place = res.setdefault(code, {"pop": {}})
            if c:
                place["cluster"] = c
            if geom.area > size.get(code, -1):       # a settlement in two shapes: the larger
                size[code], place["xy"] = geom.area, inside(geom)
    site, regional, unmatched = resolver(), {}, []
    for props, geom in features("cluster_authority_2021.geojson.gz", CLUSTER_AUTHORITY):
        if "אזורית" not in (props["municipal_type"] or ""):
            continue
        code = site(props["hebrew"].strip())[1]
        if code is None:
            unmatched.append(props["hebrew"])
        else:
            regional[str(code)] = {"cluster": cluster(props["cluster_2021"]), "xy": inside(geom)}
    if unmatched:
        print("regional councils without a code:", unmatched)
    data = {"settlements": dict(sorted(res.items(), key=lambda kv: int(kv[0]))),
            "councils": dict(sorted(regional.items()))}
    with open(os.path.join(out, "places.json"), "w", encoding="utf-8", newline="\n") as fh:
        json.dump(data, fh, ensure_ascii=False, separators=(",", ":"))
    print(len(res), "settlements,", len(regional), "councils")
    return data


def layers(out: str) -> None:
    """The two summary layers as CSV, one file per dataset. Needs stage 1's cube:
    a layer that stops at 2020 is not the one that was asked for."""
    import csv
    from app.services.crime import series, series_layers
    d = series.data()
    if not d["police"]:
        raise SystemExit("no police cube: set CRIME_POLICE_DIR to a folder with the built cubes")
    os.makedirs(out, exist_ok=True)
    for name, rows in (("crime_cases_by_settlement", series_layers.cases(d)),
                       ("crime_home_burglaries_by_settlement",
                        series_layers.burglaries(d, series_layers.burglary_counts()))):
        with open(os.path.join(out, f"{name}.csv"), "w", encoding="utf-8-sig", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)
        print(f"{name}: {len(rows):,} rows")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("step", choices=("build", "places", "layers"))
    p.add_argument("--raw")
    p.add_argument("--out", default=os.path.join("data", "crime"))
    p.add_argument("--months")
    a = p.parse_args()
    if a.step == "layers":
        layers(a.out)
    elif not a.raw:
        p.error(f"{a.step} needs --raw")
    elif a.step == "places":
        places(a.raw, a.out)
    else:
        rep = build(a.raw, a.out, a.months)
        print("national", rep["national"])


if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    main()
