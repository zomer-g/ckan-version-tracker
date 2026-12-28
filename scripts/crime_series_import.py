"""פשיעה לעם, stage 2: build data/crime/ from the police's FOI answers.

    python scripts/crime_series_import.py build --raw DIR [--out data/crime] [--months DIR]
    python scripts/crime_series_import.py places --answers DIR [--out data/crime]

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

``places`` writes population per settlement and year (CBS), the socio-economic cluster
(CBS 2021) and a point inside each place. The site's SQL console asks for a signed-in
account, so ``places-sql`` prints the five questions, and ``places`` reads their answers.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import time
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.services import settlement_index as si  # noqa: E402
from app.services.crime import series_import as imp  # noqa: E402
from app.services.crime.model import COLUMNS  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (compatible; crime-series-import)"}
RESOURCE_SHOW = "https://www.odata.org.il/api/3/action/resource_show?id={rid}"
FILES = (imp.CASES, imp.BURGLARY, imp.BURGLARY_STATION)

# CBS statistical areas with residents per year; summed to the settlement.
POPULATION = {
    2011: "ed3bc3c7_5887f830", 2012: "6cba4715_88249c89", 2013: "afa493b2_3ba2bda0",
    2014: "0075287f_411cd2bb", 2015: "ec613cd1_fe7b492e", 2016: "5646c32d_dd67fd2c",
    2017: "0d7d31e6_fa5dd35a", 2018: "ab7533b1_2c2115e7", 2019: "3a8a81fc_bff0351f",
    2020: "abfd6a9d_fb8efb78", 2021: "8f047026_e0f0e17e", 2022: "903aed88_72ab26e6",
    2023: "20b92e3a_257656ba", 2024: "a74ad779_a13c151c"}
CLUSTER_SETTLEMENT = "idx.govmap_226464_7d1a803e_369dbdec"
CLUSTER_AUTHORITY = "idx.govmap_239694_40218474_6d5c0d18"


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


def places_sql() -> dict[str, str]:
    """The three questions behind places.json. The site's SQL console asks for a signed-in
    account, so a person (or their connector) runs them and saves each answer as JSON."""
    code = {2022: "SEMEL_YESHUV"}            # that year's file spells the column differently
    unit = {2011: "1000 * "}                 # and this one is in thousands of residents
    point = ("json_build_array(round(ST_X(p)::numeric, 5), round(ST_Y(p)::numeric, 5))",
             "ST_Transform(ST_PointOnSurface(ST_MakeValid(geom)), 4326) AS p")
    years = " UNION ALL ".join(
        f"""SELECT {y} AS y, btrim("{code.get(y, 'SEMEL_YISHUV')}") AS c,
                   round({unit.get(y, '')}sum(nullif(btrim("Pop_Total"), '')::numeric)) AS n
            FROM public.append_cbs_pub_file_{t} WHERE last_seen IS NULL GROUP BY 2"""
        for y, t in POPULATION.items())
    return {
        "pop": f"SELECT y, json_object_agg(c, n)::text AS j FROM ({years}) t WHERE n > 0 GROUP BY y",
        "clusters": "SELECT json_object_agg(btrim(setl_code), cluster_2021)::text AS j "
                    f"FROM {CLUSTER_SETTLEMENT}",
        "councils": "SELECT json_object_agg(btrim(hebrew), cluster_2021)::text AS j "
                    f"FROM {CLUSTER_AUTHORITY} WHERE municipal_type LIKE '%אזורית%'",
        "points": f"SELECT json_object_agg(c, {point[0]})::text AS j FROM (SELECT DISTINCT ON "
                  f"(btrim(setl_code)) btrim(setl_code) AS c, {point[1]} FROM {CLUSTER_SETTLEMENT} "
                  "ORDER BY btrim(setl_code), ST_Area(geom) DESC) t",
        "council_points": f"SELECT json_object_agg(btrim(hebrew), {point[0]})::text AS j FROM "
                          f"(SELECT hebrew, {point[1]} FROM {CLUSTER_AUTHORITY} "
                          "WHERE municipal_type LIKE '%אזורית%') t"}


def places(answers: str, out: str) -> dict:
    """data/crime/places.json: population by year, cluster and a point inside, for every
    settlement and (without population, which is its settlements') every regional council
    by authority code. `answers` holds the saved answers: <question>*.json, several files
    when an answer was too long for one."""
    def read(name: str) -> list[dict]:
        rows: list[dict] = []
        for f in sorted(os.listdir(answers)):
            if re.fullmatch(name + r"(_\d+)?\.json", f):
                with open(os.path.join(answers, f), encoding="utf-8") as fh:
                    rows += json.load(fh)["rows"]
        if not rows:
            raise SystemExit(f"no {name}*.json in {answers}")
        return rows

    pop, clus, auth = read("pop"), read("clusters"), read("councils")
    points, auth_points = read("points"), read("council_points")
    if {int(r["y"]) for r in pop} != set(POPULATION):
        raise SystemExit("population: a year is missing")
    res: dict[str, dict] = {}
    for r in pop:
        for code, n in json.loads(r["j"]).items():
            res.setdefault(str(int(float(code))), {"pop": {}})["pop"][str(r["y"])] = int(n)
    for code, c in json.loads(clus[0]["j"]).items():
        if c:
            res.setdefault(str(int(float(code))), {"pop": {}})["cluster"] = int(float(c))
    for code, xy in json.loads(points[0]["j"]).items():
        if str(int(float(code))) in res:
            res[str(int(float(code)))]["xy"] = [float(v) for v in xy]
    for v in res.values():
        v["pop"] = dict(sorted(v["pop"].items()))
    site, regional, unmatched = resolver(), {}, []
    where = json.loads(auth_points[0]["j"])
    for name, c in json.loads(auth[0]["j"]).items():
        code = site(name)[1]
        if code is None:
            unmatched.append(name)
        else:
            regional[str(code)] = {"cluster": int(float(c)) if c else None,
                                   "xy": [float(v) for v in where[name]]}
    if unmatched:
        print("regional councils without a code:", unmatched)
    data = {"settlements": dict(sorted(res.items(), key=lambda kv: int(kv[0]))), "councils": regional}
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
    p.add_argument("step", choices=("build", "places", "places-sql", "layers"))
    p.add_argument("--answers", help="places: folder with the saved SQL answers")
    p.add_argument("--raw")
    p.add_argument("--out", default=os.path.join("data", "crime"))
    p.add_argument("--months")
    a = p.parse_args()
    if a.step == "places-sql":
        for name, sql in places_sql().items():
            print(f"-- {name}\n{sql}\n")
    elif a.step == "layers":
        layers(a.out)
    elif a.step == "places":
        if not a.answers:
            p.error("places needs --answers")
        places(a.answers, a.out)
    elif not a.raw:
        p.error("build needs --raw")
    else:
        rep = build(a.raw, a.out, a.months)
        print("national", rep["national"])


if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    main()
