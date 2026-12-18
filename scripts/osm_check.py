"""End-to-end check of the OSM layers on a scratch PostGIS (CI, or any Linux box).

1. Extract Geofabrik's Israel file into per-theme CSVs (scripts/osm_extract.py).
2. Load them with the production loader (osm_layers.load_dir).
3. Copy two OVER layers from the public API (CBS statistical areas, welfare
   frames) so recipes can mix OSM with them.
4. Compile analysis recipes with the production compiler (analysis_engine) and
   run them under the API's 12 s statement timeout; time a few proximity
   queries the engine has no step for yet.

Prints a JSON report as the last line and, under GitHub Actions, a Markdown
summary. Never touches over.org.il's database: only its public read API.

    python scripts/osm_check.py --dsn postgresql://postgres:postgres@localhost/osm --out /tmp/osm
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import subprocess
import sys
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from app.services import analysis_engine as E  # noqa: E402
from app.services import osm_layers  # noqa: E402

EXT = '"extensions"'
OVER = "https://www.over.org.il/api/tables"
STAT = "govmap_23_d882fbdb_493df16d"
WELFARE = "append_welfare_frames_7820e576"
OVER_LAYERS = {
    STAT: {"cols": ["stat11", "shem_yishuv", "pop_total"], "page": 1000},
    WELFARE: {"cols": ["Misgeret_Id", "Name", "Type_Descr", "City_Name"], "page": 5000},
}
TIMEOUT_MS = 12000

RECIPES = {
    "pharmacies_per_stat_area": [
        {"op": "source", "from": "osm_health"},
        {"op": "filter", "where": [["tag_value", "=", "pharmacy"]]},
        {"op": "join_within", "from": STAT, "fields": ["shem_yishuv", "stat11", "pop_total"],
         "inside_only": True},
        {"op": "group", "by": ["shem_yishuv", "stat11"],
         "agg": [{"fn": "count", "as": "pharmacies"}, {"fn": "max", "field": "pop_total", "as": "pop"}]},
        {"op": "filter", "where": [["pop", ">=", 1000]]},
        {"op": "ratio", "num": "pharmacies", "den": "pop", "per": 10000, "as": "per_10k"},
        {"op": "sort", "by": "per_10k", "dir": "desc"},
        {"op": "limit", "n": 20},
    ],
    "pharmacies_per_settlement": [
        {"op": "source", "from": "osm_health"},
        {"op": "filter", "where": [["tag_value", "=", "pharmacy"]]},
        {"op": "join_within", "from": STAT, "fields": ["shem_yishuv"], "inside_only": True},
        {"op": "group", "by": ["shem_yishuv"], "agg": [{"fn": "count", "as": "pharmacies"}]},
        {"op": "sort", "by": "pharmacies"},
        {"op": "limit", "n": 20},
    ],
    "shops_by_type_per_settlement": [
        {"op": "source", "from": "osm_shops"},
        {"op": "join_within", "from": STAT, "fields": ["shem_yishuv"], "inside_only": True},
        {"op": "group", "by": ["shem_yishuv", "kind_he"], "agg": [{"fn": "count", "as": "n"}]},
        {"op": "sort", "by": "n"},
        {"op": "limit", "n": 30},
    ],
    "welfare_frames_inside_osm_parks": [
        {"op": "source", "from": WELFARE},
        {"op": "join_within", "from": "osm_leisure", "fields": ["name", "kind_he"],
         "prefix": "park_", "inside_only": True},
        {"op": "group", "by": ["park_kind_he"], "agg": [{"fn": "count", "as": "frames"}]},
        {"op": "sort", "by": "frames"},
    ],
    "schools_and_kindergartens_jerusalem": [
        {"op": "source", "from": "osm_education"},
        {"op": "within", "bbox": [35.15, 31.72, 35.26, 31.84]},
        {"op": "group", "by": ["kind_he"], "agg": [{"fn": "count", "as": "n"}]},
        {"op": "sort", "by": "n"},
    ],
    "buildings_per_stat_area_tel_aviv": [
        {"op": "source", "from": "osm_buildings"},
        {"op": "within", "bbox": [34.74, 32.03, 34.85, 32.13]},
        {"op": "join_within", "from": STAT, "fields": ["stat11", "shem_yishuv"], "inside_only": True},
        {"op": "group", "by": ["shem_yishuv", "stat11"],
         "agg": [{"fn": "count", "as": "buildings"}, {"fn": "avg", "field": "levels", "as": "avg_levels"}]},
        {"op": "sort", "by": "buildings"},
        {"op": "limit", "n": 20},
    ],
    # near (the proximity step): the targets omap asked for.
    "near_welfare_pharmacies_count_500m": [
        {"op": "source", "from": WELFARE},
        {"op": "near", "from": "osm_health", "within": 500, "where": [["tag_value", "=", "pharmacy"]]},
        {"op": "sort", "by": "near_n"}, {"op": "limit", "n": 20},
    ],
    "near_welfare_pharmacy_nearest": [
        {"op": "source", "from": WELFARE},
        {"op": "near", "from": "osm_health", "within": 50000, "mode": "nearest", "take": "name",
         "where": [["tag_value", "=", "pharmacy"]]},
        {"op": "sort", "by": "near_m"}, {"op": "limit", "n": 20},
    ],
    "near_welfare_stops_count_500m": [
        {"op": "source", "from": WELFARE},
        {"op": "near", "from": "osm_transport_stops", "within": 500},
        {"op": "sort", "by": "near_n"}, {"op": "limit", "n": 20},
    ],
    "near_welfare_stop_nearest": [
        {"op": "source", "from": WELFARE},
        {"op": "near", "from": "osm_transport_stops", "within": 50000, "mode": "nearest", "take": "name"},
        {"op": "sort", "by": "near_m"}, {"op": "limit", "n": 20},
    ],
    "near_welfare_without_pharmacy_1km": [
        {"op": "source", "from": WELFARE},
        {"op": "near", "from": "osm_health", "within": 1000, "mode": "none",
         "where": [["tag_value", "=", "pharmacy"]]},
        {"op": "group", "by": ["City_Name"], "agg": [{"fn": "count", "as": "frames"}]},
        {"op": "sort", "by": "frames"}, {"op": "limit", "n": 20},
    ],
    "near_stat_areas_no_bus_stop_300m": [
        {"op": "source", "from": STAT},
        {"op": "near", "from": "osm_transport_stops", "within": 300, "mode": "none",
         "where": [["tag_value", "=", "bus_stop"]]},
        {"op": "group", "by": ["shem_yishuv"], "agg": [{"fn": "count", "as": "areas"}]},
        {"op": "sort", "by": "areas"}, {"op": "limit", "n": 20},
    ],
    "near_stops_with_another_stop_50m_self": [
        {"op": "source", "from": "osm_transport_stops"},
        {"op": "near", "from": "osm_transport_stops", "within": 50, "mode": "any"},
        {"op": "group", "by": ["tag_value"], "agg": [{"fn": "count", "as": "n"}]},
    ],
    "near_after_group_settlements_pharmacies_2km": [
        {"op": "source", "from": WELFARE},
        {"op": "group", "by": ["City_Name"], "agg": [{"fn": "count", "as": "frames"}]},
        {"op": "near", "from": "osm_health", "within": 2000, "where": [["tag_value", "=", "pharmacy"]]},
        {"op": "sort", "by": "frames"}, {"op": "limit", "n": 10},
    ],
    "buildings_per_stat_area_whole_country": [
        {"op": "source", "from": "osm_buildings"},
        {"op": "join_within", "from": STAT, "fields": ["stat11", "shem_yishuv"], "inside_only": True},
        {"op": "group", "by": ["shem_yishuv", "stat11"], "agg": [{"fn": "count", "as": "buildings"}]},
        {"op": "sort", "by": "buildings"},
        {"op": "limit", "n": 20},
    ],
}

# Questions the engine has no step for yet (proximity, anti-join), as the SQL a
# future step would compile to, to see what they cost.
def raw_queries(EXT: str) -> dict[str, str]:
  G = f"{EXT}.geography"
  return {
    "welfare_frames_with_pharmacy_within_500m": f"""
        SELECT count(*) FILTER (WHERE EXISTS (
                 SELECT 1 FROM public.osm_health p
                 WHERE p.tag_value = 'pharmacy'
                   AND {EXT}.ST_DWithin(p.geom::{G}, w.geom::{G}, 500))) AS with_pharmacy,
               count(*) AS frames
        FROM public."{WELFARE}" w WHERE w.geom IS NOT NULL""",
    "welfare_frames_nearest_pharmacy_m": f"""
        SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY d) AS median_m, max(d) AS max_m, count(*) AS n
        FROM (SELECT (SELECT {EXT}.ST_Distance(p.geom::{G}, w.geom::{G})
                      FROM public.osm_health p WHERE p.tag_value = 'pharmacy'
                      ORDER BY p.geom OPERATOR({EXT}.<->) w.geom LIMIT 1) AS d
              FROM public."{WELFARE}" w WHERE w.geom IS NOT NULL) s""",
    "stat_areas_without_bus_stop": f"""
        SELECT count(*) AS areas_without_stop FROM public."{STAT}" a
        WHERE NOT EXISTS (SELECT 1 FROM public.osm_transport_stops s
                          WHERE s.tag_value = 'bus_stop'
                            AND s.geom OPERATOR({EXT}.&&) a.geom
                            AND {EXT}.ST_Intersects(a.geom, s.geom))""",
  }


def fetch_json(url: str) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": "over-osm-check (CI)"})
    for attempt in range(4):
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception:  # noqa: BLE001
            if attempt == 3:
                raise
            time.sleep(10 * (attempt + 1))
    return {}


async def copy_over_layer(conn, table: str, spec: dict) -> int:
    cols = spec["cols"]
    await conn.execute(f'DROP TABLE IF EXISTS public."{table}"')
    await conn.execute(f'CREATE TABLE public."{table}" ('
                       + ", ".join(f'"{c}" text' for c in cols) + f", geom {EXT}.geometry)")
    n, offset = 0, 0
    while True:
        url = (f"{OVER}/{table}/features?limit={spec['page']}&offset={offset}"
               f"&columns={','.join(cols)}")
        fc = fetch_json(url)
        feats = fc.get("features") or []
        rows = [[(f.get("properties") or {}).get(c) for c in cols]
                + [json.dumps(f["geometry"]) if f.get("geometry") else None] for f in feats]
        if rows:
            ph = ", ".join(f"${i + 1}" for i in range(len(cols)))
            await conn.executemany(
                f'INSERT INTO public."{table}" VALUES ({ph}, '
                f"{EXT}.ST_SetSRID({EXT}.ST_GeomFromGeoJSON(${len(cols) + 1}), 4326))", rows)
        n += len(rows)
        offset += len(feats)
        if len(feats) < spec["page"] or not fc.get("exceededTransferLimit", True):
            break
        time.sleep(3)
    await conn.execute(f'CREATE INDEX ON public."{table}" USING gist (geom)')
    await conn.execute(f'ANALYZE public."{table}"')
    return n


async def tables_for(conn, ids: list[str]) -> dict[str, E.Table]:
    out = {}
    for tid in ids:
        rows = await conn.fetch(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = 'public' AND table_name = $1", tid)
        cols = {}
        for r in rows:
            if r["column_name"] == "geom":
                continue
            dt = r["data_type"]
            typ = "int" if dt in ("bigint", "integer") else (
                "numeric" if dt in ("double precision", "numeric") else "text")
            cols[r["column_name"]] = (E.kind_of(typ), osm_layers.COLUMN_HE.get(r["column_name"],
                                                                              r["column_name"]))
        theme = osm_layers.TABLES.get(tid)
        out[tid] = E.Table(id=tid, relation=f'public."{tid}"', columns=cols,
                           credit=osm_layers.CREDIT if theme else tid,
                           title=f"OpenStreetMap: {theme['title']}" if theme else tid)
    return out


async def timed(conn, sql: str, params=()) -> tuple[int | None, list, str | None]:
    t0 = time.monotonic()
    try:
        async with conn.transaction(readonly=True):
            await conn.execute(f"SET LOCAL statement_timeout = {TIMEOUT_MS}")
            recs = await conn.fetch(sql, *params)
        return int((time.monotonic() - t0) * 1000), recs, None
    except Exception as e:  # noqa: BLE001
        return int((time.monotonic() - t0) * 1000), [], f"{type(e).__name__}: {e}"[:300]


async def main_async(a) -> dict:
    import asyncpg  # noqa: PLC0415

    report: dict = {}
    if not a.skip_extract:
        t0 = time.monotonic()
        cmd = [sys.executable, os.path.join(ROOT, "scripts", "osm_extract.py"), "--out", a.out]
        if a.pbf:
            cmd += ["--pbf", a.pbf]
        p = subprocess.run(cmd, capture_output=True, text=True)
        print(p.stdout[-3000:], p.stderr[-3000:], flush=True)
        if p.returncode != 0:
            raise SystemExit("extract failed")
        report["extract"] = json.loads(p.stdout.strip().splitlines()[-1])
        report["extract"]["wall_s"] = round(time.monotonic() - t0, 1)
    report["csv_mb"] = {f: round(os.path.getsize(os.path.join(a.out, f)) / 1e6, 1)
                        for f in sorted(os.listdir(a.out)) if f.endswith(".csv")}

    conn = await asyncpg.connect(a.dsn)
    global EXT
    await conn.execute("CREATE SCHEMA IF NOT EXISTS extensions")
    await conn.execute("CREATE EXTENSION IF NOT EXISTS postgis SCHEMA extensions")
    # Where PostGIS really is (the postgis image pre-installs it in public),
    # read the way app/services/postgis_schema.py does in production.
    EXT = '"' + await conn.fetchval(
        "SELECT extnamespace::regnamespace::text FROM pg_extension WHERE extname = 'postgis'") + '"'
    report["postgis_schema"] = EXT
    loaded = await osm_layers.load_dir(conn, a.out, ext=EXT)
    report["load"] = loaded
    report["table_mb"] = {t: round(await conn.fetchval(
        "SELECT pg_total_relation_size($1)", f"public.{t}") / 1e6, 1) for t in loaded["tables"]}
    report["top_values"] = {}
    for t in ("osm_health", "osm_education", "osm_shelters", "osm_transport_stops", "osm_buildings"):
        rows = await conn.fetch(f"SELECT tag_value, count(*) n FROM public.{t} "
                                f"GROUP BY 1 ORDER BY 2 DESC LIMIT 8")
        report["top_values"][t] = {r["tag_value"]: r["n"] for r in rows}
    report["buildings_with_height_or_levels"] = await conn.fetchval(
        "SELECT count(*) FROM public.osm_buildings WHERE height_m IS NOT NULL OR levels IS NOT NULL")
    report["named_with_name_he"] = {t: dict(await conn.fetchrow(
        f"SELECT count(*) FILTER (WHERE name IS NOT NULL) named, "
        f"count(*) FILTER (WHERE name_he IS NOT NULL) he FROM public.{t}"))
        for t in ("osm_health", "osm_education", "osm_shops")}

    report["over_layers"] = {}
    for t, spec in OVER_LAYERS.items():
        report["over_layers"][t] = await copy_over_layer(conn, t, spec)

    report["recipes"] = {}
    for name, steps in RECIPES.items():
        recipe = {"steps": steps}
        tables = await tables_for(conn, E.table_ids(recipe))
        plan = E.compile_recipe(recipe, tables, EXT)
        await timed(conn, plan.sql, plan.params)  # warm the cache, as a second run would be
        ms, recs, err = await timed(conn, plan.sql, plan.params)
        ans = E.answer(plan, recs) if not err else {}
        plan_txt = None
        if err or name.startswith("near_"):
            rows = await conn.fetch("EXPLAIN " + plan.sql, *plan.params)
            plan_txt = "\n".join(r[0] for r in rows)[:6000]
        report["recipes"][name] = {"ms": ms, "error": err, "rows": len(recs), "plan": plan_txt,
                                   "credits": ans.get("credits"),
                                   "first": (ans.get("rows") or [])[:5]}
        print(name, ms, err or "", flush=True)
    report["raw_proximity"] = {}
    for name, sql in raw_queries(EXT).items():
        await timed(conn, sql)
        ms, recs, err = await timed(conn, sql)
        report["raw_proximity"][name] = {"ms": ms, "error": err,
                                         "result": [dict(r) for r in recs][:3]}
        print(name, ms, err or "", flush=True)
    await conn.close()
    return report


def markdown(r: dict) -> str:
    lines = ["## OSM layers check", ""]
    if "extract" in r:
        e = r["extract"]
        lines += [f"Source timestamp: `{e.get('timestamp')}`, PBF {e.get('bytes', 0) / 1e6:.0f} MB, "
                  f"extract {e.get('seconds')} s.", ""]
    lines += ["| table | rows | load s | MB |", "|---|---:|---:|---:|"]
    for t, n in r["load"]["tables"].items():
        lines.append(f"| {t} | {n:,} | {r['load']['seconds'][t]} | {r['table_mb'].get(t)} |")
    lines += ["", "| recipe | ms | rows | error |", "|---|---:|---:|---|"]
    for k, v in r["recipes"].items():
        lines.append(f"| {k} | {v['ms']} | {v['rows']} | {v['error'] or ''} |")
    for k, v in r["raw_proximity"].items():
        lines.append(f"| raw: {k} | {v['ms']} | {v['result']} | {v['error'] or ''} |")
    return "\n".join(lines) + "\n"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dsn", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--skip-extract", action="store_true")
    ap.add_argument("--pbf", help="an already downloaded extract (the CI cache)")
    a = ap.parse_args()
    r = asyncio.run(main_async(a))
    md = markdown(r)
    print(md)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as f:
            f.write(md)
    with open(os.path.join(a.out, "report.json"), "w", encoding="utf-8") as f:
        json.dump(r, f, ensure_ascii=False, indent=1, default=str)
    print(json.dumps(r, ensure_ascii=False, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
