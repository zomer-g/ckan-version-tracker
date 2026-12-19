"""parcelref_<id8>: the גוש/חלקה registers drawn on the parcels (services/parcelref).

Pinned here: the layer contract omap.org.il reads (catalogue row, geo-info,
tile properties), the zooms that bound the work of a tile, the ownership
rule (a parcel whose sub-parcels differ is מעורב), and that the verdicts
layer carries the parties' names (state-published records are not filtered).
"""
import asyncio
import datetime as dt
import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
_ROOT = os.path.abspath(os.path.join(_HERE, ".."))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

os.environ.setdefault("JWT_SECRET_KEY", "test")

from app.services import layer_licences, nadlan_registers  # noqa: E402
from app.services import parcelref as P  # noqa: E402

EXT = '"postgis"'
VERDICTS = "9628311a-ce45-4d24-8e1f-126f7c4da5e7"
OWNERSHIP = "c3432698-2a44-43d8-af35-ef9d8eae81e5"
DEALS = "b9b9af70-0000-0000-0000-000000000000"


def _meta(ds=VERDICTS, placed=625, **kw):
    m = {"dataset_id": ds, "tbl": "idx.tabu_search_verdict_2c31ede5_9628311a",
         "title": "פסקי דין - המפקחים על רישום מקרקעין", "parcels": 674, "placed": placed,
         "gushes": 3, "placed_gushes": 3, "rows_parcel": 723, "rows_gush": 3,
         "source_rows": 1772, "bbox": [34.2, 29.5, 35.8, 33.3],
         "classes": [{"v": "פסיקה", "n": 300}, {"v": "פסק דין", "n": 250}, {"v": "החלטה", "n": 100}],
         "built_at": dt.datetime(2026, 12, 19, 5, 0, tzinfo=dt.timezone.utc),
         "last_date": dt.date(2026, 11, 23), "date_col": "Data.PsakDinDate"}
    m.update(kw)
    return m


# ── ids and zooms ──
def test_layer_id_is_the_dataset_id8():
    assert P.layer_id(VERDICTS) == "parcelref_9628311a"
    assert P.parse_id("parcelref_9628311a") == "9628311a"
    assert P.parse_id("parcelref_9628311A") is None
    assert P.parse_id("parcelref_x; drop") is None
    assert P.parse_id("append_x") is None


def test_a_small_register_is_seen_from_z8_as_points():
    assert P.zooms(625) == (8, 8)


def test_the_ownership_register_needs_blocks_below_z13():
    mz, pz = P.zooms(1_076_768)
    assert (mz, pz) == (10, 13)
    assert pz < P.POLYGON_Z


def test_zooms_grow_with_the_register():
    pairs = [P.zooms(n) for n in (0, 10, 20_000, 50_000, 150_000, 500_000, 3_000_000)]
    assert [m for m, _ in pairs] == sorted(m for m, _ in pairs)
    assert all(m <= p <= P.POLYGON_Z for m, p in pairs)


# ── the catalogue row ──
def test_catalogue_row_is_a_parcel_join_with_the_sources_owner():
    lic = {"lic": None, "lic_url": None, "credit": "משרד המשפטים", "owner": "משרד המשפטים",
           "open_twin": None}
    rec = {"organization": "משרד המשפטים", "source_type": "govil",
           "source_url": "https://www.gov.il/he/departments/dynamiccollectors/tabu_search_verdict"}
    row = P.compact(_meta(), rec, lic, layer_licences.FIELDS)
    assert row["id"] == "parcelref_9628311a" and row["kind"] == "parcel_join"
    assert row["owner"] == "משרד המשפטים" and row["lic"] is None and row["lic_url"] is None
    assert row["mz"] == 8 and row["n"] == 625
    assert row["dataset_id"] == VERDICTS


def test_a_government_source_carries_no_licence_or_terms():
    rec = {"table": "tabu_search_verdict_2c31ede5_9628311a", "schema": "idx",
           "source_url": "https://www.gov.il/he/departments/dynamiccollectors/x",
           "organization": "משרד המשפטים"}
    served = layer_licences.resolve(layer_licences.auto_licence(rec), None)
    row = P.compact(_meta(), rec, served, layer_licences.FIELDS)
    assert row["lic"] is None and row["lic_url"] is None


def test_the_layers_are_listed_with_the_table_layers(monkeypatch):
    from app.api import geo_layers as g

    async def metas():
        return [_meta()]

    async def lics(recs):
        return {r["table"]: {"lic": None, "lic_url": None, "credit": "x", "owner": "משרד המשפטים",
                             "open_twin": None} for r in recs}
    monkeypatch.setattr(P, "layers", metas)
    monkeypatch.setattr(layer_licences, "resolve_all", lics)
    catalog = [{"schema": "idx", "table": "tabu_search_verdict_2c31ede5_9628311a",
                "dataset_id": VERDICTS, "title": "פסקי דין", "organization": "משרד המשפטים",
                "source_url": "https://www.gov.il/x", "columns": [{"name": "Data.Block"}]}]
    rows = asyncio.run(g._parcelref_layers(catalog))
    assert [r["id"] for r in rows] == ["parcelref_9628311a"]
    assert rows[0]["owner"] == "משרד המשפטים" and rows[0]["org"] == "משרד המשפטים"


def test_a_failing_layer_list_leaves_the_table_layers_alone(monkeypatch):
    from app.api import geo_layers as g

    async def boom():
        raise RuntimeError("no db")
    monkeypatch.setattr(P, "layers", boom)
    assert asyncio.run(g._parcelref_layers([])) == []


# ── geo-info ──
def test_geo_info_has_the_contract_omap_reads():
    info = P.info(_meta())
    assert info["gt"] == "Polygon" and info["gt_low"] == "Point"
    assert info["mz"] == 8 and info["pz"] == 8 and info["polygon_z"] == 14
    assert info["bbox"] == [34.2, 29.5, 35.8, 33.3]
    lg = info["legend"]
    assert lg["t"] == "uv" and lg["f"] == "cls"
    assert [c["v"] for c in lg["c"]] == ["פסיקה", "פסק דין", "החלטה"]
    assert all(c["c"].startswith("#") for c in lg["c"])
    for k in ("n", "d", "cls", "lvl", "folder", "office", "url", "summary"):
        assert k in info["props"] and info["labels"][k]
    assert info["labels"]["cls"] == "סוג ההחלטה"
    assert info["counts"]["rows_unplaced"] == 1772 - 723 - 3
    assert info["last_date"] == "2026-11-23"


def test_the_parties_names_are_carried():
    """The user's decision (2026-12-19): state-published records are shown
    as published; omap asked to drop the names, OVER does not."""
    info = P.info(_meta())
    for k in ("prosecutors", "defendants", "representatives"):
        assert k in info["props"]
    sql = P.profile_update_sql("t", P.PROFILES[P.VERDICTS_ID8],
                               'idx."tabu_search_verdict_2c31ede5_9628311a"', "_row_hash")
    for col in ("Data.Prosecuters", "Data.Defendants", "Data.Representatives"):
        assert f'"{col}"' in sql
    tile = P.tile_sql(_meta(), 15, EXT)
    assert "'prosecutors'" in tile and "'defendants'" in tile and "'representatives'" in tile


def test_a_register_without_a_profile_has_no_class():
    info = P.info(_meta(ds=DEALS, placed=141_125, classes=[]))
    assert "legend" not in info and "cls" not in info["props"]
    assert info["props"][:3] == ["n", "d", "lvl"]


def test_the_ownership_legend_has_fixed_colours():
    lg = P.legend(_meta(ds=OWNERSHIP, classes=[{"v": "פרטית", "n": 9}, {"v": "מדינה", "n": 3}]))
    assert lg["c"][0]["c"] == P.OWNERSHIP_COLOURS["פרטית"]
    assert lg["c"][1]["c"] == P.OWNERSHIP_COLOURS["מדינה"]


# ── building ──
def test_ownership_mixed_rule():
    sql = P.ownership_sql('public."append_tabu_asset_c3432698"', "גוש", "חלקה", "סוג בעלות",
                          True, "t")
    assert f"WHEN count(DISTINCT x.c) > 1 THEN {P.MIXED}" in sql
    assert "s.last_seen IS NULL" in sql
    assert "JOIN public.\"over_re_parcels\" p ON p.gush = x.g AND p.parcel = x.h" in sql
    assert "geom" not in sql          # no copy of the polygon
    assert P.OWNERSHIP_CLASSES[P.MIXED] == "מעורב"


def test_ownership_values_map_to_codes_and_back():
    case = P.ownership_case("c")
    label = P.ownership_label_sql("c")
    for k, v in P.OWNERSHIP_CLASSES.items():
        assert f"WHEN '{v}' THEN {k}" in case
        assert f"WHEN {k} THEN '{v}'" in label


def test_verdicts_url_takes_the_first_of_several():
    sql = P.profile_update_sql("t", P.PROFILES[P.VERDICTS_ID8], "s", "_row_hash")
    assert "split_part(btrim(s.\"attachment_url\"::text), '; ', 1)" in sql
    assert "left(NULLIF(btrim(s.\"Data.DocSummary.Description_text\"::text), ''), 300)" in sql
    assert "ORDER BY l.gush, l.helka, l.d DESC NULLS LAST" in sql   # the latest decision


def test_the_insert_reads_each_register_once_and_places_points():
    sql = P.parcelref_insert_sql("t", EXT)
    assert "unnest($1::text[], $2::text[])" in sql
    assert "l.d <= current_date" in sql
    assert "_pr_gush_pt gp ON a.helka IS NULL" in sql


def test_one_table_per_register(monkeypatch):
    class Conn:
        async def fetch(self, sql, *a):
            return [
                {"dataset_id": "a", "tbl": "public.x1", "title": "", "links": 10, "parcels": 5,
                 "unplaced_rows": 0, "row_hash_col": "row_hash", "gush_col": "g", "helka_col": "h"},
                {"dataset_id": "a", "tbl": "public.x2", "title": "", "links": 9, "parcels": 5,
                 "unplaced_rows": 0, "row_hash_col": "row_hash", "gush_col": "g", "helka_col": "h"},
                {"dataset_id": "b", "tbl": "public.y", "title": "", "links": 3, "parcels": 0,
                 "unplaced_rows": 0, "row_hash_col": None, "gush_col": "g", "helka_col": None},
                {"dataset_id": VERDICTS, "tbl": "idx.v", "title": "", "links": 3, "parcels": 0,
                 "unplaced_rows": 0, "row_hash_col": None, "gush_col": "g", "helka_col": "h"},
            ]
    regs = asyncio.run(P._registers(Conn()))
    assert [(r["dataset_id"], r["tbl"]) for r in regs] == [("a", "public.x1"), (VERDICTS, "idx.v")]


def test_large_registers_get_a_spatial_index_of_their_own():
    ix = P._indexes('public."over_re_parcelref__new"', "over_re_parcelref__new", [DEALS])
    assert any("USING gist (pt)" in s and f"dataset_id = '{DEALS}'" in s for s in ix)
    own = P._indexes("x", "over_re_ownership__new", [])
    assert any("PRIMARY KEY (parcel_key)" in s for s in own)


def test_the_verdicts_register_is_linked_without_its_flag():
    rec = {"dataset_id": VERDICTS, "schema": "idx",
           "table": "tabu_search_verdict_2c31ede5_9628311a", "field_flags": {},
           "columns": [{"name": "Data.Block"}, {"name": "Data.Plot"}, {"name": "_row_hash"}]}
    other = dict(rec, dataset_id="11111111-0000-0000-0000-000000000000")
    got = nadlan_registers.candidates([rec, other], covered=set())
    assert [c["dataset_id"] for c in got] == [VERDICTS]


# ── tiles ──
def test_polygons_from_z14_points_below():
    assert "ST_Simplify" in P.tile_sql(_meta(), 14, EXT)
    assert "GROUP BY floor" in P.tile_sql(_meta(), 13, EXT)


def test_polygon_tile_draws_blocks_beneath_parcels():
    sql = P.polygon_tile_sql(_meta(), EXT)
    assert '"current"."append_shape_ff3176b1"' in sql
    assert '"current"."append_subgushallshape_aa29e909"' in sql
    assert "'gush'::text AS lvl" in sql and "'parcel'::text AS lvl" in sql
    assert "ORDER BY o" in sql
    assert f"n.c >= {P.MAX_POLYGONS + 1}" in sql and f"LIMIT {P.MAX_POLYGONS}" in sql
    assert 'OPERATOR("postgis".&&)' in sql
    assert f"r.dataset_id = '{VERDICTS}'" in sql


def test_ownership_polygons_join_by_parcel_key_without_a_copy():
    sql = P.polygon_tile_sql(_meta(ds=OWNERSHIP, placed=1_076_768), EXT)
    assert 'JOIN public."over_re_ownership" o ON o.parcel_key = z.k' in sql
    assert "append_subgushallshape" not in sql


def test_point_tiles_are_bounded_by_the_grid():
    for z in (8, 9, 12):
        sql = P.point_tile_sql(_meta(), z, EXT)
        assert f"/ {4096 // P.GRID})" in sql
        assert f"n.c >= {(P.GRID + 2) ** 2 + 1}" in sql
        assert "'cluster'" in sql
        assert "c.m = 1 THEN left(c.x->>'url', 500)" in sql   # a lone point keeps its fields


def test_big_register_points_come_from_blocks_below_pz():
    m = _meta(ds=OWNERSHIP, placed=1_076_768)
    assert '"over_re_parcelref_gush"' in P.point_tile_sql(m, 11, EXT)
    sql = P.point_tile_sql(m, 13, EXT)
    assert "public.over_re_parcels p" in sql and '"over_re_ownership"' in sql
    deals = _meta(ds=DEALS, placed=141_125)
    assert '"over_re_parcelref_gush"' in P.point_tile_sql(deals, 10, EXT)
    assert 'public."over_re_parcelref" s' in P.point_tile_sql(deals, 11, EXT)


def test_tile_route_answers_204_below_mz(monkeypatch):
    from fastapi.testclient import TestClient

    from app.api import geo_layers as g
    from app.main import app

    async def find(table):
        return _meta() if table == "parcelref_9628311a" else None

    async def layers(db, stale_ok=False):
        return [], {}

    async def release(db):
        return None
    monkeypatch.setattr(P, "find", find)
    monkeypatch.setattr(g, "_layers", layers)
    monkeypatch.setattr(g, "release_connection", release)
    c = TestClient(app)
    r = c.get("/api/tables/parcelref_9628311a/tiles/5/19/12.mvt")
    assert r.status_code == 204 and r.headers["X-Min-Zoom"] == "8"
    info = c.get("/api/tables/parcelref_9628311a/geo-info").json()
    assert info["kind"] == "parcel_join" and info["mz"] == 8
    assert info["tiles"] == "/api/tables/parcelref_9628311a/tiles/{z}/{x}/{y}.mvt"
    assert c.get("/api/tables/parcelref_00000000/geo-info").status_code == 404


def test_the_tables_are_unlisted_but_stay_readable():
    """Out of /data, but never in _OVER_HIDDEN: the grants script revokes
    those from the console role, which is the role the tiles read with."""
    from app.services import data_catalog
    for t in P.ALL_TABLES:
        assert t in data_catalog._OVER_UNLISTED
        assert t not in data_catalog._OVER_HIDDEN
