"""נדל"ן לעם — the extended address gazetteer.

The view is the product, so its real SQL runs here (on DuckDB, which shares
every function it uses), over rows shaped like the ones that went wrong in
production: zero postal codes, parcel centroids, a doorway listed twice.
"""
import os

os.environ.setdefault("JWT_SECRET_KEY", "test")

import asyncio  # noqa: E402
import contextlib  # noqa: E402
import csv  # noqa: E402
import sqlite3  # noqa: E402
import struct  # noqa: E402

import duckdb  # noqa: E402
import pytest  # noqa: E402
from sqlalchemy import select  # noqa: E402
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine  # noqa: E402

from app.database import Base  # noqa: E402
from app.models.organization import Organization  # noqa: E402
from app.models.tag import Tag, dataset_tags  # noqa: E402
from app.models.tracked_dataset import TrackedDataset  # noqa: E402
from app.models.user import User  # noqa: E402
from app.models.version_index import VersionIndex  # noqa: E402
from app.services import address_dataset, append_store, data_catalog  # noqa: E402
from app.services import address_extended as ax  # noqa: E402

_SPINE = ("address_key", "settlement_code", "settlement_name", "street_key", "street_name",
          "house_num", "house_suffix", "entrance", "zip7", "zip5", "zip_level",
          "neighbourhood", "lat", "lon", "itm_x", "itm_y", "point_source",
          "parcel_key", "parcel_match", "in_postal", "in_address_list")


def _row(key, **kw):
    base = dict(address_key=key, settlement_code=1, settlement_name="עיר",
                street_key="1-א", street_name="א", house_num=1, in_postal=True,
                in_address_list=False)
    base.update(kw)
    return [base.get(c) for c in _SPINE]


ROWS = [
    _row("full", zip7="1234567", zip5="12345", zip_level="address", lat=32.1, lon=34.8,
         itm_x=180000.0, itm_y=660000.0, point_source="address_register",
         parcel_key="6111-2-33", parcel_match="pip"),
    _row("neighbour", house_num=3, lat=32.1, lon=34.8, itm_x=1.0, itm_y=1.0,
         point_source="govmap", parcel_key="6111-2-33", parcel_match="pip"),
    _row("centroid", house_num=5, lat=32.1, lon=34.8, itm_x=1.0, itm_y=1.0,
         point_source="govmap_parcel", parcel_key="6111-0-34",
         parcel_match="govmap_parcel"),
    _row("village", settlement_code=2, street_key="2-ב", street_name="ב",
         zip7="0000000", zip5="00000", zip_level="locality"),
    _row("town", settlement_code=3, street_key="3-ג", street_name="ג",
         zip7="3000002", zip5="30000", zip_level="locality"),
    _row("twin", street_key="1-אא", street_name="אא", in_postal=False,
         parcel_key="6111-2-33", parcel_match="govmap_parcel"),
    _row("no-number", house_num=None),
    _row("zero", house_num=0),
    _row("no-street", street_name=None, street_key=None),
]
#: One code for locality 2 (zero-padded, as part of the file is); two for
#: locality 3; locality 1 only zeroes.
POSTAL = [("0002", "7654321", "76543"), ("3", "3000001", "30000"), ("3", "3000002", "30000"),
          ("1", "0000000", "00000")]


@pytest.fixture(scope="module")
def view():
    db = duckdb.connect()

    def port(sql):  # DuckDB's bare numeric has three decimals, Postgres's has no limit
        return sql.replace("::numeric", "::decimal(18,9)").replace("btrim(", "trim(")

    db.execute("CREATE SCHEMA public; CREATE SCHEMA odata")
    types = {"settlement_code": "int", "house_num": "int", "lat": "double", "lon": "double",
             "itm_x": "double", "itm_y": "double", "in_postal": "bool",
             "in_address_list": "bool"}
    db.execute(f"CREATE TABLE {ax._t(ax.ADDRESSES_TABLE)} ("
               + ", ".join(f"{c} {types.get(c, 'text')}" for c in _SPINE) + ")")
    db.executemany(f"INSERT INTO {ax._t(ax.ADDRESSES_TABLE)} VALUES "
                   f"({', '.join('?' * len(_SPINE))})", ROWS)
    db.execute(f"CREATE TABLE {ax._t(ax.STREETS_TABLE)} AS SELECT '1-א' street_key, "
               "'Alef' name_en, '10101' gaztir_street_code")
    db.execute("CREATE TABLE public.over_settlements AS SELECT 1 code, 'CITY' name_en")
    src = '"{}"."{}"'.format(*ax.POSTAL_LOCALITY_SRC)
    db.execute(f'CREATE TABLE {src} ("Location Symbol" text, "ZIP 7" text, "ZIP5" text)')
    db.executemany(f"INSERT INTO {src} VALUES (?, ?, ?)", POSTAL)
    for ddl in ax._DDL:
        db.execute(ddl)
    for sql in (ax.LOCALITY_ZIPS_SQL.format(src=src), ax.STREET_ZIPS_SQL):
        db.execute(f"INSERT INTO {ax._t(ax.ZIP_TABLE)} (kind, area_key, zip5, zip7) "
                   + port(sql))
    db.execute(f"INSERT INTO {ax._t(ax.TWIN_TABLE)} (address_key, twin_key) "
               + port(ax.TWINS_SQL))
    db.execute(f"CREATE VIEW {ax._t(ax.VIEW)} AS {port(ax.view_sql())}")
    cur = db.execute(f"SELECT * FROM {ax._t(ax.VIEW)}")
    assert [d[0] for d in cur.description] == ax.COLUMNS
    return {r[-1]: dict(zip(ax.COLUMNS, r)) for r in cur.fetchall()}


# ── what a row is ─────────────────────────────────────────────────────────────
def test_only_rows_with_a_street_and_a_number(view):
    assert set(view) == {"full", "neighbour", "centroid", "village", "town", "twin"}


def test_several_addresses_on_one_parcel_are_several_rows(view):
    assert [view[k]["ParcelKey"] for k in ("full", "neighbour")] == ["6111-2-33"] * 2


def test_the_gazetteers_columns_come_first_under_its_names(view):
    assert ax.COLUMNS[:8] == [
        "GushNum", "ParcelNum", "SettlmentID", "SettlementNameHeb",
        "SettlementNameEng", "StreetCode", "StreetNameHeb", "StreetNameEng"]
    row = view["full"]
    assert [row[c] for c in ax.COLUMNS[:9]] == [
        "6111", "33", "1", "עיר", "CITY", "10101", "א", "Alef", "2"]


# ── postal codes ──────────────────────────────────────────────────────────────
def test_a_locality_with_two_codes_gets_none(view):
    """The spine carries the higher of the two on this row."""
    assert (view["town"]["Zip7"], view["town"]["Zip5"], view["town"]["ZipLevel"]) == (
        None, None, None)


def test_a_locality_with_one_code_gets_it_and_says_so(view):
    assert view["village"]["Zip7"] == "7654321"
    assert view["village"]["ZipLevel"] == "locality"


def test_a_zip7_is_never_taken_from_a_neighbour(view):
    """Same street, same parcel, known ZIP7 next door: only the area code."""
    row = view["neighbour"]
    assert (row["Zip7"], row["Zip5"], row["ZipLevel"]) == (None, "12345", "street")


# ── certainty ─────────────────────────────────────────────────────────────────
def test_a_parcel_centroid_is_not_called_an_address_point(view):
    assert view["centroid"]["PointKind"] == "parcel"
    assert view["full"]["PointKind"] == "address"


def test_match_confidence(view):
    assert {k: view[k]["MatchConfidence"] for k in view} == {
        "full": "high", "neighbour": "medium", "centroid": "high",
        "village": None, "town": None, "twin": "high"}


def test_a_double_listing_is_marked_and_kept(view):
    assert view["twin"]["PossibleDuplicateOf"] == "full"
    assert view["full"]["PossibleDuplicateOf"] is None


def test_counts_describe_the_rows(view):
    counter = ax.Counter()
    for row in view.values():
        counter.add(tuple(row.values()))
    assert counter.counts == {
        "rows": 6, "with_point": 3, "parcel_points": 1, "with_parcel": 4, "medium": 1,
        "zip7": 2, "zip7_address": 1, "zip7_locality": 1, "zip5_only": 2,
        "complete": 1, "duplicates": 1}


# ── the GeoPackage ────────────────────────────────────────────────────────────
def _write_csv(path, rows):
    with open(path, "w", encoding="utf-8-sig", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(ax.COLUMNS)
        for r in rows:
            w.writerow(["" if v is None else v for v in r.values()])


def test_gpkg_holds_the_located_rows(view, tmp_path):
    src, out = tmp_path / "a.csv", tmp_path / "a.gpkg"
    _write_csv(src, view.values())
    assert ax.write_gpkg(str(src), str(out)) == 3
    with contextlib.closing(sqlite3.connect(out)) as db:
        assert db.execute("PRAGMA application_id").fetchone() == (0x47504B47,)
        assert db.execute("SELECT min_x, max_y, srs_id FROM gpkg_contents").fetchone() == (
            34.8, 32.1, 4326)
        geom, zip7, gush = db.execute(
            "SELECT geom, Zip7, GushNum FROM addresses WHERE AddressKey = 'neighbour'").fetchone()
        assert (zip7, gush) == (None, "6111")
        assert geom[:2] == b"GP" and struct.unpack("<dd", geom[-16:]) == (34.8, 32.1)


# ── publishing ────────────────────────────────────────────────────────────────
_TABLES = [Organization.__table__, User.__table__, TrackedDataset.__table__, Tag.__table__,
           dataset_tags, VersionIndex.__table__]


class _Conn:
    pass


class _Pool:
    @contextlib.asynccontextmanager
    async def acquire(self):
        yield _Conn()


@pytest.fixture()
def publish(monkeypatch, view):
    """snapshot() against an in-memory app DB, a fake store and a chosen export."""
    engine = create_async_engine("sqlite+aiosqlite://")
    session = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    uploads: list[str] = []
    export = {"sha": "a", "counts": {}}

    async def fake_export(conn, path):
        _write_csv(path, view.values())
        counts = dict.fromkeys(ax.Counter().counts, 0)
        counts.update({"rows": 100, "with_point": 100, "with_parcel": 100, **export["counts"]})
        return counts, export["sha"]

    async def upload(key, *, file_path, content_type):
        assert os.path.getsize(file_path) > 0
        uploads.append(key)

    async def nothing(conn):
        return {}

    async def pool():
        return _Pool()

    from app.services.storage_client import storage_client
    monkeypatch.setattr("app.database.background_session", session)
    monkeypatch.setattr(append_store, "get_pool", pool)
    monkeypatch.setattr(ax, "ensure_view", nothing)
    monkeypatch.setattr(ax, "refresh_side_tables", nothing)
    monkeypatch.setattr(ax, "export_csv", fake_export)
    monkeypatch.setattr(storage_client, "is_configured", lambda: True)
    monkeypatch.setattr(storage_client, "upload_object", upload)

    async def run(*steps):
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all,
                                tables=_TABLES)
        out = []
        for sha, counts, force in steps:
            export.update(sha=sha, counts=counts)
            out.append(await ax.snapshot(force=force))
        async with session() as db:
            ds = (await db.execute(select(TrackedDataset))).scalar_one()
            versions = (await db.execute(select(VersionIndex).order_by(
                VersionIndex.version_number))).scalars().all()
        await engine.dispose()
        return out, ds, versions, uploads

    return lambda *steps: asyncio.run(run(*steps))


def test_the_first_run_publishes_both_files(publish):
    out, ds, versions, uploads = publish(("a", {}, False))
    assert out[0]["published"] and len(versions) == 1
    assert [k.rsplit(".", 1)[1] for k in uploads] == ["csv", "gpkg"]
    assert ds.ckan_name == ax.DATASET_SLUG != address_dataset.DATASET_SLUG
    assert ds.is_externally_pushed
    assert "מידע מעובד" in ds.title
    maps = versions[0].resource_mappings
    assert set(maps) == {f"{ax.DATASET_SLUG}-csv", "_gpkg", "_names"}
    assert versions[0].change_summary["points"] == 3


def test_an_unchanged_file_is_not_a_new_version(publish):
    out, _, versions, uploads = publish(("a", {}, False), ("a", {}, False))
    assert out[1]["reason"] == "unchanged"
    assert len(versions) == 1 and len(uploads) == 2


def test_a_half_built_spine_is_withheld_and_said(publish):
    half = {"with_point": 80}
    out, ds, versions, _ = publish(("a", {}, False), ("b", half, False))
    assert not out[1]["published"] and len(versions) == 1
    assert ds.last_error


def test_force_publishes_a_real_shrink(publish):
    out, ds, versions, _ = publish(
        ("a", {}, False), ("b", {"with_point": 80}, False), ("b", {"with_point": 80}, True))
    assert out[2]["version"] == 2 and len(versions) == 2
    assert ds.last_error is None and "refusal_streak" not in ds.scraper_config


# ── the catalog ───────────────────────────────────────────────────────────────
def test_the_view_is_listed_and_its_lookups_are_not():
    assert ax.VIEW in data_catalog._OVER_TITLES
    assert {ax.ZIP_TABLE, ax.TWIN_TABLE} <= data_catalog._OVER_UNLISTED
    assert set(ax.CAPTIONS) == set(ax.COLUMNS) and all(ax.CAPTIONS.values())
