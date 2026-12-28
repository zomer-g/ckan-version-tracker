"""The police SQL on a real PostGIS (OVER_TEST_PG_DSN; .github/workflows/crime-police-pg.yml).

Export of a year's table, the shapes, and writing the two summary layers.
"""
import asyncio
import contextlib
import json
import os

os.environ.setdefault("JWT_SECRET_KEY", "test")

import pytest  # noqa: E402

DSN = os.environ.get("OVER_TEST_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="no test Postgres")


async def _setup(conn, cols):
    await conn.execute("CREATE EXTENSION IF NOT EXISTS postgis; CREATE SCHEMA IF NOT EXISTS idx;"
                       "DROP TABLE IF EXISTS public.over_crime_stat_area, public.over_crime_station,"
                       ' public.append_cbs_pub_file_903aed88_72ab26e6, idx.govmap_24_62c3f626_b10742b8,'
                       " public.append_police_test")
    await conn.execute("""
        CREATE TABLE public.append_cbs_pub_file_903aed88_72ab26e6 (
            "YISHUV_STAT11" text, "SEMEL_YESHUV" text, "Shem_Yishuv" text, "Main_Function_Txt" text,
            "Pop_Total" text, geom geometry, first_seen timestamptz DEFAULT now(), last_seen timestamptz);
        INSERT INTO public.append_cbs_pub_file_903aed88_72ab26e6 VALUES
            ('50000511', '5000', 'תל אביב', 'מגורים', '2000.0', ST_GeomFromText('POLYGON((34 32,34.1 32,34.1 32.1,34 32))', 4326)),
            ('50000512', '5000', 'תל אביב', 'מגורים', '', ST_GeomFromText('POLYGON((34.1 32,34.2 32,34.2 32.1,34.1 32))', 4326));
        CREATE TABLE idx.govmap_24_62c3f626_b10742b8 (
            tahananame text, merhavname text, mahozname text, geom geometry, _first_seen timestamptz DEFAULT now())""")
    from app.services.crime import police
    await conn.execute("INSERT INTO idx.govmap_24_62c3f626_b10742b8 VALUES ($1, 'מ', 'ח', "
                       "ST_GeomFromText('POLYGON((34 32,34.1 32,34.1 32.1,34 32))', 4326))",
                       next(iter(police.station_areas().values())))
    await conn.execute("CREATE TABLE public.append_police_test ("
                       + ", ".join(f'"{c}" text' for c in cols) + ", last_seen timestamptz)")


def test_export_shapes_and_layers(tmp_path, monkeypatch):
    import asyncpg

    from app.services import append_store, data_catalog
    from app.services.crime import police, police_build, police_layers, police_refresh

    code = next(iter(police.station_areas()))

    def row(i, last_seen=None):
        return (str(i), "2025", f"Q{i % 4 + 1}", "5000", "תל אביב", "1", "מ", "2", "מ", code, "תחנה", "", "",
                "50000511", "א", "700", "עבירות כלפי הרכוש", "701", 'גניבה ע"י', last_seen)

    async def run():
        import datetime
        pool = await asyncpg.create_pool(DSN, min_size=1, max_size=3)
        async with pool.acquire() as conn:
            await _setup(conn, police_build.COLUMNS)
            gone = datetime.datetime.now(datetime.timezone.utc)
            await conn.copy_records_to_table(
                "append_police_test", records=[row(i) for i in range(12)] + [row(99, gone)],
                columns=[*police_build.COLUMNS, "last_seen"])
            # The list of offences is in the same package and carries the same name.
            await conn.execute('CREATE TABLE public.append_police_codes ("CrimeName" text, last_seen timestamptz)')

        async def get_pool():
            return pool

        @contextlib.asynccontextmanager
        async def readonly_txn(timeout="30s", *, acquire_timeout=None):
            async with pool.acquire() as conn, conn.transaction(readonly=True):
                yield conn

        monkeypatch.setattr(append_store, "get_pool", get_pool)
        monkeypatch.setattr(append_store, "readonly_txn", readonly_txn)
        monkeypatch.setattr(police_refresh, "MIN_ROWS", 10)
        monkeypatch.setattr(data_catalog, "invalidate_catalog_cache", lambda: None)
        monkeypatch.setattr(police, "_state", {"db": None, "manifest": None, "dir": None})
        from app.services import postgis_schema
        monkeypatch.setattr(postgis_schema, "qschema", lambda: '"public"')

        out = str(tmp_path / "out")
        found = [{"dataset_id": "d", "version_id": "v", "table": t, "edition": "2026-12-13", "detected": "1"}
                 for t in ("append_police_codes", "append_police_test", "append_not_there")]
        await police_refresh._build(found, "sig1", out)
        m = police.load(out)
        assert m["years"]["2025"]["cases"] == 12 and m["years"]["2025"]["edition"] == "2026-12-13"
        assert m["shapes"] == {"stat_area": 2, "settlement": 1, "station": 1}
        with open(os.path.join(out, "geo_settlement.json"), encoding="utf-8") as fh:
            assert json.load(fh)["features"][0]["properties"]["population"] == 2000

        assert await police_layers.ensure("sig1") == {"over_crime_stat_area": 1, "over_crime_station": 1}
        assert await police_layers.ensure("sig1") == {}          # already this edition
        assert await police_layers.ensure("sig2") == {"over_crime_stat_area": 1, "over_crime_station": 1}
        async with pool.acquire() as conn:
            r = await conn.fetchrow("SELECT *, ST_SRID(geom) AS srid FROM public.over_crime_stat_area")
            assert (r["cases_2025"], float(r["rate_2025"]), r["population_2022"], r["srid"]) == (12, 6.0, 2000, 4326)
        await pool.close()

    asyncio.run(run())
