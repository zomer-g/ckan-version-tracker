"""GovMap's deals (layer 16) as a table: what the loader makes of the Parquet,
and what the API asks of the table.

The Parquet stores every column as a string and an absent value as the string
"None"; the geometry is a one-point MultiPoint in WKB, lon/lat.
"""
import datetime
import os
import struct
from decimal import Decimal
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
os.environ.setdefault("JWT_SECRET_KEY", "test")

import pyarrow as pa  # noqa: E402

from app.api.deals_govmap import where_of  # noqa: E402
from app.services import govmap_deals as g  # noqa: E402


def _multipoint(x, y):
    return (struct.pack("<BII", 1, 4, 1) + struct.pack("<BI", 1, 1)
            + struct.pack("<dd", x, y))


def test_a_one_point_multipoint_is_read_as_its_point():
    assert g.point_of(_multipoint(35.0, 32.5)) == (35.0, 32.5)
    assert g.point_of(struct.pack("<BIdd", 1, 1, 34.8, 32.1)) == (34.8, 32.1)


def test_a_multipoint_of_two_or_a_bad_coordinate_is_refused():
    two = (struct.pack("<BII", 1, 4, 2) + struct.pack("<BIdd", 1, 1, 35, 32)
           + struct.pack("<BIdd", 1, 1, 35.1, 32.1))
    assert g.point_of(two) is None
    assert g.point_of(_multipoint(3908026.6, 3897459.7)) is None  # 3857, not lon/lat
    assert g.point_of(None) is None


def test_the_string_none_is_null_and_types_are_parsed():
    batch = pa.RecordBatch.from_pydict({
        "geometry": [_multipoint(35.08, 33.0)],
        "objectId": ["689264"], "dealId": ["5009467160"],
        "dealDate": ["2021-02-13T00:00:00.000Z"], "dealAmount": ["1950000"],
        "settlementId": ["9100"], "settlementNameHeb": ["נהרייה"],
        "settlementNameEng": ["None"], "streetCode": ["None"],
        "streetNameHeb": ["דולב"], "streetNameEng": ["None"], "houseNum": ["9"],
        "floorNo": ["None"], "assetArea": ["130"], "assetRoomNum": ["4.5"],
        "propertyTypeDescription": ["דירה"], "dealNatureDescription": ["None"],
        "neighborhood": ["None"], "gushNum": ["19592"], "parcelNum": ["157"],
        "subParcelNum": ["12"], "polygonId": ["72762528"],
    })
    [rec] = g.records_from_batch(batch)
    row = dict(zip([c for c, *_ in g.COLUMNS] + ["lon", "lat"], rec))
    assert row["objectid"] == 689264 and row["deal_amount"] == 1950000
    assert row["deal_date"].isoformat() == "2021-02-13"
    assert row["settlement_en"] is None and row["floor"] is None   # "None" → NULL
    assert row["rooms"] == 4.5 and row["gush"] == 19592 and row["sub_parcel"] == 12
    assert (row["lon"], row["lat"]) == (35.08, 33.0)


def test_a_typed_parquet_reads_the_same_as_a_string_one():
    # The worker types number and date columns since 2026-11-03.
    import datetime as dt
    batch = pa.RecordBatch.from_pydict({
        "geometry": [_multipoint(35.08, 33.0)],
        "objectId": ["689264"], "dealId": [5009467160],
        "dealDate": pa.array([dt.datetime(2021, 2, 13)], pa.timestamp("ms", tz="UTC")),
        "dealAmount": [1950000], "assetArea": [130.5], "gushNum": [19592],
    })
    [rec] = g.records_from_batch(batch)
    row = dict(zip([c for c, *_ in g.COLUMNS] + ["lon", "lat"], rec))
    assert row["deal_date"].isoformat() == "2021-02-13"
    assert row["deal_date_raw"] == "2021-02-13T00:00:00.000Z"
    assert row["deal_amount"] == 1950000 and row["deal_id"] == 5009467160
    assert row["asset_area"] == Decimal("130.5") and row["gush"] == 19592


def test_an_impossible_date_is_kept_raw_and_not_parsed():
    assert g._date("2048-05-29T00:00:00.000Z").year == 2048     # the source's own
    assert g._date("2021-02-30") is None
    assert g._date("None") is None


def test_filters_are_parameters_and_unset_filters_are_absent():
    where, args = where_of({})
    assert where == "true" and args == []
    where, args = where_of({"settlement": "x'; drop table t; --", "gush": 19592,
                            "helka": 157, "date_from": "2021-01-01"})
    assert "drop" not in where and "$1" in where
    assert args == ["x'; drop table t; --", 19592, 157, datetime.date(2021, 1, 1)]


def test_a_parcel_or_house_without_its_parent_is_ignored():
    where, args = where_of({"helka": 157, "house": "9"})
    assert where == "true" and args == []


def _points_sql(has_geom: bool):
    """The SQL /points sends for a map box, with the table's state faked."""
    import asyncio
    from unittest import mock

    from app.api import deals_govmap as api

    sent = []

    async def fake_fetch(sql, *args, timeout_ms=api._TIMEOUT_MS):
        sent.append((sql, args))
        if "pg_attribute" in sql:
            return [{"ok": has_geom}]
        return []

    api._cache.clear()
    req = mock.MagicMock()
    with mock.patch.object(api, "_fetch", fake_fetch), \
         mock.patch.object(api, "_require_ready",
                           mock.AsyncMock(return_value={"version_number": 7})):
        import inspect
        asyncio.run(inspect.unwrap(api.govmap_points)(
            req, filters=mock.MagicMock(values={}), bbox="34.83,32.12,34.84,32.13"))
    return [s for s in sent if "GROUP BY lon, lat" in s[0]][0]


def test_the_map_box_rides_the_spatial_index_in_xmin_ymin_xmax_ymax_order():
    sql, args = _points_sql(True)
    assert args == (34.83, 34.84, 32.12, 32.13)  # x0, x1, y0, y1
    assert "ST_MakeEnvelope($1, $3, $2, $4, 4326)" in sql
    assert "geom OPERATOR(" in sql and ".&&)" in sql
    # The exact test stays, so the points are the same set.
    assert "lon BETWEEN $1 AND $2 AND lat BETWEEN $3 AND $4" in sql


def test_a_table_without_geom_keeps_the_lonlat_query():
    sql, _ = _points_sql(False)
    assert "ST_MakeEnvelope" not in sql
    assert "lon BETWEEN $1 AND $2" in sql
