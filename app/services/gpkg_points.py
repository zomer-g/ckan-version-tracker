"""A GeoPackage of points or outlines, written from a CSV with the standard library only.

The server has no GDAL. A GeoPackage is a SQLite file with four metadata tables
and one blob per geometry, so a layer needs neither GDAL nor memory: the
rows go straight from the CSV to disk. Blocking; call it on a thread.
"""
from __future__ import annotations

import csv
import json
import re
import sqlite3
import struct
from datetime import datetime, timezone
from itertools import islice

SRS_ID = 4326
_BATCH = 5000

_WGS84_WKT = (
    'GEOGCS["WGS 84",DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563,'
    'AUTHORITY["EPSG","7030"]],AUTHORITY["EPSG","6326"]],PRIMEM["Greenwich",0,'
    'AUTHORITY["EPSG","8901"]],UNIT["degree",0.0174532925199433,'
    'AUTHORITY["EPSG","9122"]],AUTHORITY["EPSG","4326"]]')

_SCHEMA = """
CREATE TABLE gpkg_spatial_ref_sys (
  srs_name TEXT NOT NULL, srs_id INTEGER NOT NULL PRIMARY KEY,
  organization TEXT NOT NULL, organization_coordsys_id INTEGER NOT NULL,
  definition TEXT NOT NULL, description TEXT);
CREATE TABLE gpkg_contents (
  table_name TEXT NOT NULL PRIMARY KEY, data_type TEXT NOT NULL,
  identifier TEXT UNIQUE, description TEXT DEFAULT '',
  last_change DATETIME NOT NULL,
  min_x DOUBLE, min_y DOUBLE, max_x DOUBLE, max_y DOUBLE, srs_id INTEGER,
  CONSTRAINT fk_gc_r_srs_id FOREIGN KEY (srs_id) REFERENCES gpkg_spatial_ref_sys(srs_id));
CREATE TABLE gpkg_geometry_columns (
  table_name TEXT NOT NULL, column_name TEXT NOT NULL,
  geometry_type_name TEXT NOT NULL, srs_id INTEGER NOT NULL,
  z TINYINT NOT NULL, m TINYINT NOT NULL,
  CONSTRAINT pk_geom_cols PRIMARY KEY (table_name, column_name),
  CONSTRAINT uk_gc_table_name UNIQUE (table_name),
  CONSTRAINT fk_gc_tn FOREIGN KEY (table_name) REFERENCES gpkg_contents(table_name),
  CONSTRAINT fk_gc_srs FOREIGN KEY (srs_id) REFERENCES gpkg_spatial_ref_sys(srs_id));
"""


def _qi(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def point_blob(lon: float, lat: float) -> bytes:
    """GeoPackage header (little endian, no envelope) + WKB point."""
    return struct.pack("<2sBBiBIdd", b"GP", 0, 1, SRS_ID, 1, 1, lon, lat)


def outline_blob(wkt: str) -> tuple[bytes, list[float]]:
    """A MULTIPOLYGON in WKT -> the same blob for it, and its bounding box."""
    kind, _, rest = wkt.partition("(")
    if kind.strip().upper() != "MULTIPOLYGON":
        raise ValueError(f"not a multipolygon: {wkt[:40]}")
    polygons = json.loads(re.sub(r"([-\d.eE]+) +([-\d.eE]+)", r"[\1,\2]", "(" + rest)
                          .replace("(", "[").replace(")", "]"))
    out = [struct.pack("<2sBBiBII", b"GP", 0, 1, SRS_ID, 1, 6, len(polygons))]
    for rings in polygons:
        out.append(struct.pack("<BII", 1, 3, len(rings)))
        for ring in rings:
            out.append(struct.pack("<I", len(ring)))
            out.extend(struct.pack("<2d", *point) for point in ring)
    xs, ys = zip(*(point for rings in polygons for ring in rings for point in ring))
    return b"".join(out), [min(xs), min(ys), max(xs), max(ys)]


def from_csv(csv_path: str, gpkg_path: str, *, layer: str, title: str,
             description: str = "", lon: str = "Lon", lat: str = "Lat",
             real: tuple[str, ...] = (), integer: tuple[str, ...] = (),
             wkt: str | None = None) -> int:
    """Write the CSV rows that carry a coordinate as a point layer, or, with ``wkt``, those that
    carry a MULTIPOLYGON in that column as a layer of outlines.

    ``gpkg_path`` must not exist or be empty. Every column is TEXT except those
    named in ``real`` / ``integer``; empty cells become NULL. Returns the number
    of shapes."""
    shape = "MULTIPOLYGON" if wkt else "POINT"
    db = sqlite3.connect(gpkg_path)
    try:
        db.execute("PRAGMA application_id = 0x47504B47")
        db.execute("PRAGMA user_version = 10300")
        db.execute("PRAGMA journal_mode = OFF")
        db.execute("PRAGMA synchronous = OFF")
        db.executescript(_SCHEMA)
        db.executemany("INSERT INTO gpkg_spatial_ref_sys VALUES (?,?,?,?,?,?)", [
            ("Undefined cartesian SRS", -1, "NONE", -1, "undefined", None),
            ("Undefined geographic SRS", 0, "NONE", 0, "undefined", None),
            ("WGS 84", SRS_ID, "EPSG", SRS_ID, _WGS84_WKT, None),
        ])
        box = [float("inf"), float("inf"), float("-inf"), float("-inf")]
        n = 0
        with open(csv_path, encoding="utf-8-sig", newline="") as fh:
            reader = csv.reader(fh)
            header = next(reader)
            ix, iy = (None, None) if wkt else (header.index(lon), header.index(lat))
            iw = header.index(wkt) if wkt else None
            cast = [float if c in real else int if c in integer else str for c in header]
            sql_type = {float: "REAL", int: "INTEGER", str: "TEXT"}
            cols = ", ".join(f"{_qi(c)} {sql_type[t]}" for c, t in zip(header, cast))
            db.execute(f"CREATE TABLE {_qi(layer)} (fid INTEGER PRIMARY KEY AUTOINCREMENT "
                       f"NOT NULL, geom {shape}, {cols})")
            insert = (f"INSERT INTO {_qi(layer)} (geom, {', '.join(_qi(c) for c in header)}) "
                      f"VALUES ({', '.join('?' * (len(header) + 1))})")

            def rows():
                for row in reader:
                    if iw is not None:
                        if not row[iw]:
                            continue
                        blob, (x0, y0, x1, y1) = outline_blob(row[iw])
                    elif not row[ix] or not row[iy]:
                        continue
                    else:
                        x0, y0 = x1, y1 = float(row[ix]), float(row[iy])
                        blob = point_blob(x0, y0)
                    box[0], box[1] = min(box[0], x0), min(box[1], y0)
                    box[2], box[3] = max(box[2], x1), max(box[3], y1)
                    yield (blob,
                           *(t(v) if v != "" else None for v, t in zip(row, cast)))

            source = rows()
            while batch := list(islice(source, _BATCH)):
                db.executemany(insert, batch)
                n += len(batch)
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
        db.execute("INSERT INTO gpkg_contents VALUES (?,?,?,?,?,?,?,?,?,?)",
                   (layer, "features", title, description, now,
                    *(box if n else (None,) * 4), SRS_ID))
        db.execute("INSERT INTO gpkg_geometry_columns VALUES (?,?,?,?,0,0)",
                   (layer, "geom", shape, SRS_ID))
        db.commit()
        return n
    finally:
        db.close()
