"""``metron geoparquet``: a published table with shapes, as a GeoParquet file.

A snapshot holds shapes as GeoJSON text, in a column ``geometry`` whose unit names the reference system. The export
holds them as WKB, with the metadata of GeoParquet 1.1. The keys ``metron`` and ``snapshot_id`` name the snapshot.
DuckDB makes the WKB with functions of its core (1.5 or newer). Its extension ``spatial`` is not used: it is
downloaded at run time, so an export would need the network, and its version would depend on the day.
"""

from __future__ import annotations

import argparse
import json
import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import duckdb

from ..catalog import Catalog, CatalogError
from ..contract import Asset

COLUMN, UNIT = "geometry", "GeoJSON, OGC:CRS84"
_DEGREE = "degree"
#: WGS 84 with longitude first, as PROJJSON.
CRS84: dict[str, Any] = {
    "$schema": "https://proj.org/schemas/v0.7/projjson.schema.json",
    "type": "GeographicCRS",
    "name": "WGS 84 (CRS84)",
    "datum_ensemble": {
        "name": "World Geodetic System 1984 ensemble",
        "members": [{"name": f"World Geodetic System 1984 ({name})"} for name in (
            "Transit", "G730", "G873", "G1150", "G1674", "G1762", "G2139", "G2296")],
        "ellipsoid": {"name": "WGS 84", "semi_major_axis": 6378137, "inverse_flattening": 298.257223563},
        "accuracy": "2.0",
        "id": {"authority": "EPSG", "code": 6326},
    },
    "coordinate_system": {"subtype": "ellipsoidal", "axis": [
        {"name": "Geodetic longitude", "abbreviation": "Lon", "direction": "east", "unit": _DEGREE},
        {"name": "Geodetic latitude", "abbreviation": "Lat", "direction": "north", "unit": _DEGREE}]},
    "id": {"authority": "OGC", "code": "CRS84"},
}


def add(sub: Any) -> dict[str, Any]:
    one = sub.add_parser("geoparquet", help="write a published table with shapes as GeoParquet")
    one.add_argument("id")
    one.add_argument("--output", type=Path, required=True)
    one.add_argument("--as-of", help="UTC time, for example 2026-12-20T12:00:00")
    return {"geoparquet": _run}


def _run(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    meta = assets[options.id].meta if options.id in assets else {}
    rows = export(catalog, options.id, options.output, as_of=options.as_of, meta=meta)
    print(f"{options.output}: {rows} shapes")
    return 0


def export(catalog: Catalog, asset: str, output: Path, *, as_of: str | None = None,
           meta: dict[str, Any] | None = None) -> int:
    """Write the snapshot that was current at ``as_of``. Returns the number of rows."""
    snapshot = catalog.snapshot(asset, as_of)
    columns = {c["name"]: c for c in snapshot["schema"]["columns"]}
    if columns.get(COLUMN, {}).get("unit") != UNIT:
        raise CatalogError(f"{asset} has no column {COLUMN} with the unit {UNIT!r}")
    db = duckdb.connect()
    db.execute("SET autoinstall_known_extensions = false")
    if not db.execute("SELECT 1 FROM duckdb_functions() WHERE function_name = 'st_geomfromgeojson'").fetchall():
        raise CatalogError("metron geoparquet needs duckdb 1.5 or newer")
    source = catalog.directory(asset) / "snapshots" / snapshot["snapshot_id"] / "data.parquet"
    shapes = [json.loads(text) for (text,) in db.execute(
        f"SELECT {COLUMN} FROM read_parquet(?) WHERE {COLUMN} IS NOT NULL", [str(source)]).fetchall()]
    if any("coordinates" not in shape for shape in shapes):
        raise CatalogError(f"{asset}: a collection of shapes is not supported")
    points = [point for shape in shapes for point in _points(shape["coordinates"])]
    if any(not (-180 <= x <= 180 and -90 <= y <= 90) for x, y in points):
        raise CatalogError(f"{asset}: a coordinate is no longitude and latitude")
    column: dict[str, Any] = {"encoding": "WKB", "crs": CRS84, "geometry_types": sorted({s["type"] for s in shapes})}
    if points:
        column["bbox"] = [edge(p[axis] for p in points) for edge in (min, max) for axis in (0, 1)]
    keys = {
        "geo": {"version": "1.1.0", "primary_column": COLUMN, "columns": {COLUMN: column}},
        "metron": {"asset": asset, "snapshot_id": snapshot["snapshot_id"], "data_sha256": snapshot["data_sha256"],
                   # The vintage: when these shapes were first seen like this.
                   "vintage": snapshot["recorded_at"] + "Z",
                   **{k: v for k, v in (meta or {}).items() if k in ("publisher", "licence", "attribution")}},
    }
    written = ", ".join(f"{name}: {_text(json.dumps(value, sort_keys=True))}" for name, value in keys.items())
    written += f", snapshot_id: {_text(snapshot['snapshot_id'])}"  # Chora refuses a layer without it
    order = ", ".join(snapshot["schema"]["key"])
    temporary = output.with_name(f".{output.name}.{os.getpid()}")
    try:
        db.execute(f"COPY (SELECT * REPLACE (CAST(ST_AsWKB(ST_GeomFromGeoJSON({COLUMN})) AS BLOB) AS {COLUMN}) "
                   f"FROM read_parquet({_text(str(source))}) ORDER BY {order}) TO {_text(str(temporary))} "
                   f"(FORMAT parquet, COMPRESSION zstd, KV_METADATA {{{written}}})")
        os.replace(temporary, output)
    finally:
        temporary.unlink(missing_ok=True)
    return int(snapshot["rows"])


def _points(value: Any) -> Iterator[tuple[float, float]]:
    """Each point in the nested ``coordinates`` of a shape."""
    if value and isinstance(value[0], (int, float)):
        yield value[0], value[1]
    else:
        for part in value:
            yield from _points(part)


def _text(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"
