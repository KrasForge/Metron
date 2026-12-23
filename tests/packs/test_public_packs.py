"""The packs with public sources, on small pieces of what the publishers really sent on 2026-12-22."""

import json
from dataclasses import replace
from pathlib import Path

import duckdb
import pytest

from metron.catalog import Catalog, CatalogError
from metron.commands.geoparquet import CRS84, export
from metron.contract import load
from metron.refinery import Refused, build

PACKS = Path(__file__).parents[2] / "assets"
SAMPLES = Path(__file__).parent / "samples"
MACRO, EQUITIES = "macro_vintages", "market_equities"
VIENNA = "geospatial_tiles/vienna_josefstadt_buildings"
FILES = {MACRO: "ecb_rtd.csv", EQUITIES: "oecd_share_prices.csv", VIENNA: "vienna_buildings.json"}


def on(pack, file, **changes):
    """The definition as it is, reading a file instead of the address."""
    asset = load(PACKS / pack)
    source = {k: v for k, v in asset.source.items() if k != "url"} | {"path": str(file)}
    return replace(asset, source=source, min_rows=1, **changes)


def published(tmp_path, pack):
    catalog, asset = Catalog(tmp_path / "lake"), on(pack, SAMPLES / FILES[pack])
    receipt = build(asset, catalog)
    return catalog, asset, receipt


@pytest.mark.parametrize("pack", FILES)
def test_a_pack_names_its_source_and_loses_no_row(tmp_path, pack):
    asset, (_, _, receipt) = load(PACKS / pack), published(tmp_path, pack)
    assert asset.source["url"].startswith("https://") and asset.schedule
    assert {"publisher", "licence", "licence_url", "attribution", "dataset"} <= set(asset.meta)
    assert receipt["rows"] == receipt["rows_in"] > 0 and receipt["quarantined"] == 0


KNOWN = """SELECT value FROM read_parquet(?) WHERE series LIKE ? AND period = ? AND released_at <= CAST(? AS TIMESTAMP)
           ORDER BY released_at DESC LIMIT 1"""


def test_a_value_is_read_as_it_was_known_at_a_date(tmp_path):
    catalog, asset, receipt = published(tmp_path, MACRO)
    file = str(catalog.path(MACRO))

    def known(series, period, date):
        return duckdb.execute(KNOWN, [file, f"%{series}%", period, date]).fetchall()

    assert known("L_UNETO", "2020-05", "2020-07-01") == []  # not published yet
    assert known("L_UNETO", "2020-05", "2020-08-01") == [(7.4243,)]
    assert known("L_UNETO", "2020-05", "2026-12-01") == [(7.7,)]
    assert known("L_UNETO", "1993-01", "2008-05-01") == [(9.1793,)]
    assert known("L_UNETO", "1993-01", "2009-01-01") == [(None,)]  # withdrawn, not the last value for ever
    assert duckdb.execute("SELECT DISTINCT period, period_start::VARCHAR FROM read_parquet(?) WHERE series LIKE '%GDPM%' "
                          "ORDER BY 1", [file]).fetchall() == [("2020-Q1", "2020-01-01"), ("2020-Q2", "2020-04-01")]
    # The same file again is the same snapshot.
    assert build(asset, catalog)["status"] == "unchanged"
    assert receipt["source"]["read"] == receipt["rows"]


@pytest.mark.parametrize(("pack", "old", "new", "rule"), [
    (MACRO, ",PC,0,Replace,", ",PC,3,Replace,", "unit:missing"),
    (MACRO, ",Replace,", ",Append,", "released_at:missing"),
    (EQUITIES, ",2015\n", ",2020\n", "share_price_index:missing"),
])
def test_another_unit_or_base_year_is_refused(tmp_path, pack, old, new, rule):
    text = (SAMPLES / FILES[pack]).read_text(encoding="utf-8")
    assert old in text
    (tmp_path / "raw.csv").write_text(text.replace(old, new), encoding="utf-8")
    with pytest.raises(Refused) as refused:
        build(on(pack, tmp_path / "raw.csv"), Catalog(tmp_path / "lake"))
    assert rule in refused.value.receipt["rules"]


def test_a_cut_answer_of_the_map_server_is_refused(tmp_path):
    answer = json.loads((SAMPLES / FILES[VIENNA]).read_text(encoding="utf-8")) | {"numberMatched": 9999}
    (tmp_path / "raw.json").write_text(json.dumps(answer))
    with pytest.raises(duckdb.Error, match="only a part"):
        build(on(VIENNA, tmp_path / "raw.json"), Catalog(tmp_path / "lake"))


def test_geoparquet_is_read_by_programs_that_are_not_duckdb(tmp_path):
    geopandas, pyproj = pytest.importorskip("geopandas"), pytest.importorskip("pyproj")
    parquet, shapely = pytest.importorskip("pyarrow.parquet"), pytest.importorskip("shapely")
    catalog, asset, receipt = published(tmp_path, VIENNA)
    output = tmp_path / "tile.parquet"
    rows = export(catalog, asset.id, output, meta=asset.meta)
    given = json.loads((SAMPLES / FILES[VIENNA]).read_text(encoding="utf-8"))["features"]
    shapes = {f["properties"]["FMZK_ID"]: shapely.from_geojson(json.dumps(f["geometry"])) for f in given}

    frame = geopandas.read_parquet(output)
    assert rows == len(frame) == len(given) == receipt["rows"]
    assert frame.crs == pyproj.CRS("OGC:CRS84") and frame.crs.axis_info[0].direction == "east"
    assert all(shape.equals_exact(shapes[part], 0) for part, shape in zip(frame.part_id, frame.geometry, strict=True))
    assert set(frame.geometry.geom_type) == {"Polygon", "MultiPolygon"}

    keys = parquet.read_schema(output).metadata
    geo, metron = json.loads(keys[b"geo"]), json.loads(keys[b"metron"])
    column = geo["columns"][geo["primary_column"]]
    assert geo["version"] == "1.1.0" and column["encoding"] == "WKB"
    assert column["geometry_types"] == ["MultiPolygon", "Polygon"]
    assert column["bbox"] == list(frame.total_bounds)
    assert (metron["snapshot_id"], metron["data_sha256"]) == (receipt["snapshot_id"], receipt["data_sha256"])
    assert metron["vintage"] == catalog.snapshot(asset.id)["recorded_at"] + "Z"
    assert metron["licence"] == "CC BY 4.0"


def test_a_tile_for_chora(tmp_path):
    """Its importer wants the snapshot, a CRS, an id, a height above zero and a shape for each building."""
    catalog, parts, _ = published(tmp_path, VIENNA)
    receipt = build(replace(load(PACKS / "geospatial_tiles/vienna_josefstadt_heights"), min_rows=1), catalog)
    output = tmp_path / "tile.parquet"
    export(catalog, receipt["asset"], output)
    keys = duckdb.execute("SELECT decode(value) FROM parquet_kv_metadata(?) WHERE decode(key) = 'snapshot_id'",
                          [str(output)]).fetchall()
    assert keys == [(receipt["snapshot_id"],)]
    stands = duckdb.execute(f"SELECT part_id, round(eaves_height - ground_height, 2) FROM '{catalog.path(parts.id)}' "
                            "WHERE underside_height IS NULL AND eaves_height > ground_height ORDER BY 1").fetchall()
    assert stands and duckdb.execute(f"SELECT id, height FROM '{output}' ORDER BY id").fetchall() == stands
    assert duckdb.execute(f"SELECT count(*) FROM '{output}' WHERE geometry IS NULL").fetchall() == [(0,)]


def test_the_reference_system_is_the_registered_one():
    pyproj = pytest.importorskip("pyproj")
    assert pyproj.CRS.from_json_dict(CRS84).equals(pyproj.CRS("OGC:CRS84"))


def test_the_same_snapshot_gives_the_same_bytes_without_an_extension(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))  # nothing installed there, and nothing may appear
    catalog, asset, _ = published(tmp_path, VIENNA)
    for name in ("a", "b"):
        export(catalog, asset.id, tmp_path / name, meta=asset.meta)
    assert (tmp_path / "a").read_bytes() == (tmp_path / "b").read_bytes()
    assert not list((tmp_path / "home").rglob("*.duckdb_extension"))


def test_a_table_without_shapes_is_no_map(tmp_path):
    catalog, asset, _ = published(tmp_path, EQUITIES)
    with pytest.raises(CatalogError, match="no column geometry"):
        export(catalog, asset.id, tmp_path / "x")
