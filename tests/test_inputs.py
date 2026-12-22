"""Assets that read other assets."""

import json

import duckdb
import pytest

from metron.catalog import Catalog, CatalogError
from metron.contract import ContractError, load
from metron.refinery import build

BASE = '''id = "{id}"
title = "{id}"
version = 1
key = ["k"]
{origin}
[[columns]]
name = "k"
type = "integer"
[[columns]]
name = "v"
type = "integer"
'''


def define(root, name, origin, sql=None, rows=None):
    home = root / name
    home.mkdir(exist_ok=True)
    (home / "asset.toml").write_text(BASE.format(id=name, origin=origin))
    if sql:
        (home / "transform.sql").write_text(sql)
    if rows:
        (home / "rows.csv").write_text("k,v\n" + rows)
    return load(home)


FILE, READS = '[source]\npath = "rows.csv"\nformat = "csv"', '[inputs]\nups = "bronze"'


def test_an_asset_reads_the_published_table_of_another(tmp_path):
    catalog = Catalog(tmp_path / "lake")
    gold = define(tmp_path, "gold", READS, "SELECT k, v * 10 AS v FROM ups")
    with pytest.raises(CatalogError, match="bronze has no published snapshot"):
        build(gold, catalog)
    first = build(define(tmp_path, "bronze", FILE, rows="1,2\n"), catalog)
    receipt = build(gold, catalog)
    assert duckdb.execute(f"FROM '{catalog.path('gold')}'").fetchall() == [(1, 20)]
    assert receipt["source"]["inputs"]["ups"]["snapshot_id"] == first["snapshot_id"]
    stored = catalog.path("gold").with_name("receipt.json")
    assert json.loads(stored.read_text())["source"] == receipt["source"]


@pytest.mark.parametrize(("origin", "sql", "words"), [
    ("", None, "either"), (FILE + "\n" + READS, "FROM ups", "either"), (READS, None, "transform.sql"),
    ('[inputs]\nme = "gold"', "FROM me", "itself"), ('[inputs]\nups = 3', "FROM ups", "asset id"),
])
def test_a_wrong_origin_is_refused(tmp_path, origin, sql, words):
    with pytest.raises(ContractError, match=words):
        define(tmp_path, "gold", origin, sql)
