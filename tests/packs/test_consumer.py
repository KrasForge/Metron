"""``metron plan`` knows that Noesis reads macro_vintages, and names it when a change breaks what it reads."""

import shutil
from pathlib import Path

import pytest

from metron.catalog import Catalog
from metron.cli import find
from metron.compiler.consumers import load_all
from metron.refinery import build

pytest.importorskip("sqlglot")
from metron.compiler.plan import plan

ROOT = Path(__file__).parents[2]


@pytest.mark.parametrize(("old", "new", "broken"), [
    (None, None, False),
    ("released_at", "known_from", True),
    ('name = "value"\ntype = "number"', 'name = "value"\ntype = "text"', True),
])
def test_a_change_that_breaks_noesis_is_named(tmp_path, old, new, broken):
    home = tmp_path / "assets" / "macro_vintages"
    shutil.copytree(ROOT / "assets" / "macro_vintages", home)
    shutil.copy(ROOT / "tests" / "packs" / "samples" / "ecb_rtd.csv", home)
    text = (home / "asset.toml").read_text(encoding="utf-8")
    text = "\n".join('path = "ecb_rtd.csv"' if line.startswith("url = ") else line for line in text.splitlines())
    text = text.replace("min_rows = 10000", "min_rows = 1")
    (home / "asset.toml").write_text(text, encoding="utf-8")
    catalog = Catalog(tmp_path / "lake")
    build(find([tmp_path / "assets"])[0]["macro_vintages"], catalog)
    if old:
        assert old in text
        (home / "asset.toml").write_text(text.replace(old, new), encoding="utf-8")
        sql = (home / "transform.sql").read_text(encoding="utf-8")
        (home / "transform.sql").write_text(sql.replace(f"AS {old}", f"AS {new}"), encoding="utf-8")
    assets, wrong = find([tmp_path / "assets"])
    found = plan(assets, catalog, load_all(ROOT / "consumers"))
    assert not wrong and found.breaks is broken
    assert not found.graph["macro_vintages"].unknown  # each column is followed to the source
    assert {i.name for i in found.consumers if i.effect == "breaks"} == ({"noesis"} if broken else set())
