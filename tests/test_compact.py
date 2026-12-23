"""metron compact keeps what evidence bundles name."""

import json
from datetime import UTC, datetime, timedelta

import pytest

from metron import cli
from metron.catalog import Catalog
from metron.contract import load
from metron.refinery import build

TOML = 'id = "demo"\ntitle = "x"\nversion = 1\nkey = ["id"]\n[source]\npath = "rows.csv"\nformat = "csv"\n' \
       '[[columns]]\nname = "id"\ntype = "integer"\n'


@pytest.fixture
def lake(tmp_path, monkeypatch):
    monkeypatch.delenv("METRON_EVIDENCE_DIR", raising=False)
    (tmp_path / "asset.toml").write_text(TOML)
    found = Catalog(tmp_path / "lake")
    for n in range(1, 5):
        (tmp_path / "rows.csv").write_text("id\n" + "".join(f"{i}\n" for i in range(n)))
        build(load(tmp_path), found, now=datetime.now(UTC) - timedelta(days=400 - n))
    (tmp_path / "bundles/deep").mkdir(parents=True)
    return found


def compact(lake, *more):
    return cli.main(["--assets", str(lake.root / "none"), "--root", str(lake.root), "compact", "--keep", "1", *more])


def left(lake):
    return sorted(p.name for p in (lake.root / "demo/snapshots").iterdir())


def test_cited_snapshots_stay(lake, tmp_path):
    first, second, third, last = left(lake)
    bundle = {"contract": "noesis-evidence-bundle-v1", "objects": [{"locator": f"file:///x/demo/snapshots/{second}/data.parquet"}]}
    (tmp_path / "bundles/deep/one.json").write_text(json.dumps(bundle))
    evidence = ("--evidence", str(tmp_path / "bundles"))
    assert compact(lake, *evidence) == 0 and len(left(lake)) == 4  # it only says what it would do
    assert compact(lake, *evidence, "--apply") == 0 and left(lake) == [second, last]
    assert lake.path("demo", (datetime.now(UTC) - timedelta(days=397, hours=12)).isoformat()).parent.name == second
    assert first != third


def test_a_bundle_that_cannot_be_read_stops_it(lake, tmp_path):
    (tmp_path / "bundles/bad.json").write_text("{")
    assert compact(lake, "--evidence", str(tmp_path / "bundles"), "--apply") == 2
    assert compact(lake, "--evidence", str(tmp_path / "nowhere"), "--apply") == 2 and len(left(lake)) == 4
    assert compact(lake, "--apply") == 0 and len(left(lake)) == 1
