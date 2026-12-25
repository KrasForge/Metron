"""Compliance tests for #69: imported/ purged, .mise.toml duckdb, Python >=3.12, 2.5GB memory default, wap_receipt schema."""

from __future__ import annotations

import argparse
import importlib
import json
import pkgutil
import shutil
import tomllib
from pathlib import Path

import jsonschema
import pytest

from metron import commands, packs
from metron.catalog import Catalog
from metron.refinery import Refused, build
from metron.wap import receipts

REPO = Path(__file__).resolve().parents[1]
DEMO_PACK = Path(__file__).parent / "fixtures/demo_pack/areas/demo"


def test_legacy_imported_tree_is_removed():
    assert not (REPO / "imported").exists()


def test_mise_and_pyproject_align_with_spec():
    mise = tomllib.loads((REPO / ".mise.toml").read_text(encoding="utf-8"))
    assert "duckdb" in mise["tools"]
    assert "uv" in mise["tools"] and "python" in mise["tools"]

    pyproject = tomllib.loads((REPO / "pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["project"]["requires-python"] == ">=3.12"
    assert pyproject["tool"]["mypy"]["python_version"] == "3.12"


def test_cli_memory_default_fallback_is_2_5gb(monkeypatch):
    monkeypatch.delenv("METRON_DUCKDB_MEM", raising=False)
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    for module in pkgutil.iter_modules(commands.__path__):
        importlib.import_module(f"{commands.__name__}.{module.name}").add(sub)

    for argv in (
        ["backfill"],
        ["match"],
        ["audit", "snap-1"],
        ["diff", "snap-1", "snap-2"],
    ):
        ns = parser.parse_args(argv)
        assert ns.memory == "2.5GB", f"{argv} defaulted to {ns.memory!r}"

    # Verify top-level build and orchestrate subparsers also default to 2.5GB.
    cli_text = (REPO / "src/metron/cli.py").read_text(encoding="utf-8")
    assert '"METRON_DUCKDB_MEM", "2.5GB"' in cli_text
    assert '"METRON_DUCKDB_MEM", "2GB"' not in cli_text


def test_root_schemas_and_wap_receipt_schema_validate_real_receipts(tmp_path, monkeypatch):
    schemas_dir = REPO / "schemas"
    assert schemas_dir.is_dir()
    for name in (
        "metron.sources-v1.json",
        "metron.match-v1.json",
        "metron.monitors-v1.json",
        "metron.manifest-v1.json",
        "wap_receipt.json",
    ):
        assert (schemas_dir / name).is_file(), f"missing schema {name}"

    schema = json.loads((schemas_dir / "wap_receipt.json").read_text(encoding="utf-8"))
    jsonschema.Draft202012Validator.check_schema(schema)
    validator = jsonschema.Draft202012Validator(schema)

    shutil.copytree(DEMO_PACK, tmp_path / "demo")
    pack = packs.read(tmp_path / "demo")
    catalog = Catalog(tmp_path / "lake")

    # 1. Unsigned published receipt
    published = build(pack.assets[0], catalog)
    validator.validate(published)
    disk_receipt = json.loads((catalog.path(pack.assets[0].id).parent / "receipt.json").read_text(encoding="utf-8"))
    validator.validate(disk_receipt)

    # 2. Unchanged receipt
    unchanged = build(pack.assets[0], catalog)
    assert unchanged["status"] == "unchanged"
    validator.validate(unchanged)

    # 3. Signed published receipt (second asset in pack)
    monkeypatch.setenv(receipts.KEY, "s" * 40)
    signed = build(pack.assets[1], catalog)
    assert signed["signature"] is not None
    validator.validate(signed)

    # 4. Refused receipt (violating contract: negative revenue + invalid type)
    bad_csv = tmp_path / "demo/data/firms.csv"
    bad_csv.write_text(
        "ID,Name,Country,VAT,Revenue,Listed,Status\nF1,Only One,AT,ATU1,-50,2020-01-01,active\n",
        encoding="utf-8",
    )
    with pytest.raises(Refused) as err:
        build(pack.assets[0], catalog)
    validator.validate(err.value.receipt)

    # 5. Invalid receipt fails schema validation
    broken = dict(published)
    broken["contract"] = "wrong-contract"
    with pytest.raises(jsonschema.ValidationError):
        validator.validate(broken)
