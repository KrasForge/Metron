"""Tests for ADR-008 / NOESIS-3103: decimal taxonomy metadata on shipped assets, packs, and private vaults."""

from __future__ import annotations

import tomllib
from pathlib import Path

import pytest

from metron import cli, packs
from metron.compiler.consumers import load_all
from metron.contract import ContractError, define, load, save

ROOT = Path(__file__).parents[2]
ASSETS_DIR = ROOT / "assets"
CONSUMERS_DIR = ROOT / "consumers"

EXPECTED_PUBLIC_MAPPINGS = {
    "d000_identifiers": ("000", "000", "d000_identifiers"),
    "eurostat_unemployment": ("300", "330", "d330_economics_markets"),
    "eurostat_house_prices": ("300", "330", "d330_economics_markets"),
    "macro_vintages": ("300", "330", "d330_economics_markets"),
    "market_equities": ("300", "330", "d330_economics_markets"),
    "vienna_josefstadt_buildings": ("700", "710", "d710_urban_spatial_planning"),
    "vienna_josefstadt_heights": ("700", "710", "d710_urban_spatial_planning"),
}


def test_shipped_public_assets_have_adr_008_decimal_mappings():
    assets, wrong = cli.find([ASSETS_DIR])
    assert not wrong
    assert set(assets) == set(EXPECTED_PUBLIC_MAPPINGS)
    for asset_id, (expected_class, expected_division, expected_id) in EXPECTED_PUBLIC_MAPPINGS.items():
        asset = assets[asset_id]
        assert asset.id == asset_id
        assert asset.decimal_class == expected_class
        assert asset.decimal_division == expected_division
        assert asset.decimal_id == expected_id


def test_noesis_consumer_contract_remains_backward_compatible():
    assets, wrong = cli.find([ASSETS_DIR])
    assert not wrong
    consumers = {c.name: c for c in load_all(CONSUMERS_DIR)}
    assert "noesis" in consumers
    noesis = consumers["noesis"]
    assert {need.asset for need in noesis.needs} == {"macro_vintages"}
    macro = assets["macro_vintages"]
    assert macro.id == "macro_vintages"
    assert macro.decimal_id == "d330_economics_markets"
    macro_cols = {c.name: c.type for c in macro.columns}
    for need in noesis.needs:
        assert macro_cols[need.column] == need.type


def test_owner_private_personal_ledgers_never_have_decimal_pack_mapping():
    personal_dir = ASSETS_DIR / "personal_ledgers"
    templates = sorted(personal_dir.rglob("asset.template.toml"))
    assert len(templates) == 2
    for template in templates:
        raw = tomllib.loads(template.read_text(encoding="utf-8"))
        assert "decimal_id" not in raw
        assert "decimal_class" not in raw
        assert "decimal_division" not in raw
        meta = raw.get("meta", {})
        assert "decimal_id" not in meta
        assert "decimal_class" not in meta
        assert "decimal_division" not in meta
        asset = define(raw, None, template.parent, template)
        assert asset.decimal_id is None
        assert asset.decimal_class is None
        assert asset.decimal_division is None


@pytest.mark.parametrize(
    ("asset_id", "meta", "subdir"),
    [
        ("personal_ledger", {"licence": "public"}, "ledger"),
        ("personal_ledgers", {"licence": "public"}, "ledger"),
        ("my_vault", {"licence": "private: personal data of one owner"}, "vault"),
        ("my_vault", {"private": True}, "vault"),
        ("my_vault", {"gate": "private"}, "vault"),
        ("custom_table", {}, "personal_ledgers/custom"),
    ],
)
def test_assigning_decimal_mapping_to_private_asset_is_refused(tmp_path, asset_id, meta, subdir):
    raw = {
        "id": asset_id,
        "title": "Owner private ledger",
        "version": 1,
        "key": ["id"],
        "decimal_class": "300",
        "decimal_division": "330",
        "decimal_id": "d330_economics_markets",
        "source": {"path": "rows.csv", "format": "csv"},
        "columns": [{"name": "id", "type": "text", "required": True}],
        "meta": meta,
    }
    target_dir = tmp_path / subdir
    with pytest.raises(ContractError, match="owner-private"):
        define(raw, None, target_dir, target_dir / "asset.toml")


@pytest.mark.parametrize(
    "bad_fields",
    [
        {"decimal_class": "330"},
        {"decimal_class": "3"},
        {"decimal_division": "33"},
        {"decimal_division": "abc"},
        {"decimal_id": "economics_markets"},
        {"decimal_id": "d33*"},
        {"decimal_class": "300", "decimal_division": "710"},
        {"decimal_division": "330", "decimal_id": "d710_urban_spatial_planning"},
        {"decimal_class": "300", "decimal_id": "d710_urban_spatial_planning"},
    ],
)
def test_invalid_or_inconsistent_decimal_metadata_is_refused(tmp_path, bad_fields):
    raw = {
        "id": "demo_table",
        "title": "Demo table",
        "version": 1,
        "key": ["id"],
        "source": {"path": "rows.csv", "format": "csv"},
        "columns": [{"name": "id", "type": "text", "required": True}],
        **bad_fields,
    }
    with pytest.raises(ContractError):
        define(raw, None, tmp_path, tmp_path / "asset.toml")


def test_decimal_pack_loader_derives_and_roundtrips_decimal_metadata(tmp_path):
    pack_dir = tmp_path / "packs" / "areas" / "d330_economics_markets"
    (pack_dir / "sql").mkdir(parents=True)
    (pack_dir / "rows.csv").write_text("id\n1\n", encoding="utf-8")
    (pack_dir / "sql" / "10_bronze.sql").write_text("SELECT * FROM raw", encoding="utf-8")
    (pack_dir / "sources.toml").write_text(
        'pack_api = "v1"\n'
        'area = "d330_economics_markets"\n'
        '[[tables]]\n'
        'id = "macro_series"\n'
        'title = "Macro series"\n'
        'version = 1\n'
        'key = ["id"]\n'
        'source = {path = "rows.csv", format = "csv"}\n'
        'columns = [{name = "id", type = "integer", required = true}]\n',
        encoding="utf-8",
    )

    loaded_pack = packs.read(pack_dir)
    assert loaded_pack.decimal_id == "d330_economics_markets"
    assert loaded_pack.decimal_division == "330"
    assert loaded_pack.decimal_class == "300"
    assert len(loaded_pack.assets) == 1
    asset = loaded_pack.assets[0]
    assert asset.decimal_id == "d330_economics_markets"
    assert asset.decimal_division == "330"
    assert asset.decimal_class == "300"

    saved_dir = tmp_path / "saved"
    saved_dir.mkdir()
    save(asset, saved_dir)
    reloaded = load(saved_dir)
    assert reloaded.decimal_id == "d330_economics_markets"
    assert reloaded.decimal_division == "330"
    assert reloaded.decimal_class == "300"
