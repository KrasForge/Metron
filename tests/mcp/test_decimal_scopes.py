"""Unit and sabotage tests for ADR-008 / NOESIS-3102 decimal prefix wildcard MCP scopes."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from metron.catalog import Catalog, CatalogError
from metron.cli import find
from metron.cli import main as cli_main
from metron.contract import Asset, Column
from metron.mcp import server
from metron.mcp.access import (
    MATERIALIZE,
    READ,
    Caller,
    Denied,
    Tokens,
    is_decimal_wildcard,
    known_scopes,
    match_decimal_wildcard,
    namespaces,
)
from metron.mcp.tools import Lake
from metron.orchestrator import Ledger

ROOT = Path(__file__).parents[2]
ASSETS_DIR = ROOT / "assets"
TOOLS = {tool.name: tool for tools in server.SURFACES.values() for tool in tools}


def _make_asset(
    asset_id: str,
    directory: Path,
    *,
    pack: str | None = None,
    decimal_id: str | None = None,
    decimal_class: str | None = None,
    decimal_division: str | None = None,
) -> Asset:
    return Asset(
        id=asset_id,
        title=f"{asset_id} title",
        directory=directory,
        version=1,
        columns=(Column("id", "text", required=True),),
        key=("id",),
        source={"path": "rows.csv", "format": "csv"},
        pack=pack,
        decimal_id=decimal_id,
        decimal_class=decimal_class,
        decimal_division=decimal_division,
    )


# ---------------------------------------------------------------------------
# Strict decimal wildcard grammar & sabotage tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("pattern", ["d0*", "d3*", "d00*", "d33*", "d71*", "d330*", "d330_*", "d330_econ*"])
def test_valid_decimal_wildcards_are_accepted(pattern):
    assert is_decimal_wildcard(pattern)
    assert known_scopes([f"metron:materialize:{pattern}"]) == {f"metron:materialize:{pattern}"}
    assert known_scopes([f"metron:read:{pattern}"]) == {f"metron:read:{pattern}"}


@pytest.mark.parametrize(
    "bad",
    [
        "*",
        "**",
        "d*",
        "foo*",
        "personal*",
        "../d33*",
        "d33/..",
        "d3300*",
        "d33*x",
        "d33**",
        "D33*",
        "d3_*",
        "d33_*",
        "d33",
        "d330_economics_markets",
        "",
        "d33* ",
        " d33*",
    ],
)
def test_non_decimal_and_overly_broad_wildcards_fail_closed_in_matcher(bad):
    assert not is_decimal_wildcard(bad)
    for target in (
        "d330_economics_markets",
        "d710_urban_spatial_planning",
        "d005_software_security",
        "d330",
        "personal_ledgers",
        "personal_ledger",
    ):
        assert not match_decimal_wildcard(bad, target)


@pytest.mark.parametrize(
    "bad_scope",
    [
        "metron:*",
        "metron:read:",
        "metron:read:*",
        "metron:read:**",
        "metron:read:d*",
        "metron:read:foo*",
        "metron:read:personal*",
        "metron:read:../d33*",
        "metron:read:d3300*",
        "metron:read:d33*extra",
        "metron:materialize:",
        "metron:materialize:**",
        "metron:materialize:d*",
        "metron:materialize:foo*",
        "metron:materialize:personal*",
        "metron:materialize:../d33*",
        "metron:materialize:d3300*",
        "metron:materialize:d33*extra",
        "metron:materialize:D33*",
        "metron:materialize:d3_*",
        "metron:materialize:d33_*",
        "metron:materialize:a/b",
    ],
)
def test_known_scopes_refuses_sabotage_and_non_decimal_wildcards(bad_scope):
    with pytest.raises(ValueError, match="there is no scope"):
        known_scopes([bad_scope])


def test_tokens_file_with_sabotage_wildcard_fails_closed(tmp_path):
    token = "t" * 40
    for bad_scope in ("metron:read:*", "metron:materialize:d*", "metron:materialize:personal*", "metron:materialize:../d33*"):
        path = tmp_path / "tokens.json"
        path.touch(mode=0o600)
        path.write_text(json.dumps({token: {"client_id": "bad", "scopes": [bad_scope]}}), encoding="utf-8")
        with pytest.raises(CatalogError, match="there is no scope"):
            Tokens(path)


def test_caller_constructed_directly_with_sabotage_scopes_fails_closed(tmp_path):
    econ = _make_asset(
        "macro_vintages",
        tmp_path / "macro_vintages",
        decimal_id="d330_economics_markets",
        decimal_class="300",
        decimal_division="330",
    )
    private = _make_asset("personal_ledger", tmp_path / "personal_ledgers" / "ledger")

    for sabotage in (
        "metron:read:*",
        "metron:read:**",
        "metron:read:d*",
        "metron:read:personal*",
        "metron:read:../d33*",
        "metron:materialize:**",
        "metron:materialize:d*",
        "metron:materialize:foo*",
        "metron:materialize:personal*",
        "metron:materialize:../d33*",
    ):
        attacker = Caller("attacker", frozenset({sabotage}))
        assert not attacker.has(READ)
        assert not attacker.has(MATERIALIZE)
        assert not attacker.may_read("macro_vintages", econ)
        assert not attacker.may_read("d330_economics_markets")
        assert not attacker.may_read("personal_ledgers", private)
        assert not attacker.may_build("macro_vintages", econ)
        assert not attacker.may_build("d330_economics_markets")
        assert not attacker.may_build("personal_ledgers", private)


# ---------------------------------------------------------------------------
# Shipped Metron assets + pack + owner-private isolation
# ---------------------------------------------------------------------------


def test_d33_wildcard_grants_d330_pack_and_shipped_assets_and_denies_d710_and_personal(tmp_path):
    shipped, wrong = find([ASSETS_DIR])
    assert not wrong
    ns = namespaces(shipped, [ASSETS_DIR])
    personal = _make_asset("personal_ledger", tmp_path / "personal_ledgers" / "csv_camt")
    law = _make_asset(
        "eu_statutes",
        tmp_path / "areas" / "d340_law_jurisprudence",
        pack="d340_law_jurisprudence",
        decimal_id="d340_law_jurisprudence",
        decimal_class="300",
        decimal_division="340",
    )

    for scope_pattern in ("d33*", "d330*", "d330_*", "d330_econ*", "d330_economics_markets"):
        caller = Caller(
            "econ-agent",
            known_scopes([f"metron:read:{scope_pattern}", f"metron:materialize:{scope_pattern}"]),
        )
        # Matches decimal pack ID directly.
        assert caller.may_read("d330_economics_markets")
        assert caller.may_build("d330_economics_markets")
        # Matches all 4 shipped d330 public assets.
        for asset_id in ("eurostat_unemployment", "eurostat_house_prices", "macro_vintages", "market_equities"):
            assert caller.may_read(ns[asset_id], shipped[asset_id])
            assert caller.may_build(ns[asset_id], shipped[asset_id])
        # Denies d710 urban spatial planning pack, d000 identifiers crosswalk, & both shipped Vienna assets.
        assert not caller.may_read("d710_urban_spatial_planning")
        assert not caller.may_build("d710_urban_spatial_planning")
        assert not caller.may_read(ns["d000_identifiers"], shipped["d000_identifiers"])
        assert not caller.may_build(ns["d000_identifiers"], shipped["d000_identifiers"])
        for asset_id in ("vienna_josefstadt_buildings", "vienna_josefstadt_heights"):
            assert not caller.may_read(ns[asset_id], shipped[asset_id])
            assert not caller.may_build(ns[asset_id], shipped[asset_id])

    for id_scope in ("d0*", "d00*", "d000*", "d000_identifiers", "identifiers"):
        id_caller = Caller("id-agent", known_scopes([f"metron:read:{id_scope}", f"metron:materialize:{id_scope}"]))
        assert id_caller.may_read(ns["d000_identifiers"], shipped["d000_identifiers"])
        assert id_caller.may_build(ns["d000_identifiers"], shipped["d000_identifiers"])
        assert not id_caller.may_read(ns["macro_vintages"], shipped["macro_vintages"])
        assert not id_caller.may_read("personal_ledgers", personal)
        # Denies neighbouring division d340 in the same 300 class.
        assert not caller.may_read("d340_law_jurisprudence", law)
        assert not caller.may_build("d340_law_jurisprudence", law)
        # Denies owner-private personal_ledgers.
        assert not caller.may_read("personal_ledgers", personal)
        assert not caller.may_build("personal_ledgers", personal)


def test_class_wildcard_d3_matches_class_300_only_and_d30_does_not_leak_to_d330():
    shipped, wrong = find([ASSETS_DIR])
    assert not wrong
    ns = namespaces(shipped, [ASSETS_DIR])

    class_300 = Caller("social-sciences", known_scopes(["metron:materialize:d3*"]))
    assert class_300.may_build("d330_economics_markets")
    assert class_300.may_build("d340_law_jurisprudence")
    assert class_300.may_build(ns["macro_vintages"], shipped["macro_vintages"])
    assert not class_300.may_build("d710_urban_spatial_planning")
    assert not class_300.may_build(ns["vienna_josefstadt_buildings"], shipped["vienna_josefstadt_buildings"])
    assert not class_300.may_build("personal_ledgers")

    # d30* must NOT match d330_economics_markets even though decimal_class == "300".
    div_300 = Caller("sociology-only", known_scopes(["metron:materialize:d30*"]))
    assert div_300.may_build("d300_sociology_demographics")
    assert not div_300.may_build("d330_economics_markets")
    assert not div_300.may_build(ns["macro_vintages"], shipped["macro_vintages"])


def test_decimal_wildcard_never_matches_non_decimal_prefix_spoof():
    caller = Caller("spoof-check", known_scopes(["metron:materialize:d3*"]))
    assert not caller.may_build("d3_private")
    assert not caller.may_build("d33_private")
    assert caller.may_build("d300")  # valid 3-digit division d300 matches d3*
    assert not caller.may_build("d330_UPPER")


# ---------------------------------------------------------------------------
# End-to-end MCP server.call() enforcement for decimal scopes
# ---------------------------------------------------------------------------


def _build_decimal_lake(tmp_path: Path) -> Lake:
    assets_root = tmp_path / "assets"

    def write_asset(rel_dir: str, asset_id: str, extra_header: str = "", extra_meta: str = "") -> None:
        folder = assets_root / rel_dir
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "rows.csv").write_text("part,val\nP01,10\nP02,20\n", encoding="utf-8")
        (folder / "asset.toml").write_text(
            f'id = "{asset_id}"\n'
            f'title = "{asset_id} title"\n'
            f"version = 1\n"
            f'key = ["part"]\n'
            f"{extra_header}"
            f'[source]\npath = "rows.csv"\nformat = "csv"\n'
            f'[[columns]]\nname = "part"\ntype = "text"\nrequired = true\n'
            f'[[columns]]\nname = "val"\ntype = "integer"\nrequired = true\n'
            f'[partitions]\ncolumn = "part"\nvalues = ["P01", "P02"]\n'
            f"[meta]\n{extra_meta}",
            encoding="utf-8",
        )

    write_asset(
        "economics/eurostat_unemployment",
        "eurostat_unemployment",
        'decimal_class = "300"\ndecimal_division = "330"\ndecimal_id = "d330_economics_markets"\n',
    )
    write_asset(
        "macro_vintages",
        "macro_vintages",
        'decimal_class = "300"\ndecimal_division = "330"\ndecimal_id = "d330_economics_markets"\n',
    )
    write_asset(
        "geospatial_tiles/vienna_josefstadt_buildings",
        "vienna_josefstadt_buildings",
        'decimal_class = "700"\ndecimal_division = "710"\ndecimal_id = "d710_urban_spatial_planning"\n',
    )
    write_asset(
        "personal_ledgers/ledger",
        "personal_ledger",
        extra_meta='licence = "private: personal data of one owner"\n',
    )

    assert (
        cli_main(
            [
                "--assets",
                str(assets_root),
                "--root",
                str(tmp_path / "lake"),
                "build",
                "eurostat_unemployment",
                "macro_vintages",
                "vienna_josefstadt_buildings",
                "personal_ledger",
            ]
        )
        == 0
    )
    assets, wrong = find([assets_root])
    assert not wrong
    catalog = Catalog(tmp_path / "lake")
    return Lake(
        assets,
        wrong,
        catalog,
        Ledger(catalog.root),
        namespaces(assets, [assets_root]),
        tmp_path / "consumers",
        max_partitions_per_call=24,
    )


def test_mcp_tools_enforce_decimal_read_and_materialize_scopes_end_to_end(tmp_path):
    lake = _build_decimal_lake(tmp_path)
    econ = Caller("econ", known_scopes(["metron:read:d33*", "metron:materialize:d33*"]))

    # list_assets_and_lineage only exposes d33* assets to an econ-scoped caller.
    listed = server.call(lake, econ, TOOLS["list_assets_and_lineage"], "list_assets_and_lineage", {})
    assert {row["asset"] for row in listed["assets"]} == {"eurostat_unemployment", "macro_vintages"}
    for row in listed["assets"]:
        assert row["decimal_id"] == "d330_economics_markets"
        assert row["decimal_class"] == "300"
        assert row["decimal_division"] == "330"

    # Reading & querying d330 assets succeeds.
    contract = server.call(
        lake, econ, TOOLS["get_contract_and_schema"], "get_contract_and_schema", {"asset": "macro_vintages"}
    )
    assert contract["decimal_id"] == "d330_economics_markets"

    snap = lake.catalog.snapshot("macro_vintages")["snapshot_id"]
    queried = server.call(
        lake,
        econ,
        TOOLS["query_published_vintage"],
        "query_published_vintage",
        {"asset": "macro_vintages", "sql": "SELECT count(*) FROM macro_vintages", "snapshot_id": snap},
    )
    assert queried["rows"] == [[2]]

    # Planning and executing a backfill on d330 assets succeeds via d33* wildcard.
    planned = server.call(
        lake,
        econ,
        TOOLS["plan_backfill"],
        "plan_backfill",
        {"assets": "eurostat_unemployment,macro_vintages", "range": "P01..P02"},
    )
    assert planned["would_be_refused"] == []
    executed = server.call(
        lake, econ, TOOLS["execute_backfill"], "execute_backfill", {"plan_token": planned["plan_token"]}
    )
    assert executed["state"] == "QUEUED"

    # Previewing a source-backed d330 asset succeeds via d33* wildcard.
    previewed = server.call(
        lake,
        econ,
        TOOLS["preview_transform_branch"],
        "preview_transform_branch",
        {"asset": "eurostat_unemployment", "transform": "SELECT part, CAST(val AS BIGINT) + 1 AS val FROM raw"},
    )
    assert previewed["proposed"]["approved"]

    # inspect_partition_matrix filters down to d33* assets only.
    matrix_res = server.call(
        lake, econ, TOOLS["inspect_partition_matrix"], "inspect_partition_matrix", {}
    )
    assert {row["asset"] for row in matrix_res["assets"]} == {"eurostat_unemployment", "macro_vintages"}

    # Reading, querying, previewing, and planning d710 & owner-private personal_ledger are all DENIED.
    for forbidden in ("vienna_josefstadt_buildings", "personal_ledger"):
        with pytest.raises(server.ToolError, match="may not do this"):
            server.call(
                lake, econ, TOOLS["get_contract_and_schema"], "get_contract_and_schema", {"asset": forbidden}
            )
        bad_snap = lake.catalog.snapshot(forbidden)["snapshot_id"]
        with pytest.raises(server.ToolError, match="may not do this"):
            server.call(
                lake,
                econ,
                TOOLS["query_published_vintage"],
                "query_published_vintage",
                {"asset": forbidden, "sql": f"SELECT count(*) FROM {forbidden}", "snapshot_id": bad_snap},
            )
        with pytest.raises(server.ToolError, match="may not do this"):
            server.call(
                lake,
                econ,
                TOOLS["preview_transform_branch"],
                "preview_transform_branch",
                {"asset": forbidden, "transform": "SELECT part, val FROM raw"},
            )
        with pytest.raises(server.ToolError, match="may not do this"):
            server.call(
                lake, econ, TOOLS["plan_backfill"], "plan_backfill", {"assets": forbidden, "range": "P01..P02"}
            )

    # Global reader with metron:materialize:d33* can plan d710/personal_ledger, sees refusal, and execute is DENIED.
    read_all_build_d33 = Caller("mixed", known_scopes(["metron:read", "metron:materialize:d33*"]))
    for forbidden, expected_ns in (
        ("vienna_josefstadt_buildings", "geospatial_tiles"),
        ("personal_ledger", "personal_ledgers"),
    ):
        plan_res = server.call(
            lake,
            read_all_build_d33,
            TOOLS["plan_backfill"],
            "plan_backfill",
            {"assets": forbidden, "range": "P01..P02"},
        )
        assert plan_res["would_be_refused"] == [f"needs the scope metron:materialize:{expected_ns}"]
        with pytest.raises(server.ToolError, match=f"metron:materialize:{expected_ns}"):
            server.call(
                lake,
                read_all_build_d33,
                TOOLS["execute_backfill"],
                "execute_backfill",
                {"plan_token": plan_res["plan_token"]},
            )
        with pytest.raises(Denied, match=f"metron:materialize:{expected_ns}"):
            read_all_build_d33.need_build_assets([forbidden], lake.namespaces, lake.assets)
