"""Comprehensive tests for ADR-0017 (METRON-180 / #78): Chora empirical parameter & shock-vector hydrator."""

from __future__ import annotations

import asyncio
import copy
import json
import math
from pathlib import Path
from typing import Any

import duckdb
import pytest
from mcp import types as mcp_types
from mcp.shared.memory import create_connected_server_and_client_session as connect

import metron
from metron import chora_hydrator
from metron.catalog import Catalog
from metron.chora_hydrator import (
    CHORA_MODEL_SCHEMA,
    SOURCE_KIND_METRON,
    SOURCE_KIND_UNBOUND,
    STATUS_BOUND,
    STATUS_UNBOUND,
    DatasetStore,
    HydrationError,
    ParameterBinding,
    ProvenanceTamperError,
    compute_dataset_digest,
    compute_empirical_quantiles,
    compute_provenance_merkle_root,
    compute_query_sha256,
    fit_lognormal,
    fit_student_t,
    format_metron_handle,
    hydrate_chora_model,
    parse_metron_handle,
    verify_hydrated_model_provenance,
)
from metron.cli import find as find_assets
from metron.cli import main as cli_main
from metron.mcp import server, tracing
from metron.mcp.access import Caller, namespaces
from metron.mcp.tools import Lake
from metron.orchestrator import Ledger
from metron.trusted_keys import ACTIVE, HMAC_SHA256, RETIRED, TrustedKey, TrustedKeyRing, parse_utc_timestamp
from metron.wap import receipts

HMAC_SECRET = b"metron-adr0017-wap-attestation-secret-key-0123456789"
ALT_SECRET = b"metron-adr0017-wrong-attestation-secret-key-9876543210"
TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"


def _write_parquet(path: Path, columns_sql: str, rows: list[tuple[Any, ...]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect() as db:
        db.execute(f"CREATE TABLE src ({columns_sql})")
        placeholders = ", ".join(["?"] * len(rows[0]))
        db.executemany(f"INSERT INTO src VALUES ({placeholders})", rows)
        db.execute(f"COPY src TO '{path}' (FORMAT parquet)")
    return path


def _sample_d330_gas_rows() -> list[tuple[int, float, float]]:
    """Deterministic d330 block-level gas price (gwei) and MEV priority fee observations."""
    # Positive heavy-ish right-skewed gas prices with realistic spikes for lognormal / quantiles / shocks.
    gas_gwei = [
        12.4, 13.1, 14.8, 11.9, 15.6, 18.2, 22.5, 19.0, 14.2, 13.7,
        16.1, 25.4, 41.8, 68.5, 32.1, 21.3, 17.4, 15.0, 13.5, 12.8,
        14.0, 16.9, 28.7, 95.2, 142.0, 54.6, 27.3, 19.8, 15.5, 14.1,
    ]
    # Heavy-tailed centered returns/spreads for student_t fitting.
    spread_bps = [
        -1.2, 0.8, 0.4, -0.5, 1.1, -0.9, 0.2, 0.6, -0.3, 1.5,
        -2.1, 0.7, 14.5, -18.2, 1.9, -0.8, 0.3, -0.4, 0.9, -1.1,
        0.5, -0.6, 2.4, 24.0, -29.5, 3.1, -1.4, 0.1, -0.2, 0.6,
    ]
    return [
        (21_000_000 + i, gas, spread)
        for i, (gas, spread) in enumerate(zip(gas_gwei, spread_bps, strict=True))
    ]


def _sample_personal_ledger_rows() -> list[tuple[str, float, str]]:
    """Deterministic monthly personal_ledger cashflow rows (EUR)."""
    return [
        ("2026-01-31", 4200.0, "salary_net"),
        ("2026-02-28", -1650.0, "rent_and_utilities"),
        ("2026-03-31", 4200.0, "salary_net"),
        ("2026-04-30", -2100.0, "quarterly_tax"),
        ("2026-05-31", 4350.0, "salary_plus_dividend"),
        ("2026-06-30", -1720.0, "living_expenses"),
    ]


def _base_chora_manifest() -> dict[str, Any]:
    return {
        "$schema": "https://krasforge.local/schemas/chora.model-v1.json",
        "schema": CHORA_MODEL_SCHEMA,
        "model_id": "alpha_mev_gas_tail_sweep",
        "mode": "discrete_step",
        "determinism": {
            "master_seed": 20261225,
            "trajectories": 4000,
            "fp_contract": "off",
            "reduction": "fixed_tree_4",
        },
        "provenance_policy": {
            "allow_caller_assumed": False,
            "halt_on_unbound": True,
        },
        "parameters": {
            "pool_fee_bps": {
                "type": "u64",
                "value": 30,
                "source_kind": "ast_extracted",
                "source_ref": "repo://Pool/src/Pool.sol#L18",
                "source_digest": "sha256:" + "a" * 64,
                "status": "bound",
            },
            "gas_lognormal": {
                "type": "distribution",
                "status": "unbound",
                "source_kind": "unbound",
            },
            "spread_student_t": {
                "type": "distribution",
                "status": "unbound",
                "source_kind": "unbound",
            },
            "gas_quantiles": {
                "type": "quantiles",
                "status": "unbound",
                "source_kind": "unbound",
            },
            "gas_p95_gwei": {
                "type": "f64",
                "status": "unbound",
                "source_kind": "unbound",
            },
            "d330_gas_shocks": {
                "type": "shock_vector",
                "status": "unbound",
                "source_kind": "unbound",
            },
            "cashflow_series": {
                "type": "shock_vector",
                "status": "unbound",
                "source_kind": "unbound",
            },
            "unmapped_liquidation_threshold": {
                "type": "f64",
                "status": "unbound",
                "source_kind": "unbound",
            },
        },
        "state": {"equity_wad": {"type": "fixed_u256", "init": "100000000000000000000"}},
        "transitions": [],
        "invariants": [],
        "outputs": ["receipt", "min_violating_witness", "quantiles"],
    }


# ---------------------------------------------------------------------------
# 1. Handle parsing, query hashing, and store resolution
# ---------------------------------------------------------------------------


def test_public_exports_and_metron_handle_parsing():
    assert metron.hydrate_chora_model is hydrate_chora_model
    assert metron.verify_hydrated_model_provenance is verify_hydrated_model_provenance
    assert metron.chora_hydrator is chora_hydrator

    sql = "SELECT block_number, gas_gwei FROM d330_gas WHERE gas_gwei > 0"
    digest = compute_query_sha256(sql)
    assert len(digest) == 64
    # Trailing semicolon / surrounding whitespace normalize identically.
    assert compute_query_sha256(f"  {sql};  ") == digest

    uri = format_metron_handle("d330_gas", sql)
    assert uri == f"metron://d330_gas/{digest}"
    parsed = parse_metron_handle(uri)
    assert (parsed.dataset, parsed.query_sha256, parsed.raw) == ("d330_gas", digest, uri)

    for bad in (
        "https://d330_gas/" + digest,
        "metron://../etc/" + digest,
        "metron://d330_gas/not-a-sha256",
        "metron://d330_gas/" + "A" * 64,
        "metron://d330_gas/" + digest + "/extra",
        "metron:///only_hash",
    ):
        with pytest.raises(HydrationError):
            parse_metron_handle(bad)


def test_duckdb_dataset_resolution_and_readonly_sql_guard(tmp_path: Path):
    db_path = tmp_path / "analytics.duckdb"
    with duckdb.connect(str(db_path)) as db:
        db.execute("CREATE TABLE d330_gas (block_number BIGINT, gas_gwei DOUBLE)")
        db.executemany(
            "INSERT INTO d330_gas VALUES (?, ?)",
            [(b, g) for b, g, _ in _sample_d330_gas_rows()],
        )

    store = DatasetStore()
    store.register_duckdb("d330_gas", "d330_gas", db_path=db_path)
    good_sql = "SELECT block_number, gas_gwei FROM d330_gas WHERE block_number >= 21000005"
    handle = store.register_query("d330_gas", good_sql)

    model = {
        "schema": CHORA_MODEL_SCHEMA,
        "model_id": "duckdb_source_test",
        "parameters": {
            "gas_p95": {"type": "f64", "status": "unbound", "source_kind": "unbound"},
        },
    }
    hydrated = hydrate_chora_model(
        model,
        {"gas_p95": ParameterBinding(source_ref=handle, column="gas_gwei", kind="scalar", stat="p95")},
        store,
        hmac_key=HMAC_SECRET,
    )
    assert hydrated["parameters"]["gas_p95"]["status"] == STATUS_BOUND
    assert hydrated["parameters"]["gas_p95"]["value"] > 50.0
    verified = verify_hydrated_model_provenance(hydrated, store, hmac_key=HMAC_SECRET)
    assert verified.valid and verified.verified_parameters == ("gas_p95",)

    # Disallowed SQL (file read / non-SELECT / multi-statement) must fail closed.
    for malicious_sql in (
        "SELECT * FROM read_text('/etc/passwd')",
        "DROP TABLE d330_gas",
        "SELECT * FROM d330_gas; SELECT 1",
    ):
        bad_handle = store.register_query("d330_gas", malicious_sql)
        with pytest.raises(HydrationError):
            hydrate_chora_model(
                model,
                {"gas_p95": {"source_ref": bad_handle, "column": "gas_gwei", "kind": "scalar", "stat": "p95"}},
                store,
                hmac_key=HMAC_SECRET,
            )


# ---------------------------------------------------------------------------
# 2. Statistical estimators: lognormal, student_t, quantiles, shock vectors
# ---------------------------------------------------------------------------


def test_estimators_accuracy_and_fail_closed_edge_cases():
    # Lognormal exact check on exp(y) values.
    logs = [1.0, 2.0, 3.0, 4.0, 5.0]
    ln = fit_lognormal([math.exp(y) for y in logs])
    assert ln["dist"] == "lognormal"
    assert ln["mu"] == pytest.approx(3.0, rel=1e-12)
    assert ln["sigma"] == pytest.approx(math.sqrt(2.5), rel=1e-12)
    assert ln["n"] == 5

    with pytest.raises(HydrationError, match="strictly positive"):
        fit_lognormal([1.0, 0.0, 2.0])
    with pytest.raises(HydrationError, match="at least 2"):
        fit_lognormal([5.0])

    # Student-t on heavy-tailed vs moderate data.
    heavy = [s for _, _, s in _sample_d330_gas_rows()]
    st = fit_student_t(heavy)
    assert st["dist"] == "student_t"
    assert 2.0 < st["df"] < 15.0  # heavy tails captured with low finite df
    assert st["scale"] > 0.0
    assert st["excess_kurtosis"] > 3.0
    assert st["n"] == len(heavy)

    with pytest.raises(HydrationError, match="at least 4"):
        fit_student_t([1.0, 2.0, 3.0])
    with pytest.raises(HydrationError, match="non-zero variance"):
        fit_student_t([5.0, 5.0, 5.0, 5.0])

    # Empirical quantiles table p05/p25/p50/p75/p95/p99.
    q = compute_empirical_quantiles(list(range(1, 101)))
    assert q["p05"] == pytest.approx(5.95, rel=1e-9)
    assert q["p25"] == pytest.approx(25.75, rel=1e-9)
    assert q["p50"] == pytest.approx(50.5, rel=1e-9)
    assert q["p75"] == pytest.approx(75.25, rel=1e-9)
    assert q["p95"] == pytest.approx(95.05, rel=1e-9)
    assert q["p99"] == pytest.approx(99.01, rel=1e-9)
    assert q["p05"] <= q["p25"] <= q["p50"] <= q["p75"] <= q["p95"] <= q["p99"]


# ---------------------------------------------------------------------------
# 3. Full hydration, partial hydration (unbound preservation), determinism
# ---------------------------------------------------------------------------


def test_full_and_partial_hydration_stamping_and_deterministic_merkle_root(tmp_path: Path):
    gas_pq = _write_parquet(
        tmp_path / "d330_gas.parquet",
        "block_number BIGINT, gas_gwei DOUBLE, spread_bps DOUBLE",
        _sample_d330_gas_rows(),
    )
    ledger_pq = _write_parquet(
        tmp_path / "personal_ledger.parquet",
        "entry_date VARCHAR, cashflow_eur DOUBLE, category VARCHAR",
        _sample_personal_ledger_rows(),
    )

    store = DatasetStore()
    store.register_parquet("d330_gas", gas_pq, wap_snapshot_id="snap-d330-001")
    store.register_parquet("personal_ledger", ledger_pq, wap_snapshot_id="snap-ledger-001")

    gas_handle = store.register_query("d330_gas", "SELECT block_number, gas_gwei, spread_bps FROM d330_gas")
    ledger_handle = store.register_query(
        "personal_ledger", "SELECT entry_date, cashflow_eur, category FROM personal_ledger"
    )

    manifest = _base_chora_manifest()
    original_copy = copy.deepcopy(manifest)

    bindings = {
        "gas_lognormal": ParameterBinding(source_ref=gas_handle, column="gas_gwei", kind="lognormal"),
        "spread_student_t": ParameterBinding(source_ref=gas_handle, column="spread_bps", kind="student_t"),
        "gas_quantiles": ParameterBinding(source_ref=gas_handle, column="gas_gwei", kind="quantiles"),
        "gas_p95_gwei": ParameterBinding(source_ref=gas_handle, column="gas_gwei", kind="scalar", stat="p95"),
        "d330_gas_shocks": ParameterBinding(
            source_ref=gas_handle,
            column="gas_gwei",
            kind="shock_vector",
            order_by="block_number",
            transform="pct_change",
        ),
        "cashflow_series": ParameterBinding(
            source_ref=ledger_handle,
            column="cashflow_eur",
            kind="shock_vector",
            order_by="entry_date",
            transform="raw",
        ),
    }

    hydrated = hydrate_chora_model(
        manifest,
        bindings,
        store,
        hmac_key=HMAC_SECRET,
        hmac_key_id="metron-prod-k1",
    )

    # Caller input manifest was NOT mutated in place.
    assert manifest == original_copy

    params = hydrated["parameters"]

    # 1) Pre-existing ast_extracted parameter untouched.
    assert params["pool_fee_bps"]["source_kind"] == "ast_extracted"
    assert params["pool_fee_bps"]["value"] == 30

    # 2) Unmapped unbound slot left strictly untouched (zero-guess law!).
    unmapped = params["unmapped_liquidation_threshold"]
    assert unmapped == {"type": "f64", "status": STATUS_UNBOUND, "source_kind": SOURCE_KIND_UNBOUND}
    assert hydrated["provenance"]["unbound_parameters"] == ["unmapped_liquidation_threshold"]

    # 3) Every hydrated parameter carries full metron_attested provenance + WAP HMAC.
    for key in (
        "gas_lognormal",
        "spread_student_t",
        "gas_quantiles",
        "gas_p95_gwei",
        "d330_gas_shocks",
        "cashflow_series",
    ):
        slot = params[key]
        assert slot["source_kind"] == SOURCE_KIND_METRON
        assert slot["status"] == STATUS_BOUND
        assert slot["source_ref"].startswith("metron://")
        assert slot["source_digest"].startswith("sha256:")
        assert len(slot["wap_hmac_sha256"]) == 64
        assert slot["wap_hmac_key_id"] == "metron-prod-k1"
        assert slot["wap_attestation"]["algorithm"] == HMAC_SHA256
        assert slot["wap_attestation"]["key_id"] == "metron-prod-k1"
        assert slot["wap_attestation"]["hmac_sha256"] == slot["wap_hmac_sha256"]

    # 4) Verify empirical outputs.
    assert params["gas_lognormal"]["value"]["dist"] == "lognormal"
    assert params["gas_lognormal"]["value"]["sigma"] > 0.0
    assert params["spread_student_t"]["value"]["dist"] == "student_t"
    assert params["spread_student_t"]["value"]["df"] > 2.0
    q_val = params["gas_quantiles"]["value"]
    assert {"p05", "p25", "p50", "p75", "p95", "p99"} <= set(q_val)
    assert params["gas_p95_gwei"]["value"] == pytest.approx(q_val["p95"])

    shocks = params["d330_gas_shocks"]["value"]
    assert shocks["kind"] == "shock_vector"
    assert shocks["transform"] == "pct_change"
    assert shocks["length"] == len(_sample_d330_gas_rows()) - 1
    assert shocks["indices"][0] == 21_000_001

    cashflows = params["cashflow_series"]["value"]
    assert cashflows["kind"] == "shock_vector"
    assert cashflows["indices"] == [r[0] for r in _sample_personal_ledger_rows()]
    assert cashflows["values"] == [r[1] for r in _sample_personal_ledger_rows()]

    # 5) Deterministic input_provenance_merkle_root independent of binding dict insertion order.
    reversed_bindings = dict(reversed(list(bindings.items())))
    hydrated_again = hydrate_chora_model(
        manifest,
        reversed_bindings,
        store,
        hmac_key=HMAC_SECRET,
        hmac_key_id="metron-prod-k1",
    )
    assert hydrated["input_provenance_merkle_root"] == hydrated_again["input_provenance_merkle_root"]
    assert hydrated["provenance"]["leaf_count"] == 7  # 6 metron_attested + 1 ast_extracted

    # 6) Verification succeeds (partial allowed by default; require_all_bound fails closed on unmapped slot).
    verified = verify_hydrated_model_provenance(hydrated, store, hmac_key=HMAC_SECRET)
    assert verified.valid is True
    assert verified.input_provenance_merkle_root == hydrated["input_provenance_merkle_root"]
    assert verified.unbound_parameters == ("unmapped_liquidation_threshold",)
    assert len(verified.verified_parameters) == 6

    with pytest.raises(ProvenanceTamperError, match="unbound"):
        verify_hydrated_model_provenance(hydrated, store, hmac_key=HMAC_SECRET, require_all_bound=True)


def test_refuses_unknown_slot_and_protects_existing_bound_slots(tmp_path: Path):
    gas_pq = _write_parquet(
        tmp_path / "d330_gas.parquet",
        "block_number BIGINT, gas_gwei DOUBLE, spread_bps DOUBLE",
        _sample_d330_gas_rows(),
    )
    handle = format_metron_handle("d330_gas")
    manifest = _base_chora_manifest()

    with pytest.raises(HydrationError, match="unknown parameter slot"):
        hydrate_chora_model(
            manifest,
            {"invented_param": {"source_ref": handle, "column": "gas_gwei", "kind": "scalar", "stat": "p95"}},
            {"d330_gas": gas_pq},
            hmac_key=HMAC_SECRET,
        )

    # Refuses to overwrite existing ast_extracted parameter unless allow_overwrite=True.
    with pytest.raises(HydrationError, match="already bound"):
        hydrate_chora_model(
            manifest,
            {"pool_fee_bps": {"source_ref": handle, "column": "gas_gwei", "kind": "scalar", "stat": "p50"}},
            {"d330_gas": gas_pq},
            hmac_key=HMAC_SECRET,
        )


# ---------------------------------------------------------------------------
# 4. MANDATORY SABOTAGE GATE: 1-row Parquet mutation invalidates Merkle root
# ---------------------------------------------------------------------------


def test_mandatory_sabotage_gate_single_row_parquet_mutation_fails_closed(tmp_path: Path):
    rows = _sample_d330_gas_rows()
    gas_pq = _write_parquet(
        tmp_path / "d330_gas.parquet",
        "block_number BIGINT, gas_gwei DOUBLE, spread_bps DOUBLE",
        rows,
    )
    store = {"d330_gas": gas_pq}
    handle = format_metron_handle("d330_gas")
    manifest = {
        "schema": CHORA_MODEL_SCHEMA,
        "model_id": "sabotage_gate_model",
        "parameters": {
            "gas_dist": {"type": "distribution", "status": "unbound", "source_kind": "unbound"},
            "gas_shocks": {"type": "shock_vector", "status": "unbound", "source_kind": "unbound"},
        },
    }
    hydrated = hydrate_chora_model(
        manifest,
        {
            "gas_dist": ParameterBinding(source_ref=handle, column="gas_gwei", kind="lognormal"),
            "gas_shocks": ParameterBinding(
                source_ref=handle, column="gas_gwei", kind="shock_vector", order_by="block_number"
            ),
        },
        store,
        hmac_key=HMAC_SECRET,
    )
    original_root = hydrated["input_provenance_merkle_root"]
    original_digest = hydrated["parameters"]["gas_dist"]["source_digest"]

    # Baseline verifies cleanly before sabotage.
    ok = verify_hydrated_model_provenance(hydrated, store, hmac_key=HMAC_SECRET, require_all_bound=True)
    assert ok.valid and ok.input_provenance_merkle_root == original_root

    # SABOTAGE: Mutate exactly ONE value in ONE row of the underlying Parquet file (+0.0001 gwei).
    mutated_rows = list(rows)
    b0, g0, s0 = mutated_rows[13]
    mutated_rows[13] = (b0, g0 + 0.0001, s0)
    _write_parquet(
        gas_pq,
        "block_number BIGINT, gas_gwei DOUBLE, spread_bps DOUBLE",
        mutated_rows,
    )

    # Confirm the canonical row-level digest & recomputed Merkle root changed deterministically.
    resolved = DatasetStore.from_input(store).resolve(handle)
    mutated_digest = compute_dataset_digest(resolved).source_digest
    assert mutated_digest != original_digest
    recomputed_root, _ = compute_provenance_merkle_root(
        hydrated["parameters"],
        digest_overrides={"gas_dist": mutated_digest, "gas_shocks": mutated_digest},
    )
    assert recomputed_root != original_root

    # Verification MUST fail closed with ProvenanceTamperError referencing the Merkle divergence.
    with pytest.raises(ProvenanceTamperError, match="input_provenance_merkle_root"):
        verify_hydrated_model_provenance(hydrated, store, hmac_key=HMAC_SECRET)

    # Also test row insertion sabotage (adding 1 row).
    _write_parquet(
        gas_pq,
        "block_number BIGINT, gas_gwei DOUBLE, spread_bps DOUBLE",
        [*rows, (21_000_999, 15.0, 0.0)],
    )
    with pytest.raises(ProvenanceTamperError, match="digest mismatch"):
        verify_hydrated_model_provenance(hydrated, store, hmac_key=HMAC_SECRET)


def test_hmac_tamper_wrong_key_merkle_tamper_and_trusted_keyring_cutoff(tmp_path: Path):
    gas_pq = _write_parquet(
        tmp_path / "d330_gas.parquet",
        "block_number BIGINT, gas_gwei DOUBLE, spread_bps DOUBLE",
        _sample_d330_gas_rows(),
    )
    handle = format_metron_handle("d330_gas")
    manifest = {
        "schema": CHORA_MODEL_SCHEMA,
        "model_id": "hmac_tamper_model",
        "parameters": {
            "pool_fee_bps": {
                "type": "u64",
                "value": 30,
                "source_kind": "ast_extracted",
                "source_digest": "sha256:" + "b" * 64,
                "status": "bound",
            },
            "gas_p95": {"type": "f64", "status": "unbound", "source_kind": "unbound"},
        },
    }
    hydrated = hydrate_chora_model(
        manifest,
        {"gas_p95": {"source_ref": handle, "column": "gas_gwei", "kind": "scalar", "stat": "p95"}},
        {"d330_gas": gas_pq},
        hmac_key=HMAC_SECRET,
        hmac_key_id="kid-active",
    )

    # 1) Wrong HMAC verification key fails closed.
    with pytest.raises(ProvenanceTamperError, match="HMAC-SHA256"):
        verify_hydrated_model_provenance(hydrated, {"d330_gas": gas_pq}, hmac_key=ALT_SECRET)

    # 2) Tampering hydrated value invalidates HMAC even if Parquet file is untouched.
    tampered_value = copy.deepcopy(hydrated)
    tampered_value["parameters"]["gas_p95"]["value"] = 999999.0
    with pytest.raises(ProvenanceTamperError, match="HMAC-SHA256"):
        verify_hydrated_model_provenance(tampered_value, {"d330_gas": gas_pq}, hmac_key=HMAC_SECRET)

    # 3) Tampering a non-Metron bound parameter digest invalidates input_provenance_merkle_root.
    tampered_ast = copy.deepcopy(hydrated)
    tampered_ast["parameters"]["pool_fee_bps"]["source_digest"] = "sha256:" + "c" * 64
    with pytest.raises(ProvenanceTamperError, match="input_provenance_merkle_root mismatch"):
        verify_hydrated_model_provenance(tampered_ast, {"d330_gas": gas_pq}, hmac_key=HMAC_SECRET)

    # 4) Multi-key TrustedKeyRing: active key verifies; retired key past cutoff fails closed.
    active_ring = TrustedKeyRing(
        [TrustedKey(key_id="kid-active", algorithm=HMAC_SHA256, material=HMAC_SECRET, status=ACTIVE)]
    )
    assert verify_hydrated_model_provenance(hydrated, {"d330_gas": gas_pq}, hmac_key=active_ring).valid

    expired_ring = TrustedKeyRing(
        [
            TrustedKey(
                key_id="kid-active",
                algorithm=HMAC_SHA256,
                material=HMAC_SECRET,
                status=RETIRED,
                retired_valid_until=parse_utc_timestamp("2020-01-01T00:00:00Z"),
            )
        ]
    )
    with pytest.raises(ProvenanceTamperError, match="retired/expired"):
        verify_hydrated_model_provenance(hydrated, {"d330_gas": gas_pq}, hmac_key=expired_ring)


# ---------------------------------------------------------------------------
# 5. MCP Server, ADR-0014 Tracing (OBS-INV-01 & OBS-INV-02), & CLI Integration
# ---------------------------------------------------------------------------


def _define_csv_asset(home: Path, rel_dir: str, csv_text: str) -> None:
    asset_dir = home / "assets" / rel_dir
    asset_dir.mkdir(parents=True, exist_ok=True)
    asset_id = asset_dir.name
    (asset_dir / "asset.toml").write_text(
        f'id = "{asset_id}"\n'
        f'title = "{asset_id} title"\n'
        "version = 1\n"
        'key = ["place"]\n'
        "[source]\n"
        'path = "rows.csv"\n'
        'format = "csv"\n'
        "[[columns]]\n"
        'name = "place"\n'
        'type = "text"\n'
        "[[columns]]\n"
        'name = "amount"\n'
        'type = "integer"\n'
        'unit = "EUR"\n'
        "[[columns]]\n"
        'name = "note"\n'
        'type = "text"\n'
        "[checks]\n"
        "max_quarantine_ratio = 0.2\n"
        "max_drift = 1\n",
        encoding="utf-8",
    )
    (asset_dir / "rows.csv").write_text(csv_text, encoding="utf-8")


def _lake_at(home: Path) -> Lake:
    directories = [home / "assets"]
    assets, wrong = find_assets(directories)
    catalog = Catalog(home / "lake")
    return Lake(
        assets=assets,
        unreadable=wrong,
        catalog=catalog,
        ledger=Ledger(catalog.root),
        namespaces=namespaces(assets, directories),
        consumers=home / "consumers",
        max_partitions_per_call=24,
        spill_bytes=0,
    )


def _unpack(result: mcp_types.CallToolResult) -> dict[str, Any]:
    assert not result.isError, f"unexpected MCP tool error: {result.content}"
    if isinstance(result.structuredContent, dict):
        return result.structuredContent
    assert result.content and isinstance(result.content[0], mcp_types.TextContent)
    parsed: dict[str, Any] = json.loads(result.content[0].text)
    return parsed


def test_mcp_hydrate_and_verify_with_tracing_custody_and_catalog_sabotage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    bronze_csv = "\n".join(["place,amount,note", *[f"P{i:02d},{10 + i * 5},ok" for i in range(30)], ""])
    _define_csv_asset(tmp_path, "shop/bronze", bronze_csv)
    _define_csv_asset(
        tmp_path,
        "personal_ledgers/personal_ledger",
        "place,amount,note\nM1,4200,salary\nM2,-1600,rent\nM3,4300,salary\nM4,-1700,rent\n",
    )
    assert (
        cli_main(
            [
                "--assets",
                str(tmp_path / "assets"),
                "--root",
                str(tmp_path / "lake"),
                "build",
                "bronze",
                "personal_ledger",
            ]
        )
        == 0
    )

    monkeypatch.setenv(receipts.KEY, HMAC_SECRET.decode("utf-8"))
    lake = _lake_at(tmp_path)
    reader = Caller("chora-client", frozenset({"metron:read"}))
    shop_only = Caller("shop-only", frozenset({"metron:read:shop"}))

    local_spans: list[tracing.SpanRecord] = []
    remote_spans: list[tracing.SpanRecord] = []

    class _Sink:
        def __init__(self, target: list[tracing.SpanRecord]) -> None:
            self._target = target

        def export(self, span: tracing.SpanRecord) -> None:
            self._target.append(span)

    tracer = tracing.Tracer(
        local_exporters=(_Sink(local_spans),),
        remote_exporters=(_Sink(remote_spans),),
    )
    bronze_handle = format_metron_handle("bronze")
    ledger_handle = format_metron_handle("personal_ledger")

    model = {
        "schema": CHORA_MODEL_SCHEMA,
        "model_id": "mcp_chora_runway",
        "parameters": {
            "bronze_dist": {"type": "distribution", "status": "unbound", "source_kind": "unbound"},
            "ledger_cashflow": {"type": "shock_vector", "status": "unbound", "source_kind": "unbound"},
            "still_unbound": {"type": "f64", "status": "unbound", "source_kind": "unbound"},
        },
    }

    async def exercise_mcp() -> dict[str, Any]:
        async with connect(server.protocol(lake, "unified", reader, tracer=tracer)) as client:
            tool_names = {t.name for t in (await client.list_tools()).tools}
            assert {"hydrate_chora_model", "verify_chora_provenance"} <= tool_names

            hydrated_res = _unpack(
                await client.call_tool(
                    "hydrate_chora_model",
                    {
                        "model": model,
                        "bindings": {
                            "bronze_dist": {
                                "source_ref": bronze_handle,
                                "column": "amount",
                                "kind": "lognormal",
                            },
                            "ledger_cashflow": {
                                "source_ref": ledger_handle,
                                "column": "amount",
                                "kind": "shock_vector",
                                "order_by": "place",
                            },
                        },
                    },
                    meta={"traceparent": TRACEPARENT},
                )
            )
            assert hydrated_res["parameters"]["bronze_dist"]["source_kind"] == SOURCE_KIND_METRON
            assert hydrated_res["parameters"]["still_unbound"]["status"] == STATUS_UNBOUND

            verified_res = _unpack(
                await client.call_tool(
                    "verify_chora_provenance",
                    {"model": hydrated_res},
                    meta={"traceparent": TRACEPARENT},
                )
            )
            assert verified_res["valid"] is True
            assert verified_res["input_provenance_merkle_root"] == hydrated_res["input_provenance_merkle_root"]
            return hydrated_res

    hydrated_manifest = asyncio.run(exercise_mcp())

    # ADR-0014 tracing checks: W3C trace_id preserved AND personal_ledger escalated custody to owner_private
    # so OBS-INV-02 blocks all remote OTLP forwarding while local spans retain trace context.
    assert len(local_spans) == 2
    assert len(remote_spans) == 0
    for span in local_spans:
        assert span.trace_id == "4bf92f3577b34da6a3ce929d0e0e4736"
        assert span.custody_class == tracing.CUSTODY_OWNER_PRIVATE
        assert "salary" not in json.dumps(span.to_dict())  # OBS-INV-01 zero-content

    # Scoped caller without personal_ledger read scope is refused fail-closed.
    async def exercise_denied() -> None:
        async with connect(server.protocol(lake, "unified", shop_only)) as client:
            res = await client.call_tool(
                "hydrate_chora_model",
                {
                    "model": model,
                    "bindings": {
                        "ledger_cashflow": {
                            "source_ref": ledger_handle,
                            "column": "amount",
                            "kind": "shock_vector",
                        }
                    },
                },
            )
            assert res.isError is True

    asyncio.run(exercise_denied())

    # Mutate 1 row directly inside the published Catalog snapshot Parquet file -> CLI & MCP verification fail!
    bronze_parquet = lake.catalog.path("bronze")
    with duckdb.connect() as db:
        db.execute(f"CREATE TABLE t AS SELECT * FROM read_parquet('{bronze_parquet}')")
        db.execute("UPDATE t SET amount = amount + 1 WHERE place = 'P00'")
        db.execute(f"COPY t TO '{bronze_parquet}' (FORMAT parquet)")

    model_file = tmp_path / "hydrated.json"
    model_file.write_text(json.dumps(hydrated_manifest), encoding="utf-8")
    exit_code = cli_main(
        [
            "--assets",
            str(tmp_path / "assets"),
            "--root",
            str(tmp_path / "lake"),
            "hydrate",
            "--model",
            str(model_file),
            "--verify",
        ]
    )
    assert exit_code == 2


def test_cli_hydrate_and_verify_roundtrip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    bronze_csv = "\n".join(["place,amount,note", *[f"P{i:02d},{20 + i * 3},ok" for i in range(30)], ""])
    _define_csv_asset(tmp_path, "shop/bronze", bronze_csv)
    assert (
        cli_main(
            ["--assets", str(tmp_path / "assets"), "--root", str(tmp_path / "lake"), "build", "bronze"]
        )
        == 0
    )
    monkeypatch.setenv(receipts.KEY, HMAC_SECRET.decode("utf-8"))

    model_in = tmp_path / "model.json"
    bindings_in = tmp_path / "bindings.json"
    model_out = tmp_path / "hydrated.json"

    model_in.write_text(
        json.dumps(
            {
                "schema": CHORA_MODEL_SCHEMA,
                "model_id": "cli_roundtrip",
                "parameters": {
                    "amount_quantiles": {"type": "quantiles", "status": "unbound", "source_kind": "unbound"},
                },
            }
        ),
        encoding="utf-8",
    )
    bindings_in.write_text(
        json.dumps(
            {
                "amount_quantiles": {
                    "source_ref": format_metron_handle("bronze"),
                    "column": "amount",
                    "kind": "quantiles",
                }
            }
        ),
        encoding="utf-8",
    )

    rc = cli_main(
        [
            "--assets",
            str(tmp_path / "assets"),
            "--root",
            str(tmp_path / "lake"),
            "hydrate",
            "--model",
            str(model_in),
            "--bindings",
            str(bindings_in),
            "--out",
            str(model_out),
        ]
    )
    assert rc == 0
    capsys.readouterr()

    rc_verify = cli_main(
        [
            "--assets",
            str(tmp_path / "assets"),
            "--root",
            str(tmp_path / "lake"),
            "hydrate",
            "--model",
            str(model_out),
            "--verify",
            "--require-all-bound",
        ]
    )
    assert rc_verify == 0
    out = json.loads(capsys.readouterr().out)
    assert out["valid"] is True
    assert out["verified_parameters"] == ["amount_quantiles"]
