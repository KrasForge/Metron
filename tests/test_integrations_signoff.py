"""Tests for #67: per-pack circuit breakers, Modulo/Noesis escalations, matcher exports, and modulo.signoff-v1."""

from __future__ import annotations

import base64
import hashlib
import json
import shutil
from pathlib import Path

import duckdb
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from metron import integrations, matcher, packs, signoff
from metron.catalog import Catalog, CatalogError
from metron.cli import main
from metron.delivery import Delivery
from metron.mcp import orchestration, server
from metron.mcp.access import Caller
from metron.mcp.tools import Lake
from metron.orchestrator import Ledger, Orchestrator, backfill, circuit, matrix
from metron.refinery import build
from metron.wap import receipts

DEMO_PACK = Path(__file__).parent / "fixtures/demo_pack"


def _ed25519_pair() -> tuple[bytes, bytes, str]:
    private = Ed25519PrivateKey.generate()
    private_der = private.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    public_der = private.public_key().public_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    )
    return private_der, public_der, signoff.key_id_of(public_der)


def _make_signoff(
    private_der: bytes,
    *,
    external_id: str,
    outcome: str = "APPROVED",
    principal: str = "https://idp.local|reviewer-1",
    rationale: str = "verified blast radius and wave count",
    source: str = "metron",
    kind: str = "large_backfill",
    artifact_sha256: str = "a" * 64,
    receipt_id: str = "rcpt-001",
) -> dict[str, object]:
    return signoff.sign(
        {
            "receipt_id": receipt_id,
            "card_id": "card-001",
            "card_revision": "1",
            "source": source,
            "kind": kind,
            "external_id": external_id,
            "artifact_sha256": artifact_sha256,
            "artifact_checked": artifact_sha256,
            "outcome": outcome,
            "principal": principal,
            "rationale": rationale,
            "decided_at": "2026-12-25T03:00:00.000Z",
        },
        private_der,
    )


def test_per_pack_circuit_stops_sibling_tables_and_escalates(tmp_path):
    shutil.copytree(DEMO_PACK, tmp_path / "packs")
    found_packs, bad = packs.find([tmp_path / "packs"], {})
    assert not bad and len(found_packs) == 1
    pack = found_packs[0]
    assets = {asset.id: asset for asset in pack.assets}
    assert assets["demo_firms"].pack == "demo" and assets["demo_rates"].pack == "demo"

    catalog = Catalog(tmp_path / "lake")
    ledger = Ledger(catalog.root)
    for asset in pack.assets:
        build(asset, catalog)

    inbox_cards: list[dict[str, object]] = []
    noesis_alerts: list[dict[str, object]] = []
    review_pushes: list[dict[str, object]] = []
    signing_secret = b"k" * 40
    modulo = integrations.ModuloInbox(
        outbox_dir=tmp_path / "modulo_inbox",
        callback=inbox_cards.append,
        signing_key=signing_secret,
    )
    noesis = integrations.NoesisSink(
        outbox_dir=tmp_path / "noesis_outbox",
        on_alert=noesis_alerts.append,
        on_review_items=review_pushes.append,
    )

    # Trip demo_firms -> per-pack circuit breaker stops demo_rates too and skips pack matcher.
    circuit.trip(ledger, "demo_firms", "run-1", ["the source has no column vat_id"])
    assert circuit.tripped_packs(assets, ledger) == {"demo": ["demo_firms"]}
    assert set(circuit.stopped(assets, "demo_firms")) == {"demo_firms", "demo_rates"}

    mat = {row["asset"]: row for row in matrix(assets, catalog, ledger)["assets"]}
    assert mat["demo_firms"]["runs"][0]["state"] == "CIRCUIT_TRIPPED"
    assert mat["demo_rates"]["runs"][0]["state"] == "CIRCUIT_TRIPPED"

    # Backfilling sibling table in the tripped pack is blocked.
    assert backfill.plan(assets, catalog, ledger, "demo_rates")["blocked_by"] == ["demo_firms"]

    events: list[dict[str, object]] = []
    loop = Orchestrator(
        catalog,
        lambda: assets,
        Delivery(catalog, send=events.append),
        packs=found_packs,
        modulo=modulo,
        noesis=noesis,
    )
    loop.tick()
    # Announced once to NATS, Modulo Reviewer Inbox (with HMAC signature), and Noesis alerts.
    circuit_events = [e for e in events if e["contract"] == "metron-circuit-tripped-v1"]
    assert len(circuit_events) == 1 and circuit_events[0]["pack"] == "demo" and circuit_events[0]["stopped"] == ["demo_rates"]
    assert len(inbox_cards) == 1
    card = inbox_cards[0]
    assert card["external_id"] == "circuit:demo_firms" and card["kind"] == "circuit_tripped"
    assert receipts.verdict(card, signing_secret) == "valid"
    assert (tmp_path / "modulo_inbox/circuit_demo_firms.json").is_file()
    assert len(noesis_alerts) == 1 and noesis_alerts[0]["area"] == "demo"
    assert (tmp_path / "noesis_outbox/alerts/circuit_tripped_demo_firms.json").is_file()
    # Matcher did not run while pack circuit is open.
    assert review_pushes == []

    # Second tick does not re-announce.
    loop.tick()
    assert len(inbox_cards) == 1 and len(noesis_alerts) == 1

    # Resetting by pack:<area> releases every table in the pack and unblocks matcher.
    released = circuit.reset(assets, ledger, "pack:demo", "upstream restored vat_id")
    assert released["pack"] == "demo" and set(released["released"]) == {"demo_firms", "demo_rates"}
    assert circuit.tripped_packs(assets, ledger) == {}
    loop.tick()
    assert len(review_pushes) == 1 and review_pushes[0]["matcher_id"] == "demo_same_firms"


def test_matcher_exports_spec_parquets_and_routes_noesis_review_items(tmp_path):
    shutil.copytree(DEMO_PACK / "areas/demo", tmp_path / "demo")
    pack = packs.read(tmp_path / "demo")
    catalog = Catalog(tmp_path / "lake")
    build(pack.assets[0], catalog)

    pushed: list[dict[str, object]] = []
    sink = integrations.NoesisSink(outbox_dir=tmp_path / "noesis", on_review_items=pushed.append)
    found = matcher.match(pack.matchers[0], pack.directory, catalog, commit="abc123", area=pack.area, noesis=sink)
    assert found["review"] == 1

    aliases = matcher.export_paths(catalog, "demo_same_firms")
    assert aliases["entity_clusters"].is_file() and aliases["entity_clusters"].name == "entity_clusters.parquet"
    assert (
        aliases["match_review_candidates"].is_file()
        and aliases["match_review_candidates"].name == "match_review_candidates.parquet"
    )

    alias_clusters = duckdb.execute(f"FROM '{aliases['entity_clusters']}' ORDER BY 1").fetchall()
    table_clusters = duckdb.execute(f"FROM '{catalog.path('demo_same_firms_clusters')}' ORDER BY 1").fetchall()
    assert alias_clusters == table_clusters

    alias_review = duckdb.execute(f"FROM '{aliases['match_review_candidates']}' ORDER BY 1, 2").fetchall()
    table_review = duckdb.execute(f"FROM '{catalog.path('demo_same_firms_review')}' ORDER BY 1, 2").fetchall()
    assert alias_review == table_review

    assert len(pushed) == 1
    envelope = pushed[0]
    assert envelope["contract"] == integrations.NOESIS_REVIEW_CONTRACT
    assert envelope["kind"] == "entity_match_review" and envelope["area"] == "demo"
    assert envelope["complete_prefix"] == "demo_same_firms:"
    assert len(envelope["items"]) == 1
    item = envelope["items"][0]
    assert item["subject"] == "demo_same_firms:F1:F2"
    assert item["payload"]["left_key"] == "F1" and item["payload"]["right_key"] == "F2"
    assert (tmp_path / "noesis/review_items/demo_same_firms.json").is_file()


def test_modulo_signoff_v1_verification_and_fail_closed_cases(tmp_path):
    private_der, public_der, kid = _ed25519_pair()
    other_private, _, _ = _ed25519_pair()
    trusted = {kid: public_der}

    envelope = _make_signoff(private_der, external_id="bf-123")
    verified = signoff.verify(
        envelope,
        trusted,
        expected_source="metron",
        expected_kind="large_backfill",
        expected_external_id="bf-123",
        expected_artifact_sha256="a" * 64,
    )
    assert verified.outcome == "APPROVED" and verified.key_id == kid and verified.receipt_id == "rcpt-001"
    assert verified.digest == hashlib.sha256(str(envelope["statement"]).encode("utf-8")).hexdigest()

    # Load trusted key from PEM/DER/JSON files and env var.
    pem_path = tmp_path / "modulo.der"
    pem_path.write_bytes(public_der)
    loaded = signoff.load_trusted_keys({signoff.KEY_FILE_ENV: str(pem_path)})
    assert loaded == trusted
    loaded_inline = signoff.load_trusted_keys({signoff.KEY_ENV: base64.b64encode(public_der).decode("ascii")})
    assert loaded_inline == trusted

    # Tampered signature fails closed.
    bad_sig = dict(envelope)
    bad_sig["signature"] = base64.b64encode(b"\x00" * 64).decode("ascii")
    with pytest.raises(CatalogError, match="signature verification failed"):
        signoff.verify(bad_sig, trusted)

    # Untrusted key fails closed.
    untrusted_env = _make_signoff(other_private, external_id="bf-123")
    with pytest.raises(CatalogError, match="not trusted"):
        signoff.verify(untrusted_env, trusted)

    # Wrong external_id fails closed.
    with pytest.raises(CatalogError, match="external_id"):
        signoff.verify(envelope, trusted, expected_external_id="bf-999")

    # Wrong artifact digest fails closed.
    with pytest.raises(CatalogError, match="artifact_sha256"):
        signoff.verify(envelope, trusted, expected_artifact_sha256="b" * 64)

    # Wrong kind fails closed.
    with pytest.raises(CatalogError, match="kind"):
        signoff.verify(envelope, trusted, expected_kind="circuit_tripped")

    # No trusted keys configured fails closed.
    with pytest.raises(CatalogError, match="no trusted Modulo"):
        signoff.verify(envelope, {})


def test_large_backfill_escalation_and_signoff_approval_via_mcp_and_cli(tmp_path, monkeypatch):
    shutil.copytree(DEMO_PACK, tmp_path / "packs")
    found_packs, _ = packs.find([tmp_path / "packs"], {})
    assets = {asset.id: asset for asset in found_packs[0].assets}
    catalog = Catalog(tmp_path / "lake")
    ledger = Ledger(catalog.root)
    for asset in found_packs[0].assets:
        build(asset, catalog)

    private_der, public_der, _ = _ed25519_pair()
    key_file = tmp_path / "modulo_pub.der"
    key_file.write_bytes(public_der)
    inbox_dir = tmp_path / "inbox"
    monkeypatch.setenv(signoff.KEY_FILE_ENV, str(key_file))
    monkeypatch.setenv(integrations.MODULO_DIR_ENV, str(inbox_dir))

    lake = Lake(
        assets=assets,
        unreadable=[],
        catalog=catalog,
        ledger=ledger,
        namespaces={k: "demo" for k in assets},
        consumers=tmp_path / "consumers",
        max_partitions_per_call=0,  # hold any backfill
    )
    agent = Caller("agent-1", frozenset({"metron:read", "metron:materialize:demo"}))
    reviewer = Caller("modulo-connector", frozenset({"metron:read", "metron:approve"}))

    planned = orchestration.plan(lake, agent, "demo_firms")
    assert planned["needs_approval"]
    held = orchestration.execute(lake, agent, planned["plan_token"])
    bf_id = held["backfill"]
    assert held["state"] == "HELD" and held["inbox_card"]["external_id"] == bf_id
    card_file = inbox_dir / f"{bf_id}.json"
    assert card_file.is_file()
    emitted_card = json.loads(card_file.read_text(encoding="utf-8"))
    assert emitted_card["artifact_sha256"] == held["inbox_card"]["artifact_sha256"]

    # Self-approval inside a signed receipt is still refused!
    self_signed = _make_signoff(
        private_der,
        external_id=bf_id,
        principal="agent-1",
        artifact_sha256=emitted_card["artifact_sha256"],
    )
    with pytest.raises(CatalogError, match="somebody else has to decide"):
        backfill.decide_with_signoff(ledger, bf_id, self_signed, verify_artifact=True)

    # Approve via MCP decide_backfill with verified modulo.signoff-v1 receipt.
    valid_receipt = _make_signoff(
        private_der,
        external_id=bf_id,
        principal="https://idp.local|alice",
        artifact_sha256=emitted_card["artifact_sha256"],
    )
    decide_tool = next(t for t in orchestration.TOOLS if t.name == "decide_backfill")
    decided = server.call(lake, reviewer, decide_tool, "decide_backfill", {"backfill_id": bf_id, "signoff": valid_receipt})
    assert decided["state"] == "QUEUED"
    assert decided["approval"]["decided_by"] == "https://idp.local|alice"
    assert decided["signoff"]["receipt_id"] == "rcpt-001"
    stored = ledger.signoff(bf_id)
    assert stored is not None and stored["receipt_id"] == "rcpt-001"

    # Also test CLI `metron backfill --reject <id> --signoff <file>` with REJECTED receipt.
    bf2 = backfill.start(assets, catalog, ledger, "demo_rates", held_for="agent-2")["backfill"]
    reject_file = tmp_path / "reject_signoff.json"
    reject_file.write_text(
        json.dumps(
            _make_signoff(
                private_der,
                external_id=bf2,
                outcome="REJECTED",
                principal="https://idp.local|bob",
                rationale="outside maintenance window",
                receipt_id="rcpt-002",
            )
        ),
        encoding="utf-8",
    )
    assert (
        main(
            [
                "--packs",
                str(tmp_path / "packs"),
                "--root",
                str(catalog.root),
                "backfill",
                "--reject",
                bf2,
                "--signoff",
                str(reject_file),
            ]
        )
        == 0
    )
    status2 = backfill.status(ledger, bf2)
    assert status2["state"] == "FAILED" and status2["signoff_receipt_id"] == "rcpt-002"
    assert "outside maintenance window" in status2["waves"][0]["problem"]
