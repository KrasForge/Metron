"""Tests for OIKOS-205: multi-key trusted_keys.json ring with retired_valid_until cutoff and sabotage checks."""

from __future__ import annotations

import base64
import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

import jsonschema
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from metron import packs, refinery, signoff
from metron.catalog import Catalog, CatalogError
from metron.orchestrator import Ledger, backfill
from metron.trusted_keys import (
    ACTIVE,
    ED25519,
    FORMAT,
    HMAC_SHA256,
    RETIRED,
    TrustedKey,
    TrustedKeyRing,
    key_id_of,
    load_ring,
    parse_ring,
)
from metron.wap import receipts, snapshots

REPO = Path(__file__).resolve().parents[1]
DEMO_PACK = Path(__file__).parent / "fixtures/demo_pack/areas/demo"


def _ed25519_pair() -> tuple[bytes, bytes, str, str]:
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
    return private_der, public_der, key_id_of(public_der), base64.b64encode(public_der).decode("ascii")


def _signoff_envelope(
    private_der: bytes,
    *,
    decided_at: str,
    external_id: str = "bf-205",
    receipt_id: str = "rcpt-205",
    outcome: str = "APPROVED",
) -> dict[str, object]:
    return signoff.sign(
        {
            "receipt_id": receipt_id,
            "card_id": "card-205",
            "card_revision": "1",
            "source": "metron",
            "kind": "large_backfill",
            "external_id": external_id,
            "artifact_sha256": "a" * 64,
            "artifact_checked": "a" * 64,
            "outcome": outcome,
            "principal": "https://idp.local|reviewer-a",
            "rationale": "key rotation verification",
            "decided_at": decided_at,
        },
        private_der,
    )


def _write_ring(path: Path, payload: object) -> Path:
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return path


def test_ed25519_ring_honors_active_and_retired_valid_until_boundaries(tmp_path):
    old_priv, _, old_kid, old_pub_b64 = _ed25519_pair()
    new_priv, _, new_kid, new_pub_b64 = _ed25519_pair()
    cutoff = "2026-12-01T00:00:00Z"

    ring_path = _write_ring(
        tmp_path / "trusted_keys.json",
        {
            "format": FORMAT,
            "keys": [
                {"key_id": new_kid, "algorithm": ED25519, "public_key": new_pub_b64, "status": ACTIVE},
                {
                    "key_id": old_kid,
                    "algorithm": ED25519,
                    "public_key": old_pub_b64,
                    "status": RETIRED,
                    "retired_valid_until": cutoff,
                },
            ],
        },
    )
    ring = load_ring(ring_path)
    assert len(ring.active_keys(ED25519)) == 1
    assert len(ring.retired_keys(ED25519)) == 1

    # 1. Historical receipt signed BEFORE retired_valid_until verifies.
    before = _signoff_envelope(old_priv, decided_at="2026-11-30T23:59:59.999Z", receipt_id="rcpt-before")
    assert signoff.verify(before, ring).key_id == old_kid

    # 2. Historical receipt signed EXACTLY AT retired_valid_until verifies (both 'Z' and '+02:00' offset).
    at_utc = _signoff_envelope(old_priv, decided_at="2026-12-01T00:00:00.000Z", receipt_id="rcpt-at-utc")
    assert signoff.verify(at_utc, ring).key_id == old_kid
    at_offset = _signoff_envelope(old_priv, decided_at="2026-12-01T02:00:00+02:00", receipt_id="rcpt-at-off")
    assert signoff.verify(at_offset, ring).key_id == old_kid

    # 3. Receipt signed AFTER retired_valid_until with retired key is REFUSED (fail closed).
    after_us = _signoff_envelope(old_priv, decided_at="2026-12-01T00:00:00.000001Z", receipt_id="rcpt-after-1")
    with pytest.raises(CatalogError, match="retired after"):
        signoff.verify(after_us, ring)

    after_offset = _signoff_envelope(old_priv, decided_at="2026-12-01T02:00:01+02:00", receipt_id="rcpt-after-2")
    with pytest.raises(CatalogError, match="retired after"):
        signoff.verify(after_offset, ring)

    # 4. Receipt signed AFTER cutoff with ACTIVE key verifies.
    active_after = _signoff_envelope(new_priv, decided_at="2026-12-25T12:00:00Z", receipt_id="rcpt-active")
    assert signoff.verify(active_after, ring).key_id == new_kid


def test_env_trusted_keys_json_with_backfill_signoff(tmp_path, monkeypatch):
    shutil.copytree(DEMO_PACK, tmp_path / "demo")
    pack = packs.read(tmp_path / "demo")
    assets = {asset.id: asset for asset in pack.assets}
    catalog = Catalog(tmp_path / "lake")
    ledger = Ledger(catalog.root)
    for asset in pack.assets:
        refinery.build(asset, catalog)

    old_priv, _, old_kid, old_pub_b64 = _ed25519_pair()
    new_priv, _, new_kid, new_pub_b64 = _ed25519_pair()
    ring_path = _write_ring(
        tmp_path / "trusted_keys.json",
        {
            "active": [{"key_id": new_kid, "public_key": new_pub_b64}],
            "retired": [
                {
                    "key_id": old_kid,
                    "public_key": old_pub_b64,
                    "retired_valid_until": "2026-12-10T00:00:00Z",
                }
            ],
        },
    )
    monkeypatch.setenv(signoff.TRUSTED_KEYS_FILE_ENV, str(ring_path))

    bf_expired = backfill.start(assets, catalog, ledger, "demo_firms", held_for="agent-1")["backfill"]
    expired_env = _signoff_envelope(old_priv, decided_at="2026-12-10T00:00:01Z", external_id=bf_expired)
    with pytest.raises(CatalogError, match="retired after"):
        backfill.decide_with_signoff(ledger, bf_expired, expired_env)

    # Historical receipt at/before cutoff succeeds through environment-loaded trusted_keys.json.
    historical_env = _signoff_envelope(old_priv, decided_at="2026-12-09T18:00:00Z", external_id=bf_expired)
    decided = backfill.decide_with_signoff(ledger, bf_expired, historical_env)
    assert decided["state"] == "QUEUED" and decided["signoff"]["key_id"] == old_kid

    # Active key succeeds after cutoff.
    bf_active = backfill.start(assets, catalog, ledger, "demo_rates", held_for="agent-2")["backfill"]
    fresh_env = _signoff_envelope(new_priv, decided_at="2026-12-25T04:00:00Z", external_id=bf_active)
    decided2 = backfill.decide_with_signoff(ledger, bf_active, fresh_env)
    assert decided2["state"] == "QUEUED" and decided2["signoff"]["key_id"] == new_kid


def test_wap_receipt_hmac_key_rotation_and_end_to_end_audit_promote(tmp_path, monkeypatch):
    shutil.copytree(DEMO_PACK, tmp_path / "demo")
    pack = packs.read(tmp_path / "demo")
    catalog = Catalog(tmp_path / "lake")

    old_secret = "old-hmac-secret-" + "a" * 32
    new_secret = "new-hmac-secret-" + "b" * 32

    # 1. Historical snapshot built & signed with the OLD key at 2026-11-15T12:00:00.
    monkeypatch.setenv(receipts.KEY, old_secret)
    historical = refinery.build(pack.assets[0], catalog, now=datetime(2026, 11, 15, 12, 0, 0, tzinfo=UTC))
    monkeypatch.delenv(receipts.KEY, raising=False)

    # 2. Rotate to trusted_keys.json: new_secret active, old_secret retired at 2026-12-01T00:00:00Z.
    ring_path = _write_ring(
        tmp_path / "wap_trusted_keys.json",
        {
            "format": FORMAT,
            "keys": [
                {"key_id": "wap-2026-q4", "algorithm": HMAC_SHA256, "secret": new_secret, "status": ACTIVE},
                {
                    "key_id": "wap-2026-q3",
                    "algorithm": HMAC_SHA256,
                    "secret": old_secret,
                    "status": RETIRED,
                    "retired_valid_until": "2026-12-01T00:00:00Z",
                },
            ],
        },
    )
    monkeypatch.setenv(receipts.TRUSTED_KEYS_FILE, str(ring_path))

    # Historical snapshot still audits cleanly after rotation!
    _, checks = snapshots.check(catalog, historical["snapshot_id"], pack.assets[0])
    sig_check = next(c for c in checks if c.id == "signature")
    assert sig_check.problem is None

    ring = load_ring(ring_path, default_algorithm=HMAC_SHA256)

    # Sabotage: stage a new snapshot signed by the RETIRED key AFTER retired_valid_until -> promote MUST fail closed!
    monkeypatch.delenv(receipts.TRUSTED_KEYS_FILE, raising=False)
    monkeypatch.setenv(receipts.KEY, old_secret)
    post_retirement = refinery.stage(
        pack.assets[1],
        catalog,
        "sabotage-branch",
        now=datetime(2026, 12, 2, 0, 0, 1, tzinfo=UTC),
    )
    assert post_retirement["approved"] and post_retirement["status"] == "published"
    monkeypatch.delenv(receipts.KEY, raising=False)
    monkeypatch.setenv(receipts.TRUSTED_KEYS_FILE, str(ring_path))

    assert receipts.verdict(post_retirement, ring) == "wrong"
    assert receipts.trusted(post_retirement, ring) is not None
    with pytest.raises(CatalogError, match="signature of the receipt is wrong"):
        refinery.promote(catalog, "sabotage-branch")

    # New snapshot built after rotation is signed with the active key and validates against wap_receipt.json.
    fresh = refinery.build(pack.assets[1], catalog, now=datetime(2026, 12, 20, 9, 0, 0, tzinfo=UTC))
    assert receipts.verdict(fresh, ring) == "valid"
    assert receipts.verdict(fresh, new_secret.encode()) == "valid"

    schema = json.loads((REPO / "schemas/wap_receipt.json").read_text(encoding="utf-8"))
    keyed_fresh = receipts.sign(fresh, ring)
    assert keyed_fresh["signature"]["key_id"] == "wap-2026-q4"
    jsonschema.Draft202012Validator(schema).validate(keyed_fresh)
    assert receipts.verdict(keyed_fresh, ring) == "valid"


def test_key_rotation_sabotage_cases_fail_closed(tmp_path):
    old_priv, old_pub_der, old_kid, old_pub_b64 = _ed25519_pair()
    _, _, other_kid, other_pub_b64 = _ed25519_pair()

    ring = parse_ring(
        {
            "format": FORMAT,
            "keys": [
                {
                    "key_id": old_kid,
                    "algorithm": ED25519,
                    "public_key": old_pub_b64,
                    "status": RETIRED,
                    "retired_valid_until": "2026-12-01T00:00:00Z",
                }
            ],
        }
    )

    # Sabotage 1: Backdate decided_at inside statement of a post-cutoff receipt -> signature fails.
    post = _signoff_envelope(old_priv, decided_at="2026-12-05T00:00:00Z")
    tampered = dict(post)
    tampered["statement"] = str(post["statement"]).replace("2026-12-05T00:00:00Z", "2026-11-30T00:00:00Z")
    tampered.pop("digest", None)
    with pytest.raises(CatalogError, match="signature verification failed"):
        signoff.verify(tampered, ring)

    # Sabotage 2: Receipt signed with retired key carrying naive (non-UTC) decided_at -> refused.
    naive_receipt = _signoff_envelope(old_priv, decided_at="2026-11-01T00:00:00")
    with pytest.raises(CatalogError, match="explicit UTC timezone offset"):
        signoff.verify(naive_receipt, ring)

    # Sabotage 3: Retired key in trusted_keys.json missing retired_valid_until -> refused on load.
    with pytest.raises(CatalogError, match="missing required retired_valid_until"):
        parse_ring({"keys": [{"key_id": old_kid, "public_key": old_pub_b64, "status": RETIRED}]})

    # Sabotage 4: Retired key with naive or date-only retired_valid_until -> refused on load.
    with pytest.raises(CatalogError, match="explicit UTC timezone offset"):
        parse_ring(
            {
                "keys": [
                    {
                        "key_id": old_kid,
                        "public_key": old_pub_b64,
                        "status": RETIRED,
                        "retired_valid_until": "2026-12-01T00:00:00",
                    }
                ]
            }
        )
    with pytest.raises(CatalogError, match="'T' separator"):
        parse_ring(
            {
                "keys": [
                    {
                        "key_id": old_kid,
                        "public_key": old_pub_b64,
                        "status": RETIRED,
                        "retired_valid_until": "2026-12-01",
                    }
                ]
            }
        )

    # Sabotage 5: Active key carrying retired_valid_until -> refused on load.
    with pytest.raises(CatalogError, match="only retired keys may set retired_valid_until"):
        parse_ring(
            {
                "keys": [
                    {
                        "key_id": old_kid,
                        "public_key": old_pub_b64,
                        "status": ACTIVE,
                        "retired_valid_until": "2026-12-01T00:00:00Z",
                    }
                ]
            }
        )

    # Sabotage 6: Unknown status -> refused on load.
    with pytest.raises(CatalogError, match="unsupported key status"):
        parse_ring({"keys": [{"key_id": old_kid, "public_key": old_pub_b64, "status": "revoked"}]})

    # Sabotage 7: Spoofed key_id not matching SHA-256 of Ed25519 public key -> refused on load.
    with pytest.raises(CatalogError, match="does not match derived SHA-256"):
        parse_ring({"keys": [{"key_id": other_kid, "public_key": old_pub_b64, "status": ACTIVE}]})

    # Sabotage 8: Duplicate key_id trying to shadow retired key with an active copy -> refused.
    with pytest.raises(CatalogError, match="duplicate key_id"):
        parse_ring(
            {
                "keys": [
                    {
                        "key_id": old_kid,
                        "public_key": old_pub_b64,
                        "status": RETIRED,
                        "retired_valid_until": "2026-12-01T00:00:00Z",
                    },
                    {"key_id": old_kid, "public_key": old_pub_b64, "status": ACTIVE},
                ]
            }
        )

    # Sabotage 9: Merging retired key ring with active duplicate of same key_id -> refused.
    active_same = TrustedKeyRing(
        [TrustedKey(key_id=old_kid, algorithm=ED25519, material=old_pub_der, status=ACTIVE)]
    )
    with pytest.raises(CatalogError, match="conflicting definitions"):
        ring.merge(active_same)

    # Sabotage 10: WAP receipt with missing/invalid recorded_at signed by retired HMAC key -> wrong.
    retired_secret = "retired-hmac-secret-" + "z" * 32
    hmac_ring = parse_ring(
        {
            "keys": [
                {
                    "key_id": "wap-old",
                    "algorithm": HMAC_SHA256,
                    "secret": retired_secret,
                    "status": RETIRED,
                    "retired_valid_until": "2026-12-01T00:00:00Z",
                }
            ]
        },
        default_algorithm=HMAC_SHA256,
    )
    missing_ts = receipts.sign({"asset": "demo"}, retired_secret.encode(), key_id="wap-old")
    assert receipts.verdict(missing_ts, hmac_ring) == "wrong"

    # Sabotage 11: Ring with only retired HMAC keys refuses to sign new receipts.
    retired_only_file = _write_ring(
        tmp_path / "retired_only.json",
        {
            "keys": [
                {
                    "key_id": "wap-old",
                    "algorithm": HMAC_SHA256,
                    "secret": retired_secret,
                    "status": RETIRED,
                    "retired_valid_until": "2026-12-01T00:00:00Z",
                }
            ]
        },
    )
    with pytest.raises(CatalogError, match="no active hmac-sha256"):
        receipts.signing_key({receipts.TRUSTED_KEYS_FILE: str(retired_only_file)})
    with pytest.raises(CatalogError, match="no active hmac-sha256"):
        receipts.sign({"asset": "demo"}, hmac_ring)

    # Sabotage 12: Active key_id explicitly requested on a retired key -> refused.
    active_other_ring = parse_ring(
        {
            "keys": [
                {"key_id": "wap-active", "algorithm": HMAC_SHA256, "secret": "a" * 40, "status": ACTIVE},
                {
                    "key_id": "wap-old",
                    "algorithm": HMAC_SHA256,
                    "secret": retired_secret,
                    "status": RETIRED,
                    "retired_valid_until": "2026-12-01T00:00:00Z",
                },
            ]
        },
        default_algorithm=HMAC_SHA256,
    )
    with pytest.raises(CatalogError, match="not an active"):
        receipts.sign({"asset": "demo"}, active_other_ring, key_id="wap-old")
    assert other_pub_b64  # ensure fixture generated cleanly
