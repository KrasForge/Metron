"""``metron.wap-receipt-v1``: what a run read, checked, set aside and decided, with a signature.

The signature is an HMAC-SHA256 over the receipt as JSON (keys sorted, no blanks, without ``signature``). The key
comes from ``METRON_RECEIPT_KEY`` or the file ``METRON_RECEIPT_KEY_FILE``. It proves to those who hold the key that
nobody without it changed the receipt; the receipt holds the digests of the Parquet files, so that covers them too.
It does not prove to a third party who wrote it: whoever can check can also sign. Without a key ``signature`` is null.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from ..catalog import CatalogError
from ..trusted_keys import ACTIVE, HMAC_SHA256, TrustedKey, TrustedKeyRing, load_ring

CONTRACT = "metron.wap-receipt-v1"
KEY, KEY_FILE = "METRON_RECEIPT_KEY", "METRON_RECEIPT_KEY_FILE"
TRUSTED_KEYS_FILE = "METRON_RECEIPT_TRUSTED_KEYS_FILE"
SHORTEST_KEY = 32


def _load_key_ring(environ: Mapping[str, str]) -> TrustedKeyRing | None:
    ring: TrustedKeyRing | None = None
    if ring_file := environ.get(TRUSTED_KEYS_FILE, "").strip():
        ring = load_ring(Path(ring_file), default_algorithm=HMAC_SHA256)
    if (name := environ.get(KEY_FILE, "").strip()) and Path(name).suffix.lower() == ".json":
        loaded = load_ring(Path(name), default_algorithm=HMAC_SHA256)
        ring = loaded if ring is None else ring.merge(loaded)
    if ring is None:
        return None
    if inline := environ.get(KEY, "").strip():
        secret = inline.encode("utf-8")
        if len(secret) < SHORTEST_KEY:
            raise CatalogError(f"the key for receipts has {SHORTEST_KEY} characters or more")
        inline_id = "env-" + hashlib.sha256(secret).hexdigest()[:16]
        ring = ring.merge(
            TrustedKeyRing([TrustedKey(key_id=inline_id, algorithm=HMAC_SHA256, material=secret, status=ACTIVE)])
        )
    return ring


def signing_key(environ: Mapping[str, str] = os.environ) -> bytes | None:
    if text := environ.get(KEY, "").strip():
        key = text.encode("utf-8")
        if len(key) < SHORTEST_KEY:
            raise CatalogError(f"the key for receipts has {SHORTEST_KEY} characters or more")
        return key
    if (ring := _load_key_ring(environ)) is not None:
        active = ring.active_keys(HMAC_SHA256)
        if not active:
            raise CatalogError("trusted key ring has no active hmac-sha256 key for signing receipts")
        return active[0].material
    if name := environ.get(KEY_FILE, "").strip():
        try:
            text = Path(name).read_text(encoding="utf-8")
        except OSError as error:
            raise CatalogError(f"{KEY_FILE}: {error}") from error
        if not text.strip():
            raise CatalogError(f"{KEY_FILE}: the file is empty")
        key = text.strip().encode("utf-8")
        if len(key) < SHORTEST_KEY:
            raise CatalogError(f"the key for receipts has {SHORTEST_KEY} characters or more")
        return key
    return None


def verification_keys(environ: Mapping[str, str] = os.environ) -> TrustedKeyRing | bytes | None:
    """Return a multi-key ``TrustedKeyRing`` (supporting ``retired_valid_until``) or single HMAC key."""
    if (ring := _load_key_ring(environ)) is not None:
        return ring
    return signing_key(environ)


def sign(
    receipt: dict[str, Any],
    key: bytes | TrustedKeyRing | None,
    *,
    key_id: str | None = None,
) -> dict[str, Any]:
    """``receipt`` with its signature, or with ``"signature": null`` if there is no key."""
    if key is None:
        return {**receipt, "signature": None}
    if isinstance(key, TrustedKeyRing):
        if key_id is not None:
            entry = key.get(key_id)
            if entry is None or entry.algorithm != HMAC_SHA256 or entry.status != ACTIVE:
                raise CatalogError(f"key_id {key_id!r} is not an active hmac-sha256 signing key")
        else:
            active = key.active_keys(HMAC_SHA256)
            if not active:
                raise CatalogError("trusted key ring has no active hmac-sha256 key for signing receipts")
            entry = active[0]
        value: dict[str, str] = {
            "algorithm": HMAC_SHA256,
            "key_id": entry.key_id,
            "value": _mac(receipt, entry.material),
        }
        return {**receipt, "signature": value}
    value = {"algorithm": HMAC_SHA256, "value": _mac(receipt, key)}
    if key_id is not None:
        value["key_id"] = key_id
    return {**receipt, "signature": value}


def verdict(receipt: dict[str, Any], key: bytes | TrustedKeyRing | None) -> str:
    """``valid``, ``wrong``, ``unsigned``, or ``unchecked`` (signed, but there is no key here)."""
    signature = receipt.get("signature")
    if signature is None:
        return "unsigned"
    if key is None:
        return "unchecked"
    if not isinstance(signature, dict) or signature.get("algorithm") != HMAC_SHA256:
        return "wrong"
    claimed_mac = str(signature.get("value", "")).encode()

    if isinstance(key, TrustedKeyRing):
        hmac_keys = key.keys_for(HMAC_SHA256)
        if not hmac_keys:
            return "unchecked"
        signed_at = receipt.get("recorded_at")
        if (claimed_id := signature.get("key_id")) is not None:
            if not isinstance(claimed_id, str):
                return "wrong"
            entry = key.get(claimed_id)
            if entry is None or entry.algorithm != HMAC_SHA256:
                return "wrong"
            if not hmac.compare_digest(claimed_mac, _mac(receipt, entry.material).encode()):
                return "wrong"
            return "valid" if entry.is_valid_at(signed_at, require_tz=False) else "wrong"
        for entry in hmac_keys:
            if hmac.compare_digest(
                claimed_mac, _mac(receipt, entry.material).encode()
            ) and entry.is_valid_at(signed_at, require_tz=False):
                return "valid"
        return "wrong"

    good = hmac.compare_digest(claimed_mac, _mac(receipt, key).encode())
    return "valid" if good else "wrong"


def trusted(receipt: dict[str, Any], key: bytes | TrustedKeyRing | None) -> str | None:
    """Why not to trust ``receipt``, or none. Where there is a key, everything has to be signed with it."""
    found = verdict(receipt, key)
    if found == "wrong":
        return "the signature of the receipt is wrong"
    if found == "unsigned" and key:
        return "the receipt is not signed, although there is a key"
    return None


def _mac(receipt: dict[str, Any], key: bytes) -> str:
    body = json.dumps({k: v for k, v in receipt.items() if k != "signature"}, sort_keys=True, separators=(",", ":"))
    return hmac.new(key, body.encode(), hashlib.sha256).hexdigest()


def file_sha256(path: Path) -> str:
    with open(path, "rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()
