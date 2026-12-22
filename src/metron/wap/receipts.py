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

CONTRACT = "metron.wap-receipt-v1"
KEY, KEY_FILE = "METRON_RECEIPT_KEY", "METRON_RECEIPT_KEY_FILE"
SHORTEST_KEY = 32


def signing_key(environ: Mapping[str, str] = os.environ) -> bytes | None:
    text = environ.get(KEY, "")
    if not text and (name := environ.get(KEY_FILE)):
        try:
            text = Path(name).read_text(encoding="utf-8")
        except OSError as error:
            raise CatalogError(f"{KEY_FILE}: {error}") from error
        if not text.strip():
            raise CatalogError(f"{KEY_FILE}: the file is empty")
    key = text.strip().encode()
    if key and len(key) < SHORTEST_KEY:
        raise CatalogError(f"the key for receipts has {SHORTEST_KEY} characters or more")
    return key or None


def sign(receipt: dict[str, Any], key: bytes | None) -> dict[str, Any]:
    """``receipt`` with its signature, or with ``"signature": null`` if there is no key."""
    value = {"algorithm": "hmac-sha256", "value": _mac(receipt, key)} if key else None
    return {**receipt, "signature": value}


def verdict(receipt: dict[str, Any], key: bytes | None) -> str:
    """``valid``, ``wrong``, ``unsigned``, or ``unchecked`` (signed, but there is no key here)."""
    signature = receipt.get("signature")
    if signature is None:
        return "unsigned"
    if key is None:
        return "unchecked"
    good = (isinstance(signature, dict) and signature.get("algorithm") == "hmac-sha256"
            and hmac.compare_digest(str(signature.get("value")).encode(), _mac(receipt, key).encode()))
    return "valid" if good else "wrong"


def trusted(receipt: dict[str, Any], key: bytes | None) -> str | None:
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
