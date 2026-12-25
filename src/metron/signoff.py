"""Verification (and test signing) of ``modulo.signoff-v1`` Ed25519 approval receipts.

Matches Modulo's ``DecisionStatement.SIGNOFF`` and ``ApprovalSigningService.signoff`` byte-for-byte:
the signed payload is a canonical JSON array of 14 NFC-normalized strings with compact separators,
signed with Ed25519. ``key_id`` is the lowercase hex SHA-256 of the X.509 SubjectPublicKeyInfo DER
encoding of the Ed25519 public key.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import os
import unicodedata
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .catalog import CatalogError
from .trusted_keys import (
    ACTIVE,
    TrustedKey,
    TrustedKeyRing,
    key_id_of,
    load_ring,
    parse_ed25519_public_key_der,
)

FORMAT = "modulo.signoff-v1"
ALGORITHM = "Ed25519"
MAX_STATEMENT_BYTES = 32_768
FIELDS: tuple[str, ...] = (
    "format",
    "key_id",
    "receipt_id",
    "card_id",
    "card_revision",
    "source",
    "kind",
    "external_id",
    "artifact_sha256",
    "artifact_checked",
    "outcome",
    "principal",
    "rationale",
    "decided_at",
)
KEY_ENV = "METRON_MODULO_PUBLIC_KEY"
KEY_FILE_ENV = "METRON_MODULO_PUBLIC_KEY_FILE"
KEYS_DIR_ENV = "METRON_MODULO_PUBLIC_KEYS_DIR"
TRUSTED_KEYS_FILE_ENV = "METRON_TRUSTED_KEYS_FILE"


@dataclass(frozen=True)
class VerifiedSignoff:
    """A cryptographically verified ``modulo.signoff-v1`` decision receipt."""

    key_id: str
    receipt_id: str
    card_id: str
    card_revision: str
    source: str
    kind: str
    external_id: str
    artifact_sha256: str
    artifact_checked: str
    outcome: str
    principal: str
    rationale: str
    decided_at: str
    digest: str

    def as_dict(self) -> dict[str, str]:
        return {
            "format": FORMAT,
            "key_id": self.key_id,
            "receipt_id": self.receipt_id,
            "card_id": self.card_id,
            "card_revision": self.card_revision,
            "source": self.source,
            "kind": self.kind,
            "external_id": self.external_id,
            "artifact_sha256": self.artifact_sha256,
            "artifact_checked": self.artifact_checked,
            "outcome": self.outcome,
            "principal": self.principal,
            "rationale": self.rationale,
            "decided_at": self.decided_at,
            "digest": self.digest,
        }


def canonical_statement(fields: Mapping[str, str]) -> str:
    """Encode the 14 ``modulo.signoff-v1`` fields as Modulo's canonical JSON string array."""
    if set(fields) != set(FIELDS):
        raise CatalogError("modulo.signoff-v1 statement does not have the exact required fields")
    if fields.get("format") != FORMAT:
        raise CatalogError(f"unsupported signoff format: {fields.get('format')!r}")
    values: list[str] = []
    for name in FIELDS:
        value = fields.get(name)
        if not isinstance(value, str):
            raise CatalogError(f"signoff field {name} must be a string")
        if not unicodedata.is_normalized("NFC", value):
            raise CatalogError(f"signoff field {name} is not NFC-normalized")
        if any(0xD800 <= ord(ch) <= 0xDFFF for ch in value):
            raise CatalogError(f"signoff field {name} contains invalid surrogate code points")
        values.append(value)
    result = "[" + ",".join(_quote(value) for value in values) + "]"
    if len(result.encode("utf-8")) > MAX_STATEMENT_BYTES:
        raise CatalogError("signoff statement exceeds maximum length")
    return result


def _quote(value: str) -> str:
    parts = ['"']
    for ch in value:
        code = ord(ch)
        if ch == '"':
            parts.append('\\"')
        elif ch == "\\":
            parts.append("\\\\")
        elif ch == "\b":
            parts.append("\\b")
        elif ch == "\f":
            parts.append("\\f")
        elif ch == "\n":
            parts.append("\\n")
        elif ch == "\r":
            parts.append("\\r")
        elif ch == "\t":
            parts.append("\\t")
        elif code < 32:
            parts.append(f"\\u{code:04x}")
        else:
            parts.append(ch)
    parts.append('"')
    return "".join(parts)


def _active_key_from_bytes(raw: bytes) -> TrustedKey:
    der = parse_ed25519_public_key_der(raw)
    return TrustedKey(key_id=key_id_of(der), algorithm=ALGORITHM, material=der, status=ACTIVE)


def load_trusted_key_ring(environ: Mapping[str, str] = os.environ) -> TrustedKeyRing:
    """Load active and retired Modulo Ed25519 verification keys from environment variables."""
    ring = TrustedKeyRing()

    if ring_path := environ.get(TRUSTED_KEYS_FILE_ENV, "").strip():
        ring = ring.merge(load_ring(Path(ring_path), default_algorithm=ALGORITHM))

    if inline := environ.get(KEY_ENV, "").strip():
        ring = ring.merge(TrustedKeyRing([_active_key_from_bytes(inline.encode("utf-8"))]))

    if file_path := environ.get(KEY_FILE_ENV, "").strip():
        path = Path(file_path)
        if path.suffix.lower() == ".json":
            ring = ring.merge(load_ring(path, default_algorithm=ALGORITHM))
        else:
            try:
                raw = path.read_bytes()
            except OSError as error:
                raise CatalogError(f"{KEY_FILE_ENV}: {error}") from error
            ring = ring.merge(TrustedKeyRing([_active_key_from_bytes(raw)]))

    if dir_path := environ.get(KEYS_DIR_ENV, "").strip():
        directory = Path(dir_path)
        if not directory.is_dir():
            raise CatalogError(f"{KEYS_DIR_ENV}: {directory} is not a directory")
        ring_file = directory / "trusted_keys.json"
        if ring_file.is_file():
            ring = ring.merge(load_ring(ring_file, default_algorithm=ALGORITHM))
        for child in sorted(directory.iterdir()):
            if child.is_file() and child.suffix.lower() in {".der", ".pem", ".pub", ".b64"}:
                ring = ring.merge(TrustedKeyRing([_active_key_from_bytes(child.read_bytes())]))

    return ring


def load_trusted_keys(environ: Mapping[str, str] = os.environ) -> dict[str, bytes]:
    """Load trusted Modulo Ed25519 public keys from environment variables: ``{key_id: der_bytes}``."""
    ring = load_trusted_key_ring(environ)
    return {key.key_id: key.material for key in ring.keys_for(ALGORITHM)}


def _ring_from_argument(trusted_keys: TrustedKeyRing | Mapping[str, bytes] | None) -> TrustedKeyRing:
    if trusted_keys is None:
        return load_trusted_key_ring()
    if isinstance(trusted_keys, TrustedKeyRing):
        return trusted_keys
    entries: list[TrustedKey] = []
    for kid, der in trusted_keys.items():
        if key_id_of(der) != kid:
            raise CatalogError(f"configured trusted key for {kid!r} does not match its SHA-256 key_id")
        entries.append(TrustedKey(key_id=kid, algorithm=ALGORITHM, material=der, status=ACTIVE))
    return TrustedKeyRing(entries)


def verify(
    envelope: Mapping[str, Any],
    trusted_keys: TrustedKeyRing | Mapping[str, bytes] | None = None,
    *,
    expected_source: str = "metron",
    expected_kind: str | None = None,
    expected_external_id: str | None = None,
    expected_artifact_sha256: str | None = None,
    allowed_outcomes: Iterable[str] = ("APPROVED", "REJECTED"),
) -> VerifiedSignoff:
    """Verify a ``modulo.signoff-v1`` Ed25519 envelope and return its parsed fields. Fails closed."""
    from cryptography.exceptions import InvalidSignature
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

    if not isinstance(envelope, Mapping):
        raise CatalogError("signoff receipt must be a JSON object")
    if envelope.get("algorithm") != ALGORITHM:
        raise CatalogError(f"unsupported signoff algorithm: {envelope.get('algorithm')!r}")
    if (state := envelope.get("signatureState")) is not None and state != "SERVER_SIGNED":
        raise CatalogError(f"signoff receipt is not signed (signatureState={state!r})")
    if (version := envelope.get("formatVersion")) is not None and version != 1:
        raise CatalogError(f"unsupported signoff formatVersion: {version!r}")

    statement = envelope.get("statement")
    signature_b64 = envelope.get("signature")
    if not isinstance(statement, str) or not isinstance(signature_b64, str):
        raise CatalogError("signoff receipt is missing statement or signature")
    statement_bytes = statement.encode("utf-8")
    if len(statement_bytes) > MAX_STATEMENT_BYTES:
        raise CatalogError("signoff statement exceeds maximum length")

    digest = hashlib.sha256(statement_bytes).hexdigest()
    if (claimed_digest := envelope.get("digest")) is not None and claimed_digest != digest:
        raise CatalogError("signoff receipt digest does not match statement")

    try:
        raw_values = json.loads(statement)
    except json.JSONDecodeError as error:
        raise CatalogError(f"signoff statement is not valid JSON: {error}") from error
    if not isinstance(raw_values, list) or len(raw_values) != len(FIELDS) or not all(
        isinstance(item, str) for item in raw_values
    ):
        raise CatalogError("signoff statement must be a 14-element string array")
    parsed = dict(zip(FIELDS, raw_values, strict=True))
    if canonical_statement(parsed) != statement:
        raise CatalogError("signoff statement is not in canonical modulo.signoff-v1 form")

    key_id = parsed["key_id"]
    if (envelope_key_id := envelope.get("keyId")) is not None and envelope_key_id != key_id:
        raise CatalogError("signoff envelope keyId does not match statement key_id")

    ring = _ring_from_argument(trusted_keys)
    if not ring.keys_for(ALGORITHM):
        raise CatalogError(
            "no trusted Modulo Ed25519 public key is configured "
            f"(set {TRUSTED_KEYS_FILE_ENV}, {KEY_ENV}, {KEY_FILE_ENV}, or {KEYS_DIR_ENV})"
        )
    trusted_entry = ring.get(key_id)
    if trusted_entry is None or trusted_entry.algorithm != ALGORITHM:
        raise CatalogError(f"signoff key_id {key_id!r} is not trusted")
    trusted_der = trusted_entry.material
    if key_id_of(trusted_der) != key_id:
        raise CatalogError(f"configured trusted key for {key_id!r} does not match its SHA-256 key_id")

    if (embedded_pub := envelope.get("publicKey")) is not None:
        if not isinstance(embedded_pub, str):
            raise CatalogError("signoff publicKey must be base64 text")
        try:
            embedded_der = base64.b64decode(embedded_pub, validate=True)
        except (binascii.Error, ValueError) as error:
            raise CatalogError("signoff publicKey is not valid base64") from error
        if embedded_der != trusted_der:
            raise CatalogError("signoff publicKey does not match the trusted key")

    try:
        signature = base64.b64decode(signature_b64, validate=True)
    except (binascii.Error, ValueError) as error:
        raise CatalogError("signoff signature is not valid base64") from error

    public_key = serialization.load_der_public_key(trusted_der)
    if not isinstance(public_key, Ed25519PublicKey):
        raise CatalogError("trusted signoff key is not Ed25519")
    try:
        public_key.verify(signature, statement_bytes)
    except InvalidSignature:
        raise CatalogError("signoff Ed25519 signature verification failed") from None

    # Enforce retired_valid_until against the signed decided_at timestamp (fail closed).
    trusted_entry.check_valid_at(parsed["decided_at"], require_tz=True)

    if parsed["source"] != expected_source:
        raise CatalogError(f"signoff source is {parsed['source']!r}, expected {expected_source!r}")
    if expected_kind is not None and parsed["kind"] != expected_kind:
        raise CatalogError(f"signoff kind is {parsed['kind']!r}, expected {expected_kind!r}")
    if expected_external_id is not None and parsed["external_id"] != expected_external_id:
        raise CatalogError(
            f"signoff external_id is {parsed['external_id']!r}, expected {expected_external_id!r}"
        )
    if expected_artifact_sha256 is not None and parsed["artifact_sha256"] != expected_artifact_sha256:
        raise CatalogError("signoff artifact_sha256 does not match the backfill artifact")
    allowed = tuple(allowed_outcomes)
    if parsed["outcome"] not in allowed:
        raise CatalogError(f"signoff outcome {parsed['outcome']!r} is not one of {', '.join(allowed)}")
    if not parsed["principal"].strip():
        raise CatalogError("signoff receipt is missing principal")
    if not parsed["rationale"].strip():
        raise CatalogError("signoff receipt is missing rationale")
    if (decision_id := envelope.get("decisionId")) is not None and decision_id != parsed["receipt_id"]:
        raise CatalogError("signoff decisionId does not match receipt_id")

    return VerifiedSignoff(
        key_id=key_id,
        receipt_id=parsed["receipt_id"],
        card_id=parsed["card_id"],
        card_revision=parsed["card_revision"],
        source=parsed["source"],
        kind=parsed["kind"],
        external_id=parsed["external_id"],
        artifact_sha256=parsed["artifact_sha256"],
        artifact_checked=parsed["artifact_checked"],
        outcome=parsed["outcome"],
        principal=parsed["principal"],
        rationale=parsed["rationale"],
        decided_at=parsed["decided_at"],
        digest=digest,
    )


def sign(fields: Mapping[str, str], private_key_der: bytes) -> dict[str, Any]:
    """Sign a ``modulo.signoff-v1`` statement with a PKCS#8 DER Ed25519 private key."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    loaded = serialization.load_der_private_key(private_key_der, password=None)
    if not isinstance(loaded, Ed25519PrivateKey):
        raise CatalogError("signing key must be an Ed25519 private key")
    public_der = loaded.public_key().public_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    )
    kid = key_id_of(public_der)
    complete = {**fields, "format": FORMAT, "key_id": kid}
    statement = canonical_statement(complete)
    statement_bytes = statement.encode("utf-8")
    signature = loaded.sign(statement_bytes)
    return {
        "decisionId": complete["receipt_id"],
        "signatureState": "SERVER_SIGNED",
        "formatVersion": 1,
        "algorithm": ALGORITHM,
        "keyId": kid,
        "publicKey": base64.b64encode(public_der).decode("ascii"),
        "statement": statement,
        "digest": hashlib.sha256(statement_bytes).hexdigest(),
        "signature": base64.b64encode(signature).decode("ascii"),
        "anchored": False,
    }
