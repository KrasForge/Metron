"""Multi-key ``trusted_keys.json`` ring loader with ``retired_valid_until`` cutoff enforcement (OIKOS-205).

Supports active keys plus retired keys carrying an explicit ISO-8601 UTC ``retired_valid_until``
cutoff. Historical receipts signed at or before ``retired_valid_until`` verify, while receipts
signed after ``retired_valid_until`` (or with missing/unparseable timestamps) fail closed.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .catalog import CatalogError

FORMAT = "krasforge.trusted-keys-v1"
ED25519 = "Ed25519"
HMAC_SHA256 = "hmac-sha256"
SUPPORTED_ALGORITHMS = frozenset({ED25519, HMAC_SHA256})
ACTIVE = "active"
RETIRED = "retired"
VALID_STATUSES = frozenset({ACTIVE, RETIRED})
SHORTEST_HMAC_KEY = 32


def key_id_of(public_key_der: bytes) -> str:
    """Lowercase hex SHA-256 of the X.509 SubjectPublicKeyInfo DER bytes."""
    return hashlib.sha256(public_key_der).hexdigest()


def parse_ed25519_public_key_der(raw: bytes) -> bytes:
    """Accept raw X.509 DER, PEM, or base64-encoded X.509 DER and return canonical X.509 DER."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

    text = raw.strip()
    if text.startswith(b"-----BEGIN "):
        try:
            loaded = serialization.load_pem_public_key(text)
        except ValueError as error:
            raise CatalogError("invalid Ed25519 PEM public key") from error
    else:
        try:
            loaded = serialization.load_der_public_key(raw)
        except ValueError:
            try:
                decoded = base64.b64decode(text, validate=True)
            except (binascii.Error, ValueError) as error:
                raise CatalogError("invalid Ed25519 public key encoding") from error
            try:
                loaded = serialization.load_der_public_key(decoded)
            except ValueError as error:
                raise CatalogError("invalid Ed25519 DER public key") from error
    if not isinstance(loaded, Ed25519PublicKey):
        raise CatalogError("trusted Ed25519 key must be Ed25519")
    return loaded.public_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    )


def parse_utc_timestamp(
    value: Any,
    *,
    field: str = "timestamp",
    require_tz: bool = True,
) -> datetime:
    """Parse an ISO-8601 timestamp and normalize it to UTC. Fails closed on malformed values."""
    if isinstance(value, datetime):
        if require_tz and value.tzinfo is None:
            raise CatalogError(f"{field} must be timezone-aware ISO-8601 UTC")
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    if not isinstance(value, str) or not value.strip():
        raise CatalogError(f"{field} must be a non-empty ISO-8601 timestamp string")
    text = value.strip()
    if "T" not in text:
        raise CatalogError(f"{field} must be a full ISO-8601 date-time with 'T' separator: {value!r}")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as error:
        raise CatalogError(f"{field} is not a valid ISO-8601 timestamp: {value!r}") from error
    if parsed.tzinfo is None:
        if require_tz:
            raise CatalogError(f"{field} must include an explicit UTC timezone offset ('Z' or '±HH:MM'): {value!r}")
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _format_utc(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat().replace("+00:00", "Z")


@dataclass(frozen=True)
class TrustedKey:
    """One active or retired verification key in a ``trusted_keys.json`` ring."""

    key_id: str
    algorithm: str
    material: bytes
    status: str = ACTIVE
    retired_valid_until: datetime | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.key_id, str) or not self.key_id.strip():
            raise CatalogError("trusted key is missing a non-empty key_id")
        if self.algorithm not in SUPPORTED_ALGORITHMS:
            raise CatalogError(f"unsupported trusted key algorithm: {self.algorithm!r}")
        if self.status not in VALID_STATUSES:
            raise CatalogError(f"unsupported trusted key status {self.status!r} for key_id {self.key_id!r}")
        if self.algorithm == ED25519:
            if key_id_of(self.material) != self.key_id:
                raise CatalogError(
                    f"trusted Ed25519 key_id {self.key_id!r} does not match its SHA-256 public key digest"
                )
        elif self.algorithm == HMAC_SHA256 and len(self.material) < SHORTEST_HMAC_KEY:
            raise CatalogError(
                f"trusted hmac-sha256 key {self.key_id!r} must be at least {SHORTEST_HMAC_KEY} bytes"
            )
        if self.status == ACTIVE and self.retired_valid_until is not None:
            raise CatalogError(
                f"active key {self.key_id!r} must not carry retired_valid_until"
            )
        if self.status == RETIRED:
            if self.retired_valid_until is None:
                raise CatalogError(
                    f"retired key {self.key_id!r} must define retired_valid_until (ISO-8601 UTC)"
                )
            if self.retired_valid_until.tzinfo is None:
                raise CatalogError(
                    f"retired key {self.key_id!r} retired_valid_until must be timezone-aware UTC"
                )

    def check_valid_at(
        self,
        signed_at: datetime | str | None,
        *,
        require_tz: bool = True,
    ) -> None:
        """Raise ``CatalogError`` if this key cannot validate a receipt signed at ``signed_at``."""
        if self.status == ACTIVE:
            return
        if self.retired_valid_until is None:
            raise CatalogError(f"retired key {self.key_id!r} has no retired_valid_until cutoff")
        if signed_at is None:
            raise CatalogError(f"retired key {self.key_id!r} requires a receipt timestamp for verification")
        moment = parse_utc_timestamp(signed_at, field="receipt timestamp", require_tz=require_tz)
        if moment > self.retired_valid_until:
            raise CatalogError(
                f"key_id {self.key_id!r} was retired after {_format_utc(self.retired_valid_until)}; "
                f"receipt signed at {_format_utc(moment)} is refused"
            )

    def is_valid_at(
        self,
        signed_at: datetime | str | None,
        *,
        require_tz: bool = True,
    ) -> bool:
        try:
            self.check_valid_at(signed_at, require_tz=require_tz)
            return True
        except CatalogError:
            return False


class TrustedKeyRing:
    """Immutable collection of active and retired verification keys indexed by ``key_id``."""

    def __init__(self, keys: Iterable[TrustedKey] = ()) -> None:
        indexed: dict[str, TrustedKey] = {}
        for key in keys:
            if key.key_id in indexed:
                raise CatalogError(f"duplicate key_id {key.key_id!r} in trusted key ring")
            indexed[key.key_id] = key
        self._keys = indexed

    def __bool__(self) -> bool:
        return bool(self._keys)

    def __len__(self) -> int:
        return len(self._keys)

    def __contains__(self, key_id: object) -> bool:
        return isinstance(key_id, str) and key_id in self._keys

    def __iter__(self) -> Iterator[TrustedKey]:
        return iter(self._keys.values())

    def get(self, key_id: str) -> TrustedKey | None:
        return self._keys.get(key_id)

    def keys_for(self, algorithm: str | None = None) -> tuple[TrustedKey, ...]:
        if algorithm is None:
            return tuple(self._keys.values())
        return tuple(key for key in self._keys.values() if key.algorithm == algorithm)

    def active_keys(self, algorithm: str | None = None) -> tuple[TrustedKey, ...]:
        return tuple(key for key in self.keys_for(algorithm) if key.status == ACTIVE)

    def retired_keys(self, algorithm: str | None = None) -> tuple[TrustedKey, ...]:
        return tuple(key for key in self.keys_for(algorithm) if key.status == RETIRED)

    def resolve(
        self,
        key_id: str,
        *,
        signed_at: datetime | str | None,
        algorithm: str | None = None,
        require_tz: bool = True,
    ) -> TrustedKey:
        """Resolve ``key_id`` and enforce algorithm + ``retired_valid_until`` cutoff. Fails closed."""
        entry = self._keys.get(key_id)
        if entry is None:
            raise CatalogError(f"key_id {key_id!r} is not trusted")
        if algorithm is not None and entry.algorithm != algorithm:
            raise CatalogError(
                f"key_id {key_id!r} uses algorithm {entry.algorithm!r}, expected {algorithm!r}"
            )
        entry.check_valid_at(signed_at, require_tz=require_tz)
        return entry

    def merge(self, other: TrustedKeyRing) -> TrustedKeyRing:
        """Merge two rings, failing closed if the same ``key_id`` has conflicting metadata."""
        merged = dict(self._keys)
        for key in other:
            existing = merged.get(key.key_id)
            if existing is not None:
                if existing != key:
                    raise CatalogError(
                        f"conflicting definitions for key_id {key.key_id!r} across trusted key sources"
                    )
                continue
            merged[key.key_id] = key
        return TrustedKeyRing(merged.values())


def _normalize_algorithm(raw: Any, default_algorithm: str, *, source: str) -> str:
    if raw is None:
        return default_algorithm
    if not isinstance(raw, str) or not raw.strip():
        raise CatalogError(f"{source}: key algorithm must be a non-empty string")
    text = raw.strip()
    if text.lower() == "ed25519":
        return ED25519
    if text.lower() == "hmac-sha256":
        return HMAC_SHA256
    raise CatalogError(f"{source}: unsupported algorithm {raw!r}")


def _parse_entry(
    entry: Any,
    *,
    default_algorithm: str,
    forced_status: str | None,
    source: str,
) -> TrustedKey:
    if isinstance(entry, str):
        if forced_status == RETIRED:
            raise CatalogError(f"{source}: retired keys must be objects with retired_valid_until")
        if default_algorithm != ED25519:
            raise CatalogError(f"{source}: {default_algorithm} keys in trusted_keys.json must be objects")
        der = parse_ed25519_public_key_der(entry.encode("utf-8"))
        return TrustedKey(key_id=key_id_of(der), algorithm=ED25519, material=der, status=ACTIVE)

    if not isinstance(entry, Mapping):
        raise CatalogError(f"{source}: each key entry must be a JSON object")

    algorithm = _normalize_algorithm(entry.get("algorithm"), default_algorithm, source=source)

    raw_status = entry.get("status")
    if forced_status is not None:
        if raw_status is not None and raw_status != forced_status:
            raise CatalogError(
                f"{source}: key in {forced_status!r} section has conflicting status {raw_status!r}"
            )
        status = forced_status
    elif raw_status is None:
        status = ACTIVE
    elif isinstance(raw_status, str):
        status = raw_status.strip().lower()
    else:
        raise CatalogError(f"{source}: key status must be a string")

    if status not in VALID_STATUSES:
        raise CatalogError(f"{source}: unsupported key status {raw_status!r}")

    raw_cutoff = entry.get("retired_valid_until")
    cutoff: datetime | None = None
    if raw_cutoff is not None:
        if status != RETIRED:
            raise CatalogError(f"{source}: only retired keys may set retired_valid_until")
        cutoff = parse_utc_timestamp(raw_cutoff, field=f"{source} retired_valid_until", require_tz=True)
    elif status == RETIRED:
        raise CatalogError(f"{source}: retired key is missing required retired_valid_until")

    claimed_id = entry.get("key_id") if "key_id" in entry else entry.get("keyId")
    if claimed_id is not None and (not isinstance(claimed_id, str) or not claimed_id.strip()):
        raise CatalogError(f"{source}: key_id must be a non-empty string when provided")

    if algorithm == ED25519:
        raw_pub = entry.get("public_key") if "public_key" in entry else entry.get("publicKey")
        if not isinstance(raw_pub, str) or not raw_pub.strip():
            raise CatalogError(f"{source}: Ed25519 key entry is missing 'public_key'")
        der = parse_ed25519_public_key_der(raw_pub.encode("utf-8"))
        derived_id = key_id_of(der)
        if claimed_id is not None and claimed_id != derived_id:
            raise CatalogError(
                f"{source}: key_id {claimed_id!r} does not match derived SHA-256 {derived_id!r}"
            )
        return TrustedKey(
            key_id=derived_id,
            algorithm=ED25519,
            material=der,
            status=status,
            retired_valid_until=cutoff,
        )

    raw_secret = entry.get("secret") if "secret" in entry else entry.get("key")
    if not isinstance(raw_secret, str) or not raw_secret.strip():
        raise CatalogError(f"{source}: hmac-sha256 key entry is missing 'secret'")
    secret = raw_secret.strip().encode("utf-8")
    if len(secret) < SHORTEST_HMAC_KEY:
        raise CatalogError(f"{source}: hmac-sha256 secret must be at least {SHORTEST_HMAC_KEY} bytes")
    if claimed_id is None:
        raise CatalogError(f"{source}: hmac-sha256 key entry is missing required 'key_id'")
    return TrustedKey(
        key_id=claimed_id.strip(),
        algorithm=HMAC_SHA256,
        material=secret,
        status=status,
        retired_valid_until=cutoff,
    )


def parse_ring(
    data: Any,
    *,
    default_algorithm: str = ED25519,
    source: str = "trusted_keys.json",
) -> TrustedKeyRing:
    """Parse a decoded ``trusted_keys.json`` payload into a validated ``TrustedKeyRing``."""
    parsed_keys: list[TrustedKey] = []

    if isinstance(data, Mapping):
        if "keys" in data:
            raw_keys = data["keys"]
            if not isinstance(raw_keys, list):
                raise CatalogError(f"{source}: 'keys' must be a JSON array")
            for item in raw_keys:
                parsed_keys.append(
                    _parse_entry(item, default_algorithm=default_algorithm, forced_status=None, source=source)
                )
            return TrustedKeyRing(parsed_keys)

        if "active" in data or "retired" in data:
            for section, forced in (("active", ACTIVE), ("retired", RETIRED)):
                if section not in data:
                    continue
                items = data[section]
                if not isinstance(items, list):
                    raise CatalogError(f"{source}: {section!r} must be a JSON array")
                for item in items:
                    parsed_keys.append(
                        _parse_entry(
                            item, default_algorithm=default_algorithm, forced_status=forced, source=source
                        )
                    )
            return TrustedKeyRing(parsed_keys)

        # Legacy flat mapping {label_or_kid: pem_or_b64_str} of active keys.
        for label, value in data.items():
            if not isinstance(value, str):
                raise CatalogError(
                    f"{source}: unrecognized trusted_keys.json structure (expected 'keys' list or string map)"
                )
            key = _parse_entry(
                value, default_algorithm=default_algorithm, forced_status=ACTIVE, source=source
            )
            if (
                isinstance(label, str)
                and len(label) == 64
                and all(c in "0123456789abcdef" for c in label)
                and label != key.key_id
            ):
                raise CatalogError(f"{source}: key_id {label!r} does not match derived {key.key_id!r}")
            parsed_keys.append(key)
        return TrustedKeyRing(parsed_keys)

    if isinstance(data, list):
        for item in data:
            parsed_keys.append(
                _parse_entry(item, default_algorithm=default_algorithm, forced_status=None, source=source)
            )
        return TrustedKeyRing(parsed_keys)

    raise CatalogError(f"{source}: trusted_keys.json must be a JSON object or array")


def load_ring(path: Path, *, default_algorithm: str = ED25519) -> TrustedKeyRing:
    """Load and validate a ``trusted_keys.json`` key ring from disk. Fails closed."""
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as error:
        raise CatalogError(f"{path}: {error}") from error
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as error:
        raise CatalogError(f"{path}: invalid JSON: {error}") from error
    return parse_ring(data, default_algorithm=default_algorithm, source=str(path))
