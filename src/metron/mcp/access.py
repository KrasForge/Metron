r"""Who calls, what they may do, and what they changed.

The token file is the one of Noesis, with tokens of 32 characters or more:

    {"<token>": {"client_id": "techne", "scopes": ["metron:read"]}}

    metron:read                      every tool that changes nothing
    metron:read:<scope>              read-only tools restricted to a namespace, asset, pack, or decimal prefix (e.g. d33*)
    metron:materialize:<scope>       execute_backfill and resume_failed_wave for matching tables (exact or decimal prefix e.g. d33*)
    metron:promote                   promote_staged_snapshot
    metron:circuit:reset             reset_circuit_breaker
    metron:approve                   decide_backfill, for a backfill somebody else asked for

A namespace is the first directory below the assets directory: ``economics`` for
``assets/economics/eurostat_unemployment``, ``macro_vintages`` for ``assets/macro_vintages``. ``*`` is
all of them (for ``metron:materialize:*`` only). Decimal wildcards must match
``^d(?:[0-9]{1,2}|[0-9]{3}(?:_[a-z0-9_]*)?)\*$`` (e.g., ``d3*``, ``d33*``, ``d330*``, ``d330_*``); overly
broad or non-decimal wildcards (``*`` in read/decimal matching, ``**``, ``d*``, ``foo*``, ``personal*``,
``../d33*``) fail closed.
"""

from __future__ import annotations

import fcntl
import hashlib
import hmac
import json
import logging
import os
import re
import stat
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ..catalog import CatalogError, utc
from ..contract import Asset

READ, READ_SCOPED, PROMOTE, RESET, APPROVE, MATERIALIZE = (
    "metron:read",
    "metron:read:",
    "metron:promote",
    "metron:circuit:reset",
    "metron:approve",
    "metron:materialize:",
)
#: Strict ADR-008 decimal class/division wildcard pattern (e.g. d3*, d33*, d330*, d330_*, d330_econ*).
DECIMAL_WILDCARD = re.compile(r"^d(?:[0-9]{1,2}|[0-9]{3}(?:_[a-z0-9_]*)?)\*$")
#: Valid decimal pack/division identifier that a decimal wildcard is allowed to match.
DECIMAL_TARGET = re.compile(r"^d[0-9]{3}(?:_[a-z][a-z0-9_]*)?$")
#: Exact asset, namespace, or pack identifier (no wildcards or path characters).
EXACT_TARGET = re.compile(r"^[a-z][a-z0-9_]*$")
SHORTEST_TOKEN = 32
LOG = "mcp-audit.jsonl"

logger = logging.getLogger("metron.mcp")


class Denied(CatalogError):
    """The caller may not do this."""


def is_decimal_wildcard(pattern: str) -> bool:
    """Whether ``pattern`` is a strict ADR-008 decimal class/division wildcard (fail closed otherwise)."""
    return bool(DECIMAL_WILDCARD.fullmatch(pattern))


def match_decimal_wildcard(pattern: str, target: str) -> bool:
    """Match a strict ADR-008 decimal wildcard against a decimal pack ID or ``d<division>`` target.

    Fails closed (returns ``False``) for overly broad or non-decimal wildcards such as ``*``, ``**``,
    ``d*``, ``foo*``, ``personal*``, or path-traversal attempts like ``../d33*``, and never matches
    non-decimal targets such as ``personal_ledgers``.
    """
    if not DECIMAL_WILDCARD.fullmatch(pattern) or not DECIMAL_TARGET.fullmatch(target):
        return False
    return target.startswith(pattern[:-1])


def asset_targets(namespace: str, asset: Asset | None = None) -> tuple[str, ...]:
    """All canonical scope targets identifying an asset: namespace, id, pack, decimal_id, and d<division>."""
    found: list[str] = [namespace]
    if asset is not None:
        for candidate in (
            asset.id,
            asset.pack,
            asset.decimal_id,
            f"d{asset.decimal_division}" if asset.decimal_division else None,
        ):
            if candidate and candidate not in found:
                found.append(candidate)
    return tuple(found)


def _valid_target(target: str, *, allow_all: bool = False) -> bool:
    if allow_all and target == "*":
        return True
    return bool(EXACT_TARGET.fullmatch(target) or DECIMAL_WILDCARD.fullmatch(target))


def _scope_matches(scope: str, prefix: str, targets: Iterable[str]) -> bool:
    if not scope.startswith(prefix):
        return False
    pattern = scope.removeprefix(prefix)
    if EXACT_TARGET.fullmatch(pattern):
        return pattern in targets
    if DECIMAL_WILDCARD.fullmatch(pattern):
        return any(match_decimal_wildcard(pattern, target) for target in targets)
    return False


@dataclass(frozen=True)
class Caller:
    id: str
    scopes: frozenset[str]

    def has(self, scope: str) -> bool:
        """``metron:materialize:`` alone asks for any valid materialize scope; ``metron:read`` also accepts valid scoped reads."""
        if scope == READ:
            return READ in self.scopes or any(
                s.startswith(READ_SCOPED) and _valid_target(s.removeprefix(READ_SCOPED))
                for s in self.scopes
            )
        if scope == MATERIALIZE:
            return any(
                s.startswith(MATERIALIZE) and _valid_target(s.removeprefix(MATERIALIZE), allow_all=True)
                for s in self.scopes
            )
        return scope in self.scopes

    def need(self, scope: str) -> None:
        if not self.has(scope):
            raise Denied(
                f"{self.id} may not do this: it needs the scope {scope}{'*' * (scope == MATERIALIZE)}"
            )

    def may_read(self, namespace: str, asset: Asset | None = None) -> bool:
        if READ in self.scopes:
            return True
        targets = asset_targets(namespace, asset)
        return any(_scope_matches(scope, READ_SCOPED, targets) for scope in self.scopes)

    def need_read(self, namespace: str, asset: Asset | None = None) -> None:
        if not self.may_read(namespace, asset):
            raise Denied(f"{self.id} may not do this: it needs the scope {READ_SCOPED}{namespace}")

    def need_read_assets(
        self,
        keys: Iterable[str],
        namespaces: Mapping[str, str],
        assets: Mapping[str, Asset],
    ) -> None:
        if READ in self.scopes:
            return
        missing = sorted(
            {
                namespaces.get(key, key)
                for key in keys
                if not self.may_read(namespaces.get(key, key), assets.get(key))
            }
        )
        if missing:
            raise Denied(
                f"{self.id} may not do this: it needs the scope "
                + " and ".join(READ_SCOPED + name for name in missing)
            )

    def may_build(self, namespace: str, asset: Asset | None = None) -> bool:
        if MATERIALIZE + "*" in self.scopes:
            return True
        targets = asset_targets(namespace, asset)
        return any(_scope_matches(scope, MATERIALIZE, targets) for scope in self.scopes)

    def need_build(self, namespaces: Iterable[str]) -> None:
        if missing := sorted({n for n in namespaces if not self.may_build(n)}):
            raise Denied(
                f"{self.id} may not do this: it needs the scope "
                + " and ".join(MATERIALIZE + name for name in missing)
            )

    def need_build_assets(
        self,
        keys: Iterable[str],
        namespaces: Mapping[str, str],
        assets: Mapping[str, Asset],
    ) -> None:
        missing = sorted(
            {
                namespaces[key]
                for key in keys
                if not self.may_build(namespaces[key], assets.get(key))
            }
        )
        if missing:
            raise Denied(
                f"{self.id} may not do this: it needs the scope "
                + " and ".join(MATERIALIZE + name for name in missing)
            )


def _known_metron_scope(scope: str) -> bool:
    if scope in (READ, PROMOTE, RESET, APPROVE):
        return True
    if scope.startswith(MATERIALIZE):
        return _valid_target(scope.removeprefix(MATERIALIZE), allow_all=True)
    if scope.startswith(READ_SCOPED):
        return _valid_target(scope.removeprefix(READ_SCOPED), allow_all=False)
    return False


def known_scopes(scopes: Collection[str]) -> frozenset[str]:
    """Those of Metron. A file may serve other programs too, but a misspelt scope of Metron is an error."""
    ours = {s for s in scopes if s.startswith("metron:")}
    if wrong := sorted(s for s in ours if not _known_metron_scope(s)):
        raise ValueError(f"there is no scope {', '.join(wrong)}")
    return frozenset(ours)


def namespaces(assets: Mapping[str, Asset], directories: Iterable[Path]) -> dict[str, str]:
    """asset -> its namespace."""
    found = {}
    for key, asset in assets.items():
        home = next(d for d in directories if asset.directory.is_relative_to(d))
        found[key] = (*asset.directory.relative_to(home).parts, key)[0]
    return found


class Tokens:
    """The callers of a token file. A changed file counts at once; a broken one lets nobody in."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._stamp, self._callers = self._look(), self._load()

    def caller(self, token: str) -> Caller | None:
        try:
            if (stamp := self._look()) != self._stamp:
                self._stamp, self._callers = stamp, []
                self._callers = self._load()
                logger.info("read the changed token file: %d callers", len(self._callers))
        except CatalogError as error:
            self._callers = []
            logger.error("nobody gets in: %s", error)
        given, found = _digest(token), None
        for digest, caller in self._callers:  # all of them, so the time says nothing
            if hmac.compare_digest(digest, given):
                found = caller
        return found

    def _look(self) -> tuple[int, int, int]:
        try:
            found = self.path.stat()
        except OSError as error:
            raise CatalogError(f"the token file cannot be read: {error.strerror}") from None
        if not stat.S_ISREG(found.st_mode) or found.st_mode & 0o027:
            raise CatalogError(
                "the token file is a file that only its owner may write, and only owner and group read"
            )
        return found.st_mtime_ns, found.st_ino, found.st_size

    def _load(self) -> list[tuple[bytes, Caller]]:
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict) or not raw:
                raise ValueError("it names no caller")
            found, names = [], set()
            for token, identity in raw.items():
                if len(token) < SHORTEST_TOKEN or not token.isascii() or token != token.strip():
                    raise ValueError(f"a token has {SHORTEST_TOKEN} characters or more, all ASCII")
                if not isinstance(identity, dict) or set(identity) != {"client_id", "scopes"}:
                    raise ValueError("a caller has client_id and scopes")
                name, scopes = identity["client_id"], identity["scopes"]
                if not isinstance(name, str) or not name.strip() or name in names:
                    raise ValueError("each caller has a client_id of its own")
                if (
                    not isinstance(scopes, list)
                    or not scopes
                    or not all(isinstance(s, str) and s for s in scopes)
                ):
                    raise ValueError("scopes are a list of texts")
                names.add(name)
                found.append((_digest(token), Caller(name, known_scopes(scopes))))
            return found
        except json.JSONDecodeError:  # its message could quote the file
            raise CatalogError("the token file is not JSON") from None
        except (OSError, ValueError) as error:
            raise CatalogError(f"the token file is not usable: {error}") from None


def _digest(token: str) -> bytes:
    return hashlib.sha256(token.encode("utf-8", "surrogateescape")).digest()


def record(root: Path, entry: Mapping[str, Any]) -> None:
    """Add a line to ``<root>/mcp-audit.jsonl``. Raises if that fails: nothing changes without a record."""
    line = json.dumps({"at": utc(), **entry}, ensure_ascii=False)
    try:
        root.mkdir(parents=True, exist_ok=True)
        number = os.open(root / LOG, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
        try:
            fcntl.flock(number, fcntl.LOCK_EX)
            os.write(number, line.encode() + b"\n")
            os.fsync(number)
        finally:
            os.close(number)
    except OSError as error:
        raise CatalogError(
            f"the audit log cannot be written, so nothing may change: {error.strerror}"
        ) from error
    logger.info("audit %s", line)
