"""Who calls, what they may do, and what they changed.

The token file is the one of Noesis, with tokens of 32 characters or more:

    {"<token>": {"client_id": "techne", "scopes": ["metron:read"]}}

    metron:read                      every tool that changes nothing
    metron:materialize:<namespace>   execute_backfill and resume_failed_wave for its tables
    metron:promote                   promote_staged_snapshot
    metron:circuit:reset             reset_circuit_breaker
    metron:approve                   decide_backfill, for a backfill somebody else asked for

A namespace is the first directory below the assets directory: ``economics`` for
``assets/economics/eurostat_unemployment``, ``macro_vintages`` for ``assets/macro_vintages``. ``*`` is
all of them.
"""

from __future__ import annotations

import fcntl
import hashlib
import hmac
import json
import logging
import os
import stat
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ..catalog import CatalogError, utc
from ..contract import Asset

READ, PROMOTE, RESET, APPROVE, MATERIALIZE = (
    "metron:read",
    "metron:promote",
    "metron:circuit:reset",
    "metron:approve",
    "metron:materialize:",
)
SHORTEST_TOKEN = 32
LOG = "mcp-audit.jsonl"

logger = logging.getLogger("metron.mcp")


class Denied(CatalogError):
    """The caller may not do this."""


@dataclass(frozen=True)
class Caller:
    id: str
    scopes: frozenset[str]

    def has(self, scope: str) -> bool:
        """``metron:materialize:`` alone asks for any namespace."""
        return (
            scope in self.scopes
            or scope == MATERIALIZE
            and any(s.startswith(MATERIALIZE) for s in self.scopes)
        )

    def need(self, scope: str) -> None:
        if not self.has(scope):
            raise Denied(
                f"{self.id} may not do this: it needs the scope {scope}{'*' * (scope == MATERIALIZE)}"
            )

    def may_build(self, namespace: str) -> bool:
        return bool({MATERIALIZE + namespace, MATERIALIZE + "*"} & self.scopes)

    def need_build(self, namespaces: Iterable[str]) -> None:
        if missing := sorted({n for n in namespaces if not self.may_build(n)}):
            raise Denied(
                f"{self.id} may not do this: it needs the scope "
                + " and ".join(MATERIALIZE + name for name in missing)
            )


def known_scopes(scopes: Collection[str]) -> frozenset[str]:
    """Those of Metron. A file may serve other programs too, but a misspelt scope of Metron is an error."""
    ours = {s for s in scopes if s.startswith("metron:")}
    if wrong := sorted(
        s
        for s in ours
        if s not in (READ, PROMOTE, RESET, APPROVE) and not (s.startswith(MATERIALIZE) and s != MATERIALIZE)
    ):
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
