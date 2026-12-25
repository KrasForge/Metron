"""Answers that are too large for the context of a model: the caller gets a digest, and the rest as a resource.

When given a ``directory`` (the default for ``metron serve``), spilled payloads (> ``limit`` bytes, default
2 KiB) are persisted to content-addressed files on disk under ``artifact://<sha256>`` (HARNESS-03) so they
survive server restarts while still enforcing per-caller access control and SHA-256 integrity checks.
When instantiated without a directory (or if the target directory is read-only), spills fall back to
bounded in-memory storage under ``metron://answers/<token>``.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import tempfile
import threading
import time
from collections import OrderedDict
from pathlib import Path
from typing import Any

from .access import Caller, Denied

ARTIFACT_SCHEME = "artifact://"
SCHEME = "metron://answers/"
ARTIFACTS_DIR = "_artifacts"
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
SECONDS, MOST_BYTES = 3600, 64 * 2**20
ONE = 200  # a value of an answer up to this size is repeated in the digest


class Answers:
    def __init__(self, directory: Path | None = None) -> None:
        self.directory = Path(directory) if directory is not None else None
        self._kept: OrderedDict[str, tuple[str, float, str]] = OrderedDict()  # id -> caller, until, text
        self._lock = threading.Lock()

    def fit(self, caller: Caller, answer: dict[str, Any], limit: int) -> dict[str, Any]:
        """``answer``, or its digest if it is larger than ``limit`` bytes as the library writes it."""
        size = _size(answer)
        if not limit or size <= limit:
            return answer
        text = json.dumps(answer, default=str)
        raw = text.encode("utf-8")
        digest = hashlib.sha256(raw).hexdigest()
        uri = self._persist(caller, digest, raw)
        if uri is None:
            name = secrets.token_urlsafe(24)
            with self._lock:
                self._kept[name] = (caller.id, time.monotonic() + SECONDS, text)
                while len(self._kept) > 1 and (
                    sum(len(kept[2]) for kept in self._kept.values()) > MOST_BYTES
                    or next(iter(self._kept.values()))[1] < time.monotonic()
                ):
                    self._kept.popitem(last=False)
            uri = SCHEME + name
        left_out: dict[str, str] = {}
        spilled = {
            "uri": uri,
            "bytes": len(raw),
            "sha256": digest,
            "how": "read this resource for the whole answer, or ask for less",
            "left_out": left_out,
        }
        shown: dict[str, Any] = {"spilled": spilled}
        for key, value in answer.items():  # what is short stays, for example a plan_token
            if _size(value) <= ONE and _size(shown | {key: value}) <= limit:
                shown[key] = value
        for key, value in answer.items():
            if key not in shown:
                left_out[key] = (
                    f"{len(value)} entries" if isinstance(value, list | dict) else f"{_size(value)} bytes"
                )
                if _size(shown) > limit:
                    del left_out[key]
        return shown

    def get(self, caller: Caller, uri: str) -> str:
        if uri.startswith(ARTIFACT_SCHEME):
            return self._read_artifact(caller, uri.removeprefix(ARTIFACT_SCHEME))
        with self._lock:
            owner, until, text = self._kept.get(uri.removeprefix(SCHEME), ("", 0.0, ""))
        if owner != caller.id or until < time.monotonic():
            raise Denied(
                "there is no such answer for you: it is too old, or the server has restarted. Call the tool again"
            )
        return text

    def artifact_path(self, uri: str) -> Path | None:
        """On-disk path for a persisted ``artifact://<sha256>`` URI, or None if invalid/in-memory."""
        if self.directory is None or not uri.startswith(ARTIFACT_SCHEME):
            return None
        digest = uri.removeprefix(ARTIFACT_SCHEME)
        if not SHA256_RE.fullmatch(digest):
            return None
        return self.directory / f"{digest}.json"

    def _persist(self, caller: Caller, digest: str, raw: bytes) -> str | None:
        if self.directory is None:
            return None
        with self._lock:
            try:
                self.directory.mkdir(parents=True, exist_ok=True)
                data_path = self.directory / f"{digest}.json"
                meta_path = self.directory / f"{digest}.meta.json"
                if not data_path.is_file():
                    _atomic_write(data_path, raw)
                owners: dict[str, float] = {}
                if meta_path.is_file():
                    try:
                        existing = json.loads(meta_path.read_text(encoding="utf-8"))
                        if isinstance(existing, dict) and isinstance(existing.get("owners"), dict):
                            owners = {str(k): float(v) for k, v in existing["owners"].items()}
                    except (OSError, ValueError, TypeError):
                        owners = {}
                owners[caller.id] = time.time()
                meta = {"sha256": digest, "bytes": len(raw), "owners": owners}
                _atomic_write(meta_path, json.dumps(meta, sort_keys=True).encode("utf-8"))
            except OSError:
                return None
        return ARTIFACT_SCHEME + digest

    def _read_artifact(self, caller: Caller, digest: str) -> str:
        if self.directory is None or not SHA256_RE.fullmatch(digest):
            raise Denied("there is no such artifact for you")
        data_path = self.directory / f"{digest}.json"
        meta_path = self.directory / f"{digest}.meta.json"
        try:
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
            owners = meta.get("owners") if isinstance(meta, dict) else None
            if not isinstance(owners, dict) or caller.id not in owners:
                raise Denied("there is no such artifact for you")
            raw = data_path.read_bytes()
        except OSError:
            raise Denied("there is no such artifact for you") from None
        except ValueError:
            raise Denied("there is no such artifact for you") from None
        if hashlib.sha256(raw).hexdigest() != digest:
            raise Denied("the stored artifact failed its SHA-256 integrity check")
        return raw.decode("utf-8")


def _atomic_write(path: Path, payload: bytes) -> None:
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    tmp_path = Path(tmp_name)
    try:
        os.chmod(fd, 0o600)
        with os.fdopen(fd, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def _size(value: Any) -> int:
    return len(json.dumps(value, default=str, indent=2).encode())
