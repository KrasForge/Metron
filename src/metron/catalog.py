"""Published snapshots on disk. A snapshot never changes; one small file says which is current.

    <root>/<asset>/snapshots/<snapshot id>/data.parquet, quarantine.parquet, receipt.json
    <root>/<asset>/current_manifest.json

Readers open the manifest and then the Parquet file it names, so they never wait for a writer and never see a
half-written table: the manifest is replaced in one step, after the snapshot is complete.
"""

from __future__ import annotations

import fcntl
import json
import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

MANIFEST = "current_manifest.json"
CONTRACT = "metron-manifest-v1"


class CatalogError(RuntimeError):
    pass


class Catalog:
    def __init__(self, root: Path) -> None:
        self.root = Path(root)

    def directory(self, asset: str) -> Path:
        return self.root / asset

    @contextmanager
    def writing(self, asset: str) -> Iterator[None]:
        """One writer for an asset at a time; readers need no lock."""
        home = self.directory(asset)
        (home / "snapshots").mkdir(parents=True, exist_ok=True)
        with open(home / ".lock", "w") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise CatalogError(f"{asset} is being built by another process") from None
            yield

    def manifest(self, asset: str) -> dict[str, Any] | None:
        path = self.directory(asset) / MANIFEST
        return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None

    def publish(self, asset: str, receipt: dict[str, Any]) -> dict[str, Any]:
        before = self.manifest(asset)
        history = (before or {}).get("history", [])
        entry = {key: receipt[key] for key in ("snapshot_id", "recorded_at", "rows", "data_sha256", "schema")}
        manifest = {
            "contract": CONTRACT, "asset": asset, "current": entry["snapshot_id"],
            "data": f"snapshots/{entry['snapshot_id']}/data.parquet", "history": [*history, entry],
        }
        write_json(self.directory(asset) / MANIFEST, manifest)
        return manifest

    def snapshot(self, asset: str, as_of: str | None = None) -> dict[str, Any]:
        """The snapshot that was current at ``as_of`` (an ISO time in UTC), or the current one."""
        manifest = self.manifest(asset)
        if manifest is None:
            raise CatalogError(f"{asset} has no published snapshot")
        known = [h for h in manifest["history"] if as_of is None or h["recorded_at"] <= as_of]
        if not known:
            raise CatalogError(f"{asset} had no published snapshot at {as_of}")
        return known[-1]

    def path(self, asset: str, as_of: str | None = None) -> Path:
        return self.directory(asset) / "snapshots" / self.snapshot(asset, as_of)["snapshot_id"] / "data.parquet"

    def assets(self) -> list[str]:
        return sorted(p.parent.name for p in self.root.glob(f"*/{MANIFEST}"))


def write_json(path: Path, value: Any) -> None:
    """Replace ``path`` in one step."""
    temporary = path.with_name(f".{path.name}.{os.getpid()}")
    with open(temporary, "w", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2, sort_keys=True)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)
