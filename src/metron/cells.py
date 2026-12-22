"""What a partition was made of: a digest of the definition and one of what it read. If both still hold, it need
not be built again."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .catalog import Catalog, CatalogError
from .compiler.graph import code_sha256, parents
from .contract import Asset, ContractError
from .partitions import WHOLE

EMPTY = hashlib.sha256(b"").hexdigest()  # the content of a partition without rows


@dataclass(frozen=True)
class Pin:
    """One state of a table that a run reads."""

    receipt: dict[str, Any]
    file: Path

    @property
    def entry(self) -> dict[str, Any]:
        return {key: self.receipt[key] for key in ("snapshot_id", "data_sha256", "schema")}


def pin(catalog: Catalog, asset: str) -> Pin:
    """The current snapshot of ``asset``."""
    entry = catalog.snapshot(asset)
    home = catalog.directory(asset) / "snapshots" / entry["snapshot_id"]
    # A receipt can be missing or from before partitions; what the catalog says about the snapshot always counts.
    return Pin(read(home) | entry, home / "data.parquet")


def pins(catalog: Catalog, asset: Asset) -> dict[str, Pin] | None:
    """What ``asset`` would read now. None: something was never published."""
    try:
        return {name: pin(catalog, name) for name in sorted(parents(asset))}
    except CatalogError:
        return None


def read(directory: Path) -> dict[str, Any]:
    path = directory / "receipt.json"
    found: dict[str, Any] = json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}
    return found


def code(asset: Asset) -> str:
    """Changes with everything in the definition that can change a value: SQL, source, columns, event time."""
    parts = [code_sha256(asset), asset.source, asset.schema(), asset.event_time,
             asset.partitions.shape() if asset.partitions else None,
             [[k.columns, k.asset, k.references] for k in asset.foreign_keys]]
    return _digest(parts)


def upstream(asset: Asset, partition: str, read: Mapping[str, Pin]) -> str:
    """The content of all that ``partition`` reads from other tables; empty for a table that has a source.

    Foreign keys count here, because they decide which rows are set aside. For a table with a source they do not:
    its rows are judged again when they are fetched again, and a change of a neighbour is no reason to fetch.
    """
    if not asset.inputs:
        return ""
    same = asset.partitions.same if asset.partitions else ()
    found = [[name, other, content(read[other], partition if name in same else WHOLE), read[other].receipt["schema"]["version"]]
             for name, other in sorted(asset.inputs.items())]
    return _digest(found + [[k.asset, content(read[k.asset], WHOLE)] for k in asset.foreign_keys])


def content(pinned: Pin, partition: str) -> str:
    """The digest of the rows of a partition, or of the table."""
    if partition == WHOLE:
        return str(pinned.receipt["data_sha256"])
    return str(pinned.receipt.get("partitions", {}).get(partition, {}).get("sha256", EMPTY))


def fits(asset: Asset, name: str, pinned: Pin) -> str:
    """The column that partitions the input ``name``, which is read partition by partition."""
    ours, theirs = asset.partitions, pinned.receipt.get("partitioned_by")
    if not ours or not theirs or (ours.by, list(ours.values)) != (theirs["by"], theirs["values"]):
        raise ContractError(f"{asset.id}: {name} does not have the same partitions; take it out of same, or build "
                            f"{asset.inputs[name]} again if its definition says so by now")
    return str(theirs["column"])


def _digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()
