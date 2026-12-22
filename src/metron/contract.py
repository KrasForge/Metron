"""What a table must look like: its columns, its key, and the checks it passes before it is published."""

from __future__ import annotations

import hashlib
import json
import re
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

TYPES = {"text": "VARCHAR", "integer": "BIGINT", "number": "DOUBLE", "boolean": "BOOLEAN", "date": "DATE",
         "timestamp": "TIMESTAMP"}
NAME = re.compile(r"[a-z][a-z0-9_]*")
#: Types a column may be changed to without losing a value.
WIDER = {("integer", "number"), ("date", "timestamp")}


class ContractError(ValueError):
    """An asset's definition is wrong, or a change of it would break the tables already published."""


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    required: bool = False
    unit: str | None = None


@dataclass(frozen=True)
class Asset:
    id: str
    title: str
    directory: Path
    version: int
    columns: tuple[Column, ...]
    key: tuple[str, ...]
    source: dict[str, Any]
    event_time: str | None = None  # no value of it may lie after the run
    max_quarantine_ratio: float = 0.0
    min_rows: int = 1
    max_shrink_ratio: float = 0.5  # refuse a snapshot that lost more of its rows than this
    transform: str = "SELECT * FROM raw"
    meta: dict[str, Any] = field(default_factory=dict)
    schedule: dict[str, Any] = field(default_factory=dict)  # every_minutes, for ``metron orchestrate``
    #: name in ``transform.sql`` -> id of the asset it reads. An asset has a source or inputs, not both.
    inputs: dict[str, str] = field(default_factory=dict)

    def schema(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "key": list(self.key),
            "columns": [{"name": c.name, "type": c.type, "required": c.required, "unit": c.unit} for c in self.columns],
        }

    def digest(self) -> str:
        parts = [self.schema(), self.source, self.transform, self.event_time, *([self.inputs] if self.inputs else [])]
        text = json.dumps(parts, sort_keys=True)
        return hashlib.sha256(text.encode()).hexdigest()


def load(directory: Path) -> Asset:
    """Read ``asset.toml`` and, where there is one, ``transform.sql`` beside it."""
    path = directory / "asset.toml"
    try:
        raw = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError) as error:
        raise ContractError(f"{path}: {error}") from error
    try:
        columns = tuple(Column(**item) for item in raw["columns"])
        checks, sql = raw.get("checks", {}), directory / "transform.sql"
        asset = Asset(
            id=raw["id"], title=raw["title"], directory=directory, version=int(raw["version"]), columns=columns,
            key=tuple(raw["key"]), source=dict(raw.get("source", {})), event_time=checks.get("event_time"),
            max_quarantine_ratio=float(checks.get("max_quarantine_ratio", 0.0)),
            min_rows=int(checks.get("min_rows", 1)), max_shrink_ratio=float(checks.get("max_shrink_ratio", 0.5)),
            transform=sql.read_text(encoding="utf-8") if sql.is_file() else "SELECT * FROM raw",
            meta=dict(raw.get("meta", {})), schedule=dict(raw.get("schedule", {})),
            inputs=dict(raw.get("inputs", {})),
        )
    except (KeyError, TypeError, ValueError) as error:
        raise ContractError(f"{path}: {type(error).__name__}: {error}") from error
    names = [c.name for c in columns]
    if not NAME.fullmatch(asset.id) or not all(NAME.fullmatch(n) for n in names):
        raise ContractError(f"{path}: ids and column names are lower-case words joined by underscores")
    if len(set(names)) != len(names) or not names:
        raise ContractError(f"{path}: a table has columns, each named once")
    if unknown := sorted({c.type for c in columns} - set(TYPES)):
        raise ContractError(f"{path}: unknown column types {unknown}")
    if bool(asset.source) == bool(asset.inputs):
        raise ContractError(f"{path}: an asset has either a [source] or [inputs]")
    if not all(NAME.fullmatch(n) and isinstance(i, str) and NAME.fullmatch(i) for n, i in asset.inputs.items()):
        raise ContractError(f"{path}: inputs are name = \"asset id\"")
    if asset.id in asset.inputs.values():
        raise ContractError(f"{path}: an asset does not read itself")
    if asset.inputs and not sql.is_file():
        raise ContractError(f"{path}: an asset with inputs needs a transform.sql")
    if not asset.key or set(asset.key) - set(names):
        raise ContractError(f"{path}: the key names columns of the table")
    every = asset.schedule.get("every_minutes", 1)
    if set(asset.schedule) - {"every_minutes"} or type(every) not in (int, float) or every <= 0:
        raise ContractError(f"{path}: a schedule is every_minutes, a number above zero")
    if asset.event_time and asset.event_time not in names:
        raise ContractError(f"{path}: event_time names a column of the table")
    return asset


def breaking_changes(old: dict[str, Any], new: dict[str, Any]) -> list[str]:
    """Why a reader of tables published under ``old`` could fail on, or misread, tables under ``new``."""
    was, now = ({c["name"]: c for c in s["columns"]} for s in (old, new))
    found = [f"column {name} is gone" for name in was if name not in now]
    for name in was.keys() & now.keys():
        a, b = was[name], now[name]
        if a["type"] != b["type"] and (a["type"], b["type"]) not in WIDER:
            found.append(f"column {name} changes from {a['type']} to {b['type']}")
        if a["unit"] != b["unit"]:
            found.append(f"column {name} changes its unit from {a['unit']} to {b['unit']}")
    if old["key"] != new["key"]:
        found.append("the key changes")
    return sorted(found)
