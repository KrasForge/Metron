"""What a tool is, and what all of them work on."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ..catalog import Catalog
from ..contract import Asset, ContractError
from ..orchestrator import Ledger, planner
from .access import Caller


@dataclass(frozen=True)
class Lake:
    assets: Mapping[str, Asset]
    unreadable: list[str]
    catalog: Catalog
    ledger: Ledger
    namespaces: Mapping[str, str]
    consumers: Path
    max_partitions_per_call: int
    spill_bytes: int = 2048  # a larger answer is a resource; 0: never
    artifact_dir: Path | None = None  # persisted spilled payloads; None: <catalog.root>/_artifacts

    def asset(self, key: str) -> Asset:
        usable, wrong = planner.complete(self.assets)
        if key not in usable:
            raise ContractError(f"{key}: {wrong.get(key, 'there is no such asset')}")
        return usable[key]


@dataclass(frozen=True)
class Tool:
    name: str
    description: str
    scope: str
    call: Callable[..., dict[str, Any]]  # (lake, caller, **arguments)
    inputs: Mapping[str, dict[str, Any]] = field(default_factory=dict)
    required: tuple[str, ...] = ()
    changes: bool = False  # then each call is written to the audit log

    @property
    def schema(self) -> dict[str, Any]:
        return {
            "type": "object",
            "properties": dict(self.inputs),
            "required": list(self.required),
            "additionalProperties": False,
        }

    def usable_by(self, caller: Caller) -> bool:
        return caller.has(self.scope)


def text(description: str, longest: int = 200) -> dict[str, Any]:
    return {"type": "string", "description": description, "minLength": 1, "maxLength": longest}


def number(description: str, least: int, most: int, default: int) -> dict[str, Any]:
    return {
        "type": "integer",
        "description": description,
        "minimum": least,
        "maximum": most,
        "default": default,
    }


def spans(keys: list[str]) -> dict[str, Any]:
    """Partitions, short: a list of thousands of days helps nobody."""
    return {"partitions": keys} if len(keys) <= 12 else {"from": keys[0], "to": keys[-1], "count": len(keys)}
