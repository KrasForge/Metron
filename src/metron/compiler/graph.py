"""Which asset reads which, and a digest of what an asset's SQL means."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping
from graphlib import CycleError, TopologicalSorter
from typing import Any

import duckdb

from ..contract import Asset, ContractError


def parents(asset: Asset) -> set[str]:
    """The assets it reads, and those its foreign keys point to: both have to be built before it."""
    return {*asset.inputs.values(), *(key.asset for key in asset.foreign_keys)}


def order(assets: Mapping[str, Asset]) -> list[str]:
    """Every asset after the ones it reads. The same definitions always give the same order."""
    for key, asset in sorted(assets.items()):
        if missing := sorted(parents(asset) - set(assets)):
            raise ContractError(f"{key} reads {', '.join(missing)}, which no definition describes")
    sorter = TopologicalSorter({key: sorted(parents(assets[key])) for key in sorted(assets)})
    try:
        return list(sorter.static_order())
    except CycleError as error:
        # graphlib names each asset before the one that reads it.
        raise ContractError("assets read each other in a circle: " + " -> ".join(error.args[1])) from None


def downstream(assets: Mapping[str, Asset], ids: Iterable[str]) -> list[str]:
    """``ids`` and every asset that reads them, directly or not, in the order to build them."""
    found = set(ids)
    if unknown := sorted(found - set(assets)):
        raise ContractError("unknown assets: " + ", ".join(unknown))
    ordered = order(assets)
    for key in ordered:
        if found & parents(assets[key]):
            found.add(key)
    return [key for key in ordered if key in found]


def code_sha256(asset: Asset) -> str:
    """Changes when the parsed SQL or the inputs change, not for comments, white space or keyword case."""
    return code_digest(asset.transform, asset.inputs)


def code_digest(sql: str, inputs: Mapping[str, str]) -> str:
    with duckdb.connect() as db:  # the shared connection may be in use
        tree = json.loads(db.execute("SELECT json_serialize_sql(?::VARCHAR)", [sql]).fetchall()[0][0])
    # DuckDB cannot serialize every statement (PIVOT is one it cannot). Then the text itself counts.
    meaning = sql if tree["error"] else _without_positions(tree["statements"])
    return hashlib.sha256(json.dumps([meaning, dict(inputs)], sort_keys=True).encode()).hexdigest()


def _without_positions(node: Any) -> Any:
    if isinstance(node, dict):
        return {k: _without_positions(v) for k, v in node.items() if not k.startswith("query_location")}
    return [_without_positions(item) for item in node] if isinstance(node, list) else node
