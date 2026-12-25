"""``metron diff <a> <b>``: what changed between two snapshots of an asset."""

from __future__ import annotations

import argparse
import json
import os
from collections.abc import Callable
from typing import Any

from ..catalog import Catalog
from ..contract import Asset
from ..wap import snapshots


def add(sub: Any) -> dict[str, Callable[..., int]]:
    parser = sub.add_parser("diff", help="schema, rows, keys and quantiles of two snapshots")
    parser.add_argument("a", help="snapshot id, the older one")
    parser.add_argument("b", help="snapshot id, the newer one")
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--memory", default=os.environ.get("METRON_DUCKDB_MEM", "2.5GB"))
    return {"diff": _diff}


def _diff(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    found = snapshots.diff(catalog, options.a, options.b, memory=options.memory)
    if options.json:
        print(json.dumps(found, indent=2, sort_keys=True))
        return 0
    schema, keys = found["schema"], found["keys"]
    print(f"{found['asset']}: {found['from']} -> {found['to']}")
    print(f"  rows      {found['rows']['from']} -> {found['rows']['to']}")
    if schema["version"][0] != schema["version"][1]:
        print(f"  version   {schema['version'][0]} -> {schema['version'][1]}")
    print("  keys      " + (f"{keys['added']} added, {keys['removed']} removed, {keys['changed']} changed, "
                            f"{keys['unchanged']} unchanged" if keys else "another key, the rows do not compare"))
    for word in ("added", "removed"):
        for name in schema[word]:
            print(f"  {name}: column {word}")
    for name, change in schema["changed"].items():
        print(f"  {name}: " + ", ".join(f"{what} {old} -> {new}" for what, (old, new) in change.items()))
    for name, pair in found["columns"].items():
        changed = keys["changed_values"].get(name, 0) if keys else 0
        if pair["from"] != pair["to"] or changed:
            print(f"  {name}: {changed} values changed, missing {pair['from']['missing']} -> {pair['to']['missing']}")
            if any(pair[side].get("quantiles") for side in ("from", "to")):
                for side in ("from", "to"):
                    print(f"      {side:4} min, quartiles, max: "
                          + ", ".join(map(str, pair[side].get("quantiles") or ["-"])))
    return 0
