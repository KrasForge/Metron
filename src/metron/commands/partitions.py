"""``metron partitions``: the state of every partition, and why it has it."""

from __future__ import annotations

import argparse
import json
from collections.abc import Callable
from typing import Any

from ..catalog import Catalog
from ..contract import Asset
from ..orchestrator import Ledger, explain, matrix


def add(sub: Any) -> dict[str, Callable[..., int]]:
    one = sub.add_parser("partitions", help="which partitions are verified, stale or missing, and why")
    one.add_argument("id", nargs="?", help="explain this asset (default: the states of all)")
    one.add_argument("partition", nargs="?", help="and only this partition")
    one.add_argument("--json", action="store_true", help="for machines")
    return {"partitions": _partitions}


def _partitions(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    ledger = Ledger(catalog.root)
    found = (explain(assets, catalog, ledger, options.id, options.partition) if options.id
             else matrix(assets, catalog, ledger))
    if options.json:
        print(json.dumps(found, indent=2, sort_keys=True))
        return 0
    if not options.id:
        for row in found["assets"]:
            runs = ", ".join(f"{r['from'] + '..' + r['to'] if r['count'] > 1 else r['from']} {r['state']}"
                             for r in row["runs"])
            late = "" if row.get("freshness", {"fresh": True})["fresh"] else "  (older than it promises)"
            print(f"{row['asset']:34} {runs.replace('* ', '')}{late}")
        for key, problem in found["problems"].items():
            print(f"{key:34} {problem}")
        return 0
    print(f"{found['asset']}: {found['verified']} of {found['partitions']} verified")
    for cell in found["cells"]:
        keys = cell["partitions"]
        print(f"  {cell['state']} {keys[0] if len(keys) == 1 else f'{keys[0]}..{keys[-1]} ({len(keys)})'}")
        for reason in cell["reasons"]:
            print(f"    {reason['text']}")
    if found["read_by"]:
        print("  read by: " + ", ".join(found["read_by"]))
    return 0
