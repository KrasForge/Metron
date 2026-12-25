"""``metron audit <snapshot id>``: judge a snapshot again."""

from __future__ import annotations

import argparse
import os
from collections.abc import Callable
from typing import Any

from ..catalog import Catalog
from ..contract import Asset
from ..wap import receipts, snapshots


def add(sub: Any) -> dict[str, Callable[..., int]]:
    parser = sub.add_parser("audit", help="run the checks again on a published snapshot, and check its signature")
    parser.add_argument("snapshot_id")
    parser.add_argument("--memory", default=os.environ.get("METRON_DUCKDB_MEM", "2.5GB"))
    return {"audit": _audit}


def _audit(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    name, _ = snapshots.locate(catalog, options.snapshot_id)
    receipt, checks = snapshots.check(catalog, options.snapshot_id, assets.get(name), memory=options.memory)
    signature = receipts.verdict(receipt, receipts.verification_keys())
    print(f"{name} {options.snapshot_id}: {receipt['rows']} rows, {receipt['quarantined']} set aside, "
          f"signature: {signature}{' (no key here)' if signature == 'unchecked' else ''}")
    if not snapshots.recorded_asset(receipt, assets.get(name))[1]:
        print("  the definition is not here or has another schema: judged by the schema in the receipt")
    for check in checks:
        numbers = "" if check.value is None else f"  {check.value:.4g} (limit {check.limit:.4g})"
        print(f"  {'FAIL' if check.problem else 'ok':4}  {check.id}{numbers}")
        if check.problem:
            print(f"        {check.problem}")
    failed = sum(check.problem is not None for check in checks)
    print("approved" if not failed else f"not approved: {failed} checks failed")
    return 1 if failed else 0
