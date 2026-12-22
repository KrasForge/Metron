"""``metron circuit``: assets that are stopped because a source or a table above them changed its shape."""

from __future__ import annotations

import argparse
from collections.abc import Callable
from typing import Any

from ..catalog import Catalog
from ..contract import Asset
from ..orchestrator import Ledger, circuit


def add(sub: Any) -> dict[str, Callable[..., int]]:
    one = sub.add_parser("circuit", help="open circuits; reset lets an asset and those below it go on")
    one.add_argument("what", nargs="?", choices=["list", "reset"], default="list")
    one.add_argument("id", nargs="?")
    one.add_argument("--reason", default="", help="why it may go on; it is kept")
    return {"circuit": _circuit}


def _circuit(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    ledger = Ledger(catalog.root)
    if options.what == "reset":
        found = circuit.reset(assets, ledger, options.id or "", options.reason)
        print("goes on: " + ", ".join(found["released"]))
        return 0
    for key, row in ledger.circuits().items():
        print(f"{key:34} {row['state']:6} {row['tripped_at']}  {row['reason']}"
              + (f"  (reset: {row['reset_reason']})" if row["reset_reason"] else ""))
    return 0
