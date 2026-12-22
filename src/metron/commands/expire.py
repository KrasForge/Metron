"""``metron expire`` and ``metron pin``: delete what nobody can need, and say what must stay."""

from __future__ import annotations

import argparse
from typing import Any

from ..catalog import Catalog


def add(sub: Any) -> dict[str, Any]:
    old = sub.add_parser("expire", help="list old snapshots and leftover files; with --apply, delete them")
    old.add_argument("--days", type=float, default=90, help="a snapshot replaced within this time stays (default: 90)")
    old.add_argument("--keep", type=int, default=10, help="so many of the newest of each table stay (default: 10)")
    old.add_argument("--apply", action="store_true", help="delete; without it nothing changes")
    pins = sub.add_parser("pin", help="never expire a snapshot")
    pins.add_argument("id")
    pins.add_argument("snapshot")
    pins.add_argument("--reason", default="")
    pins.add_argument("--remove", action="store_true", help="take the pin away")
    return {"expire": expire, "pin": pin}


def expire(options: argparse.Namespace, assets: Any, catalog: Catalog, wrong: list[str]) -> int:
    found, busy = catalog.expire(keep=options.keep, days=options.days, apply=options.apply)
    for path, why in found:
        print(f"{path}: {why}")
    for problem in busy:
        print("passed over:", problem)
    print(f"{len(found)} deleted" if options.apply else f"{len(found)} would be deleted; --apply deletes them")
    return 0


def pin(options: argparse.Namespace, assets: Any, catalog: Catalog, wrong: list[str]) -> int:
    if options.remove:
        catalog.unpin(options.id, options.snapshot)
    else:
        catalog.pin(options.id, options.snapshot, options.reason)
    return 0
