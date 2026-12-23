"""``metron compact`` (or ``expire``) and ``metron pin``: delete what nobody can need, and say what must stay."""

from __future__ import annotations

import argparse
import json
import os
import re
from pathlib import Path
from typing import Any

from ..catalog import Catalog, CatalogError

SNAPSHOT = re.compile(r"[0-9]{8}T[0-9]{6}-[0-9a-f]{12}")


def add(sub: Any) -> dict[str, Any]:
    old = sub.add_parser("compact", aliases=["expire"],
                         help="list old snapshots and leftover files; with --apply, delete them")
    old.add_argument("--days", type=float, default=90, help="a snapshot replaced within this time stays (default: 90)")
    old.add_argument("--keep", type=int, default=10, help="so many of the newest of each table stay (default: 10)")
    old.add_argument("--evidence", type=Path, default=os.environ.get("METRON_EVIDENCE_DIR") or None, metavar="DIR",
                     help="evidence bundles of Noesis (JSON); a snapshot named in one stays ($METRON_EVIDENCE_DIR)")
    old.add_argument("--apply", action="store_true", help="delete; without it nothing changes")
    pins = sub.add_parser("pin", help="never expire a snapshot")
    pins.add_argument("id")
    pins.add_argument("snapshot")
    pins.add_argument("--reason", default="")
    pins.add_argument("--remove", action="store_true", help="take the pin away")
    return {"compact": expire, "expire": expire, "pin": pin}


def cited(directory: Path) -> frozenset[str]:
    """Every snapshot the bundles name, wherever it stands in them. One that cannot be read may name any snapshot."""
    if not directory.is_dir():
        raise CatalogError(f"{directory} is no directory of evidence bundles")
    found: set[str] = set()
    for path in sorted(directory.rglob("*.json")):
        try:
            found |= set(SNAPSHOT.findall(json.dumps(json.loads(path.read_text(encoding="utf-8")))))
        except (OSError, ValueError) as error:
            raise CatalogError(f"{path} cannot be read, so nothing is deleted: {error}") from error
    return frozenset(found)


def expire(options: argparse.Namespace, assets: Any, catalog: Catalog, wrong: list[str]) -> int:
    named = cited(options.evidence) if options.evidence else frozenset()
    found, busy = catalog.expire(keep=options.keep, days=options.days, apply=options.apply, cited=named)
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
