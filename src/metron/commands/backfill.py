"""``metron backfill``: build a range of partitions, in waves."""

from __future__ import annotations

import argparse
import json
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

from ..catalog import Catalog, CatalogError
from ..contract import Asset, ContractError
from ..delivery import Delivery
from ..orchestrator import Ledger, Orchestrator, backfill
from ..orchestrator.ledger import APPROVED, FAILED, QUEUED, REJECTED


def add(sub: Any) -> dict[str, Callable[..., int]]:
    one = sub.add_parser("backfill", help="build a range of partitions, in waves; without arguments: list them")
    one.add_argument("--assets", dest="ids", metavar="ID,ID+", help="with + also the assets that read it")
    one.add_argument("--range", default="..", help="for example 2024-01..2024-06 or 2024 (default: all)")
    one.add_argument("--chunk-size", type=int, default=12, metavar="N", help="partitions in a wave (default: 12)")
    one.add_argument("--dry-run", action="store_true", help="only say what would be built")
    one.add_argument("--resume", metavar="BACKFILL", help="repeat the waves that failed")
    one.add_argument("--approve", metavar="BACKFILL", help="build one that waits for an approval")
    one.add_argument("--reject", metavar="BACKFILL", help="end one that waits for an approval")
    one.add_argument("--signoff", type=Path, metavar="FILE",
                     help="JSON file holding a Modulo modulo.signoff-v1 Ed25519 receipt for --approve/--reject")
    one.add_argument("--reason", default="", help="for --approve and --reject; it is kept")
    one.add_argument("--memory", default=os.environ.get("METRON_DUCKDB_MEM", "2.5GB"))
    one.add_argument("--threads", type=int, default=int(os.environ.get("METRON_THREADS", "3")))
    return {"backfill": _backfill}


def _backfill(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    ledger = Ledger(catalog.root)
    if options.dry_run:
        print(json.dumps(backfill.plan(assets, catalog, ledger, options.ids or "", options.range,
                                       options.chunk_size), indent=2))
        return 0
    if options.signoff:
        key = options.approve or options.reject
        if not key:
            raise CatalogError("--signoff needs --approve <backfill> or --reject <backfill>")
        try:
            envelope = json.loads(options.signoff.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            raise CatalogError(f"{options.signoff}: {error}") from error
        decided = backfill.decide_with_signoff(ledger, key, envelope)
        if decided["state"] != QUEUED:
            _print(decided)
            return 0
    elif options.reject:
        ledger.decide(options.reject, REJECTED, "operator", options.reason)
        _print(backfill.status(ledger, options.reject))
        return 0
    elif options.approve:
        ledger.decide(options.approve, APPROVED, "operator", options.reason)
        key = options.approve
    elif options.resume:
        key = backfill.resume(ledger, options.resume)["backfill"]
    elif options.ids:
        key = backfill.start(assets, catalog, ledger, options.ids, options.range, options.chunk_size)["backfill"]
    else:
        for name in ledger.backfills():
            _print(backfill.status(ledger, name))
        return 0
    loop = Orchestrator(catalog, lambda: assets, Delivery.from_environment(catalog), memory=options.memory,
                        threads=options.threads)
    found = loop.work(key)
    _print(found)
    if found["state"] == QUEUED:
        print(f"{key} is queued: the orchestrator that runs will build it")
    if found["state"] == FAILED:
        raise ContractError(f"some waves failed; repeat them with: metron backfill --resume {key}")
    return 0


def _print(found: dict[str, Any]) -> None:
    print(f"{found['backfill']} {found['state']}: {', '.join(found['assets'])} {found['range']}")
    for one in found["waves"]:
        keys = [k for keys in one["cells"].values() for k in keys]
        print(f"  {one['number']:>3} {one['state']:8} {min(keys)}..{max(keys)}" +
              (f"  {one['problem']}" if one["problem"] else ""))
