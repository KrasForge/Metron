"""``metron compile``: what has to be built, as a plan for another program."""

from __future__ import annotations

import argparse
import json
import shlex
import sys
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from ..catalog import Catalog
from ..contract import Asset, ContractError
from ..orchestrator import wave


def add(sub: Any) -> dict[str, Callable[..., int]]:
    one = sub.add_parser("compile", help="write a wave as a plan for Praxis; its sources are fetched now")
    one.add_argument("--target", choices=["praxis"], required=True)
    one.add_argument("--assets", dest="ids", required=True, metavar="ID,ID+", help="with + also the assets that read it")
    one.add_argument("--range", default="..", help="partitions, for example 2026-01..2026-03 (default: all)")
    one.add_argument("--program", default="metron", help="how the Praxis host starts Metron")
    one.add_argument("--output", type=Path, help="default: standard output")
    two = sub.add_parser("adopt", help="publish a wave that Praxis has built and approved")
    two.add_argument("wave", help="as metron compile named it")
    two.add_argument("approved", nargs="+", metavar="ID=SHA256", help="the receipt_sha256 each process printed")
    # Run by Praxis, in its sandbox; the order stands on standard input.
    sub.add_parser("praxis-step")
    return {"compile": _compile, "adopt": _adopt, "praxis-step": _step}


def _compile(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    from ..compiler import praxis
    from ..orchestrator.backfill import cells, select

    now = datetime.now(UTC).replace(tzinfo=None)
    chosen = cells(assets, select(assets, options.ids), options.range, now)
    if not chosen:
        raise ContractError(f"{options.range} names no partition")
    key = f"metron:compile:{now:%Y%m%dT%H%M%S}"
    wave.prepare(assets, catalog, key, chosen, now)
    text = json.dumps(praxis.plan(catalog, key, shlex.split(options.program)).to_dict(), indent=2, sort_keys=True)
    if options.output:
        options.output.write_text(text + "\n", encoding="utf-8")
    else:
        print(text)
    print(f"wave {key}: {len(chosen)} tables in {catalog.root / wave.HOME / wave.short(key)}", file=sys.stderr)
    return 0


def _adopt(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    found = wave.adopt(catalog, options.wave, dict(item.partition("=")[::2] for item in options.approved))
    for asset, receipt in found.items():
        print(f"{asset}: {receipt['status']}, {receipt['snapshot_id']}")
    wave.discard(catalog, options.wave)
    return 0


def _step(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    order = json.load(sys.stdin)
    print(json.dumps(wave.step(Catalog(Path(order["root"])), order["wave"], order["asset"], Path.cwd())))
    return 0
