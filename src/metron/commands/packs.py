"""``metron validate-packs``, ``match`` and ``monitor``: what packs bring besides tables."""

from __future__ import annotations

import argparse
import os
import sys
from datetime import UTC, datetime
from typing import Any

import duckdb

from .. import matcher, monitors
from ..catalog import Catalog, CatalogError
from ..contract import Asset, ContractError
from ..orchestrator import Ledger


def add(sub: Any) -> dict[str, Any]:
    sub.add_parser("validate-packs", help="read every pack; exit 1 if one is set aside")
    one = sub.add_parser("match", help="run the matchers of the packs")
    one.add_argument("ids", nargs="*", help="matchers (default: those whose table has changed)")
    one.add_argument("--memory", default=os.environ.get("METRON_DUCKDB_MEM", "2.5GB"))
    one.add_argument("--threads", type=int, default=int(os.environ.get("METRON_THREADS", "3")))
    sub.add_parser("monitor", help="look whether the published tables are well; exit 1 if one is not")
    return {"validate-packs": _validate, "match": _match, "monitor": _monitor}


def _validate(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    for pack in options.packs_found:
        print(f"{pack.area}: {len(pack.assets)} tables, {len(pack.matchers)} matchers, {len(pack.monitors)} monitors, "
              f"commit {pack.assets[0].commit or 'unknown'}")
    bad = [problem for problem in wrong if problem.startswith("pack ")]  # main() has printed them
    print(f"{len(options.packs_found)} packs, {len(bad)} set aside")
    if not options.packs_found and not bad:
        raise ContractError("there is no pack: --packs or $METRON_PACKS names a directory with areas/<area>/sources.toml")
    return 1 if bad else 0


def _match(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    known = {one["id"]: (one, pack) for pack in options.packs_found for one in pack.matchers}
    if unknown := sorted(set(options.ids) - set(known)):
        raise ContractError(f"there is no matcher {', '.join(unknown)}")
    failed = 0
    for name, (one, pack) in known.items():
        if name not in options.ids and (options.ids or not matcher.due(one, pack.directory, catalog)):
            continue
        try:
            found = matcher.match(one, pack.directory, catalog, commit=pack.assets[0].commit, memory=options.memory,
                                  threads=options.threads, area=pack.area)
            print(f"{name}: {matcher.words(found)}")
        except (CatalogError, ContractError, duckdb.Error, OSError) as error:
            failed += 1
            print(f"{name} failed: {error}", file=sys.stderr)
    return 1 if failed else 0


def _monitor(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    """Nothing is sent or remembered: that is the orchestrator's part."""
    now, ledger, bad = datetime.now(UTC), Ledger(catalog.root), 0
    for one in (one for pack in options.packs_found for one in pack.monitors):
        found = monitors.look(one, assets[one["asset"]], catalog, ledger, now)
        bad += len(found)
        print(f"{one['asset']}: {'; '.join(found.values()) or 'well'}")
    return 1 if bad else 0
