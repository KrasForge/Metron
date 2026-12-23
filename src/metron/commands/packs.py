"""``metron validate-packs``."""

from __future__ import annotations

import argparse
from typing import Any

from ..catalog import Catalog
from ..contract import Asset, ContractError


def add(sub: Any) -> dict[str, Any]:
    sub.add_parser("validate-packs", help="read every pack; exit 1 if one is set aside")
    return {"validate-packs": _validate}


def _validate(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    for pack in options.packs_found:
        print(f"{pack.area}: {len(pack.assets)} tables, "
              f"commit {pack.assets[0].commit or 'unknown'}")
    bad = [problem for problem in wrong if problem.startswith("pack ")]  # main() has printed them
    print(f"{len(options.packs_found)} packs, {len(bad)} set aside")
    if not options.packs_found and not bad:
        raise ContractError("there is no pack: --packs or $METRON_PACKS names a directory with areas/<area>/sources.toml")
    return 1 if bad else 0
