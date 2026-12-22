"""``metron init``: make an empty lakehouse. It needs no network, and running it again changes nothing."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

from ..catalog import DATABASE, Catalog


def add(sub: Any) -> dict[str, Any]:
    sub.add_parser("init", help="make the lakehouse and its catalog database")
    return {"init": init}


def init(options: argparse.Namespace, assets: Any, catalog: Catalog, wrong: list[str]) -> int:
    catalog.init()
    for directory in options.assets or [Path("assets")]:
        directory.mkdir(parents=True, exist_ok=True)
        print("assets:   ", directory.resolve())
    print("lakehouse:", (catalog.root / DATABASE).resolve())
    return 0
