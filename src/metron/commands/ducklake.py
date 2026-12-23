"""``metron ducklake``: bring ``ducklake.db`` up to date, and show how to open it."""

from __future__ import annotations

import argparse
import sqlite3
import sys
from collections.abc import Callable
from typing import Any

import duckdb

from .. import ducklake
from ..catalog import Catalog
from ..contract import Asset


def add(sub: Any) -> dict[str, Callable[..., int]]:
    sub.add_parser("ducklake", help="make the published tables a DuckLake catalog, and show the SQL that opens it")
    return {"ducklake": _ducklake}


def _ducklake(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    if not catalog.assets():
        print("nothing is published yet", file=sys.stderr)
        return 1
    try:
        changed = ducklake.sync(catalog)
    except (duckdb.Error, sqlite3.Error) as error:
        print(f"DuckLake: {error}", file=sys.stderr)
        return 1
    print(f"-- {len(changed)} tables changed{': ' if changed else ''}{', '.join(changed)}")
    print(f"INSTALL ducklake; INSTALL sqlite;\n{ducklake.attach(catalog.root)};")
    return 0
