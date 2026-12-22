"""``metron branch``: publish on the side, look at the result, then make it current in one step."""

from __future__ import annotations

import argparse
from typing import Any

from ..catalog import Catalog
from ..refinery import promote


def add(sub: Any) -> dict[str, Any]:
    parser = sub.add_parser("branch", help="staging branches: list, create, promote, drop")
    what = parser.add_subparsers(dest="what", required=True)
    what.add_parser("list", help="the branches and what they published")
    for name, words in (("create", "start a branch; metron build --branch NAME publishes on it"),
                        ("promote", "make what it published current on main, if main has not moved"),
                        ("drop", "forget it")):
        what.add_parser(name, help=words).add_argument("name")
    return {"branch": branch}


def branch(options: argparse.Namespace, assets: Any, catalog: Catalog, wrong: list[str]) -> int:
    if options.what == "list":
        for name, published in catalog.branches().items():
            print(name)
            for asset, snapshot in published.items():
                print(f"  {asset:34} {snapshot}")
    elif options.what == "create":
        catalog.create(options.name)
    elif options.what == "promote":
        for asset, snapshot in promote(catalog, options.name).items():
            print(f"{asset}: {snapshot} is current")
    else:
        catalog.drop(options.name)
    return 0
