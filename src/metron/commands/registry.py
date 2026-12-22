"""``metron registry``: the published schemas, whether a changed definition may follow them, and conversions."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from ..catalog import Catalog
from ..contract import Asset, ContractError
from ..registry import Registry


def add(sub: Any) -> dict[str, Any]:
    parser = sub.add_parser("registry", help="schemas and crosswalks: list, show, check, convert")
    what = parser.add_subparsers(dest="what", required=True)
    what.add_parser("list", help="every published schema and every crosswalk")
    show = what.add_parser("show", help="a schema as JSON")
    check = what.add_parser("check", help="may these definitions follow what is published? changes nothing")
    check.add_argument("ids", nargs="*", help="asset ids (default: all)")
    convert = what.add_parser("convert", help="write a snapshot as another version of its schema")
    for one in (show, convert):
        one.add_argument("id")
        one.add_argument("--version", type=int, help="default: the newest")
    convert.add_argument("--as-of", help="UTC time, for example 2026-12-20T12:00:00")
    convert.add_argument("--output", type=Path, required=True)
    return {"registry": registry}


def registry(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    known = Registry(catalog)
    if options.what == "show":
        print(json.dumps(known.schema(options.id, options.version), indent=2))
    elif options.what == "convert":
        rows = known.convert(options.id, options.output, version=options.version, as_of=options.as_of)
        print(f"{options.output}: {rows} rows")
    elif options.what == "check":
        if unknown := [key for key in options.ids if key not in assets]:
            raise ContractError("unknown assets: " + ", ".join(unknown))
        found = [f"{key}: {problem}" for key in options.ids or sorted(assets)
                 for problem in known.problems(assets[key], catalog.manifest(key), register=False)]
        print("\n".join([*found, f"{len(found)} problems"]))
        return 1 if found or wrong else 0
    else:
        for key in catalog.assets():
            for one in known.schemas(key):
                print(f"{one['id']:40} {one['recorded_at']}  {len(one['schema']['columns'])} columns")
            for (old, new), crosswalk in known.crosswalks(key).items():
                print(f"  crosswalk {old} to {new}: {crosswalk['reason']}")
    return 0
