"""``metron plan``: what the definitions in the working tree change, compared with what is published."""

from __future__ import annotations

import argparse
import json
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any

from ..catalog import Catalog
from ..contract import Asset, ContractError

if TYPE_CHECKING:
    from ..compiler.lineage import Source
    from ..compiler.plan import Impact, Plan


def add(sub: Any) -> dict[str, Callable[..., int]]:
    one = sub.add_parser(
        "plan", help="where each column comes from, and what a change breaks; exit 1 if it breaks"
    )
    one.add_argument(
        "--select",
        action="append",
        metavar="ASSET[+]",
        help="only this asset; with + also the assets that read it. May be repeated",
    )
    one.add_argument("--consumers", type=Path, default=Path("consumers"), help="default: ./consumers")
    one.add_argument("--json", action="store_true", help="for machines")
    return {"plan": _plan}


def _plan(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    from ..compiler import downstream
    from ..compiler.consumers import load_all
    from ..compiler.plan import plan, select

    if wrong:
        raise ContractError("no plan: some definitions cannot be read")
    ids: set[str] = set()
    for item in options.select or []:
        key = item.removesuffix("+")
        reading = downstream(assets, [key])
        ids |= set(reading) if item.endswith("+") else {key}
    found = plan(assets, catalog, load_all(options.consumers))
    if options.select:
        found = select(found, ids)
    if options.json:
        print(json.dumps(found.to_json(), indent=2, sort_keys=True))
    else:
        _print(found, assets)
    return 1 if found.breaks else 0


def _print(found: Plan, assets: dict[str, Asset]) -> None:
    def sources(items: frozenset[Source]) -> str:
        return ", ".join(f"{a}.{c}" for a, c in sorted(items) if c != "*") or "-"

    for key in found.order:
        graph = found.graph[key]
        print(key + (" (never published)" if key in found.new else ""))
        if graph.unknown:
            print(f"  origins unknown, treat every column as affected: {graph.unknown}")
            continue
        for column in assets[key].columns:
            if origin := graph.columns.get(column.name):
                extra = (
                    f"  (chosen by {sources(origin.influence)})" if sources(origin.influence) != "-" else ""
                )
                print(f"  {column.name:24} <- {sources(origin.direct)}{extra}")
        if sources(graph.rows) != "-":
            print(f"  {'every column':24} is influenced by {sources(graph.rows)}")

    def because(item: Impact) -> str:
        return "; ".join(
            f"{c.asset}: {c.what}" if c.column == "*" else f"{c.asset}.{c.column} {c.what}"
            for c in item.because
        )

    if found.changed:
        print("\nchanged")
        for change in found.changed:
            print(f"  {_at(change.asset, change.column):40} {change.effect or 'harmless':10} {change.what}")
    for title, items in (("affected", found.affected), ("consumers", found.consumers)):
        if items:
            print("\n" + title)
        for item in items:
            name = _at(item.asset, item.column)
            name = f"{item.name} reads {name}" if title == "consumers" else name
            print(f"  {name:40} {item.effect:10} {item.how:10} {because(item)}")
    if found.problems:
        print("\nproblems")
        for key, what in found.problems:
            print(f"  {key} {what}")
    print(
        f"\n{len(found.order)} assets, to build: {', '.join(found.stale) or 'none'}. "
        + ("This change breaks something." if found.breaks else "Nothing breaks.")
    )


def _at(asset: str, column: str) -> str:
    return asset if column == "*" else f"{asset}.{column}"
