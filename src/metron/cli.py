"""``metron``: build, list and inspect published tables."""

from __future__ import annotations

import argparse
import contextlib
import importlib
import json
import os
import pkgutil
import sqlite3
import sys
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from . import __version__, cells, commands, ducklake, packs
from .catalog import QUARANTINE, Catalog, CatalogError
from .contract import Asset, ContractError, load
from .delivery import Delivery
from .orchestrator import Ledger, Orchestrator, alive
from .orchestrator.planner import partitions
from .partitions import PartitionError, within
from .refinery import RUN_ID, Refused, build, may_be_refused
from .wap.receipts import file_sha256


def find(directories: list[Path]) -> tuple[dict[str, Asset], list[str]]:
    """Every asset below ``directories``, and what is wrong with the ones that cannot be read."""
    assets: dict[str, Asset] = {}
    wrong = []
    for directory in directories:
        for path in sorted(directory.rglob("asset.toml")):
            try:
                asset = load(path.parent)
                if asset.id in assets:
                    raise ContractError(f"{path}: {asset.id} is defined twice")
                assets[asset.id] = asset
            except ContractError as error:
                wrong.append(str(error))
    return assets, wrong


def _all(options: argparse.Namespace) -> tuple[dict[str, Asset], list[str]]:
    """The tables of the asset directories and of the packs. Also sets ``packs_found`` and ``directories``."""
    named = [Path(p) for p in os.environ.get("METRON_ASSETS", "").split(os.pathsep) if p]
    directories = options.assets or [Path("assets"), *named]
    assets, wrong = find(directories)
    for directory in directories:  # one commit for all of them, so git is asked once
        if ours := {k: a for k, a in assets.items() if a.commit is None and a.directory.is_relative_to(directory)}:
            commit = packs.commit_of(directory)
            assets |= {key: replace(asset, commit=commit) for key, asset in ours.items()}
    named = [Path(p) for p in os.environ.get("METRON_PACKS", "").split(os.pathsep) if p]
    roots = options.packs or named or ([packs.HOME] if packs.HOME.is_dir() else [])
    options.packs_found, bad = packs.find(roots, assets)
    options.directories = [*directories, *((root / "areas").resolve() for root in roots)]
    return assets | {a.id: a for pack in options.packs_found for a in pack.assets}, wrong + bad


def main(arguments: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="metron", description=__doc__)
    parser.add_argument("--version", action="version", version=__version__)
    parser.add_argument("--assets", type=Path, action="append",
                        help="a directory of assets (default: ./assets and $METRON_ASSETS)")
    parser.add_argument("--packs", type=Path, action="append",
                        help=f"a directory with areas/<area>/sources.toml (default: $METRON_PACKS, or {packs.HOME})")
    parser.add_argument("--root", type=Path, default=Path(os.environ.get("METRON_ROOT", "lakehouse")))
    sub = parser.add_subparsers(dest="command", required=True)
    runs = {"list": _list, "doctor": _doctor, "build": _build, "orchestrate": _orchestrate, "path": _path,
            "alive": lambda options, *_: alive(options.root, options.within), "quarantine": _quarantine}
    for module in pkgutil.iter_modules(commands.__path__):
        runs |= importlib.import_module(f"{commands.__name__}.{module.name}").add(sub)
    sub.add_parser("list", help="the assets and their current snapshots")
    sub.add_parser("doctor", help="read every definition, table and database, and compare the files with receipts")
    one = sub.add_parser("build", help="run assets through the gate")
    one.add_argument("ids", nargs="*", help="asset ids (default: all)")
    one.add_argument("--memory", default=os.environ.get("METRON_DUCKDB_MEM", "2.5GB"))
    one.add_argument("--threads", type=int, default=int(os.environ.get("METRON_THREADS", "3")))
    one.add_argument("--partitions", metavar="RANGE", help="only these, for example 2026-01..2026-03")
    one.add_argument("--branch", default="main", help="publish on a branch (metron branch create)")
    loop = sub.add_parser("orchestrate", help="build what is due, again and again, and deliver it")
    loop.add_argument("--every", type=float, default=60, metavar="MINUTES", help="for assets without a schedule")
    how = loop.add_mutually_exclusive_group()
    how.add_argument("--daemon", action="store_true", help="round after round until it is stopped (the default)")
    how.add_argument("--once", action="store_true", help="one round, then exit")
    loop.add_argument("--memory", default=os.environ.get("METRON_DUCKDB_MEM", "2.5GB"))
    loop.add_argument("--threads", type=int, default=int(os.environ.get("METRON_THREADS", "3")))
    loop.add_argument("--workers", type=int, default=int(os.environ.get("METRON_MAX_WORKERS", "1")),
                      help="tables built at the same time, each with --memory and --threads (default: 1)")
    healthy = sub.add_parser("alive", help="exit 0 if the orchestrator came round recently")
    healthy.add_argument("--within", type=float, default=900, metavar="SECONDS")
    path = sub.add_parser("path", help="the Parquet file of a table, now or at a time")
    path.add_argument("id")
    path.add_argument("--as-of", help="UTC time, for example 2026-12-20T12:00:00")
    bad = sub.add_parser("quarantine", help="the rows the last run set aside, by the rule they broke")
    bad.add_argument("id", help="asset id, or: inspect")
    bad.add_argument("run_id", nargs="?", help="after inspect: the run whose rows to show")
    options = parser.parse_args(arguments)
    assets, wrong = _all(options)
    catalog = Catalog(options.root)
    for problem in wrong:
        print(problem if problem.startswith("pack ") else f"unreadable asset: {problem}", file=sys.stderr)
    try:
        return runs[options.command](options, assets, catalog, wrong)
    except (CatalogError, ContractError, PartitionError) as error:
        print(error, file=sys.stderr)
        return 2


def _list(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    for key in sorted(set(assets) | set(catalog.assets())):
        manifest = catalog.manifest(key)
        last = manifest["history"][-1] if manifest else None
        print(f"{key:34} {last['rows'] if last else '-':>10}  {last['recorded_at'] if last else 'not built':20} "
              f"{assets[key].title if key in assets else '(no definition here)'}")
    return 0


def _doctor(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    failure: list[str] = []
    if ducklake.wanted() and os.access(options.root, os.W_OK):
        try:
            ducklake.sync(catalog)
        except (duckdb.Error, sqlite3.Error, OSError, CatalogError) as error:
            failure = [f"DuckLake cannot be brought up to date: {error}"]
    found = catalog.problems() + Ledger(options.root).problems() + (failure or ducklake.problems(catalog))
    for problem in found:
        print(problem, file=sys.stderr)
    failed = len(wrong) + len(found)
    for key in catalog.assets():
        try:
            rows = duckdb.execute(f"SELECT count(*) FROM read_parquet('{catalog.path(key)}')").fetchall()[0][0]
            if rows != catalog.snapshot(key)["rows"]:
                raise CatalogError(f"{rows} rows, its receipt says {catalog.snapshot(key)['rows']}")
            for entry in (catalog.manifest(key) or {"history": []})["history"]:
                home = catalog.directory(key) / "snapshots" / entry["snapshot_id"]
                if "expired_at" in entry or not (home / "data.parquet").is_file():  # a lost file was named above
                    continue
                # DuckDB counts rows without reading them, so only the digest shows a damaged page.
                digest = cells.read(home).get("files", {}).get("data.parquet")
                if digest and digest != file_sha256(home / "data.parquet"):
                    raise CatalogError(f"data.parquet of {entry['snapshot_id']} is not the file of its receipt")
        except (CatalogError, duckdb.Error) as error:
            failed += 1
            print(f"{key}: {error}", file=sys.stderr)
    if (options.root / ducklake.FILE).exists():
        with contextlib.suppress(CatalogError, sqlite3.Error):  # named above
            for key in ducklake.behind(catalog):
                print(f"note: {key}: {ducklake.FILE} does not have the current snapshot yet. The next publication brings "
                      "it, or metron ducklake")
    for asset in assets.values():
        if (asset.directory / "match.toml").is_file():
            try:
                from .matcher import load as load_matchers

                load_matchers(asset.directory)
            except ContractError as error:
                failed += 1
                print(f"{asset.id}: {error}", file=sys.stderr)
        if may_be_refused(asset):
            print(f"note: {asset.id}: its SQL can leave out rows of the source. A build that does is refused, unless "
                  "[checks] may_leave_out says why")
    print(f"{len(assets)} assets, {len(catalog.assets())} published, {failed} problems")
    return 1 if failed else 0


def _build(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    if unknown := [key for key in options.ids if key not in assets]:
        raise ContractError("unknown assets: " + ", ".join(unknown))
    catalog, failed = catalog.on(options.branch), 0
    for key in options.ids or sorted(assets):
        try:
            receipt = build(assets[key], catalog, partitions=_partitions(assets[key], options.partitions),
                            memory=options.memory, threads=options.threads)
            print(f"{key}: {receipt['status']}, {receipt['rows']} rows, {receipt['quarantined']} set aside")
        except (Refused, ContractError, CatalogError, duckdb.Error, OSError) as error:
            failed += 1
            print(error if isinstance(error, Refused) else f"{key} failed: {error}", file=sys.stderr)
    return 1 if failed else 0


def _partitions(asset: Asset, text: str | None) -> list[str] | None:
    now = datetime.now(UTC).replace(tzinfo=None)
    return None if text is None else within(asset.partitions, partitions(asset, now), text)


def _orchestrate(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    # The definitions are read once: a deployment that changes them restarts the process.
    return Orchestrator(catalog, lambda: assets, Delivery.from_environment(catalog), every_minutes=options.every,
                        memory=options.memory, threads=options.threads, workers=options.workers,
                        packs=options.packs_found).run(once=options.once)


def _path(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    print(catalog.path(options.id, options.as_of).resolve())
    return 0


def _quarantine(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    if options.run_id:
        return _inspect(options, catalog)
    home = catalog.directory(options.id)
    refused = home / "last_refusal.json"
    manifest = catalog.manifest(options.id)
    latest = home / "snapshots" / manifest["current"] / "receipt.json" if manifest else None
    if refused.is_file() and (latest is None or refused.stat().st_mtime > latest.stat().st_mtime):
        latest = refused
    if latest is None:
        raise CatalogError(f"{options.id} was never built")
    receipt = json.loads(latest.read_text())
    _summary(receipt)
    if receipt.get("quarantine"):
        print(f"the rows: metron quarantine inspect {receipt['run_id']}")
    return 0


def _summary(receipt: dict[str, Any]) -> None:
    print(f"{receipt['status']} {receipt['recorded_at']}: {receipt['rows_in']} rows in, {receipt['rows']} good, "
          f"{receipt['quarantined']} set aside")
    for rule, count in receipt["rules"].items():
        print(f"  {count:>8}  {rule}")
    for problem in receipt["problems"]:
        print("  problem:", problem)


def _inspect(options: argparse.Namespace, catalog: Catalog, limit: int = 20) -> int:
    """The first rows a run set aside. Secrets and personal data were taken out when they were written."""
    if options.id != "inspect" or not RUN_ID.fullmatch(options.run_id):
        raise CatalogError("usage: metron quarantine <asset id>, or: metron quarantine inspect <run id>")
    found = list((catalog.root / QUARANTINE).glob(f"*/{options.run_id}.json"))
    if not found:
        raise CatalogError(f"no run {options.run_id} set rows aside or was refused")
    receipt = json.loads(found[0].read_text())
    print(receipt["asset"], end=" ")
    _summary(receipt)
    if receipt["quarantine"]:
        rows = duckdb.execute("SELECT * FROM read_parquet(?) LIMIT ?",
                              [str(found[0].with_suffix(".parquet")), limit])
        names = [column[0] for column in rows.description or []]
        for rule, where, *values in rows.fetchall():
            shown = {n: v for n, v in zip(names[2:], values, strict=True) if v is not None}
            print(f"  {where}: {rule}  {json.dumps(shown, ensure_ascii=False)}")
        if receipt["quarantined"] > limit:
            print(f"  and {receipt['quarantined'] - limit} more in {found[0].with_suffix('.parquet')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
