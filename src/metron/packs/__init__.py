"""Packs: the tables, matchers and monitors of an area, from a directory that is usually another repository.

    <packs>/areas/<area>/sources.toml      pack_api = "v1", area, and [[tables]] with the fields of asset.toml
                         sql/              10_bronze.sql, 20_silver.sql, 30_gold.sql, 40_audits.sql
                         sql/<table>/      the same, if the pack has several tables
                         connector.py      optional: fetches what no plain download can; see code.py
                         match.toml        optional: see matcher.py
                         monitors.toml     optional: see monitors.py
                         hooks.py          optional: comparators of match.toml

The first stage reads ``raw`` or the inputs of its table, and each later one reads the stage before it by its name. A
stage may be missing, but not all three. They become one query, so everything that is done with the query of an
``asset.toml`` works here too: lineage, partitions, circuits, and the count of the rows it leaves out.

An error anywhere in a pack sets the whole pack aside. The others are not affected.
"""

from __future__ import annotations

import json
import os
import subprocess
import tomllib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from functools import cache
from importlib.resources import files
from pathlib import Path
from typing import Any

import duckdb
import jsonschema

from ..contract import DECIMAL_ID, Asset, ContractError, define
from ..wap.receipts import file_sha256

HOME = Path("/srv/packs")
STAGES = {"bronze": "10_bronze.sql", "silver": "20_silver.sql", "gold": "30_gold.sql"}
AUDITS = "40_audits.sql"


@dataclass(frozen=True)
class Pack:
    area: str
    directory: Path
    assets: tuple[Asset, ...]
    matchers: tuple[dict[str, Any], ...] = ()
    monitors: tuple[dict[str, Any], ...] = ()
    decimal_id: str | None = None
    decimal_class: str | None = None
    decimal_division: str | None = None


def find(roots: Iterable[Path], assets: Mapping[str, Asset]) -> tuple[list[Pack], list[str]]:
    """Every pack that is right, and what is wrong with the others. ``assets``: the tables that exist already."""
    found, wrong, taken = list[Pack](), list[str](), set(assets)
    for root in roots:
        for path in sorted(root.glob("areas/*/sources.toml")):
            try:
                pack = read(path.parent)
                own = [a.id for a in pack.assets] + [m["id"] + end for m in pack.matchers for end in ("_clusters", "_review")]
                if twice := sorted({key for key in own if key in taken or own.count(key) > 1}):
                    raise ContractError(f"{path}: {', '.join(twice)} is defined twice")
                if any(pack.area == other.area for other in found):
                    raise ContractError(f"{path}: there is another pack for the area {pack.area}")
            except (ContractError, OSError, UnicodeDecodeError, duckdb.Error) as error:
                wrong.append(f"pack {path.parent.name} is set aside: {error}")
                continue
            taken |= set(own)
            found.append(pack)
    # What a matcher or monitor names may be in a pack that comes later. If one is set aside, others may fall with it.
    while bad := next(((pack, name) for pack in found if (name := _unknown(pack, found, assets))), None):
        found.remove(bad[0])
        wrong.append(f"pack {bad[0].area} is set aside: there is no table {bad[1]}")
    return found, wrong


def _unknown(pack: Pack, packs: list[Pack], assets: Mapping[str, Asset]) -> str | None:
    known = {*assets, *(asset.id for one in packs for asset in one.assets)}
    named = [*(one["asset"] for one in (*pack.matchers, *pack.monitors)),
             *(name for asset in pack.assets for name in (*asset.inputs.values(), *(k.asset for k in asset.foreign_keys)))]
    return next((name for name in named if name not in known), None)


def _pack_decimal(raw: dict[str, Any]) -> dict[str, str]:
    """Derive ADR-008 decimal classification from sources.toml or a decimal pack area name."""
    defaults: dict[str, str] = {}
    area = raw["area"]
    if DECIMAL_ID.fullmatch(area):
        defaults["decimal_id"] = area
        defaults["decimal_division"] = area[1:4]
        defaults["decimal_class"] = f"{area[1]}00"
    for key in ("decimal_id", "decimal_class", "decimal_division"):
        if key in raw:
            defaults[key] = raw[key]
    return defaults


def read(directory: Path) -> Pack:
    raw = document(directory / "sources.toml", "metron.sources-v1")
    if raw["area"] != directory.name:
        raise ContractError(f"{directory}: the area is called {raw['area']} in sources.toml")
    commit = commit_of(directory)
    decimal = _pack_decimal(raw)
    several = len(raw["tables"]) > 1
    tables = tuple(
        replace(_table(directory, table, several, decimal), commit=commit, pack=raw["area"])
        for table in raw["tables"]
    )
    matchers, monitors = tuple[dict[str, Any], ...](), tuple[dict[str, Any], ...]()
    if (directory / "match.toml").is_file():
        from ..matcher import check

        matchers = tuple(document(directory / "match.toml", "metron.match-v1")["matchers"])
        for one in matchers:
            check(one, directory)
    if (directory / "monitors.toml").is_file():
        monitors = tuple(document(directory / "monitors.toml", "metron.monitors-v1")["monitors"])
    return Pack(
        raw["area"],
        directory,
        tables,
        matchers,
        monitors,
        decimal_id=decimal.get("decimal_id"),
        decimal_class=decimal.get("decimal_class"),
        decimal_division=decimal.get("decimal_division"),
    )


def document(path: Path, schema: str) -> dict[str, Any]:
    """A TOML file that keeps to its schema."""
    try:
        raw = tomllib.loads(path.read_text(encoding="utf-8"))
    except tomllib.TOMLDecodeError as error:
        raise ContractError(f"{path}: {error}") from error
    if wrong := next(iter(sorted(validator(schema).iter_errors(raw), key=lambda e: list(map(str, e.absolute_path)))), None):
        raise ContractError(f"{path}: {'.'.join(map(str, wrong.absolute_path)) or 'the file'}: {wrong.message[:300]}")
    return raw


@cache
def validator(schema: str) -> jsonschema.Draft202012Validator:
    text = (files("metron") / "schemas" / f"{schema}.json").read_text(encoding="utf-8")
    return jsonschema.Draft202012Validator(json.loads(text))


def _table(
    pack: Path,
    raw: dict[str, Any],
    several: bool,
    decimal: Mapping[str, str] | None = None,
) -> Asset:
    raw = {**(decimal or {}), **raw}
    pack = pack.resolve()
    home = inside(pack, raw.pop("sql", f"sql/{raw['id']}" if several else "sql"))
    if not home.is_dir():
        raise ContractError(f"{pack}: {raw['id']} has no directory {home.relative_to(pack)}")
    if clash := sorted(set(raw.get("inputs", {})) & {*STAGES, "raw"}):
        raise ContractError(f"{pack}: the input name {clash[0]} is the name of a stage")
    if source := raw.get("source"):
        if sum(key in source for key in ("url", "path", "connector")) != 1:
            raise ContractError(f"{pack}: the source of {raw['id']} is one of url, path and connector")
        source = dict(source)
        for key in ("path", "connector"):
            if key in source:  # from the pack in the file, from the stages in the asset
                source[key] = os.path.relpath(inside(pack, source[key]), home)
        if "connector" in source:
            source["connector_sha256"] = file_sha256(home / source["connector"])  # new code is a new definition
        raw["source"] = source
    audits = home / AUDITS
    checks = audits.read_text(encoding="utf-8") if audits.is_file() else ""
    if checks:
        statements(checks, audits)
    if unknown := sorted(p.name for p in home.glob("*.sql") if p.name not in {*STAGES.values(), AUDITS}):
        raise ContractError(f"{home}: {', '.join(unknown)} is no stage; there are {', '.join(STAGES.values())}, {AUDITS}")
    return define(raw, compose(home), home, pack / "sources.toml", checks)


def compose(home: Path) -> str:
    """The stages as one query."""
    stages = [(name, home / file) for name, file in STAGES.items() if (home / file).is_file()]
    if not stages:
        raise ContractError(f"{home}: there is none of {', '.join(STAGES.values())}")
    queries = []
    for name, path in stages:
        found = statements(path.read_text(encoding="utf-8"), path)
        if len(found) != 1:
            raise ContractError(f"{path}: a stage is one SELECT")
        queries.append((name, found[0]))
    *earlier, (_, last) = queries
    named = ",\n".join(f"{name} AS (\n{sql}\n)" for name, sql in earlier)
    return (f"WITH {named}\n" if named else "") + f"SELECT * FROM (\n{last}\n)"


def statements(text: str, path: Path) -> list[str]:
    with duckdb.connect() as db:
        try:
            found = db.extract_statements(text)
        except duckdb.Error as error:
            raise ContractError(f"{path}: {error}") from None
    if not found or any(one.type != duckdb.StatementType.SELECT for one in found):
        raise ContractError(f"{path}: only SELECT is allowed here, and at least one")
    return [one.query.strip().rstrip(";") for one in found]


def inside(pack: Path, name: str) -> Path:
    path = (pack / name).resolve()
    if not path.is_relative_to(pack.resolve()):
        raise ContractError(f"{pack}: {name} lies outside the pack")
    return path


def commit_of(directory: Path) -> str | None:
    """The commit a definition came from: $METRON_PACK_COMMIT, or what git says. ``-dirty``: it was changed since."""
    if given := os.environ.get("METRON_PACK_COMMIT"):
        return given
    try:
        def git(*command: str) -> str:
            return subprocess.run(["git", "-C", str(directory), *command], capture_output=True, text=True, check=True,
                                  timeout=10).stdout.strip()

        return git("rev-parse", "HEAD") + ("-dirty" if git("status", "--porcelain", "--", ".") else "")
    except (OSError, subprocess.SubprocessError):
        return None
