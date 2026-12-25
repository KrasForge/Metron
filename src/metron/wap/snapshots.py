"""Find a snapshot by its id, and judge or compare what is already written."""

from __future__ import annotations

import json
import math
import tempfile
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb

from ..catalog import Catalog, CatalogError
from ..contract import Asset, Column, ForeignKey
from ..registry import Registry
from . import audit, receipts
from . import rows as judging
from .hygiene import scrub

NUMBERS_AND_TIMES = {"integer", "number", "date", "timestamp"}
QUANTILES = (0.0, 0.25, 0.5, 0.75, 1.0)


def locate(catalog: Catalog, snapshot_id: str) -> tuple[str, Path]:
    """(asset id, directory) of a snapshot, on whatever branch it is."""
    if not snapshot_id or "/" in snapshot_id or snapshot_id.startswith("."):
        raise CatalogError(f"{snapshot_id!r} is no snapshot id")
    found = [p for p in sorted(catalog.root.glob("*/snapshots/*")) if p.name == snapshot_id]
    if not found:
        raise CatalogError(f"there is no snapshot {snapshot_id}")
    if len(found) > 1:
        raise CatalogError(f"{snapshot_id} is a snapshot of " + " and of ".join(p.parents[1].name for p in found))
    return found[0].parents[1].name, found[0]


def read_receipt(directory: Path) -> dict[str, Any]:
    try:
        receipt: dict[str, Any] = json.loads((directory / "receipt.json").read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise CatalogError(f"{directory.name}: the receipt cannot be read: {error}") from error
    return receipt


def recorded_asset(receipt: dict[str, Any], definition: Asset | None) -> tuple[Asset, bool]:
    """The definition to judge a snapshot by. False: only what its receipt says about the schema is left."""
    schema = receipt["schema"]
    if definition and definition.schema() == schema:
        keys = tuple(ForeignKey(tuple(k["columns"]), k["asset"], tuple(k["references"]))
                     for k in receipt.get("foreign_keys", []))
        spec = definition.partitions
        if (spec.shape() if spec else None) != receipt.get("partitioned_by"):
            spec = None  # the parts were others then
        return replace(definition, foreign_keys=keys, partitions=spec), True
    # Its limits are not known, so no share and no size is judged; secrets, types and keys are.
    columns = tuple(Column(c["name"], c["type"], c["required"], c["unit"], max_null_ratio=1) for c in schema["columns"])
    return Asset(id=receipt["asset"], title="", directory=Path(), version=schema["version"], columns=columns,
                 key=tuple(schema["key"]), source={}, min_rows=0, max_shrink_ratio=1, max_growth_ratio=math.inf,
                 max_drift=1), False


def check(catalog: Catalog, snapshot_id: str, definition: Asset | None, *, memory: str = "2.5GB",
          threads: int = 3) -> tuple[dict[str, Any], list[audit.Check]]:
    """Judge a written snapshot again: its receipt, its files, each row and the table."""
    name, directory = locate(catalog, snapshot_id)
    receipt, data = read_receipt(directory), directory / "data.parquet"
    if not data.is_file():
        raise CatalogError(f"{snapshot_id} has no data.parquet")
    asset, defined = recorded_asset(receipt, definition)
    key = receipts.verification_keys()
    problem, found = receipts.trusted(receipt, key), []
    if problem or receipts.verdict(receipt, key) == "valid":  # nothing was checked otherwise, so nothing is "ok"
        found.append(audit.Check("signature", problem))
    if receipt.get("asset") != name:
        found.append(audit.Check("asset", f"it lies with {name}, its receipt is of {receipt.get('asset')}"))
    if receipt.get("approved", True) is not True or receipt.get("problems"):
        found.append(audit.Check("approved", "the receipt does not approve it"))
    digest = receipt.get("files", {}).get("data.parquet")
    found.append(audit.Check("file", "data.parquet is not the file of the receipt"
                             if digest and digest != receipts.file_sha256(data) else None))
    lost = receipt["rows_in"] + receipt.get("carried", 0) - receipt["rows"] - receipt["quarantined"]
    found.append(audit.Check("conservation", f"{lost} rows were lost, says the receipt" if lost else None, lost, 0))
    found += _quarantine_file(catalog, receipt)
    history = (catalog.manifest(name) or {"history": []})["history"]
    entry: dict[str, Any] = next((e for e in history if e["snapshot_id"] == snapshot_id), {})
    if entry and entry["data_sha256"] != receipt["data_sha256"]:
        found.append(audit.Check("manifest", "the manifest names another content than the receipt"))
    previous = _previous(catalog, name, receipt, history)
    if previous and defined and previous.file.is_file():
        before = {"history": [{"schema": previous.schema}], "data": f"snapshots/{previous.snapshot_id}/data.parquet"}
        changes = Registry(catalog).problems(asset, before, register=False)
        found.append(audit.Check("schema", "; ".join(map(scrub, changes)) or None))
    with tempfile.TemporaryDirectory() as spill, judging.session(memory, threads, Path(spill)) as db:
        try:
            found += _table(db, catalog, asset, receipt, data, previous)
        except duckdb.Error as error:
            raise CatalogError(f"{snapshot_id} cannot be read: {type(error).__name__}") from None
    return receipt, found


def _table(db: duckdb.DuckDBPyConnection, catalog: Catalog, asset: Asset, receipt: dict[str, Any], data: Path,
           previous: audit.Previous | None) -> list[audit.Check]:
    found, pins = [], {}
    for key, pin in zip(asset.foreign_keys, receipt.get("foreign_keys", []), strict=True):
        there = catalog.directory(key.asset) / "snapshots" / pin["snapshot_id"]
        if (there / "data.parquet").is_file():
            pins[key.asset] = (there / "data.parquet", read_receipt(there)["schema"])
        else:
            found.append(audit.Check(f"foreign_key:{key.asset}", f"{pin['snapshot_id']} of {key.asset} is gone, "
                                     "the foreign key cannot be checked"))
    asset = replace(asset, foreign_keys=tuple(k for k in asset.foreign_keys if k.asset in pins))
    judging.references(db, asset, pins)
    judging.published(db, asset, data)
    # Judged at the time of the run: what lay in the future then was look-ahead, also if it is past now.
    judging.judge(db, asset, datetime.fromisoformat(receipt["recorded_at"]), [])
    rules = db.execute("SELECT violated_rule_id, count(*) FROM judged WHERE violated_rule_id IS NOT NULL "
                       "GROUP BY 1 ORDER BY 1").fetchall()
    found.append(audit.Check("rows", "rows break the contract: " + ", ".join(f"{r} ({n})" for r, n in rules)
                             if rules else None, sum(n for _, n in rules), 0))
    content = judging.content_sha256(db, asset, f"read_parquet({judging.literal(data)})")
    found.append(audit.Check("content", "the rows are not those of the receipt"
                             if content != receipt["data_sha256"] else None))
    before = read_receipt(previous.file.parent) if previous and previous.file.is_file() else {}
    return found + audit.table(db, asset, data, previous, **scope(asset, receipt, before))


def scope(asset: Asset, receipt: dict[str, Any], before: dict[str, Any]) -> dict[str, Any]:
    """Which partitions there are to judge, for ``audit.table``."""
    if not asset.partitions or not receipt.get("partitioned_by"):
        return {}
    have, now = receipt["partitions"], datetime.fromisoformat(receipt["recorded_at"])
    same = before.get("partitioned_by") == receipt["partitioned_by"]
    return {"complete": not set(asset.partitions.keys(now)) - set(have),
            "added": sorted(set(have) - set(before["partitions"])) if same else []}


def _quarantine_file(catalog: Catalog, receipt: dict[str, Any]) -> list[audit.Check]:
    named = receipt.get("quarantine")
    if not named:
        return []
    file = catalog.root / named["file"]
    problem = ("the quarantine file is gone" if not file.is_file() else
               "the quarantine file is not the one of the receipt" if receipts.file_sha256(file) != named["sha256"]
               else None)
    return [audit.Check("quarantine", problem)]


def _previous(catalog: Catalog, name: str, receipt: dict[str, Any],
              history: list[dict[str, Any]]) -> audit.Previous | None:
    ids = [e["snapshot_id"] for e in history]
    if "previous" in receipt:
        before = receipt["previous"]
    else:  # a receipt from before metron.wap-receipt-v1
        position = ids.index(receipt["snapshot_id"]) if receipt["snapshot_id"] in ids else 0
        before = ids[position - 1] if position else None
    if before not in ids:
        return None
    entry = history[ids.index(before)]
    return audit.Previous(before, entry["rows"], entry["schema"],
                          catalog.directory(name) / "snapshots" / before / "data.parquet")


def diff(catalog: Catalog, a: str, b: str, *, memory: str = "2.5GB", threads: int = 3) -> dict[str, Any]:
    """What changed from snapshot ``a`` to ``b``. The same two snapshots always give the same answer."""
    (name, one), (other, two) = locate(catalog, a), locate(catalog, b)
    if name != other:
        raise CatalogError(f"{a} is of {name}, {b} is of {other}: only snapshots of one asset compare")
    old, new = (read_receipt(d)["schema"] for d in (one, two))
    was, now = ({c["name"]: c for c in s["columns"]} for s in (old, new))
    shared = [n for n in was if n in now]
    found: dict[str, Any] = {
        "asset": name, "from": a, "to": b,
        "schema": {
            "version": [old["version"], new["version"]], "key": [old["key"], new["key"]],
            "added": sorted(now.keys() - was.keys()), "removed": sorted(was.keys() - now.keys()),
            "changed": {n: {f: [was[n][f], now[n][f]] for f in ("type", "required", "unit") if was[n][f] != now[n][f]}
                        for n in sorted(shared) if was[n] != now[n]}}}
    with tempfile.TemporaryDirectory() as spill, judging.session(memory, threads, Path(spill)) as db:
        for table, directory in (("a", one), ("b", two)):
            file = judging.literal(directory / "data.parquet")
            db.execute(f"CREATE TEMP VIEW {table} AS SELECT * FROM read_parquet({file})")
        rows = [db.execute(f"SELECT count(*) FROM {t}").fetchall()[0][0] for t in "ab"]
        found["rows"] = {"from": rows[0], "to": rows[1]}
        found["keys"] = _keys(db, old["key"], shared, was, now) if old["key"] == new["key"] else None
        found["columns"] = {n: {"from": _summary(db, "a", n, was[n]["type"]), "to": _summary(db, "b", n, now[n]["type"])}
                            for n in shared}
    return found


def _keys(db: duckdb.DuckDBPyConnection, key: list[str], shared: list[str], was: dict[str, Any],
          now: dict[str, Any]) -> dict[str, Any]:
    on = " AND ".join(f"{_same(k, was, now, '=')}" for k in key)
    values = [n for n in shared if n not in key]
    differ = {n: _same(n, was, now, "IS DISTINCT FROM") for n in values}
    counts = "".join(f", count(*) FILTER ({differ[n]})" for n in values)
    changed = " OR ".join(differ.values()) or "false"
    row = db.execute(f"SELECT count(*), count(*) FILTER ({changed}){counts} FROM a JOIN b ON {on}").fetchall()[0]
    total = [db.execute(f"SELECT count(*) FROM {t}").fetchall()[0][0] for t in "ab"]
    return {"removed": total[0] - row[0], "added": total[1] - row[0], "changed": row[1],
            "unchanged": row[0] - row[1], "changed_values": dict(zip(values, row[2:], strict=True))}


def _same(name: str, was: dict[str, Any], now: dict[str, Any], operator: str) -> str:
    column = judging.quote(name)
    left, right = f"a.{column}", f"b.{column}"
    pair = {was[name]["type"], now[name]["type"]}
    if len(pair) > 1 and pair not in ({"integer", "number"}, {"date", "timestamp"}):
        left, right = f"CAST({left} AS VARCHAR)", f"CAST({right} AS VARCHAR)"
    return f"{left} {operator} {right}"


def _summary(db: duckdb.DuckDBPyConnection, table: str, name: str, kind: str) -> dict[str, Any]:
    column = judging.quote(name)
    found: dict[str, Any] = {"missing": db.execute(f"SELECT count(*) - count({column}) FROM {table}").fetchall()[0][0]}
    if kind in NUMBERS_AND_TIMES:
        # quantile_disc takes a value of the table, so nothing is rounded.
        values = db.execute(f"SELECT quantile_disc({column}, {list(QUANTILES)}) FROM {table}").fetchall()[0][0]
        found["quantiles"] = [v if isinstance(v, int | float) else str(v) for v in values] if values else None
    return found
