"""Write, audit, publish: a table is staged, checked against its contract, and only then made current.

    build()    fetch, judge each row, write the good ones, audit them, make them current on the branch of the catalog
    stage()    the same on a branch, where main does not show it
    promote()  check the receipts and files of a branch, then make them current on main

A row that breaks the contract is never dropped in silence. It goes to ``<root>/_quarantine/<asset>/<run id>.parquet``
with the rule it broke and where it stood in the source, also when the run is refused. ``rows in = rows staged +
rows in quarantine`` is checked in every run against the files written. A run that fails its audit changes nothing:
what was current stays current.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from . import sources
from .catalog import Catalog, CatalogError, utc, write_json
from .contract import Asset
from .registry import Registry
from .wap import audit, receipts
from .wap import rows as judging
from .wap.hygiene import scrub

QUARANTINE = "_quarantine"
RUN_ID = re.compile(r"[0-9]{8}T[0-9]{6}-[0-9a-f]{8}")


@dataclass
class Refused(Exception):
    """The run was audited and not published; ``receipt`` says why."""

    receipt: dict[str, Any]

    def __str__(self) -> str:
        return f"{self.receipt['asset']} was not published: " + "; ".join(self.receipt["problems"])


def build(asset: Asset, catalog: Catalog, *, now: datetime | None = None, memory: str = "2GB",
          threads: int = 3) -> dict[str, Any]:
    """Run ``asset`` once. Returns the receipt; its ``status`` is ``published`` or ``unchanged``."""
    start = (now or datetime.now(UTC)).astimezone(UTC).replace(tzinfo=None)
    with catalog.writing(asset.id):
        receipt = _run(asset, catalog, start, memory, threads)
        if not receipt["approved"]:
            raise Refused(receipt)
        if receipt["status"] == "published":  # current from the end of the run, not its start
            catalog.publish(asset.id, receipt, at=start.isoformat(timespec="seconds") if now else utc())
    return receipt


def stage(asset: Asset, catalog: Catalog, branch: str, *, now: datetime | None = None, memory: str = "2GB",
          threads: int = 3) -> dict[str, Any]:
    """Run ``asset`` on ``branch``, which is made if it is new. Main does not change.

    Returns the receipt, also of a refused run: ask ``receipt["approved"]``.
    """
    if branch not in catalog.branches():
        catalog.create(branch)
    try:
        return build(asset, catalog.on(branch), now=now, memory=memory, threads=threads)
    except Refused as refused:
        return refused.receipt


def promote(catalog: Catalog, branch: str) -> dict[str, str]:
    """Make what ``branch`` holds current on main, if each receipt approves it and each file is the audited one."""
    key = receipts.signing_key()
    for asset, snapshot_id in catalog.branches().get(branch, {}).items():
        home = catalog.directory(asset) / "snapshots" / snapshot_id
        receipt = json.loads((home / "receipt.json").read_text(encoding="utf-8"))
        problem = receipts.trusted(receipt, key)
        if receipts.verdict(receipt, key) == "unchecked":
            problem = "the receipt is signed, and there is no key here to check it"
        elif receipt.get("approved") is not True or (receipt["asset"], receipt["snapshot_id"]) != (asset, snapshot_id):
            problem = problem or "the receipt does not approve it"
        elif receipts.file_sha256(home / "data.parquet") != receipt.get("files", {}).get("data.parquet"):
            problem = problem or "the file is not the one that was audited"
        if problem:
            raise CatalogError(f"{asset} {snapshot_id}: {problem}")
    return catalog.promote(branch)


def _run(asset: Asset, catalog: Catalog, now: datetime, memory: str, threads: int) -> dict[str, Any]:
    key = receipts.signing_key()  # a wrong key stops the run before the work
    home, before = catalog.directory(asset.id), catalog.manifest(asset.id)
    last = before["history"][-1] if before else None
    run_id = f"{now:%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"
    # Pinned here, so the whole run reads one state of the other tables.
    others = sorted({*asset.inputs.values(), *(k.asset for k in asset.foreign_keys)})
    pins = {name: catalog.snapshot(name) for name in others}
    files = {name: _data(catalog, name, pin["snapshot_id"]) for name, pin in pins.items()}

    def pin(name: str) -> dict[str, str]:
        return {"asset": name, "snapshot_id": pins[name]["snapshot_id"], "data_sha256": pins[name]["data_sha256"]}

    with tempfile.TemporaryDirectory(prefix=".staging-", dir=home) as staging:
        work = Path(staging)
        if asset.inputs:
            origin: dict[str, Any] = {"inputs": {name: pin(other) for name, other in asset.inputs.items()}}
        else:
            found = sources.fetch(asset, work / "raw")
            origin = {**{k: scrub(v) if isinstance(v, str) else v for k, v in found.items()},
                      "sha256": receipts.file_sha256(work / "raw")}
        previous = audit.Previous(last["snapshot_id"], last["rows"], last["schema"],
                                  _data(catalog, asset.id, last["snapshot_id"])) if last else None
        with judging.session(memory, threads, work / "spill") as db:
            try:
                judging.references(db, asset, {n: (files[n], pins[n]["schema"]) for n in files})
                result = _write(db, asset, work, now, {n: files[i] for n, i in asset.inputs.items()}, previous)
            except duckdb.Error as error:  # it may quote the row it failed on
                raise type(error)(scrub(str(error))) from None
        origin |= result.pop("source")
        checks: list[audit.Check] = result.pop("checks")
        changes = [scrub(problem) for problem in Registry(catalog).problems(asset, before)]
        checks.append(audit.Check("schema", "; ".join(changes) or None))
        problems = [check.problem for check in checks if check.problem]
        # The definition is part of the name: the same rows under a new schema are another snapshot.
        content = hashlib.sha256((result["data_sha256"] + asset.digest()).encode()).hexdigest()
        receipt: dict[str, Any] = {
            "contract": receipts.CONTRACT, "asset": asset.id, "run_id": run_id, "branch": catalog.branch,
            "recorded_at": now.isoformat(timespec="seconds"), "asset_sha256": asset.digest(), "schema": asset.schema(), "source": origin,
            "definition": {"transform": asset.transform, "inputs": asset.inputs, "source": asset.source},
            "foreign_keys": [{"columns": list(k.columns), "references": list(k.references)} | pin(k.asset)
                             for k in asset.foreign_keys],
            "previous": last["snapshot_id"] if last else None, **result,
            "checks": {check.id: check.record() for check in checks}, "problems": problems, "approved": not problems,
            "status": "refused" if problems else "published",
            "snapshot_id": None if problems else f"{now:%Y%m%dT%H%M%S}-{content[:12]}",
        }
        if not problems and last and (last["data_sha256"], last["schema"]) == (
                receipt["data_sha256"], receipt["schema"]):
            receipt |= {"status": "unchanged", "snapshot_id": last["snapshot_id"]}
        aside = catalog.root / QUARANTINE / asset.id
        rejected = work / "quarantine.parquet"
        if rejected.exists():
            aside.mkdir(parents=True, exist_ok=True)
            receipt["quarantine"] = {"file": f"{QUARANTINE}/{asset.id}/{run_id}.parquet",
                                     "sha256": receipts.file_sha256(rejected)}
            os.replace(rejected, aside / f"{run_id}.parquet")
        else:
            receipt["quarantine"] = None
        receipt = receipts.sign(receipt, key)
        if problems or receipt["quarantine"]:
            aside.mkdir(parents=True, exist_ok=True)
            write_json(aside / f"{run_id}.json", receipt)
        if problems:
            write_json(home / "last_refusal.json", receipt)
        if receipt["status"] == "published":
            ready = work / "snapshot"
            ready.mkdir()
            os.rename(work / "data.parquet", ready / "data.parquet")
            write_json(ready / "receipt.json", receipt)
            os.rename(ready, home / "snapshots" / receipt["snapshot_id"])
    return receipt


def _data(catalog: Catalog, asset: str, snapshot_id: str) -> Path:
    return catalog.directory(asset) / "snapshots" / snapshot_id / "data.parquet"


def _write(db: duckdb.DuckDBPyConnection, asset: Asset, work: Path, now: datetime, inputs: dict[str, Path],
           previous: audit.Previous | None) -> dict[str, Any]:
    """Judge the rows, write the good and the rejected ones, and audit what was written."""
    for name, file in inputs.items():
        db.execute(f"CREATE TEMP VIEW {judging.quote(name)} AS SELECT * FROM read_parquet({judging.literal(file)})")
    source = {} if inputs else sources.load(db, asset, work / "raw")
    traced = judging.shape(db, asset.transform, trace=not inputs)
    if traced:
        kept = db.execute(f"SELECT count(DISTINCT {judging.ROW}) FROM shaped").fetchall()[0][0]
        source["left_out_by_transform"] = source["read"] - source["malformed"] - kept
    rows_in = db.execute("SELECT count(*) FROM shaped").fetchall()[0][0] + source.get("malformed", 0)
    missing = judging.type_rows(db, asset)
    judging.judge(db, asset, now, missing)
    rules = judging.set_aside(db, asset, traced, lines=asset.source.get("format") == "csv")
    data, rejected = work / "data.parquet", work / "quarantine.parquet"
    form = "(FORMAT parquet, COMPRESSION zstd)"
    names, order = (", ".join(judging.quote(n) for n in given) for given in ([c.name for c in asset.columns], asset.key))
    db.execute(f"COPY (SELECT {names} FROM judged WHERE violated_rule_id IS NULL ORDER BY {order}) "
               f"TO {judging.literal(data)} {form}")
    if rules:
        db.execute(f"COPY (SELECT * EXCLUDE (part, \"at\") FROM rejected ORDER BY part, \"at\") "
                   f"TO {judging.literal(rejected)} {form}")
    # From here on only what is written counts, not what was meant to be.
    rows, aside = (db.execute(f"SELECT count(*) FROM read_parquet({judging.literal(f)})").fetchall()[0][0]
                   if f.exists() else 0 for f in (data, rejected))
    first = dict(db.execute("SELECT violated_rule_id, arg_min(source_locator, (part, \"at\")) FROM rejected "
                            "GROUP BY 1").fetchall())
    checks = audit.rows_kept(asset, rows_in, rows, aside, rules)
    if not inputs and source["read"] != source["malformed"] + db.execute("SELECT count(*) FROM raw").fetchall()[0][0]:
        checks.append(audit.Check("source_rows", "rows were lost between the file and the transform"))
    if missing:
        checks.append(audit.Check("columns", "; ".join(f"the source has no column {name}" for name in missing)))
    checks += [*audit.hygiene(rules, first), *audit.table(db, asset, data, previous)]
    return {"rows_in": rows_in, "rows": rows, "quarantined": aside, "rules": rules, "checks": checks,
            "source": source, "files": {"data.parquet": receipts.file_sha256(data)},
            "data_sha256": judging.content_sha256(db, asset, f"read_parquet({judging.literal(data)})")}
