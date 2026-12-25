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
import shutil
import tempfile
import uuid
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb

from . import cells, sources
from .catalog import QUARANTINE, Catalog, CatalogError, utc, write_json
from .compiler.graph import parents
from .contract import TYPES, Asset, ContractError, breaking_changes
from .partitions import WHOLE, among
from .registry import Registry
from .wap import audit, receipts
from .wap import rows as judging
from .wap.hygiene import scrub
from .wap.snapshots import scope

RUN_ID = re.compile(r"[0-9]{8}T[0-9]{6}-[0-9a-f]{8}")


@dataclass
class Refused(Exception):
    """The run was audited and not published; ``receipt`` says why."""

    receipt: dict[str, Any]

    def __str__(self) -> str:
        return f"{self.receipt['asset']} was not published: " + "; ".join(self.receipt["problems"])


def build(asset: Asset, catalog: Catalog, *, partitions: Sequence[str] | None = None, now: datetime | None = None,
          memory: str = "2.5GB", threads: int = 3) -> dict[str, Any]:
    """Run ``asset`` once. Returns the receipt; its ``status`` is ``published`` or ``unchanged``.

    ``partitions``: build only these and take the others from the current snapshot. The default is all, or, for a
    source that is asked for a window, what is new (see ``due``).
    """
    start = (now or datetime.now(UTC)).astimezone(UTC).replace(tzinfo=None)
    key = receipts.signing_key()  # a wrong key stops the run before the work
    with catalog.writing(asset.id), staging(catalog, asset.id) as work:
        plan = prepare(asset, catalog, start, partitions)
        if not asset.inputs:
            plan.fetched = fetch(asset, plan, work / "raw")
        receipt = settle(asset, catalog, produce(asset, catalog, plan, work, memory, threads), work, key)
        if not receipt["approved"]:
            raise Refused(receipt)
        if receipt["status"] == "published":  # current from the end of the run, not its start
            catalog.publish(asset.id, receipt, at=start.isoformat(timespec="seconds") if now else utc())
    return receipt


def stage(asset: Asset, catalog: Catalog, branch: str, *, partitions: Sequence[str] | None = None,
          now: datetime | None = None, memory: str = "2.5GB", threads: int = 3) -> dict[str, Any]:
    """Run ``asset`` on ``branch``, which is made if it is new. Main does not change.

    Returns the receipt, also of a refused run: ask ``receipt["approved"]``.
    """
    if branch not in catalog.branches():
        catalog.create(branch)
    try:
        return build(asset, catalog.on(branch), partitions=partitions, now=now, memory=memory, threads=threads)
    except Refused as refused:
        return refused.receipt


def may_be_refused(asset: Asset) -> bool:
    """Whether the SQL has a part that can leave out rows of the source, and the definition gives no reason."""
    if asset.inputs or asset.may_leave_out:
        return False
    with duckdb.connect() as db:
        return judging.may_drop(db, asset.transform)


def promote(catalog: Catalog, branch: str) -> dict[str, str]:
    """Make what ``branch`` holds current on main, if each receipt approves it and each file is the audited one."""
    key = receipts.verification_keys()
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


@dataclass
class Plan:
    """What one run reads and builds, fixed before it starts."""

    now: datetime
    run_id: str
    before: dict[str, Any] | None  # the manifest of the asset
    last: dict[str, Any]  # the receipt of its current snapshot, or empty
    pins: dict[str, cells.Pin]  # one state of the other tables, for the whole run
    partitions: list[str]  # what is built
    carried: dict[str, dict[str, Any]]  # what is taken over from the current snapshot
    fetched: dict[str, Any] = field(default_factory=dict)  # where the raw file came from


@contextmanager
def staging(catalog: Catalog, asset: str) -> Iterator[Path]:
    with tempfile.TemporaryDirectory(prefix=".staging-", dir=catalog.directory(asset)) as work:
        yield Path(work)


def prepare(asset: Asset, catalog: Catalog, now: datetime, partitions: Sequence[str] | None = None,
            pins: dict[str, cells.Pin] | None = None) -> Plan:
    """Fix what a run reads. ``pins``: the tables it reads, if they are not the current ones."""
    before = catalog.manifest(asset.id)
    last: dict[str, Any] = {}
    if before:
        last = cells.read(_data(catalog, asset.id, before["current"]).parent) | before["history"][-1]
    if pins is None:
        pins = {name: cells.pin(catalog, name) for name in sorted(parents(asset))}
    spec, carried = asset.partitions, {}
    if spec is None:
        if partitions not in (None, [WHOLE]):
            raise ContractError(f"{asset.id} has no partitions")
        chosen = [WHOLE]
    else:
        known = spec.keys(now)
        if not known:
            raise ContractError(f"{asset.id}: its first partition lies in the future")
        if unknown := sorted(set(partitions or ()) - set(known)):
            raise ContractError(f"{asset.id} has no partition {', '.join(unknown)}")
        chosen = [k for k in known if k in partitions] if partitions is not None else due(asset, last, known)
        if last and set(chosen) != set(known):
            if last.get("partitioned_by") != spec.shape() or _cannot_carry(asset, last["schema"]):
                raise ContractError(f"{asset.id}: its columns or partitions are not those of the current snapshot, so "
                                    "all partitions have to be built in one run")
            carried = {k: v for k, v in last["partitions"].items() if k not in chosen}
    return Plan(now, f"{now:%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}", before, last, pins, chosen, carried)


def due(asset: Asset, last: Mapping[str, Any], known: list[str]) -> list[str]:
    """The partitions a run builds if nobody says which.

    All of them, unless the source has {from} or {to}. Then it is asked for what lies above the high-water mark, the
    newest partition with rows (it and ``lookback`` before it are read again), and for what was never read.
    """
    spec, have = asset.partitions, last.get("partitions", {})
    if spec is None or not asset.windowed or last.get("partitioned_by") != spec.shape():
        return known
    code, mark = cells.code(asset), max((k for k in known if have.get(k, {}).get("rows")), default=known[0])
    again = known[max(0, known.index(mark) - spec.lookback):]
    if any(cell["code_sha256"] != code for cell in have.values()):
        return known
    return [k for k in known if k in again or k not in have]


def _cannot_carry(asset: Asset, old: dict[str, Any]) -> bool:
    new, had = asset.schema(), {c["name"] for c in old["columns"]}
    return (new["version"] != old["version"] or bool(breaking_changes(old, new))
            or any(c.required and c.name not in had for c in asset.columns))


def fetch(asset: Asset, plan: Plan, target: Path) -> dict[str, Any]:
    """Get the raw file. {from} and {to} become the first and the last day of the partitions to build."""
    if asset.windowed and asset.partitions:
        first, last = asset.partitions.period(plan.partitions[0])[0], asset.partitions.period(plan.partitions[-1])[1]
        window = {"{from}": first.isoformat(), "{to}": (last - timedelta(days=1)).isoformat()}
        asset = replace(asset, source={k: _fill(v, window) for k, v in asset.source.items()})
    found = sources.fetch(asset, target)
    return {**{k: scrub(v) if isinstance(v, str) else v for k, v in found.items()},
            "sha256": receipts.file_sha256(target)}


def _fill(value: Any, window: dict[str, str]) -> Any:
    for mark, day in window.items() if isinstance(value, str) else ():
        value = value.replace(mark, day)
    return value


def produce(asset: Asset, catalog: Catalog, plan: Plan, work: Path, memory: str, threads: int) -> dict[str, Any]:
    """Write ``data.parquet`` and ``quarantine.parquet`` to ``work`` and judge them. Nothing else is written, and
    ``work/raw`` is the only thing read that is not in the lakehouse. Returns the receipt, not yet signed."""
    last, pins, now = plan.last, plan.pins, plan.now

    def pin(name: str) -> dict[str, str]:
        found = pins[name].receipt
        return {"asset": name, "snapshot_id": found["snapshot_id"], "data_sha256": found["data_sha256"]}

    origin = {"inputs": {name: pin(other) for name, other in asset.inputs.items()}} if asset.inputs else plan.fetched
    with judging.session(memory, threads, work / "spill") as db:
        try:
            judging.references(db, asset, {n: (p.file, p.receipt["schema"]) for n, p in pins.items()})
            result = _write(db, asset, catalog, plan, work)
        except duckdb.Error as error:  # it may quote the row it failed on
            raise type(error)(scrub(str(error))) from None
    origin = origin | result.pop("source")
    checks: list[audit.Check] = result.pop("checks")
    changes = [scrub(problem) for problem in Registry(catalog).problems(asset, plan.before, register=False)]
    checks.append(audit.Check("schema", "; ".join(changes) or None))
    problems = [check.problem for check in checks if check.problem]
    # The definition is part of the name: the same rows under a new schema are another snapshot.
    content = hashlib.sha256((result["data_sha256"] + asset.digest()).encode()).hexdigest()
    named = now  # rows that go and come back within one second would get the name of the first snapshot again
    while catalog.knows(asset.id, f"{named:%Y%m%dT%H%M%S}-{content[:12]}"):
        named += timedelta(seconds=1)
    receipt: dict[str, Any] = {
        "contract": receipts.CONTRACT, "asset": asset.id, "run_id": plan.run_id, "branch": catalog.branch,
        "recorded_at": now.isoformat(timespec="seconds"), "asset_sha256": asset.digest(), "schema": asset.schema(),
        "source": origin,
        "definition": {"transform": asset.transform, "inputs": asset.inputs, "source": asset.source},
        "foreign_keys": [{"columns": list(k.columns), "references": list(k.references)} | pin(k.asset)
                         for k in asset.foreign_keys],
        "previous": last["snapshot_id"] if last else None, **result,
        "checks": {check.id: check.record() for check in checks}, "problems": problems, "approved": not problems,
        "status": "refused" if problems else "published",
        "snapshot_id": None if problems else f"{named:%Y%m%dT%H%M%S}-{content[:12]}",
    }
    if not problems and last and (last["data_sha256"], last["schema"]) == (receipt["data_sha256"], receipt["schema"]) \
            and last.get("partitioned_by") == receipt["partitioned_by"] \
            and not set(receipt["partitions"]) - set(last.get("partitions", receipt["partitions"])):
        receipt |= {"status": "unchanged", "snapshot_id": last["snapshot_id"]}
    return receipt


def settle(asset: Asset, catalog: Catalog, receipt: dict[str, Any], work: Path, key: bytes | None) -> dict[str, Any]:
    """Sign the receipt and move the files to where they belong. Nothing is current by that.

    A run that found the same rows, good and bad, as the one before writes nothing.
    """
    receipt["pack_commit_sha"] = asset.commit
    home, aside = catalog.directory(asset.id), catalog.root / QUARANTINE / asset.id
    rejected, run_id = work / "quarantine.parquet", receipt["run_id"]
    receipt["quarantine"] = {"file": f"{QUARANTINE}/{asset.id}/{run_id}.parquet",
                             "sha256": receipts.file_sha256(rejected)} if rejected.exists() else None
    if receipt["status"] == "unchanged" and rejected.exists():
        for earlier in sorted(aside.glob("*.json"), key=lambda path: path.stat().st_mtime_ns)[-1:]:
            known = json.loads(earlier.read_text(encoding="utf-8"))["quarantine"]
            if known and known["sha256"] == receipt["quarantine"]["sha256"] and (catalog.root / known["file"]).is_file():
                return receipts.sign(receipt | {"quarantine": known}, key)
    if receipt["approved"]:  # keeps the crosswalk of a breaking change
        Registry(catalog).problems(asset, catalog.manifest(asset.id))
    receipt = receipts.sign(receipt, key)
    if receipt["quarantine"]:
        aside.mkdir(parents=True, exist_ok=True)
        os.replace(rejected, aside / f"{run_id}.parquet")
    if not receipt["approved"] or receipt["quarantine"]:
        aside.mkdir(parents=True, exist_ok=True)
        write_json(aside / f"{run_id}.json", receipt)
    if not receipt["approved"]:
        write_json(home / "last_refusal.json", receipt)
    if receipt["status"] == "published":
        ready = work / "snapshot"
        ready.mkdir()
        os.rename(work / "data.parquet", ready / "data.parquet")
        write_json(ready / "receipt.json", receipt)
        there = home / "snapshots" / receipt["snapshot_id"]
        if there.exists() and not catalog.knows(asset.id, there.name):  # of a run that died before it was published
            shutil.rmtree(there)
        os.rename(ready, there)
    return receipt


def _data(catalog: Catalog, asset: str, snapshot_id: str) -> Path:
    return catalog.directory(asset) / "snapshots" / snapshot_id / "data.parquet"


def _write(db: duckdb.DuckDBPyConnection, asset: Asset, catalog: Catalog, plan: Plan, work: Path) -> dict[str, Any]:
    """Judge the rows, write the good and the rejected ones, and audit what was written."""
    inputs, spec, last = asset.inputs, asset.partitions, plan.last
    for name, other in inputs.items():
        read = f"SELECT * FROM read_parquet({judging.literal(plan.pins[other].file)})"
        if spec and name in spec.same:  # so the query cannot see what the digest of the partition does not cover
            theirs = cells.fits(asset, name, plan.pins[other])
            read += f" WHERE {among(replace(spec, column=theirs).sql(), plan.partitions)}"
        db.execute(f"CREATE TEMP VIEW {judging.quote(name)} AS {read}")
    source: dict[str, Any] = {} if inputs else dict(sources.load(db, asset, work / "raw"))
    traced = judging.shape(db, asset.transform, trace=not inputs)
    if traced:
        kept = db.execute(f"SELECT count(DISTINCT {judging.ROW}) FROM shaped").fetchall()[0][0]
        source["left_out_by_transform"] = source["read"] - source["malformed"] - kept
    if asset.may_leave_out:
        source["may_leave_out"] = asset.may_leave_out
    rows_in = db.execute("SELECT count(*) FROM shaped").fetchall()[0][0] + source.get("malformed", 0)
    missing = judging.type_rows(db, asset)
    if spec and set(others := spec.keys(plan.now)) != set(plan.partitions):
        others = [k for k in others if k not in plan.partitions]
        left = db.execute(f"DELETE FROM typed WHERE {among(spec.sql(), others)}").fetchall()[0][0]
        source["of_other_partitions"], rows_in = left, rows_in - left
    judging.judge(db, asset, plan.now, missing)
    rules = judging.set_aside(db, asset, traced, lines=asset.source.get("format") == "csv")
    data, rejected = work / "data.parquet", work / "quarantine.parquet"
    form = "(FORMAT parquet, COMPRESSION zstd)"
    names, order = (", ".join(judging.quote(n) for n in given) for given in ([c.name for c in asset.columns], asset.key))
    good, carried = f"SELECT {names} FROM judged WHERE violated_rule_id IS NULL", 0
    if spec and plan.carried:
        had = {c["name"] for c in last["schema"]["columns"]}
        columns = ", ".join(f"CAST({judging.quote(c.name) if c.name in had else 'NULL'} AS {TYPES[c.type]}) "
                            f"AS {judging.quote(c.name)}" for c in asset.columns)
        old = (f"SELECT {columns} FROM read_parquet({judging.literal(_data(catalog, asset.id, last['snapshot_id']))}) "
               f"WHERE {among(spec.sql(), plan.carried)}")
        carried = db.execute(f"SELECT count(*) FROM ({old})").fetchall()[0][0]
        good += f" UNION ALL {old}"
    db.execute(f"COPY (SELECT * FROM ({good}) ORDER BY {order}) TO {judging.literal(data)} {form}")
    if rules:
        db.execute(f"COPY (SELECT * EXCLUDE (part, \"at\") FROM rejected ORDER BY part, \"at\") "
                   f"TO {judging.literal(rejected)} {form}")
    # From here on only what is written counts, not what was meant to be.
    written = f"read_parquet({judging.literal(data)})"
    rows, aside = (db.execute(f"SELECT count(*) FROM read_parquet({judging.literal(f)})").fetchall()[0][0]
                   if f.exists() else 0 for f in (data, rejected))
    first = dict(db.execute("SELECT violated_rule_id, arg_min(source_locator, (part, \"at\")) FROM rejected "
                            "GROUP BY 1").fetchall())
    checks = audit.rows_kept(asset, rows_in, rows, aside, rules, carried)
    if not inputs and source["read"] != source["malformed"] + db.execute("SELECT count(*) FROM raw").fetchall()[0][0]:
        checks.append(audit.Check("source_rows", "rows were lost between the file and the transform"))
    if not inputs:
        unseen = not traced and judging.may_drop(db, asset.transform)
        checks.append(audit.left_out(asset, source.get("left_out_by_transform", 0), unseen))
    if missing:
        checks.append(audit.Check("columns", "; ".join(f"the source has no column {name}" for name in missing)))
    if spec and carried and spec.column not in asset.key:
        twice = db.execute(f"SELECT count(*) FROM (SELECT 1 FROM {written} GROUP BY {order} HAVING count(*) > 1)"
                           ).fetchall()[0][0]
        checks.append(audit.Check("key", f"{twice} keys are in a partition that was built and in one that was not: "
                                  "build both" if twice else None, twice, 0))
    digest = judging.content_sha256(db, asset, written)
    result = {"rows_in": rows_in, "rows": rows, "carried": carried, "quarantined": aside, "rules": rules,
              "source": source, "files": {"data.parquet": receipts.file_sha256(data)}, "data_sha256": digest,
              "recorded_at": plan.now.isoformat(timespec="seconds"), "partitioned_by": spec.shape() if spec else None}
    found = judging.by_partition(db, asset, written) if spec else {WHOLE: {"rows": rows, "sha256": digest}}
    code, nothing = cells.code(asset), {"rows": 0, "sha256": cells.EMPTY}
    result["partitions"] = {k: plan.carried[k] for k in plan.carried} | {
        k: found.get(k, nothing) | {"code_sha256": code, "upstream_sha256": cells.upstream(asset, k, plan.pins)}
        for k in plan.partitions}
    result["built"] = plan.partitions
    if spec and spec.by:
        mark = db.execute(f"SELECT max({judging.quote(spec.column)}) FROM {written}").fetchall()[0][0]
        result["watermark"] = mark.isoformat() if mark else None
    valid = db.execute(f"SELECT max({judging.quote(asset.event_time)}) FROM {written}").fetchall()[0][0] \
        if asset.event_time else None
    result["valid_as_of"] = (valid or plan.now).isoformat()
    previous = audit.Previous(last["snapshot_id"], last["rows"], last["schema"],
                              _data(catalog, asset.id, last["snapshot_id"])) if last else None
    checks += [*audit.hygiene(rules, first), *audit.table(db, asset, data, previous, **scope(asset, result, last))]
    return result | {"checks": checks}
