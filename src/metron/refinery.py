"""Write, audit, publish: a table is staged, checked against its contract, and only then made current.

A row that breaks the contract is never dropped in silence. It goes to ``quarantine.parquet`` with the rule it
broke, and ``rows in = rows published + rows in quarantine`` holds for every run. More bad rows than the asset
allows, or a table that fails as a whole, stop the run: what was current stays current.
"""

from __future__ import annotations

import hashlib
import shutil
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from . import sources
from .catalog import Catalog, utc, write_json
from .contract import TYPES, Asset, breaking_changes

RECEIPT = "metron-receipt-v1"


@dataclass
class Refused(Exception):
    """The run was audited and not published; ``receipt`` says why."""

    receipt: dict[str, Any]

    def __str__(self) -> str:
        return f"{self.receipt['asset']} was not published: " + "; ".join(self.receipt["problems"])


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _rules(asset: Asset, now: datetime) -> list[tuple[str, str]]:
    """(rule, SQL that is true for a row that breaks it), over the text and typed forms of each column."""
    rules = []
    for column in asset.columns:
        text, typed = _quote("raw_" + column.name), _quote(column.name)
        rules.append((f"{column.name}:not_{column.type}", f"{text} IS NOT NULL AND {typed} IS NULL"))
        if column.required or column.name in asset.key:
            rules.append((f"{column.name}:missing", f"{text} IS NULL"))
    if asset.event_time:
        stamp = now.strftime("%Y-%m-%d %H:%M:%S")
        rules.append((f"{asset.event_time}:in_the_future", f"{_quote(asset.event_time)} > TIMESTAMP '{stamp}'"))
    keys = ", ".join(_quote(k) for k in asset.key)
    rules.append(("key:repeated", f"count(*) OVER (PARTITION BY {keys}) > 1"))
    return rules


def build(asset: Asset, catalog: Catalog, *, now: datetime | None = None, memory: str = "2GB",
          threads: int = 3) -> dict[str, Any]:
    """Run ``asset`` once. Returns the receipt; its ``status`` is ``published`` or ``unchanged``."""
    ends = now.astimezone(UTC).replace(tzinfo=None).isoformat(timespec="seconds") if now else None
    now = (now or datetime.now(UTC)).astimezone(UTC).replace(tzinfo=None)
    home = catalog.directory(asset.id)
    with catalog.writing(asset.id):
        before = catalog.manifest(asset.id)
        with tempfile.TemporaryDirectory(prefix=".staging-", dir=home) as staging:
            stage = Path(staging)
            if asset.inputs:
                # Pinned here, so the whole run reads one state of its inputs.
                pinned = {name: catalog.snapshot(key) for name, key in asset.inputs.items()}
                files = {name: catalog.directory(asset.inputs[name]) / "snapshots" / s["snapshot_id"] / "data.parquet"
                         for name, s in pinned.items()}
                origin: dict[str, Any] = {"inputs": {name: {"asset": asset.inputs[name], "snapshot_id": s["snapshot_id"],
                                                            "data_sha256": s["data_sha256"]} for name, s in pinned.items()}}
            else:
                files = {}
                found = sources.fetch(asset, stage / "raw")
                origin = {**found, "sha256": hashlib.sha256((stage / "raw").read_bytes()).hexdigest()}
            receipt: dict[str, Any] = {
                "contract": RECEIPT, "asset": asset.id, "recorded_at": now.isoformat(timespec="seconds"),
                "asset_sha256": asset.digest(), "schema": asset.schema(), "source": origin,
            }
            receipt |= _stage(asset, stage, now, memory, threads, files)
            receipt["problems"] = _audit(asset, receipt, before)
            if receipt["problems"]:
                receipt["status"] = "refused"
                write_json(home / "last_refusal.json", receipt)
                if (stage / "quarantine.parquet").exists():
                    shutil.copyfile(stage / "quarantine.parquet", home / "last_refusal_quarantine.parquet")
                raise Refused(receipt)
            last = before["history"][-1] if before else None
            if last and last["data_sha256"] == receipt["data_sha256"] and last["schema"] == receipt["schema"]:
                return {**receipt, "status": "unchanged", "snapshot_id": last["snapshot_id"]}
            # The definition is part of the name: the same rows under a new schema are another snapshot.
            content = hashlib.sha256((receipt["data_sha256"] + receipt["asset_sha256"]).encode()).hexdigest()
            receipt["snapshot_id"] = now.strftime("%Y%m%dT%H%M%S") + "-" + content[:12]
            receipt["status"] = "published"
            (stage / "raw").unlink(missing_ok=True)
            write_json(stage / "receipt.json", receipt)
            target = home / "snapshots" / receipt["snapshot_id"]
            target.mkdir()
            for item in stage.iterdir():
                shutil.move(item, target / item.name)
        catalog.publish(asset.id, receipt, at=ends or utc())  # current from the end of the run, not its start
    return receipt


def _stage(asset: Asset, stage: Path, now: datetime, memory: str, threads: int,
           files: dict[str, Path]) -> dict[str, Any]:
    names = [c.name for c in asset.columns]
    with duckdb.connect() as db:
        db.execute(f"SET memory_limit='{memory}'; SET threads={int(threads)}; SET TimeZone='UTC'")
        db.execute(f"SET temp_directory='{stage / 'spill'}'")
        for name, file in files.items():
            escaped = str(file).replace("'", "''")
            db.execute(f"CREATE TEMP VIEW {_quote(name)} AS SELECT * FROM read_parquet('{escaped}')")
        if not files:
            db.execute(f"CREATE TEMP TABLE raw AS SELECT * FROM {sources.reader(asset)}", [str(stage / "raw")])
        db.execute(f"CREATE TEMP TABLE shaped AS {asset.transform.strip().rstrip(';')}")
        have = {row[0] for row in db.execute("DESCRIBE shaped").fetchall()}
        if missing := [n for n in names if n not in have]:
            return {"rows_in": 0, "rows": 0, "quarantined": 0, "rules": {}, "data_sha256": None,
                    "missing_columns": missing}
        # An empty text is no value.
        text = ", ".join(f"nullif(CAST({_quote(n)} AS VARCHAR), '') AS {_quote('raw_' + n)}" for n in names)
        typed = ", ".join(
            f"TRY_CAST({_quote('raw_' + c.name)} AS {TYPES[c.type]}) AS {_quote(c.name)}" for c in asset.columns
        )
        db.execute(f"CREATE TEMP TABLE typed AS SELECT *, {typed} FROM (SELECT {text} FROM shaped)")
        cases = " ".join(f"WHEN {sql} THEN '{rule}'" for rule, sql in _rules(asset, now))
        db.execute(f"CREATE TEMP TABLE judged AS SELECT *, CASE {cases} END AS violated_rule FROM typed")
        rows_in, bad = db.execute("SELECT count(*), count(violated_rule) FROM judged").fetchall()[0]
        rules = dict(db.execute("SELECT violated_rule, count(*) FROM judged WHERE violated_rule IS NOT NULL "
                                "GROUP BY 1 ORDER BY 1").fetchall())
        order = ", ".join(_quote(k) for k in asset.key)
        good = ", ".join(_quote(n) for n in names)
        db.execute(f"CREATE TEMP TABLE good AS SELECT {good} FROM judged WHERE violated_rule IS NULL ORDER BY {order}")
        db.execute(f"COPY good TO '{stage / 'data.parquet'}' (FORMAT parquet, COMPRESSION zstd)")
        if bad:
            was = ", ".join(f"{_quote('raw_' + n)} AS {_quote(n)}" for n in names)
            db.execute(f"COPY (SELECT violated_rule, {was} FROM judged WHERE violated_rule IS NOT NULL) "
                       f"TO '{stage / 'quarantine.parquet'}' (FORMAT parquet, COMPRESSION zstd)")
        # The content of the table, not of the file: a Parquet file differs between library versions.
        line = " || '|' || ".join(f"coalesce('=' || CAST({_quote(n)} AS VARCHAR), '-')" for n in names)
        found = db.execute(f"SELECT count(*), sha256(coalesce(string_agg(sha256({line}), '' ORDER BY {order}), '')) "
                           "FROM good").fetchall()[0]
        shutil.rmtree(stage / "spill", ignore_errors=True)
        return {"rows_in": rows_in, "rows": found[0], "quarantined": bad, "rules": rules, "data_sha256": found[1]}


def _audit(asset: Asset, receipt: dict[str, Any], before: dict[str, Any] | None) -> list[str]:
    if missing := receipt.get("missing_columns"):
        return [f"the source has no column {name}" for name in missing]
    problems = []
    if receipt["rows_in"] != receipt["rows"] + receipt["quarantined"]:
        problems.append("rows were lost between the source and the table")
    if receipt["rows"] < asset.min_rows:
        problems.append(f"{receipt['rows']} rows, fewer than {asset.min_rows}")
    share = receipt["quarantined"] / receipt["rows_in"] if receipt["rows_in"] else 0.0
    if share > asset.max_quarantine_ratio:
        rules = ", ".join(f"{rule} ({count})" for rule, count in receipt["rules"].items())
        problems.append(f"{share:.1%} of the rows break the contract, {asset.max_quarantine_ratio:.1%} are allowed: {rules}")
    if before:
        last = before["history"][-1]
        if last["rows"] and receipt["rows"] < last["rows"] * (1 - asset.max_shrink_ratio):
            problems.append(f"the table shrinks from {last['rows']} to {receipt['rows']} rows")
        if asset.version <= last["schema"]["version"]:
            broken = breaking_changes(last["schema"], asset.schema())
            problems += [f"{change}; raise the version to publish it" for change in broken]
    return problems
