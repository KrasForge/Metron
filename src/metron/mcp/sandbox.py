"""Runs SQL of a caller in ``worker.py``: a process without environment, network or files, killed in time."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import threading
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .. import cells, refinery, sources
from ..catalog import Catalog, CatalogError
from ..contract import Asset
from ..wap import rows as judging
from ..wap import snapshots
from ..wap.hygiene import scrub

SECONDS, MEMORY_MB, BYTES = 10, 512, 256 * 1024
ROWS_OF_PREVIEW = 50_000
WORKER = Path(__file__).with_name("worker.py")
#: So many at a time; the others wait. It bounds the memory of all of them together.
_places = threading.BoundedSemaphore(2)


@contextmanager
def place() -> Iterator[None]:
    if not _places.acquire(timeout=2 * SECONDS):
        raise CatalogError("other queries are running; try again")
    try:
        yield
    finally:
        _places.release()


def run(
    sql: str, tables: Mapping[str, Path], *, rows: int, sample: int | None = None, output: Path | None = None
) -> dict[str, Any]:
    request = {
        "sql": sql,
        "tables": {name: str(file.resolve()) for name, file in tables.items()},
        "rows": rows,
        "bytes": BYTES,
        "seconds": SECONDS,
        "memory_mb": MEMORY_MB,
        "sample": sample,
        "output": str(output) if output else None,
    }
    try:
        # -I: nothing of the caller's directory or environment decides which code runs.
        done = subprocess.run(
            [sys.executable, "-I", str(WORKER)],
            input=json.dumps(request),
            capture_output=True,
            env={"LC_ALL": "C.UTF-8"},
            cwd="/",
            timeout=SECONDS,
            encoding="utf-8",
            check=False,
        )
        found: dict[str, Any] = json.loads(done.stdout)
    except subprocess.TimeoutExpired:
        raise CatalogError(f"the query was stopped after {SECONDS} seconds") from None
    except ValueError:
        raise CatalogError(
            "the query was stopped: it needs more memory than it may have, or it broke DuckDB"
        ) from None
    if "error" in found:
        raise CatalogError(found["error"])
    return found


def query(sql: str, name: str, file: Path, rows: int) -> dict[str, Any]:
    with place():
        return run(sql, {name: file}, rows=rows)


def preview(asset: Asset, catalog: Catalog, transform: str, sample: int) -> dict[str, Any]:
    """Build ``asset`` twice from the same sample, as it is defined and with ``transform``, and compare.

    Everything happens in a lakehouse of its own in a temporary directory. The SQL runs in the sandbox; what
    it returns is then judged by the contract, as in every build.
    """
    with place(), tempfile.TemporaryDirectory(prefix="metron-preview-") as directory:
        home = Path(directory)
        tables = (
            {name: cells.pin(catalog, other).file for name, other in asset.inputs.items()}
            if asset.inputs
            else {"raw": _raw(asset, catalog, home, sample)}
        )
        scratch, found = Catalog(home / "lakehouse"), {}
        for which, sql in (("now", asset.transform), ("proposed", transform)):
            out = home / f"{which}.parquet"
            ran = run(sql, tables, rows=ROWS_OF_PREVIEW, sample=sample, output=out)
            # The sample has no other tables and not all partitions, so nothing is said about these.
            built = replace(
                asset,
                inputs={},
                source={"path": str(out), "format": "parquet"},
                partitions=None,
                transform="SELECT * FROM raw",
                foreign_keys=(),
                min_rows=0,
            )
            try:
                receipt = refinery.build(built, scratch, memory=f"{MEMORY_MB}MB", threads=2)
            except refinery.Refused as refused:
                receipt = refused.receipt
            found[which] = {
                "snapshot": receipt["snapshot_id"],
                "approved": receipt["approved"],
                "rows": receipt["rows"],
                "quarantined": receipt["quarantined"],
                "rules": receipt["rules"],
                "problems": [scrub(p) for p in receipt["problems"]],
                "cut_off": ran["cut_off"],
            }
        ids = [found[which].pop("snapshot") for which in ("now", "proposed")]
        diff = snapshots.diff(scratch, *ids, memory=f"{MEMORY_MB}MB", threads=2) if all(ids) else None
    if diff:
        diff = {key: value for key, value in diff.items() if key not in ("asset", "from", "to")}
    return {"asset": asset.id, "sample_rows": sample, **found, "diff": diff}


def _raw(asset: Asset, catalog: Catalog, home: Path, sample: int) -> Path:
    """The first rows of the source, asked for again: what it sent before is not kept."""
    plan = refinery.prepare(asset, catalog, datetime.now(UTC).replace(tzinfo=None))
    plan.partitions = plan.partitions[-1:]  # a source with a window: only the newest
    refinery.fetch(asset, plan, home / "source")
    with judging.session(f"{MEMORY_MB}MB", 2, home / "spill") as db:
        sources.load(db, asset, home / "source")
        db.execute(
            f"COPY (SELECT * FROM raw LIMIT {int(sample)}) TO {judging.literal(home / 'raw.parquet')} "
            "(FORMAT parquet)"
        )
    return home / "raw.parquet"
