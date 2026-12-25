"""``<root>/orchestrator.db``: what the orchestrator has to remember and nothing else says.

Which partition was built from what stands in the receipt of its snapshot, so ``metron build`` needs no ledger, and
a lost ledger costs one more look at the sources. The rows here say the rest: a run that published nothing because
nothing changed or because it was refused, when a source was last asked, and which work is under way.
"""

from __future__ import annotations

import fcntl
import json
import os
import sqlite3
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from ..catalog import CatalogError, transaction, utc

DATABASE = "orchestrator.db"
VERIFIED, QUARANTINED = "VERIFIED", "QUARANTINED"
QUEUED, RUNNING, DONE, FAILED = "QUEUED", "RUNNING", "DONE", "FAILED"
HELD = "HELD"  # a wave of a backfill nobody has approved yet
APPROVED, REJECTED = "APPROVED", "REJECTED"
OPEN, CLOSED = "OPEN", "CLOSED"

TABLES = (
    """CREATE TABLE IF NOT EXISTS asset_partitions (asset_id TEXT NOT NULL, partition_key TEXT NOT NULL,
       state TEXT NOT NULL, code_sha256 TEXT NOT NULL, upstream_digest TEXT NOT NULL, data_sha256 TEXT,
       problem TEXT, updated_at TEXT NOT NULL, PRIMARY KEY (asset_id, partition_key))""",
    # attempted_at: when a run last began; checked_at: when one last ended well, so how old the data can be.
    """CREATE TABLE IF NOT EXISTS freshness_policies (asset_id TEXT PRIMARY KEY, max_lag_seconds REAL,
       attempted_at REAL, attempted_code TEXT, checked_at REAL)""",
    """CREATE TABLE IF NOT EXISTS backfill_runs (backfill_id TEXT PRIMARY KEY, target_assets TEXT NOT NULL,
       range_expr TEXT NOT NULL, created_at TEXT NOT NULL)""",
    # A wave without a backfill is one the loop started by itself; it is deleted when it has ended.
    """CREATE TABLE IF NOT EXISTS waves (wave_key TEXT PRIMARY KEY, backfill_id TEXT, number INTEGER NOT NULL,
       cells TEXT NOT NULL, state TEXT NOT NULL, attempt INTEGER NOT NULL DEFAULT 1, problem TEXT)""",
    # What was given to Praxis: written before it is sent, with the last event that was seen.
    """CREATE TABLE IF NOT EXISTS submissions (idempotency_key TEXT PRIMARY KEY, wave TEXT NOT NULL,
       process_id TEXT, cursor INTEGER NOT NULL DEFAULT 0)""",
    """CREATE TABLE IF NOT EXISTS sensor_cursors (sensor_id TEXT PRIMARY KEY, kind TEXT NOT NULL,
       opaque_cursor TEXT NOT NULL, last_tick_at REAL NOT NULL, pending_burst_count INTEGER NOT NULL,
       coalesce_until_at REAL)""",
    # A closed circuit keeps its row: the change somebody accepted does not trip it again.
    """CREATE TABLE IF NOT EXISTS asset_circuits (asset_id TEXT PRIMARY KEY, state TEXT NOT NULL,
       tripped_by TEXT NOT NULL, reason TEXT NOT NULL, diff TEXT NOT NULL, tripped_at TEXT NOT NULL,
       reset_reason TEXT, reset_at TEXT, announced INTEGER NOT NULL DEFAULT 0)""",
    """CREATE TABLE IF NOT EXISTS approvals (backfill_id TEXT PRIMARY KEY, requested_by TEXT NOT NULL,
       requested_at TEXT NOT NULL, decision TEXT, decided_by TEXT, decided_at TEXT, reason TEXT)""",
    """CREATE TABLE IF NOT EXISTS signoff_receipts (backfill_id TEXT PRIMARY KEY, receipt_id TEXT NOT NULL,
       key_id TEXT NOT NULL, digest TEXT NOT NULL, envelope TEXT NOT NULL, recorded_at TEXT NOT NULL)""",
)


class Ledger:
    def __init__(self, root: Path) -> None:
        self.path = Path(root) / DATABASE

    @contextmanager
    def database(self, *, write: bool = False) -> Iterator[sqlite3.Connection]:
        """A connection for one operation. To look at a lakehouse that has no ledger does not make one."""
        if write:
            self.path.parent.mkdir(parents=True, exist_ok=True)
        try:
            db = sqlite3.connect(self.path if write or self.path.exists() else ":memory:", timeout=30,
                                 isolation_level=None)
            db.row_factory = sqlite3.Row
            try:
                self._create(db, write)
                if write:
                    with transaction(db):
                        yield db
                else:
                    yield db
            finally:
                db.close()
        except sqlite3.Error as error:
            raise CatalogError(f"{self.path}: {error}") from error

    def _create(self, db: sqlite3.Connection, write: bool) -> None:
        def ready() -> bool:
            return bool(db.execute("SELECT count(*) FROM sqlite_master WHERE type = 'table'").fetchone()[0] >= len(TABLES))

        if ready():
            return
        if not db.execute("PRAGMA database_list").fetchone()["file"]:  # in memory: there is no ledger to look at
            for statement in TABLES:
                db.execute(statement)
        elif write or os.access(self.path.parent, os.W_OK):
            # SQLite does not wait for others while it turns to WAL, so one at a time makes the tables.
            with open(self.path.with_name(".ledger.lock"), "w") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                if not ready():
                    db.execute("PRAGMA journal_mode = WAL")
                    with transaction(db):
                        for statement in TABLES:
                            db.execute(statement)

    def problems(self) -> list[str]:
        with self.database() as db:
            return [f"{DATABASE}: {row[0]}" for row in db.execute("PRAGMA quick_check") if row[0] != "ok"]

    # What a run found

    def facts(self, asset: str) -> dict[str, sqlite3.Row]:
        with self.database() as db:
            return {row["partition_key"]: row for row in db.execute(
                "SELECT * FROM asset_partitions WHERE asset_id = ?", [asset])}

    def record(self, asset: str, cells: Mapping[str, Mapping[str, Any]], state: str, problem: str | None = None) -> None:
        with self.database(write=True) as db:
            db.executemany(
                "INSERT OR REPLACE INTO asset_partitions VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                [(asset, key, state, cell["code_sha256"], cell["upstream_sha256"], cell.get("sha256"), problem, utc())
                 for key, cell in cells.items()])

    def forget(self, asset: str, partitions: Iterable[str]) -> None:
        """These were published: now the receipt of the snapshot says it."""
        with self.database(write=True) as db:
            db.executemany("DELETE FROM asset_partitions WHERE asset_id = ? AND partition_key = ?",
                           [(asset, key) for key in partitions])

    # When a source was asked

    def times(self) -> dict[str, sqlite3.Row]:
        with self.database() as db:
            return {row["asset_id"]: row for row in db.execute("SELECT * FROM freshness_policies")}

    def attempted(self, asset: str, at: float, code: str, max_lag: float | None) -> None:
        with self.database(write=True) as db:
            db.execute("INSERT INTO freshness_policies VALUES (?1, ?2, ?3, ?4, NULL) ON CONFLICT DO UPDATE SET "
                       "max_lag_seconds = ?2, attempted_at = ?3, attempted_code = ?4", [asset, max_lag, at, code])

    def checked(self, asset: str, at: float) -> None:
        with self.database(write=True) as db:
            db.execute("UPDATE freshness_policies SET checked_at = ? WHERE asset_id = ?", [at, asset])

    def ask_again(self, asset: str) -> None:
        with self.database(write=True) as db:
            db.execute("UPDATE freshness_policies SET attempted_at = 0 WHERE asset_id = ?", [asset])

    # Work under way

    def begin(self, key: str, cells: Mapping[str, Iterable[str]]) -> None:
        with self.database(write=True) as db:
            db.execute("INSERT OR REPLACE INTO waves VALUES (?, NULL, 0, ?, ?, 1, NULL)",
                       [key, json.dumps({a: list(p) for a, p in cells.items()}), RUNNING])

    def unfinished(self, asset: str) -> tuple[str, list[str]] | None:
        """A wave of the loop for ``asset`` that a dead process left: its key and its partitions."""
        with self.database() as db:
            for key, cells in db.execute("SELECT wave_key, cells FROM waves WHERE backfill_id IS NULL "
                                         "AND state = ? ORDER BY wave_key", [QUEUED]):
                if asset in (found := json.loads(cells)):
                    return str(key), list(found[asset])
        return None

    def end(self, key: str, state: str = DONE, problem: str | None = None) -> None:
        with self.database(write=True) as db:
            db.execute("DELETE FROM waves WHERE wave_key = ? AND backfill_id IS NULL", [key])
            db.execute("UPDATE waves SET state = ?, problem = ? WHERE wave_key = ?", [state, problem, key])
            db.execute("DELETE FROM submissions WHERE wave = ? AND NOT EXISTS (SELECT 1 FROM waves WHERE wave_key = wave)",
                       [key])

    def running(self) -> set[tuple[str, str]]:
        """(asset, partition); no partition: the run finds out by itself which ones."""
        with self.database() as db:
            return {(asset, key) for (cells,) in db.execute("SELECT cells FROM waves WHERE state = ?", [RUNNING])
                    for asset, keys in json.loads(cells).items() for key in keys or [""]}

    def recover(self) -> None:
        """After a crash: nothing runs, whatever the ledger says. Only the holder of the lock may say so."""
        with self.database(write=True) as db:
            db.execute("UPDATE waves SET state = ? WHERE state = ?", [QUEUED, RUNNING])

    # Backfills

    def queue(self, key: str, assets: list[str], text: str, waves: list[dict[str, list[str]]],
              held_for: str | None = None) -> None:
        """``held_for``: who asks for it. Then it waits until somebody else has approved it."""
        with self.database(write=True) as db:
            db.execute("INSERT INTO backfill_runs VALUES (?, ?, ?, ?)", [key, json.dumps(assets), text, utc()])
            db.executemany("INSERT INTO waves VALUES (?, ?, ?, ?, ?, 1, NULL)", [
                (f"metron:{key}:{number}", key, number, json.dumps(cells), HELD if held_for else QUEUED)
                for number, cells in enumerate(waves, 1)])
            if held_for:
                db.execute("INSERT INTO approvals (backfill_id, requested_by, requested_at) VALUES (?, ?, ?)",
                           [key, held_for, utc()])

    def approval(self, key: str) -> dict[str, Any] | None:
        """Who asked for a backfill that had to be approved, and what was decided."""
        with self.database() as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name = 'approvals'").fetchone():
                return None  # a ledger from before there were any
            row = db.execute("SELECT * FROM approvals WHERE backfill_id = ?", [key]).fetchone()
            return dict(row) if row else None

    def decide(self, key: str, decision: str, by: str, reason: str,
               signoff: Mapping[str, Any] | None = None) -> None:
        """Release a held backfill, or end it. Whoever asked for it cannot decide, and nobody can decide twice."""
        with self.database(write=True) as db:
            row = db.execute("SELECT * FROM approvals WHERE backfill_id = ?", [key]).fetchone()
            if row is None or row["decision"]:
                raise CatalogError(f"{key} does not wait for an approval")
            if row["requested_by"] == by:
                raise CatalogError(f"{by} asked for {key}, so somebody else has to decide")
            at = utc()
            db.execute("UPDATE approvals SET decision = ?, decided_by = ?, decided_at = ?, reason = ? "
                       "WHERE backfill_id = ?", [decision, by, at, reason, key])
            if signoff is not None:
                db.execute(
                    "CREATE TABLE IF NOT EXISTS signoff_receipts (backfill_id TEXT PRIMARY KEY, "
                    "receipt_id TEXT NOT NULL, key_id TEXT NOT NULL, digest TEXT NOT NULL, "
                    "envelope TEXT NOT NULL, recorded_at TEXT NOT NULL)"
                )
                db.execute(
                    "INSERT OR REPLACE INTO signoff_receipts VALUES (?, ?, ?, ?, ?, ?)",
                    [
                        key,
                        str(signoff["receipt_id"]),
                        str(signoff["key_id"]),
                        str(signoff["digest"]),
                        json.dumps(signoff["envelope"], sort_keys=True),
                        at,
                    ],
                )
            state, problem = (QUEUED, None) if decision == APPROVED else (FAILED, f"rejected by {by}: {reason}")
            db.execute("UPDATE waves SET state = ?, problem = ? WHERE backfill_id = ? AND state = ?",
                       [state, problem, key, HELD])

    def signoff(self, key: str) -> dict[str, Any] | None:
        """The verified ``modulo.signoff-v1`` receipt recorded for ``key``, if any."""
        with self.database() as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name = 'signoff_receipts'").fetchone():
                return None
            row = db.execute("SELECT * FROM signoff_receipts WHERE backfill_id = ?", [key]).fetchone()
            if row is None:
                return None
            return dict(row) | {"envelope": json.loads(row["envelope"])}

    def backfills(self) -> list[str]:
        with self.database() as db:
            return [row[0] for row in db.execute("SELECT backfill_id FROM backfill_runs ORDER BY created_at, 1")]

    def backfill(self, key: str) -> tuple[sqlite3.Row, list[sqlite3.Row]]:
        with self.database() as db:
            run = db.execute("SELECT * FROM backfill_runs WHERE backfill_id = ?", [key]).fetchone()
            if run is None:
                raise CatalogError(f"there is no backfill {key}")
            return run, db.execute("SELECT * FROM waves WHERE backfill_id = ? ORDER BY number", [key]).fetchall()

    def requeue(self, key: str) -> None:
        with self.database(write=True) as db:
            db.execute("UPDATE waves SET state = ?, attempt = attempt + 1, problem = NULL WHERE backfill_id = ? "
                       "AND state = ?", [QUEUED, key, FAILED])

    def next_wave(self) -> sqlite3.Row | None:
        """Take the next wave of a backfill, the oldest first."""
        with self.database(write=True) as db:
            row: sqlite3.Row | None = db.execute(
                "SELECT w.* FROM waves w JOIN backfill_runs r USING (backfill_id) WHERE w.state = ? "
                "ORDER BY r.created_at, backfill_id, w.number LIMIT 1", [QUEUED]).fetchone()
            if row:
                db.execute("UPDATE waves SET state = ? WHERE wave_key = ?", [RUNNING, row["wave_key"]])
            return row

    # Processes of Praxis

    def submission(self, key: str, wave: str) -> sqlite3.Row:
        with self.database(write=True) as db:
            db.execute("INSERT OR IGNORE INTO submissions (idempotency_key, wave) VALUES (?, ?)", [key, wave])
            row: sqlite3.Row = db.execute("SELECT * FROM submissions WHERE idempotency_key = ?", [key]).fetchone()
            return row

    def follow(self, key: str, process_id: str, cursor: int) -> None:
        with self.database(write=True) as db:
            db.execute("UPDATE submissions SET process_id = ?, cursor = ? WHERE idempotency_key = ?",
                       [process_id, cursor, key])

    # Sensors

    def cursors(self) -> dict[str, sqlite3.Row]:
        with self.database() as db:
            return {row["sensor_id"]: row for row in db.execute("SELECT * FROM sensor_cursors")}

    def sensed(self, sensor: str, kind: str, cursor: str, at: float, window: float) -> None:
        """A look at a sensor. A new cursor opens a burst, or counts to the one that is open."""
        with self.database(write=True) as db:
            db.execute("INSERT OR IGNORE INTO sensor_cursors VALUES (?, ?, '', ?, 0, NULL)", [sensor, kind, at])
            db.execute("UPDATE sensor_cursors SET kind = ?1, last_tick_at = ?2, opaque_cursor = ?3, "
                       "pending_burst_count = pending_burst_count + (opaque_cursor <> ?3), coalesce_until_at = "
                       "CASE WHEN opaque_cursor <> ?3 AND pending_burst_count = 0 THEN ?2 + ?4 ELSE coalesce_until_at END "
                       "WHERE sensor_id = ?5", [kind, at, cursor, window, sensor])

    def handled(self, sensor: str, cursor: str) -> None:
        """The run that began at ``cursor`` has ended. What came since then stays pending."""
        with self.database(write=True) as db:
            db.execute("UPDATE sensor_cursors SET pending_burst_count = 0, coalesce_until_at = NULL "
                       "WHERE sensor_id = ? AND opaque_cursor = ?", [sensor, cursor])

    # Circuits

    def circuits(self) -> dict[str, dict[str, Any]]:
        with self.database() as db:
            return {row["asset_id"]: dict(row) | {"diff": json.loads(row["diff"])}
                    for row in db.execute("SELECT * FROM asset_circuits ORDER BY asset_id")}

    def tripped(self) -> dict[str, dict[str, Any]]:
        return {key: row for key, row in self.circuits().items() if row["state"] == OPEN}

    def trip(self, asset: str, by: str, reason: str, diff: list[str]) -> None:
        with self.database(write=True) as db:
            db.execute("INSERT OR REPLACE INTO asset_circuits VALUES (?, ?, ?, ?, ?, ?, NULL, NULL, 0)",
                       [asset, OPEN, by, reason, json.dumps(diff), utc()])

    def close(self, asset: str, reason: str) -> None:
        with self.database(write=True) as db:
            if not db.execute("UPDATE asset_circuits SET state = ?, reset_reason = ?, reset_at = ? WHERE asset_id = ? "
                              "AND state = ?", [CLOSED, reason, utc(), asset, OPEN]).rowcount:
                raise CatalogError(f"the circuit of {asset} is not open")

    def announced(self, asset: str) -> None:
        with self.database(write=True) as db:
            db.execute("UPDATE asset_circuits SET announced = 1 WHERE asset_id = ?", [asset])
