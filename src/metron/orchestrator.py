"""``metron orchestrate``: builds each asset when it is due and delivers what was published.

One orchestrator per root, guarded by a lock. An asset is due when its last attempt is older than ``[schedule]
every_minutes`` in its ``asset.toml`` (default: the loop's own interval). Attempts are remembered on disk, so a
restart does not fetch everything again. A refused or failed table does not hold up the others; it is tried again
when it is next due.
"""

from __future__ import annotations

import fcntl
import json
import signal
import sys
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from .catalog import Catalog, CatalogError, write_json
from .contract import Asset, ContractError
from .delivery import Delivery
from .refinery import Refused, build

STATE = "orchestrator.json"


class Orchestrator:
    def __init__(self, catalog: Catalog, find: Callable[[], dict[str, Asset]], delivery: Delivery, *,
                 every_minutes: float = 60, memory: str = "2GB", threads: int = 3,
                 clock: Callable[[], float] = time.time) -> None:
        self.catalog, self.find, self.delivery = catalog, find, delivery
        self.every_minutes, self.memory, self.threads, self.clock = every_minutes, memory, threads, clock
        catalog.root.mkdir(parents=True, exist_ok=True)
        self.path = catalog.root / STATE

    def attempts(self) -> dict[str, float]:
        return json.loads(self.path.read_text()) if self.path.is_file() else {}

    def tick(self) -> dict[str, str]:
        """Build what is due, then deliver what is pending. Returns what happened to each asset."""
        happened: dict[str, str] = {}
        attempts, assets = self.attempts(), self.find()
        for key, asset in sorted(assets.items()):
            every = float(asset.schedule.get("every_minutes", self.every_minutes)) * 60
            if self.clock() - attempts.get(key, 0) < every:
                continue
            attempts[key] = self.clock()
            write_json(self.path, attempts)
            try:
                receipt = build(asset, self.catalog, memory=self.memory, threads=self.threads)
                happened[key] = f"{receipt['status']}, {receipt['rows']} rows, {receipt['quarantined']} set aside"
            except (Refused, ContractError, CatalogError, duckdb.Error, OSError) as error:
                happened[key] = str(error) if isinstance(error, Refused) else f"failed: {error}"
        for key in self.catalog.assets():
            try:
                if done := self.delivery.deliver(key):
                    happened[key] = "; ".join(filter(None, [happened.get(key), f"{done} delivered"]))
            except Exception as error:  # noqa: BLE001 - whatever the network says, the next tick tries again
                happened[key] = "; ".join(filter(None, [happened.get(key), f"not delivered: {error}"]))
        return happened

    def run(self, *, once: bool = False, poll_seconds: float = 15) -> int:
        stop = threading.Event()
        with open(self.catalog.root / ".orchestrator.lock", "w") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise CatalogError(f"another orchestrator works on {self.catalog.root}") from None
            if not once:
                # A build that runs is finished; its result is delivered after the restart.
                for number in (signal.SIGTERM, signal.SIGINT):
                    signal.signal(number, lambda *_: stop.set())
            while True:
                happened = self.tick()
                for key, what in happened.items():
                    print(f"{datetime.now(UTC):%Y-%m-%dT%H:%M:%SZ} {key}: {what}", flush=True)
                (self.catalog.root / ".alive").touch()
                if once:
                    return 1 if any("failed" in w or "not " in w for w in happened.values()) else 0
                if stop.wait(poll_seconds):
                    return 0


def alive(root: Path, seconds: float) -> int:
    """For a health check: did the loop come round recently?"""
    path = root / ".alive"
    age = time.time() - path.stat().st_mtime if path.is_file() else None
    if age is None or age > seconds:
        print("the orchestrator has not come round " + ("yet" if age is None else f"for {age:.0f} s"), file=sys.stderr)
        return 1
    return 0
