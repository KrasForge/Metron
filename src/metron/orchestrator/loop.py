"""``metron orchestrate``: builds what has to be built and delivers what was published.

One orchestrator per root, guarded by a lock. A source is asked when its last attempt is older than ``[schedule]
every_minutes`` in its ``asset.toml`` (default: the loop's own interval), or earlier if a table below it promises to
be fresher ([freshness] max_lag_minutes). A table that reads others is built when their rows changed, and only the
partitions that read them. A new definition is built at once. Attempts are remembered on disk, so a restart does not
fetch everything again. A refused or failed table does not hold up the others; it is tried again when it is next due.
Backfills are worked on between two rounds, one wave at a time. ``workers`` tables are built at the same time, each
with its own memory limit; a table still waits for those it reads. After the tables come the matchers and monitors of
the packs.
"""

from __future__ import annotations

import fcntl
import json
import math
import signal
import sys
import threading
import time
import uuid
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import contextmanager, suppress
from datetime import UTC, datetime
from graphlib import TopologicalSorter
from pathlib import Path
from typing import TYPE_CHECKING, Any

import duckdb

from .. import cells
from ..catalog import Catalog, CatalogError
from ..compiler.graph import order, parents
from ..contract import Asset, ContractError
from ..delivery import Delivery
from ..integrations import ModuloInbox, NoesisSink
from ..refinery import Refused, build
from . import circuit, planner, sensors, wave
from .backfill import status
from .ledger import DONE, FAILED, QUARANTINED, VERIFIED, Ledger
from .remote import Praxis

if TYPE_CHECKING:
    from ..packs import Pack

ERRORS = (ContractError, CatalogError, duckdb.Error, OSError)


class Busy(CatalogError):
    """Another process has the lock."""


class Orchestrator:
    def __init__(self, catalog: Catalog, find: Callable[[], dict[str, Asset]], delivery: Delivery, *,
                 every_minutes: float = 60, memory: str = "2.5GB", threads: int = 3,
                 clock: Callable[[], float] = time.time, praxis: Praxis | None = None, workers: int = 1,
                 packs: Sequence[Pack] = (), modulo: ModuloInbox | None = None,
                 noesis: NoesisSink | None = None) -> None:
        if workers < 1:
            raise CatalogError("there is at least one worker")
        self.workers, self.packs = workers, packs
        self.unmatched: dict[str, float] = {}  # matchers that failed, and when
        self.catalog, self.find, self.delivery = catalog, find, delivery
        self.every_minutes, self.memory, self.threads, self.clock = every_minutes, memory, threads, clock
        self.modulo = modulo if modulo is not None else ModuloInbox.from_environment()
        self.noesis = noesis if noesis is not None else NoesisSink.from_environment()
        catalog.root.mkdir(parents=True, exist_ok=True)
        self.ledger = Ledger(catalog.root)
        self.praxis = praxis or Praxis.from_environment(catalog, self.ledger)

    def tick(self) -> dict[str, str]:
        """Build what is due, then deliver what is pending. Returns what happened to each asset."""
        happened: dict[str, str] = {}
        assets, wrong = planner.complete(self.find())
        happened |= {key: f"failed: {problem}" for key, problem in wrong.items()}
        demands = planner.demands(assets)

        def one(key: str) -> str | None:
            if key in planner.circuits(assets, self.ledger):
                return None
            failed = None
            try:
                if assets[key].sensor:
                    sensors.look(assets[key], self.ledger, self.clock())
            except Exception as error:  # noqa: BLE001 - as with a delivery, the next look tries again
                failed = f"its sensor failed: {error}"
            return self._asset(assets, key, demands.get(key)) or failed

        for key, what in self._each(assets, one):
            if what:
                happened[key] = what
        for key, what in self._packs(assets).items():
            happened[key] = "; ".join(filter(None, [happened.get(key), what]))
        for key in self.catalog.assets():
            try:
                if done := self.delivery.deliver(key):
                    happened[key] = "; ".join(filter(None, [happened.get(key), f"{done} delivered"]))
            except Exception as error:  # noqa: BLE001 - whatever the network says, the next tick tries again
                happened[key] = "; ".join(filter(None, [happened.get(key), f"not delivered: {error}"]))
        for key, row in self.ledger.tripped().items():
            try:
                has_sink = bool(self.delivery.send or self.modulo or self.noesis)
                if has_sink and not row["announced"]:
                    if self.delivery.send:
                        self.delivery.send(circuit.event(assets, row))
                    if self.modulo or self.noesis:
                        circuit.escalate(assets, row, modulo=self.modulo, noesis=self.noesis)
                    self.ledger.announced(key)
            except Exception as error:  # noqa: BLE001
                happened[key] = "; ".join(filter(None, [happened.get(key), f"circuit not announced: {error}"]))
        return happened

    def _each(self, assets: dict[str, Asset], one: Callable[[str], str | None]) -> Iterator[tuple[str, str | None]]:
        """``one`` for every asset, after it was done for all that the asset reads."""
        if self.workers == 1 or self.praxis:  # Praxis has workers of its own
            for key in order(assets):
                yield key, one(key)
            return
        sorter = TopologicalSorter({key: parents(asset) for key, asset in assets.items()})
        sorter.prepare()
        with ThreadPoolExecutor(self.workers) as pool:
            running: dict[Future[str | None], str] = {}
            while sorter.is_active():
                running |= {pool.submit(one, key): key for key in sorted(sorter.get_ready())}
                for done in wait(running, return_when=FIRST_COMPLETED).done:
                    key = running.pop(done)
                    sorter.done(key)
                    yield key, done.result()

    def _packs(self, assets: dict[str, Asset]) -> dict[str, str]:
        """Match the tables that changed, then look whether all tables are well."""
        from .. import matcher as matching  # these two use the orchestrator themselves
        from .. import monitors as watching

        happened: dict[str, str] = {}
        stopped_packs = circuit.tripped_packs(assets, self.ledger)
        for pack in self.packs:
            if pack.area in stopped_packs:
                continue
            for matcher in pack.matchers:
                name = matcher["id"]
                try:
                    if self.clock() - self.unmatched.get(name, -math.inf) < self.every_minutes * 60 or not matching.due(
                            matcher, pack.directory, self.catalog):
                        continue
                    found = matching.match(matcher, pack.directory, self.catalog, commit=pack.assets[0].commit,
                                           memory=self.memory, threads=self.threads, area=pack.area,
                                           noesis=self.noesis)
                    happened[name] = matching.words(found)
                    self.unmatched.pop(name, None)
                except ERRORS as error:
                    self.unmatched[name] = self.clock()
                    happened[name] = f"failed: {error}"
        monitors = [one for pack in self.packs for one in pack.monitors]
        if monitors or (self.catalog.root / watching.STATE).is_file():
            try:
                now = datetime.fromtimestamp(self.clock(), UTC)
                happened |= watching.watch(monitors, assets, self.catalog, self.ledger, self.delivery.send, now)
            except ERRORS as error:
                happened["monitors"] = f"failed: {error}"
        return happened

    def _asset(self, assets: dict[str, Asset], key: str, demand: float | None) -> str | None:
        """Build one asset if there is a reason to."""
        asset, left = assets[key], self.ledger.unfinished(key)
        if left:  # a process died in the middle; the same name again, so nothing is submitted twice
            return self._build(assets, asset, left[1], demand, left[0])
        if (changes := circuit.of_upstream(asset, self.catalog)) and circuit.trip(
                self.ledger, key, f"{datetime.now(UTC):%Y%m%dT%H%M%S}", changes):
            return f"circuit tripped: {'; '.join(changes)}"
        asked = sensors.pending(asset, self.ledger, self.clock())
        due, partitions = self._due(asset, demand)
        if not due and not asked:
            return None
        what = self._build(assets, asset, partitions or [], demand,
                           asked[0] if asked else f"metron:tick:{key}:{uuid.uuid4().hex}")
        if asked:
            self.ledger.handled(key, asked[1])
        return what

    def _due(self, asset: Asset, demand: float | None) -> tuple[bool, list[str] | None]:
        """Whether to build it now, and which partitions; None: the run finds out by itself."""
        last = self.ledger.times().get(asset.id)
        if asset.inputs:
            every = float(asset.schedule.get("every_minutes", self.every_minutes)) * 60
            waited = last is None or self.clock() - last["attempted_at"] >= every
            # A schedule of its own means: not more often than this. What was refused is tried again as often.
            found = planner.state(asset, self.catalog, self.ledger, datetime.now(UTC).replace(tzinfo=None))
            wanted = (planner.MISSING, planner.STALE, *([QUARANTINED] if waited else []))
            chosen = [k for k, cell in found.items() if cell.state in wanted and cell.ready]
            return bool(chosen) and (waited or not asset.schedule), chosen
        if last is None or last["attempted_code"] != cells.code(asset):
            return True, None
        pause = planner.interval(asset, demand, self.every_minutes)
        if pause is None and (last["checked_at"] or 0) < last["attempted_at"]:
            pause = self.every_minutes * 60  # the run its sensor asked for did not end well
        return not last["attempted_at"] or pause is not None and self.clock() - last["attempted_at"] >= pause, None

    def _build(self, assets: dict[str, Asset], asset: Asset, partitions: list[str], demand: float | None,
               key: str) -> str:
        now = datetime.now(UTC).replace(tzinfo=None)
        self.ledger.attempted(asset.id, self.clock(), cells.code(asset), demand)
        self.ledger.begin(key, {asset.id: partitions})
        try:
            if self.praxis:
                receipt = self._remote(assets, key, key, {asset.id: partitions})[asset.id]
            else:
                receipt = build(asset, self.catalog, partitions=partitions if asset.partitions and partitions else None,
                                memory=self.memory, threads=self.threads)
            settled(self.ledger, asset.id, receipt)
            self.ledger.checked(asset.id, self.clock())
            what = f"{receipt['status']}, {receipt['rows']} rows, {receipt['quarantined']} set aside"
        except (Refused, *ERRORS) as error:
            refused = error.receipt if isinstance(error, Refused) else getattr(error, "receipts", {}).get(asset.id)
            if refused:
                what = str(error) + self._refused(refused)
            else:
                what = f"failed: {error}"
                if asset.inputs:  # nobody has to be asked, so it fails again until something changes, or it is due
                    found = planner.state(asset, self.catalog, self.ledger, now)
                    failed: dict[str, dict[str, Any]] = {k: {"code_sha256": found[k].code_sha256, "upstream_sha256":
                                                             found[k].upstream_sha256} for k in partitions or found}
                    self.ledger.record(asset.id, failed, QUARANTINED, what)
        self.ledger.end(key)  # not after a KeyboardInterrupt: then it is unfinished
        wave.discard(self.catalog, key)
        return what

    def _refused(self, receipt: dict[str, Any]) -> str:
        settled(self.ledger, receipt["asset"], receipt)
        changes = circuit.of_run(receipt)
        if changes and circuit.trip(self.ledger, receipt["asset"], receipt["run_id"], changes):
            return "; circuit tripped"
        return ""

    def _remote(self, assets: dict[str, Asset], key: str, row: str, chosen: wave.Cells) -> dict[str, dict[str, Any]]:
        assert self.praxis
        return self.praxis.run(assets, key, chosen, row=row, memory=self.memory, threads=self.threads,
                               beat=(self.catalog.root / ".alive").touch)

    def backfill(self) -> dict[str, str]:
        """Build the next wave of the oldest backfill. Empty: there is none."""
        row = self.ledger.next_wave()
        if row is None:
            return {}
        chosen, name = json.loads(row["cells"]), f"{row['backfill_id']}/{row['number']}"
        key = f"{row['wave_key']}:{row['attempt']}"
        problem, found = None, dict[str, dict[str, Any]]()
        try:
            assets, wrong = planner.complete(self.find())
            if gone := sorted(set(chosen) - set(assets)):
                raise ContractError(f"{gone[0]}: {wrong.get(gone[0], 'there is no such asset any more')}")
            if stopped := sorted(set(chosen) & set(planner.circuits(assets, self.ledger))):
                raise CatalogError(f"an open circuit stops {', '.join(stopped)}")
            coming = {asset: assets[asset] for asset in chosen}
            for asset in chosen:
                if (changes := circuit.of_upstream(assets[asset], self.catalog, coming)) and circuit.trip(
                        self.ledger, asset, f"{datetime.now(UTC):%Y%m%dT%H%M%S}", changes):
                    raise CatalogError(f"circuit of {asset} tripped: {'; '.join(changes)}")
            found = (self._remote(assets, key, row["wave_key"], chosen) if self.praxis else
                     wave.run(assets, self.catalog, key, chosen, memory=self.memory, threads=self.threads))
            for asset, receipt in found.items():
                settled(self.ledger, asset, receipt)
        except ERRORS as error:
            problem = str(error)
            for receipt in getattr(error, "receipts", {}).values():
                if not receipt["approved"]:
                    problem += self._refused(receipt)
        self.ledger.end(row["wave_key"], FAILED if problem else DONE, problem)
        wave.discard(self.catalog, key)
        rows = sum(receipt["rows"] for receipt in found.values())
        return {name: f"failed: {problem}" if problem else f"done, {len(found)} tables, {rows} rows"}

    def work(self, key: str) -> dict[str, Any]:
        """Work on the backfills that wait. If another orchestrator runs, it does that, and this one is still queued."""
        with suppress(Busy), self.alone():
            while self.backfill():
                (self.catalog.root / ".alive").touch()
        return status(self.ledger, key)

    @contextmanager
    def alone(self) -> Iterator[None]:
        """Only one process works on a lakehouse. Whoever gets the lock also takes over what a dead one left."""
        with open(self.catalog.root / ".orchestrator.lock", "w") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise Busy(f"another orchestrator works on {self.catalog.root}") from None
            self.ledger.recover()
            yield

    def run(self, *, once: bool = False, poll_seconds: float = 15) -> int:
        stop = threading.Event()
        with self.alone():
            if not once:
                # A build that runs is finished; its result is delivered after the restart.
                for number in (signal.SIGTERM, signal.SIGINT):
                    signal.signal(number, lambda *_: stop.set())
            while True:
                happened = self.tick()
                (self.catalog.root / ".alive").touch()
                if not stop.is_set():
                    happened |= (worked := self.backfill())
                for key, what in happened.items():
                    print(f"{datetime.now(UTC):%Y-%m-%dT%H:%M:%SZ} {key}: {what}", flush=True)
                (self.catalog.root / ".alive").touch()
                if once:
                    return 1 if any("failed" in w or "not " in w for w in happened.values()) else 0
                if stop.wait(0 if worked else poll_seconds):
                    return 0


def settled(ledger: Ledger, asset: str, receipt: dict[str, Any]) -> None:
    """Keep what the published snapshot does not say about the partitions of a run."""
    built = {key: receipt["partitions"][key] for key in receipt["built"]}
    if receipt["status"] == "published":
        ledger.forget(asset, built)
    elif receipt["status"] == "unchanged":
        ledger.record(asset, built, VERIFIED)
    else:
        ledger.record(asset, built, QUARANTINED, "; ".join(receipt["problems"]))


def alive(root: Path, seconds: float) -> int:
    """For a health check: did the loop come round recently?"""
    path = root / ".alive"
    age = time.time() - path.stat().st_mtime if path.is_file() else None
    if age is None or age > seconds:
        print("the orchestrator has not come round " + ("yet" if age is None else f"for {age:.0f} s"), file=sys.stderr)
        return 1
    return 0
