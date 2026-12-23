"""Published snapshots. A snapshot never changes; the database says which one is current, on which branch, since when.

    <root>/catalog.db                                 the source of truth (SQLite, WAL)
    <root>/<asset>/snapshots/<snapshot id>/           data.parquet, receipt.json
    <root>/<asset>/current_manifest.json              the state of ``main``, exported for other programs

A publication is complete on disk before one transaction makes it current, so readers never wait for a writer and
never see half a table. The manifest is written after that transaction. If the process dies in between, the next use
of the catalog writes it again. A lakehouse without a database (made before there was one) is imported from its manifests, and
one that cannot be written to is read from them.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import re
import shutil
import sqlite3
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb

from .contract import breaking_changes

MANIFEST = "current_manifest.json"
CONTRACT = "metron-manifest-v1"
DATABASE = "catalog.db"
QUARANTINE = "_quarantine"
MAIN = "main"
FORMAT = 1
ENTRY = ("snapshot_id", "recorded_at", "rows", "data_sha256", "schema")
#: Files nobody refers to are kept this long: they may belong to a run that is not finished.
GRACE = timedelta(days=1)
WAIT_SECONDS = 30.0

TABLES = (
    # One row for each move of a pointer; the newest of a branch and asset is current. ``base`` is the row of main
    # that a branch started from.
    """CREATE TABLE history (sequence INTEGER PRIMARY KEY AUTOINCREMENT, branch TEXT NOT NULL, asset TEXT NOT NULL,
       snapshot_id TEXT NOT NULL, recorded_at TEXT NOT NULL, rows INTEGER NOT NULL, data_sha256 TEXT,
       schema TEXT NOT NULL, base INTEGER NOT NULL DEFAULT 0, expired_at TEXT)""",
    "CREATE INDEX history_of_asset ON history (asset, branch, sequence)",
    "CREATE TABLE branches (name TEXT PRIMARY KEY, created_at TEXT NOT NULL)",
    # The assets whose manifest file is up to date.
    "CREATE TABLE exported (asset TEXT PRIMARY KEY)",
    """CREATE TABLE pins (asset TEXT NOT NULL, snapshot_id TEXT NOT NULL, reason TEXT NOT NULL,
       PRIMARY KEY (asset, snapshot_id))""",
    """CREATE TABLE schemas (asset TEXT NOT NULL, version INTEGER NOT NULL, revision INTEGER NOT NULL,
       schema TEXT NOT NULL, recorded_at TEXT NOT NULL, PRIMARY KEY (asset, version, revision))""",
    """CREATE TABLE crosswalks (asset TEXT NOT NULL, from_version INTEGER NOT NULL, to_version INTEGER NOT NULL,
       to_schema TEXT NOT NULL, body TEXT NOT NULL, recorded_at TEXT NOT NULL,
       PRIMARY KEY (asset, from_version, to_version))""",
    *(f"""CREATE TRIGGER schemas_no_{what} BEFORE {what} ON schemas
          BEGIN SELECT RAISE(ABORT, 'a registered schema never changes'); END""" for what in ("UPDATE", "DELETE")),
    *(f"""CREATE TRIGGER crosswalks_no_{what} BEFORE {what} ON crosswalks
          WHEN EXISTS (SELECT 1 FROM schemas WHERE asset = OLD.asset AND version = OLD.to_version)
          BEGIN SELECT RAISE(ABORT, 'a crosswalk to a published version never changes'); END"""
      for what in ("UPDATE", "DELETE")),
)


class CatalogError(RuntimeError):
    pass


class Catalog:
    """The lakehouse at ``root``, seen from ``branch``: what the branch did not publish is what main has."""

    def __init__(self, root: Path, branch: str = MAIN) -> None:
        self.root, self.branch = Path(root), branch
        self._settled = False
        self._building: str | None = None

    def on(self, branch: str) -> Catalog:
        """The same lakehouse, seen from a branch: ``build(asset, catalog.on("trial"))``."""
        view = Catalog(self.root, branch)
        with view.database() as db:
            view._need(db, branch)
        return view

    def directory(self, asset: str) -> Path:
        return self.root / asset

    @contextmanager
    def writing(self, asset: str) -> Iterator[None]:
        """One writer for an asset at a time, whatever the branch; readers need no lock.

        On a branch the run is compared with main, because main is what it will replace. So ``manifest(asset)``
        answers for main in here. A run that ends without an error and publishes nothing found what main has:
        then the branch has nothing of its own for this asset any more.
        """
        home = self.directory(asset)
        (home / "snapshots").mkdir(parents=True, exist_ok=True)
        with open(home / ".lock", "w") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise CatalogError(f"{asset} is being built by another process") from None
            if self.branch == MAIN:
                yield
                return
            self._building = asset
            try:
                yield
                if self._building:
                    with self.database(write=True) as db, transaction(db):
                        db.execute("DELETE FROM history WHERE branch = ? AND asset = ?", [self.branch, asset])
            finally:
                self._building = None

    def manifest(self, asset: str) -> dict[str, Any] | None:
        with self.database() as db:
            self._need(db, self.branch)
            return self._manifest(db, asset, MAIN if asset == self._building else self.branch)

    def publish(self, asset: str, receipt: dict[str, Any], branch: str | None = None,
                at: str | None = None) -> dict[str, Any]:
        """Make the snapshot of ``receipt`` current on ``branch`` (default: the branch of this catalog).

        ``at`` is the time from which ``as_of`` finds it (default: the time in the receipt). A run that takes long
        gives the time it ends, so that a question about the minutes before has one answer for ever.
        """
        branch = branch or self.branch
        entry = {key: receipt[key] for key in ENTRY}
        self._sync(asset, entry["snapshot_id"])
        with self.database(write=True) as db, transaction(db):
            if branch == MAIN:
                self._advance(db, asset, entry, at or entry["recorded_at"])
            else:
                self._need(db, branch)
                last = self._manifest(db, asset, branch)
                times = [at or entry["recorded_at"], *([last["history"][-1]["recorded_at"]] if last else [])]
                main = self._head(db, asset, MAIN)
                self._insert(db, branch, asset, entry, max(times), base=main["sequence"] if main else 0)
        if branch == MAIN:
            self._export()
        self._building = None
        with self.database() as db:
            manifest = self._manifest(db, asset, branch)
        assert manifest is not None
        return manifest

    def snapshot(self, asset: str, as_of: str | None = None) -> dict[str, Any]:
        """The snapshot that was current at ``as_of`` (an ISO time, UTC unless it says otherwise), or the current one."""
        manifest = self.manifest(asset)
        if manifest is None:
            raise CatalogError(f"{asset} has no published snapshot")
        when = None if as_of is None else instant(as_of)
        known = [h for h in manifest["history"] if when is None or h["recorded_at"] <= when]
        if not known:
            raise CatalogError(f"{asset} had no published snapshot at {as_of}")
        found: dict[str, Any] = known[-1]
        if "expired_at" in found:
            raise CatalogError(f"{asset}: snapshot {found['snapshot_id']} was deleted by metron expire at "
                               f"{found['expired_at']}")
        return found

    def knows(self, asset: str, snapshot_id: str) -> bool:
        """Whether a snapshot was published, on any branch."""
        with self.database() as db:
            return db.execute("SELECT 1 FROM history WHERE asset = ? AND snapshot_id = ?",
                              [asset, snapshot_id]).fetchone() is not None

    def path(self, asset: str, as_of: str | None = None) -> Path:
        return self._home(asset, self.snapshot(asset, as_of)["snapshot_id"]) / "data.parquet"

    def assets(self) -> list[str]:
        with self.database() as db:
            return [row[0] for row in db.execute("SELECT DISTINCT asset FROM history WHERE branch IN (?, ?) ORDER BY 1",
                                                 [MAIN, self.branch])]

    # Branches

    def create(self, branch: str) -> None:
        if branch == MAIN or not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", branch):
            raise CatalogError("a branch has a name of its own: lower-case letters, digits, - and _")
        with self.database(write=True) as db, transaction(db):
            if db.execute("SELECT 1 FROM branches WHERE name = ?", [branch]).fetchone():
                raise CatalogError(f"there is a branch {branch} already")
            db.execute("INSERT INTO branches VALUES (?, ?)", [branch, utc()])

    def drop(self, branch: str) -> None:
        """Forget a branch. ``metron expire`` deletes its files later."""
        with self.database(write=True) as db, transaction(db):
            self._need(db, branch)
            self._forget(db, branch)

    def branches(self) -> dict[str, dict[str, str]]:
        """What each branch published: ``{branch: {asset: snapshot id}}``."""
        with self.database() as db:
            found: dict[str, dict[str, str]] = {n: {} for (n,) in db.execute("SELECT name FROM branches ORDER BY name")}
            for branch, asset, snapshot in db.execute(
                    "SELECT branch, asset, snapshot_id FROM history WHERE branch <> ? ORDER BY sequence", [MAIN]):
                found.setdefault(branch, {})[asset] = snapshot
            return found

    def promote(self, branch: str, at: str | None = None) -> dict[str, str]:
        """Make everything a branch published current on main, all in one transaction, and end the branch.

        Refused if main has moved, for one of these assets, since the branch was built: nobody compared the two.
        """
        with contextlib.ExitStack() as locks:
            ours = self.branches().get(branch, {})
            for asset in sorted(ours):
                locks.enter_context(Catalog(self.root).writing(asset))
            with self.database(write=True) as db, transaction(db):
                self._need(db, branch)
                rows = {a: self._head(db, a, branch) for (a,) in db.execute(
                    "SELECT DISTINCT asset FROM history WHERE branch = ? ORDER BY asset", [branch]).fetchall()}
                heads = {asset: row for asset, row in rows.items() if row}
                if {a: h["snapshot_id"] for a, h in heads.items()} != ours:
                    raise CatalogError(f"{branch} changed just now; try again")
                if not heads:
                    raise CatalogError(f"{branch} has published nothing that main does not have")
                moved = [a for a, h in heads.items() if h["base"] != (self._head(db, a, MAIN) or {"sequence": 0})["sequence"]]
                if moved:
                    raise CatalogError(f"main has moved since {branch} was built: {', '.join(moved)}. "
                                       "Build them on the branch again, then promote it")
                for asset, head in heads.items():
                    self._advance(db, asset, head, at or utc())
                self._forget(db, branch)
        self._export()
        return ours

    # Keeping and deleting

    def pin(self, asset: str, snapshot_id: str, reason: str) -> None:
        """Never let ``expire`` delete this snapshot."""
        with self.database(write=True) as db, transaction(db):
            if not db.execute("SELECT 1 FROM history WHERE asset = ? AND snapshot_id = ? AND expired_at IS NULL",
                              [asset, snapshot_id]).fetchone():
                raise CatalogError(f"{asset} has no snapshot {snapshot_id}")
            db.execute("INSERT INTO pins VALUES (?, ?, ?) ON CONFLICT DO UPDATE SET reason = excluded.reason",
                       [asset, snapshot_id, reason])

    def unpin(self, asset: str, snapshot_id: str) -> None:
        with self.database(write=True) as db, transaction(db):
            if not db.execute("DELETE FROM pins WHERE asset = ? AND snapshot_id = ?", [asset, snapshot_id]).rowcount:
                raise CatalogError(f"{asset}: {snapshot_id} is not pinned")

    def expire(self, *, keep: int = 10, days: float = 90, apply: bool = False,
               now: datetime | None = None, cited: frozenset[str] = frozenset()) -> tuple[list[tuple[Path, str]], list[str]]:
        """What can be deleted and why, and what was passed over; with ``apply`` it is deleted.

        A snapshot goes when all of this is true: main replaced it more than ``days`` ago, it is not one of the
        ``keep`` newest, no branch uses it, it is not pinned, and no current table was made from it (by its inputs or
        foreign keys). So ``as_of`` works for each moment of the last ``days``, and a current table can be audited
        again. Rejected rows go when their run is older than ``days``, unless a snapshot that stays names them or it
        is the last run that has some. Files that nothing refers to go when they are older than a day. The history
        keeps a record of what was deleted. ``cited``: snapshots that something outside names; they stay too.
        """
        if keep < 1 or days < 0:
            raise CatalogError("keep at least one snapshot, and give a number of days of zero or more")
        now = (now or datetime.now(UTC)).astimezone(UTC).replace(tzinfo=None)
        found, busy = [], []
        for home in sorted(p.parent for p in self.root.glob("*/snapshots")):
            try:
                with Catalog(self.root).writing(home.name):  # so no build has files there that nobody refers to yet
                    found += self._expire(home, keep, days, apply, now, cited)
            except CatalogError as error:
                busy.append(str(error))
        return found, busy

    def _expire(self, home: Path, keep: int, days: float, apply: bool, now: datetime,
                cited: frozenset[str]) -> list[tuple[Path, str]]:
        asset, snapshots = home.name, home / "snapshots"
        with self.database(write=True) as db, transaction(db):
            old = [snapshot for snapshot in self._superseded(db, asset, keep, (now - timedelta(days=days)).isoformat())
                   if snapshot not in cited]
            known = {snapshot: bool(expired) for snapshot, expired in db.execute(
                "SELECT snapshot_id, expired_at FROM history WHERE asset = ?", [asset])}
            if apply and old:
                db.executemany("UPDATE history SET expired_at = ? WHERE asset = ? AND snapshot_id = ?",
                               [(now.isoformat(timespec="seconds"), asset, snapshot) for snapshot in old])
                db.execute("DELETE FROM exported WHERE asset = ?", [asset])
        found = [(snapshots / snapshot, "replaced long ago") for snapshot in old]
        found += self._old_quarantine(asset, [s for s, gone in known.items() if not gone and s not in old],
                                      now - timedelta(days=days))
        stale = now.replace(tzinfo=UTC).timestamp() - GRACE.total_seconds()
        for path in sorted([*snapshots.iterdir(), *home.glob(".staging-*"), *home.glob(f".{MANIFEST}.*")]):
            if known.get(path.name):
                found.append((path, "left over from an earlier expire"))
            elif path.name not in known and path.stat().st_mtime < stale:
                found.append((path, "nothing refers to it"))
        if apply:
            self._export()  # first the record, then the files: a crash leaves files, not a dead pointer
            for path, _ in found:
                if path.is_dir():
                    shutil.rmtree(path)
                else:
                    path.unlink(missing_ok=True)
        return found

    # Setting up and checking

    def init(self) -> None:
        with self.database(write=True):
            pass

    def problems(self) -> list[str]:
        """What is wrong with the catalog itself; the content of the tables is not read."""
        if not (self.root / DATABASE).exists() and not self._manifests():
            return [f"{self.root} has no catalog: run metron init"]
        found = []
        with self.database() as db:
            found += [f"{DATABASE}: {row[0]}" for row in db.execute("PRAGMA quick_check") if row[0] != "ok"]
            for (asset,) in db.execute("SELECT DISTINCT asset FROM history WHERE branch = ? ORDER BY 1", [MAIN]).fetchall():
                path = self.directory(asset) / MANIFEST
                try:
                    same = json.loads(path.read_text(encoding="utf-8")) == self._manifest(db, asset, MAIN)
                except (OSError, ValueError):
                    same = False
                if not same:
                    found.append(f"{asset}: {MANIFEST} does not say what {DATABASE} says")
            for asset, snapshot in db.execute(
                    "SELECT DISTINCT asset, snapshot_id FROM history WHERE expired_at IS NULL ORDER BY 1, 2"):
                if not (self._home(asset, snapshot) / "data.parquet").is_file():
                    found.append(f"{asset}: the file of snapshot {snapshot} is missing")
        return found

    # The database

    @contextmanager
    def database(self, *, write: bool = False) -> Iterator[sqlite3.Connection]:
        """A connection for one operation. An empty or read-only lakehouse is read through a copy in memory."""
        path = self.root / DATABASE
        if write:
            self.root.mkdir(parents=True, exist_ok=True)
        saved = write or (os.access(self.root, os.W_OK) and (path.exists() or bool(self._manifests())))
        try:
            db = sqlite3.connect(path if saved else ":memory:", timeout=WAIT_SECONDS, isolation_level=None)
            try:
                if saved:
                    self._settle(db)
                else:
                    _create(db)
                    self._import(db)
                yield db
            finally:
                db.close()  # rolls back what was not committed
        except sqlite3.Error as error:
            raise CatalogError(f"{path}: {error}") from error

    def _settle(self, db: sqlite3.Connection) -> None:
        """Create or import what is not there yet, and write the manifests a dead process did not get to."""
        if not self._settled:
            if _format(db) == 0:
                with open(self.root / ".catalog.lock", "w") as lock:
                    fcntl.flock(lock, fcntl.LOCK_EX)
                    if _format(db) == 0:
                        db.execute("PRAGMA journal_mode = WAL")
                        with transaction(db):
                            _create(db)
            if _format(db) > FORMAT:
                raise CatalogError(f"{self.root / DATABASE} was made by a newer metron")
            if self._strangers(db):
                with transaction(db):
                    self._import(db)
            self._settled = True
        if self._stale(db):
            db.execute("PRAGMA busy_timeout = 0")
            # A reader does not wait for this: if the database is locked, a writer is at work and does it itself.
            with contextlib.suppress(sqlite3.OperationalError, OSError):
                self._write_manifests(db)
            db.execute(f"PRAGMA busy_timeout = {int(WAIT_SECONDS * 1000)}")

    def _export(self) -> None:
        with self.database(write=True) as db:
            self._write_manifests(db)
        from . import ducklake  # it needs this module
        if ducklake.wanted():
            try:
                ducklake.sync(self)
            except (duckdb.Error, sqlite3.Error, OSError, CatalogError) as error:  # the table is published; the next sync gets it
                print(f"DuckLake is behind: {error}", file=sys.stderr)

    def _write_manifests(self, db: sqlite3.Connection) -> None:
        # Inside a write transaction, so an older state never replaces a newer one.
        with transaction(db):
            for asset in self._stale(db):
                write_json(self.directory(asset) / MANIFEST, self._manifest(db, asset, MAIN))
                db.execute("INSERT INTO exported VALUES (?)", [asset])

    @staticmethod
    def _stale(db: sqlite3.Connection) -> list[str]:
        return [row[0] for row in db.execute("SELECT DISTINCT asset FROM history WHERE branch = ? "
                                             "AND asset NOT IN (SELECT asset FROM exported)", [MAIN])]

    def _manifests(self) -> list[Path]:
        return sorted(self.root.glob(f"*/{MANIFEST}"))

    def _strangers(self, db: sqlite3.Connection) -> list[Path]:
        known = {row[0] for row in db.execute("SELECT DISTINCT asset FROM history WHERE branch = ?", [MAIN])}
        return [path for path in self._manifests() if path.parent.name not in known]

    def _import(self, db: sqlite3.Connection) -> None:
        for path in self._strangers(db):
            asset = path.parent.name
            try:
                manifest = json.loads(path.read_text(encoding="utf-8"))
                if manifest["contract"] != CONTRACT or manifest["current"] != manifest["history"][-1]["snapshot_id"]:
                    raise ValueError(f"not a {CONTRACT}")
                for entry in manifest["history"]:
                    self._insert(db, MAIN, asset, entry, entry["recorded_at"])
                    self._register(db, asset, entry["schema"], entry["recorded_at"])
            except (OSError, ValueError, KeyError, IndexError, TypeError) as error:
                raise CatalogError(f"{path} cannot be imported: {type(error).__name__}: {error}") from error

    @staticmethod
    def _need(db: sqlite3.Connection, branch: str) -> None:
        if branch != MAIN and not db.execute("SELECT 1 FROM branches WHERE name = ?", [branch]).fetchone():
            raise CatalogError(f"there is no branch {branch}")

    @staticmethod
    def _forget(db: sqlite3.Connection, branch: str) -> None:
        if branch == MAIN:
            raise CatalogError("main stays")
        db.execute("DELETE FROM history WHERE branch = ?", [branch])
        db.execute("DELETE FROM branches WHERE name = ?", [branch])

    @staticmethod
    def _head(db: sqlite3.Connection, asset: str, branch: str) -> dict[str, Any] | None:
        row = db.execute("SELECT sequence, base, snapshot_id, recorded_at, rows, data_sha256, schema FROM history "
                         "WHERE asset = ? AND branch = ? ORDER BY sequence DESC LIMIT 1", [asset, branch]).fetchone()
        return {"sequence": row[0], "base": row[1], **_entry(row[2:])} if row else None

    def _manifest(self, db: sqlite3.Connection, asset: str, branch: str) -> dict[str, Any] | None:
        """One query, so one state. A branch has the history of main up to where it left it, then its own."""
        rows = db.execute(
            "SELECT snapshot_id, recorded_at, rows, data_sha256, schema, expired_at FROM history WHERE asset = :asset "
            "AND (branch = :branch OR (branch = :main AND sequence <= coalesce((SELECT base FROM history WHERE "
            "asset = :asset AND branch = :branch ORDER BY sequence LIMIT 1), sequence))) ORDER BY sequence",
            {"asset": asset, "branch": branch, "main": MAIN}).fetchall()
        if not rows:
            return None
        history = [_entry(row) | ({"expired_at": row[5]} if row[5] else {}) for row in rows]
        current = history[-1]["snapshot_id"]
        found = {"contract": CONTRACT, "asset": asset, "current": current,
                 "data": f"snapshots/{current}/data.parquet", "history": history}
        receipt = self._receipt(asset, current)
        if "valid_as_of" in receipt:  # snapshots made before there was one keep the manifest they had
            found |= {"valid_as_of": receipt["valid_as_of"], "published_at": history[-1]["recorded_at"],
                      "pack_commit_sha": receipt.get("pack_commit_sha"), "files": receipt["files"]}
        return found

    @staticmethod
    def _insert(db: sqlite3.Connection, branch: str, asset: str, entry: dict[str, Any], at: str, base: int = 0) -> None:
        db.execute("INSERT INTO history (branch, asset, snapshot_id, recorded_at, rows, data_sha256, schema, base, "
                   "expired_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                   [branch, asset, entry["snapshot_id"], at, entry["rows"], entry["data_sha256"],
                    canonical(entry["schema"]), base, entry.get("expired_at")])

    def _advance(self, db: sqlite3.Connection, asset: str, entry: dict[str, Any], at: str) -> None:
        """Move main. The registry has the last word: no caller can publish a break it does not know about."""
        last = self._head(db, asset, MAIN)
        if last:
            at = max(at, last["recorded_at"])  # the past does not change, even if a clock goes back
            old, new = last["schema"], entry["schema"]
            if new["version"] < old["version"]:
                raise CatalogError(f"{asset}: the version goes back from {old['version']} to {new['version']}")
            if (broken := breaking_changes(old, new)) and not db.execute(
                    "SELECT 1 FROM crosswalks WHERE asset = ? AND from_version = ? AND to_version = ? AND to_schema = ?",
                    [asset, old["version"], new["version"], canonical(new)]).fetchone():
                raise CatalogError(f"{asset}: no crosswalk is registered for: {'; '.join(broken)}")
        self._register(db, asset, entry["schema"], at)
        self._insert(db, MAIN, asset, entry, at)
        db.execute("DELETE FROM exported WHERE asset = ?", [asset])

    @staticmethod
    def _register(db: sqlite3.Connection, asset: str, schema: dict[str, Any], at: str) -> None:
        """Keep the schema: a version has numbered revisions, each compatible with the one before."""
        known = [row[0] for row in db.execute("SELECT schema FROM schemas WHERE asset = ? AND version = ?",
                                              [asset, schema["version"]])]
        if canonical(schema) not in known:
            db.execute("INSERT INTO schemas VALUES (?, ?, ?, ?, ?)",
                       [asset, schema["version"], len(known), canonical(schema), at])

    def _superseded(self, db: sqlite3.Connection, asset: str, keep: int, before: str) -> list[str]:
        rows = db.execute("SELECT snapshot_id, expired_at, lead(recorded_at) OVER (ORDER BY sequence) FROM history "
                          "WHERE asset = ? AND branch = ? ORDER BY sequence", [asset, MAIN]).fetchall()
        spared = {row[0] for row in rows[-keep:]} | {row[0] for row in db.execute(
            "SELECT snapshot_id FROM pins WHERE asset = :asset UNION SELECT snapshot_id FROM history "
            "WHERE asset = :asset AND branch <> :main", {"asset": asset, "main": MAIN})}
        spared |= self._made_from(db, asset)
        spared |= {snapshot for snapshot, _, replaced in rows if replaced is None or replaced >= before}
        return [snapshot for snapshot, expired, _ in rows if not expired and snapshot not in spared]

    def _made_from(self, db: sqlite3.Connection, asset: str) -> set[str]:
        """The snapshots of ``asset`` that the current tables were made from, on every branch."""
        found = set()
        for name, snapshot in db.execute("SELECT asset, snapshot_id FROM history WHERE sequence IN "
                                         "(SELECT max(sequence) FROM history GROUP BY asset, branch)"):
            receipt = self._receipt(name, snapshot)
            pins = [*receipt.get("source", {}).get("inputs", {}).values(), *receipt.get("foreign_keys", [])]
            found |= {pin["snapshot_id"] for pin in pins if pin["asset"] == asset}
        return found

    def _old_quarantine(self, asset: str, kept: list[str], before: datetime) -> list[tuple[Path, str]]:
        runs = sorted((self.root / QUARANTINE / asset).glob("*.*"), key=lambda path: path.name)
        with_rows = [path.stem for path in runs if path.suffix == ".parquet"]
        spared = {*with_rows[-1:], *(path.stem for path in runs[-1:])}
        for snapshot in kept:
            if named := self._receipt(asset, snapshot).get("quarantine"):
                spared.add(Path(named["file"]).stem)
        return [(path, "rejected rows of an old run") for path in runs
                if path.stem not in spared and path.name < f"{before:%Y%m%dT%H%M%S}"]

    def _receipt(self, asset: str, snapshot_id: str) -> dict[str, Any]:
        path = self._home(asset, snapshot_id) / "receipt.json"
        found: dict[str, Any] = json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}
        return found

    def _home(self, asset: str, snapshot_id: str) -> Path:
        return self.directory(asset) / "snapshots" / snapshot_id

    def _sync(self, asset: str, snapshot_id: str) -> None:
        """The files reach the disk before anything says that they are there."""
        home = self._home(asset, snapshot_id)
        if not (home / "data.parquet").is_file():
            raise CatalogError(f"{asset}: snapshot {snapshot_id} has no data.parquet")
        for path in (*home.iterdir(), home, home.parent):
            _fsync(path)


@contextmanager
def transaction(db: sqlite3.Connection) -> Iterator[None]:
    """One writer at a time; the others wait."""
    db.execute("BEGIN IMMEDIATE")
    try:
        yield
    except BaseException:
        db.execute("ROLLBACK")
        raise
    db.execute("COMMIT")


def utc() -> str:
    return datetime.now(UTC).replace(tzinfo=None).isoformat(timespec="seconds")


def instant(text: str) -> str:
    """An ISO time in the form the catalog compares: UTC, to the second."""
    try:
        when = datetime.fromisoformat(text)
    except ValueError as error:
        raise CatalogError(f"{text!r} is not an ISO time, for example 2026-12-20T12:00:00") from error
    return (when.astimezone(UTC) if when.tzinfo else when).replace(tzinfo=None).isoformat(timespec="seconds")


def canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def write_json(path: Path, value: Any) -> None:
    """Replace ``path`` in one step."""
    temporary = path.with_name(f".{path.name}.{os.getpid()}")
    with open(temporary, "w", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2, sort_keys=True)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)
    _fsync(path.parent)


def _create(db: sqlite3.Connection) -> None:
    for statement in TABLES:
        db.execute(statement)
    db.execute(f"PRAGMA user_version = {FORMAT}")


def _format(db: sqlite3.Connection) -> int:
    return int(db.execute("PRAGMA user_version").fetchone()[0])


def _entry(row: tuple[Any, ...]) -> dict[str, Any]:
    return dict(zip(ENTRY, (*row[:4], json.loads(row[4])), strict=True))


def _fsync(path: Path) -> None:
    number = os.open(path, os.O_RDONLY)
    try:
        os.fsync(number)
    finally:
        os.close(number)
