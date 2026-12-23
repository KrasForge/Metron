"""The published tables of ``main`` as a DuckLake catalog, so that DuckDB can query them by name and by version.

    ATTACH 'ducklake:sqlite:<root>/ducklake.db' AS lake (READ_ONLY);
    FROM lake.prices AT (TIMESTAMP => now() - INTERVAL 1 DAY)

DuckLake holds no data of its own: it points to the Parquet files of the snapshots. ``catalog.db`` stays the source of
truth, and ``sync`` makes ``ducklake.db`` say the same in one transaction for all tables that changed. A process that
dies on the way leaves the older state, and the next ``sync`` goes on from there. If ``ducklake.db`` is lost, ``sync``
makes a new one, without the older versions.
"""

from __future__ import annotations

import fcntl
import os
import sqlite3
from contextlib import closing
from pathlib import Path

import duckdb

from .catalog import MAIN, Catalog, CatalogError

FILE = "ducklake.db"
WAIT_MILLISECONDS = 10_000


def wanted() -> bool:
    """Whether each publication goes to DuckLake: ``METRON_DUCKLAKE=on``."""
    return os.environ.get("METRON_DUCKLAKE", "").lower() in ("on", "1", "true", "yes")


def attach(root: Path) -> str:
    """The SQL that opens the tables of ``root``, wherever the lakehouse is mounted."""
    home = _quote(f"{root.resolve()}/")
    return (f"ATTACH {_quote(f'ducklake:sqlite:{root.resolve() / FILE}')} AS lake "
            f"(READ_ONLY, DATA_PATH {home}, OVERRIDE_DATA_PATH true)")


def behind(catalog: Catalog) -> list[str]:
    """The tables of which DuckLake does not have the current snapshot. This reads only the two databases."""
    current, _ = _published(catalog)
    known = _known(catalog.root / FILE)
    return sorted(asset for asset in {*current, *known} if current.get(asset) != known.get(asset))


def sync(catalog: Catalog) -> list[str]:
    """Make DuckLake say what ``main`` says, and answer with the tables that changed."""
    root = catalog.root.resolve()
    with open(root / ".ducklake.lock", "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)  # what main says is read inside, so an older state never replaces a newer one
        _settle(root / FILE)
        current, expired = _published(catalog)
        changed = behind(catalog)
        gone = _versions(root / FILE, expired)
        if changed or gone:
            with closing(connect()) as db:
                db.execute(f"ATTACH {_quote(f'ducklake:sqlite:{root / FILE}')} AS lake (DATA_PATH {_quote(f'{root}/')}, "
                           f"OVERRIDE_DATA_PATH true, META_BUSY_TIMEOUT {WAIT_MILLISECONDS})")
                if changed:
                    db.execute("BEGIN")
                    for asset in changed:
                        _replace(db, root, asset, current.get(asset))
                    said = ", ".join(f"{asset} {current.get(asset, 'dropped')}" for asset in changed)
                    db.execute("CALL lake.set_commit_message('metron', ?)", [said])
                    db.execute("COMMIT")
                if gone:
                    db.execute(f"CALL ducklake_expire_snapshots('lake', versions => {gone})")
                db.execute("DETACH lake")
            _settle(root / FILE)
    return changed


def problems(catalog: Catalog) -> list[str]:
    """What is wrong in DuckLake. Nothing is wrong with a lakehouse that has none, or where it is only ``behind``.

    The pointer moves in ``catalog.db`` first, so a crash or a backup between the two finds the older snapshot here.
    Then that one must be a snapshot that main had, with all its rows.
    """
    if not (catalog.root / FILE).exists():
        return []
    found: list[str] = []
    try:
        known = _known(catalog.root / FILE)  # first, so main has at least what is here
        if not known:
            return []
        told = {asset: {entry["snapshot_id"]: entry["rows"] for entry in (catalog.manifest(asset) or {"history": []})["history"]}
                for asset in known}
        with closing(connect()) as db:
            db.execute(attach(catalog.root))
            for asset, snapshot in known.items():
                if snapshot not in told[asset]:
                    found.append(f"{asset}: {FILE} has the snapshot {snapshot or '(no name)'}, which main never had")
                    continue
                try:
                    rows = db.execute(f'SELECT count(*) FROM lake."{asset}"').fetchall()[0][0]
                    db.execute(f'FROM lake."{asset}" LIMIT 1').fetchall()  # the count comes without a look at the file
                except duckdb.Error as error:
                    found.append(f"{asset}: {FILE}: {error}")
                    continue
                if rows != told[asset][snapshot]:
                    found.append(f"{asset}: {FILE} has {rows} rows, the receipt of {snapshot} says {told[asset][snapshot]}")
    except (duckdb.Error, sqlite3.Error) as error:
        found.append(f"{FILE}: {error}")
    return found


def connect() -> duckdb.DuckDBPyConnection:
    """DuckDB with the two extensions. It downloads them once, unless METRON_DUCKDB_EXTENSIONS has them."""
    where = os.environ.get("METRON_DUCKDB_EXTENSIONS")
    db = duckdb.connect(config={"extension_directory": where} if where else {})
    try:
        for extension in ("ducklake", "sqlite"):
            db.execute(f"INSTALL {extension}")
            db.execute(f"LOAD {extension}")
    except BaseException:
        db.close()
        raise
    return db


def _replace(db: duckdb.DuckDBPyConnection, root: Path, asset: str, snapshot: str | None) -> None:
    """A new table of the same name: a DELETE would read all rows. ``AT`` finds the table of its time by the name."""
    db.execute(f'DROP TABLE IF EXISTS lake."{asset}"')
    if snapshot is not None:
        file = _quote(str(root / asset / "snapshots" / snapshot / "data.parquet"))
        db.execute(f'CREATE TABLE lake."{asset}" AS FROM read_parquet({file}) LIMIT 0')
        db.execute(f"CALL ducklake_add_data_files('lake', ?, {file})", [asset])
        # The comment says which snapshot it is, because a file without rows is not registered.
        db.execute(f'COMMENT ON TABLE lake."{asset}" IS {_quote(snapshot)}')


def _settle(file: Path) -> None:
    """What DuckLake has no function for. A process may have died before it, so it comes first and last.

    Paths become relative, so the lakehouse can be moved, copied and mounted elsewhere. And DuckLake forgets the files it
    would delete: ``metron expire`` deletes files, and it may still need one that no version of DuckLake has.
    """
    if not file.exists():
        return
    with closing(_open(file)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        if not _made(db):
            return
        db.execute("UPDATE ducklake_schema SET path = '', path_is_relative = 1 WHERE path <> ''")
        db.execute("UPDATE ducklake_table SET path = table_name || '/', path_is_relative = 1 "
                   "WHERE path <> table_name || '/' OR path_is_relative = 0")
        db.executemany("UPDATE ducklake_data_file SET path = ?, path_is_relative = 1 WHERE data_file_id = ?",
                       [("/".join(Path(path).parts[-3:]), key) for key, path in db.execute(
                           "SELECT data_file_id, path FROM ducklake_data_file WHERE path_is_relative = 0").fetchall()])
        db.execute("DELETE FROM ducklake_files_scheduled_for_deletion")


def _published(catalog: Catalog) -> tuple[dict[str, str], set[str]]:
    """The current snapshot of each table on main, and all snapshots whose files are deleted."""
    with catalog.database() as db:
        rows = db.execute("SELECT asset, snapshot_id, expired_at FROM history WHERE branch = ? ORDER BY sequence",
                          [MAIN]).fetchall()
    return {asset: snapshot for asset, snapshot, _ in rows}, {snapshot for _, snapshot, gone in rows if gone}


def _known(file: Path) -> dict[str, str]:
    """The snapshot of each table that DuckLake has now."""
    if not file.exists():
        return {}
    with closing(_open(file)) as db:
        return dict(db.execute(
            "SELECT t.table_name, coalesce(g.value, '') FROM ducklake_table t LEFT JOIN ducklake_tag g ON "
            "g.object_id = t.table_id AND g.key = 'comment' AND g.end_snapshot IS NULL "
            "WHERE t.end_snapshot IS NULL").fetchall()) if _made(db) else {}


def _versions(file: Path, expired: set[str]) -> list[int]:
    """The versions of DuckLake that need a deleted file."""
    if not file.exists():
        return []
    with closing(_open(file)) as db:
        if not _made(db):
            return []
        spans = [(begin, end) for path, begin, end in db.execute(
            "SELECT path, begin_snapshot, end_snapshot FROM ducklake_data_file WHERE end_snapshot IS NOT NULL")
            if Path(path).parts[-2] in expired]
        return [version for (version,) in db.execute("SELECT snapshot_id FROM ducklake_snapshot ORDER BY 1")
                if any(begin <= version < end for begin, end in spans)]


def _open(file: Path) -> sqlite3.Connection:
    try:
        return sqlite3.connect(f"{file.resolve().as_uri()}?mode={'rw' if os.access(file, os.W_OK) else 'ro'}", uri=True,
                               timeout=WAIT_MILLISECONDS / 1000, isolation_level=None)
    except sqlite3.Error as error:
        raise CatalogError(f"{file}: {error}") from error


def _made(db: sqlite3.Connection) -> bool:
    """A process that died while it made the database can leave one without tables."""
    names = {name for (name,) in db.execute("SELECT name FROM sqlite_master")}
    return {"ducklake_table", "ducklake_data_file", "ducklake_files_scheduled_for_deletion"} <= names


def _quote(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"
