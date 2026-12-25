#!/usr/bin/env python3
"""Atomic DuckDB storage-format migration via EXPORT DATABASE -> IMPORT DATABASE (META-102).

Supports both single-step migration (when the active DuckDB runtime can read the source file)
and two-phase migration across incompatible major storage boundaries (e.g. DuckDB 1.x -> 2.0):

  1. Old runtime: ``python scripts/duckdb_migrate.py export <source.duckdb> <bundle_dir>``
  2. New runtime: ``python scripts/duckdb_migrate.py import <bundle_dir> <target.duckdb>``

Before atomically swapping the newly imported database into place, every table's schema
(columns, types, nullability), views, and exact row counts are verified against the source
inventory. Any discrepancy fails closed without touching the destination database.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import tempfile
import uuid
from collections.abc import Sequence
from contextlib import closing
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

MANIFEST_FILE = "manifest.json"
DATA_SUBDIR = "data"
SUPPORTED_FORMATS = ("parquet", "csv")
SYSTEM_SCHEMAS = ("information_schema", "pg_catalog")


class MigrationError(RuntimeError):
    """Raised when DuckDB export, import, verification, or atomic swap fails."""


@dataclass(frozen=True)
class ColumnSpec:
    name: str
    data_type: str
    is_nullable: bool


@dataclass(frozen=True)
class TableSnapshot:
    schema: str
    name: str
    table_type: str
    columns: tuple[ColumnSpec, ...]
    row_count: int | None

    @property
    def qualified(self) -> str:
        return f"{self.schema}.{self.name}"


@dataclass(frozen=True)
class DatabaseInventory:
    duckdb_version: str
    tables: tuple[TableSnapshot, ...]

    def as_dict(self) -> dict[str, Any]:
        return {
            "duckdb_version": self.duckdb_version,
            "tables": [
                {
                    "schema": table.schema,
                    "name": table.name,
                    "table_type": table.table_type,
                    "columns": [asdict(col) for col in table.columns],
                    "row_count": table.row_count,
                }
                for table in self.tables
            ],
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> DatabaseInventory:
        if not isinstance(data, dict) or not isinstance(data.get("tables"), list):
            raise MigrationError("migration manifest is missing a valid 'tables' list")
        tables: list[TableSnapshot] = []
        for raw in data["tables"]:
            if not isinstance(raw, dict):
                raise MigrationError("migration manifest table entry must be an object")
            cols = tuple(
                ColumnSpec(
                    name=str(col["name"]),
                    data_type=str(col["data_type"]),
                    is_nullable=bool(col["is_nullable"]),
                )
                for col in raw["columns"]
            )
            row_count = raw.get("row_count")
            tables.append(
                TableSnapshot(
                    schema=str(raw["schema"]),
                    name=str(raw["name"]),
                    table_type=str(raw["table_type"]),
                    columns=cols,
                    row_count=int(row_count) if row_count is not None else None,
                )
            )
        return cls(duckdb_version=str(data.get("duckdb_version", "unknown")), tables=tuple(tables))


@dataclass(frozen=True)
class MigrationReport:
    target: str
    source_duckdb_version: str
    target_duckdb_version: str
    tables_verified: int
    views_verified: int
    total_rows_verified: int
    backup: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _sql_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _wal_path(db_path: Path) -> Path:
    return db_path.with_name(f"{db_path.name}.wal")


def _ensure_no_uncheckpointed_wal(db_path: Path) -> None:
    wal = _wal_path(db_path)
    if wal.exists() and wal.stat().st_size > 0:
        raise MigrationError(
            f"{db_path}: uncheckpointed WAL file {wal.name} exists ({wal.stat().st_size} bytes); "
            "run CHECKPOINT and close writers before migrating"
        )


def _fsync_directory(directory: Path) -> None:
    try:
        fd = os.open(directory, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _atomic_copy(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    staged = dst.parent / f".{dst.name}.bak.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    try:
        shutil.copy2(src, staged)
        with open(staged, "rb") as handle:
            os.fsync(handle.fileno())
        os.replace(staged, dst)
        _fsync_directory(dst.parent)
    except BaseException:
        staged.unlink(missing_ok=True)
        raise


def _remove_db_artifacts(db_path: Path) -> None:
    db_path.unlink(missing_ok=True)
    _wal_path(db_path).unlink(missing_ok=True)


def inspect_database(db_path: Path) -> DatabaseInventory:
    """Capture schemas, tables, views, column definitions, and exact row counts from a DuckDB file."""
    if not db_path.is_file():
        raise MigrationError(f"database file does not exist: {db_path}")
    _ensure_no_uncheckpointed_wal(db_path)
    try:
        with closing(duckdb.connect(str(db_path), read_only=True)) as con:
            return _inspect_connection(con)
    except duckdb.Error as error:
        raise MigrationError(f"failed to inspect {db_path}: {error}") from error


def _inspect_connection(con: duckdb.DuckDBPyConnection) -> DatabaseInventory:
    table_rows = con.execute(
        """
        SELECT table_schema, table_name, table_type
        FROM information_schema.tables
        WHERE table_schema NOT IN ('information_schema', 'pg_catalog')
        ORDER BY table_schema, table_name
        """
    ).fetchall()
    col_rows = con.execute(
        """
        SELECT table_schema, table_name, column_name, data_type, is_nullable
        FROM information_schema.columns
        WHERE table_schema NOT IN ('information_schema', 'pg_catalog')
        ORDER BY table_schema, table_name, ordinal_position
        """
    ).fetchall()
    columns_by_table: dict[tuple[str, str], list[ColumnSpec]] = {}
    for schema, name, col_name, data_type, is_nullable in col_rows:
        columns_by_table.setdefault((str(schema), str(name)), []).append(
            ColumnSpec(
                name=str(col_name),
                data_type=str(data_type).upper(),
                is_nullable=str(is_nullable).upper() == "YES",
            )
        )
    snapshots: list[TableSnapshot] = []
    for schema, name, table_type in table_rows:
        key = (str(schema), str(name))
        kind = str(table_type).upper()
        row_count: int | None = None
        if kind == "BASE TABLE":
            count_row = con.execute(
                f"SELECT COUNT(*) FROM {_sql_ident(key[0])}.{_sql_ident(key[1])}"
            ).fetchone()
            row_count = int(count_row[0]) if count_row is not None else 0
        snapshots.append(
            TableSnapshot(
                schema=key[0],
                name=key[1],
                table_type=kind,
                columns=tuple(columns_by_table.get(key, ())),
                row_count=row_count,
            )
        )
    return DatabaseInventory(duckdb_version=str(duckdb.__version__), tables=tuple(snapshots))


def compare_inventories(expected: DatabaseInventory, actual: DatabaseInventory) -> list[str]:
    """Return all schema, column, view, and row-count mismatches between two inventories."""
    problems: list[str] = []
    exp_map = {(t.schema, t.name): t for t in expected.tables}
    act_map = {(t.schema, t.name): t for t in actual.tables}

    for missing in sorted(exp_map.keys() - act_map.keys()):
        problems.append(f"missing {exp_map[missing].table_type.lower()} {missing[0]}.{missing[1]}")
    for extra in sorted(act_map.keys() - exp_map.keys()):
        problems.append(f"unexpected {act_map[extra].table_type.lower()} {extra[0]}.{extra[1]}")

    for key in sorted(exp_map.keys() & act_map.keys()):
        exp_t, act_t = exp_map[key], act_map[key]
        label = exp_t.qualified
        if exp_t.table_type != act_t.table_type:
            problems.append(f"{label}: table_type mismatch ({exp_t.table_type} != {act_t.table_type})")
        if exp_t.columns != act_t.columns:
            problems.append(
                f"{label}: schema mismatch (expected {exp_t.columns!r}, got {act_t.columns!r})"
            )
        if exp_t.row_count != act_t.row_count:
            problems.append(f"{label}: row count mismatch (expected {exp_t.row_count}, got {act_t.row_count})")
    return problems


def export_database(source: Path, bundle_dir: Path, *, fmt: str = "parquet") -> DatabaseInventory:
    """Export ``source`` using ``EXPORT DATABASE`` and record a verification manifest."""
    normalized_fmt = fmt.lower()
    if normalized_fmt not in SUPPORTED_FORMATS:
        raise MigrationError(f"unsupported export format {fmt!r}; expected one of {SUPPORTED_FORMATS}")
    if not source.is_file():
        raise MigrationError(f"source database does not exist: {source}")
    _ensure_no_uncheckpointed_wal(source)

    if bundle_dir.exists() and any(bundle_dir.iterdir()):
        raise MigrationError(f"export bundle directory must not already contain files: {bundle_dir}")
    bundle_dir.mkdir(parents=True, exist_ok=True)
    data_dir = bundle_dir / DATA_SUBDIR

    try:
        with closing(duckdb.connect(str(source), read_only=True)) as con:
            inventory = _inspect_connection(con)
            con.execute(
                f"EXPORT DATABASE {_sql_literal(str(data_dir))} (FORMAT {normalized_fmt.upper()})"
            )
    except duckdb.Error as error:
        shutil.rmtree(data_dir, ignore_errors=True)
        raise MigrationError(f"EXPORT DATABASE failed for {source}: {error}") from error

    manifest = {
        "format": "metron.duckdb-migration-v1",
        "exported_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "export_format": normalized_fmt,
        "source": str(source.resolve()),
        **inventory.as_dict(),
    }
    manifest_tmp = bundle_dir / f".{MANIFEST_FILE}.{os.getpid()}.tmp"
    manifest_tmp.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(manifest_tmp, bundle_dir / MANIFEST_FILE)
    _fsync_directory(bundle_dir)
    return inventory


def import_database(
    bundle_dir: Path,
    target: Path,
    *,
    backup: Path | None = None,
) -> MigrationReport:
    """Import an exported bundle into a staged DuckDB file, verify parity, and swap atomically."""
    manifest_path = bundle_dir / MANIFEST_FILE
    data_dir = bundle_dir / DATA_SUBDIR
    if not manifest_path.is_file() or not data_dir.is_dir():
        raise MigrationError(f"invalid migration bundle {bundle_dir}: missing {MANIFEST_FILE} or {DATA_SUBDIR}/")
    try:
        manifest_data = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise MigrationError(f"cannot read {manifest_path}: {error}") from error
    expected = DatabaseInventory.from_dict(manifest_data)

    target = target.resolve()
    if target.exists():
        _ensure_no_uncheckpointed_wal(target)
    target.parent.mkdir(parents=True, exist_ok=True)

    candidate = target.parent / f".{target.name}.migrating.{os.getpid()}.{uuid.uuid4().hex[:8]}.duckdb"
    try:
        try:
            with closing(duckdb.connect(str(candidate))) as con:
                con.execute(f"IMPORT DATABASE {_sql_literal(str(data_dir))}")
                con.execute("CHECKPOINT")
        except duckdb.Error as error:
            raise MigrationError(f"IMPORT DATABASE failed from {bundle_dir}: {error}") from error

        actual = inspect_database(candidate)
        if mismatches := compare_inventories(expected, actual):
            raise MigrationError(
                "verification failed before atomic swap: " + "; ".join(mismatches)
            )

        backup_str: str | None = None
        if backup is not None:
            if not target.is_file():
                raise MigrationError(f"cannot create backup {backup}: target {target} does not exist yet")
            backup_resolved = backup.resolve()
            _atomic_copy(target, backup_resolved)
            backup_str = str(backup_resolved)

        with open(candidate, "rb") as handle:
            os.fsync(handle.fileno())
        os.replace(candidate, target)
        _fsync_directory(target.parent)
    except BaseException:
        _remove_db_artifacts(candidate)
        raise

    base_tables = [t for t in actual.tables if t.table_type == "BASE TABLE"]
    views = [t for t in actual.tables if t.table_type == "VIEW"]
    return MigrationReport(
        target=str(target),
        source_duckdb_version=expected.duckdb_version,
        target_duckdb_version=actual.duckdb_version,
        tables_verified=len(base_tables),
        views_verified=len(views),
        total_rows_verified=sum(t.row_count or 0 for t in base_tables),
        backup=backup_str,
    )


def migrate_database(
    source: Path,
    target: Path | None = None,
    *,
    fmt: str = "parquet",
    backup: Path | None = None,
    workdir: Path | None = None,
) -> MigrationReport:
    """Atomically migrate ``source`` via EXPORT DATABASE -> IMPORT DATABASE with full parity checks."""
    source_resolved = source.resolve()
    dest = target.resolve() if target is not None else source_resolved
    if not source_resolved.is_file():
        raise MigrationError(f"source database does not exist: {source_resolved}")

    stage_parent = workdir.resolve() if workdir is not None else dest.parent
    stage_parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".duckdb-migrate-", dir=stage_parent) as tmp_dir:
        bundle_dir = Path(tmp_dir) / "bundle"
        export_database(source_resolved, bundle_dir, fmt=fmt)
        return import_database(bundle_dir, dest, backup=backup)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Atomic DuckDB EXPORT DATABASE -> IMPORT DATABASE migration tool (META-102)."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_migrate = sub.add_parser("migrate", help="export, import, verify, and atomically swap a DuckDB file")
    p_migrate.add_argument("source", type=Path, help="source .duckdb file")
    p_migrate.add_argument("--target", type=Path, default=None, help="destination .duckdb (default: in-place)")
    p_migrate.add_argument("--backup", type=Path, default=None, help="optional backup path before swap")
    p_migrate.add_argument("--format", choices=SUPPORTED_FORMATS, default="parquet", help="export format")
    p_migrate.add_argument("--workdir", type=Path, default=None, help="staging directory for EXPORT DATABASE")

    p_export = sub.add_parser("export", help="phase 1: export source DB and write verification manifest")
    p_export.add_argument("source", type=Path, help="source .duckdb file")
    p_export.add_argument("bundle_dir", type=Path, help="output directory for exported data + manifest.json")
    p_export.add_argument("--format", choices=SUPPORTED_FORMATS, default="parquet", help="export format")

    p_import = sub.add_parser("import", help="phase 2: import bundle, verify parity, and swap atomically")
    p_import.add_argument("bundle_dir", type=Path, help="bundle directory produced by 'export'")
    p_import.add_argument("target", type=Path, help="destination .duckdb file")
    p_import.add_argument("--backup", type=Path, default=None, help="optional backup path before swap")

    p_verify = sub.add_parser("verify", help="compare schemas, views, and exact row counts of two DuckDB files")
    p_verify.add_argument("source", type=Path, help="baseline .duckdb file")
    p_verify.add_argument("target", type=Path, help="migrated .duckdb file")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        if args.command == "migrate":
            report = migrate_database(
                args.source,
                args.target,
                fmt=args.format,
                backup=args.backup,
                workdir=args.workdir,
            )
            print(json.dumps(report.as_dict(), indent=2, sort_keys=True))
            return 0
        if args.command == "export":
            inventory = export_database(args.source, args.bundle_dir, fmt=args.format)
            print(json.dumps(inventory.as_dict(), indent=2, sort_keys=True))
            return 0
        if args.command == "import":
            report = import_database(args.bundle_dir, args.target, backup=args.backup)
            print(json.dumps(report.as_dict(), indent=2, sort_keys=True))
            return 0
        if args.command == "verify":
            expected = inspect_database(args.source)
            actual = inspect_database(args.target)
            mismatches = compare_inventories(expected, actual)
            if mismatches:
                raise MigrationError("; ".join(mismatches))
            print(
                json.dumps(
                    {
                        "status": "ok",
                        "source_duckdb_version": expected.duckdb_version,
                        "target_duckdb_version": actual.duckdb_version,
                        "tables": len([t for t in actual.tables if t.table_type == "BASE TABLE"]),
                        "views": len([t for t in actual.tables if t.table_type == "VIEW"]),
                    },
                    indent=2,
                    sort_keys=True,
                )
            )
            return 0
    except MigrationError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
