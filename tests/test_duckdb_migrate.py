"""Tests for META-102: coordinated DuckDB 1.x pin and atomic EXPORT/IMPORT migration script."""

from __future__ import annotations

import importlib.util
import json
import sys
import tomllib
from contextlib import closing
from pathlib import Path
from typing import Any

import duckdb
import pytest

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "scripts/duckdb_migrate.py"


def _load_script() -> Any:
    spec = importlib.util.spec_from_file_location("duckdb_migrate", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _create_sample_db(path: Path) -> None:
    with closing(duckdb.connect(str(path))) as con:
        con.execute("CREATE SCHEMA analytics")
        con.execute(
            """
            CREATE TABLE items (
                id INTEGER PRIMARY KEY,
                name VARCHAR NOT NULL,
                price DOUBLE,
                active BOOLEAN,
                created_on DATE
            )
            """
        )
        con.execute(
            """
            INSERT INTO items VALUES
                (1, 'alpha', 10.5, true, DATE '2026-01-01'),
                (2, 'beta', 20.25, false, DATE '2026-02-02'),
                (3, 'gamma', NULL, true, DATE '2026-03-03')
            """
        )
        con.execute("CREATE TABLE empty_table (k VARCHAR, v BIGINT)")
        con.execute("CREATE TABLE analytics.metrics (metric VARCHAR, total BIGINT)")
        con.execute("INSERT INTO analytics.metrics VALUES ('rows', 3), ('batches', 1)")
        con.execute("CREATE VIEW active_items AS SELECT id, name FROM items WHERE active")
        con.execute("CHECKPOINT")


def test_pyproject_locks_duckdb_1x_storage_format():
    pyproject = tomllib.loads((REPO / "pyproject.toml").read_text(encoding="utf-8"))
    deps = pyproject["project"]["dependencies"]
    server_deps = pyproject["project"]["optional-dependencies"]["server"]
    assert "duckdb>=1.4,<2.0" in deps
    assert "duckdb>=1.4,<2.0" in server_deps


def test_migrate_database_in_place_with_backup_and_target(tmp_path):
    mod = _load_script()
    src = tmp_path / "lake.duckdb"
    _create_sample_db(src)

    # 1. Migrate to a distinct target path.
    dst = tmp_path / "migrated.duckdb"
    report = mod.migrate_database(src, dst)
    assert report.tables_verified == 3
    assert report.views_verified == 1
    assert report.total_rows_verified == 5
    assert report.backup is None
    assert mod.compare_inventories(mod.inspect_database(src), mod.inspect_database(dst)) == []

    with closing(duckdb.connect(str(dst), read_only=True)) as con:
        assert con.execute("SELECT id, name FROM items ORDER BY id").fetchall() == [
            (1, "alpha"),
            (2, "beta"),
            (3, "gamma"),
        ]
        assert con.execute("SELECT id, name FROM active_items ORDER BY id").fetchall() == [
            (1, "alpha"),
            (3, "gamma"),
        ]
        assert con.execute("SELECT metric, total FROM analytics.metrics ORDER BY metric").fetchall() == [
            ("batches", 1),
            ("rows", 3),
        ]

    # 2. Migrate in-place with atomic backup.
    backup = tmp_path / "lake.duckdb.bak"
    in_place = mod.migrate_database(src, backup=backup)
    assert in_place.target == str(src.resolve())
    assert in_place.backup == str(backup.resolve())
    assert backup.is_file()
    assert mod.compare_inventories(mod.inspect_database(backup), mod.inspect_database(src)) == []
    # No leftover temporary migration files remain.
    leftovers = [p.name for p in tmp_path.iterdir() if ".migrating." in p.name or ".duckdb-migrate-" in p.name]
    assert leftovers == []


def test_two_phase_export_import_and_cli_verify(tmp_path, capsys):
    mod = _load_script()
    src = tmp_path / "source.duckdb"
    dst = tmp_path / "target.duckdb"
    bundle = tmp_path / "bundle"
    _create_sample_db(src)

    assert mod.main(["export", str(src), str(bundle)]) == 0
    exported_out = json.loads(capsys.readouterr().out)
    assert len(exported_out["tables"]) == 4  # 3 base tables + 1 view
    assert (bundle / "manifest.json").is_file()

    assert mod.main(["import", str(bundle), str(dst)]) == 0
    imported_out = json.loads(capsys.readouterr().out)
    assert imported_out["tables_verified"] == 3
    assert imported_out["total_rows_verified"] == 5

    assert mod.main(["verify", str(src), str(dst)]) == 0
    verified_out = json.loads(capsys.readouterr().out)
    assert verified_out["status"] == "ok"


def test_import_fails_closed_on_row_count_or_schema_drift_without_touching_target(tmp_path):
    mod = _load_script()
    src = tmp_path / "source.duckdb"
    target = tmp_path / "live.duckdb"
    _create_sample_db(src)
    _create_sample_db(target)
    original_bytes = target.read_bytes()

    # Sabotage 1: row count mismatch in exported manifest (simulates dropped row during export/import).
    bundle_rows = tmp_path / "bundle_rows"
    mod.export_database(src, bundle_rows)
    manifest_path = bundle_rows / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    for table in manifest["tables"]:
        if table["name"] == "items":
            table["row_count"] = 999
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    with pytest.raises(mod.MigrationError, match="row count mismatch"):
        mod.import_database(bundle_rows, target)
    assert target.read_bytes() == original_bytes
    assert [p for p in tmp_path.iterdir() if ".migrating." in p.name] == []

    # Sabotage 2: schema/column type drift in exported schema.sql.
    bundle_schema = tmp_path / "bundle_schema"
    mod.export_database(src, bundle_schema)
    schema_sql = bundle_schema / "data/schema.sql"
    schema_text = schema_sql.read_text(encoding="utf-8")
    assert "BIGINT" in schema_text
    schema_sql.write_text(schema_text.replace("BIGINT", "VARCHAR", 1), encoding="utf-8")

    with pytest.raises(mod.MigrationError, match="schema mismatch"):
        mod.import_database(bundle_schema, target)
    assert target.read_bytes() == original_bytes
    assert [p for p in tmp_path.iterdir() if ".migrating." in p.name] == []


def test_refuses_uncheckpointed_wal(tmp_path):
    mod = _load_script()
    src = tmp_path / "dirty.duckdb"
    _create_sample_db(src)
    wal = tmp_path / "dirty.duckdb.wal"
    wal.write_bytes(b"pending wal bytes")

    with pytest.raises(mod.MigrationError, match="uncheckpointed WAL"):
        mod.migrate_database(src, tmp_path / "out.duckdb")
