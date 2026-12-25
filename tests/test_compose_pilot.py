"""End-to-end Docker Compose pilot configuration & zero-copy Gold Parquet read tests (METRON-004A)."""

from __future__ import annotations

import hashlib
import json
import os
import re
from pathlib import Path

import duckdb

from metron.cli import main

REPOSITORY = Path(__file__).resolve().parents[1]
COMPOSE_DIR = REPOSITORY / "deploy/compose"
DEMO_PACK = REPOSITORY / "tests/fixtures/demo_pack"


def _parse_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        key, _, value = stripped.partition("=")
        values[key.strip()] = value.strip()
    return values


def _bytes_of(spec: str) -> int:
    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)\s*([kmgt]i?b?)", spec.strip(), re.IGNORECASE)
    assert match, f"unrecognized memory limit: {spec!r}"
    amount = float(match.group(1))
    unit = match.group(2).lower()
    factor = {
        "k": 1024,
        "kb": 1024,
        "ki": 1024,
        "m": 1024**2,
        "mb": 1024**2,
        "mi": 1024**2,
        "g": 1024**3,
        "gb": 1024**3,
        "gi": 1024**3,
    }[unit]
    return int(amount * factor)


def _service_block(compose_text: str, service: str) -> str:
    lines = compose_text.splitlines()
    start = next(i for i, line in enumerate(lines) if line == f"  {service}:")
    end = len(lines)
    for i in range(start + 1, len(lines)):
        if re.match(r"^  [a-zA-Z0-9_-]+:$", lines[i]) or re.match(r"^[a-zA-Z0-9_-]+:", lines[i]):
            end = i
            break
    return "\n".join(lines[start:end])


def test_compose_wires_noesis_mcp_with_readonly_mounts_within_compact_budget() -> None:
    text = (COMPOSE_DIR / "compose.yaml").read_text(encoding="utf-8")
    worker = _service_block(text, "metron-worker")
    noesis = _service_block(text, "noesis-mcp")

    # metron-worker mounts /srv/packs:ro and /srv/data/metron read-write
    assert ":/srv/packs:ro" in worker
    assert ":/srv/data/metron\n" in worker or worker.endswith(":/srv/data/metron")

    # noesis-mcp mounts both /srv/packs:ro and /srv/data/metron:ro strictly read-only
    assert ":/srv/packs:ro" in noesis
    assert ":/srv/data/metron:ro" in noesis
    assert "read_only: true" in noesis
    assert "cap_drop: [ALL]" in noesis
    assert "no-new-privileges:true" in noesis
    assert "METRON_ROOT: /srv/data/metron" in worker
    assert "NOESIS_METRON_ROOT: /srv/data/metron" in noesis

    # Verify compact profile fits well within the 15 GB / 8-core host envelope
    compact = _parse_env(COMPOSE_DIR / ".env.compact")
    metron_mem = _bytes_of(compact["METRON_MEM_LIMIT"])
    noesis_mem = _bytes_of(compact["NOESIS_MEM_LIMIT"])
    metron_duckdb = _bytes_of(compact["METRON_DUCKDB_MEM"])
    noesis_duckdb = _bytes_of(compact["NOESIS_DUCKDB_MEM"])

    assert metron_mem + noesis_mem <= 15 * 1024**3
    assert metron_mem + noesis_mem <= 8 * 1024**3  # leaves headroom for OS & other host services
    assert metron_duckdb < metron_mem
    assert noesis_duckdb < noesis_mem
    assert int(compact["METRON_CPUS"]) + int(compact["NOESIS_CPUS"]) <= 8
    assert compact["METRON_DUCKDB_MEM"] == "2.5GB"
    assert compact["METRON_MAX_WORKERS"] == "1"

    # Expanded profile also defines both services' limits cleanly
    expanded = _parse_env(COMPOSE_DIR / ".env.expanded")
    assert _bytes_of(expanded["METRON_MEM_LIMIT"]) >= metron_mem
    assert _bytes_of(expanded["NOESIS_MEM_LIMIT"]) >= noesis_mem


def test_pilot_zero_copy_gold_parquet_read_from_demo_pack(tmp_path: Path) -> None:
    """Materialize demo_pack via metron-worker and verify zero-copy read-only Gold Parquet reads."""
    root = tmp_path / "metron"
    assert main(["--packs", str(DEMO_PACK), "--assets", str(tmp_path / "empty_assets"),
                 "--root", str(root), "build"]) == 0
    assert main(["--packs", str(DEMO_PACK), "--assets", str(tmp_path / "empty_assets"),
                 "--root", str(root), "doctor"]) == 0

    before = sorted(
        (str(p.relative_to(root)), p.stat().st_size, p.stat().st_mtime_ns)
        for p in root.rglob("*")
        if p.is_file()
    )

    # Simulate noesis-mcp zero-copy read over read-only /srv/data/metron:ro
    for asset in ("demo_firms", "demo_rates"):
        manifest_path = root / asset / "current_manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        assert manifest["contract"] == "metron-manifest-v1"
        assert manifest["asset"] == asset
        snap = manifest["current"]
        parquet = root / asset / "snapshots" / snap / "data.parquet"
        receipt = json.loads((parquet.with_name("receipt.json")).read_text(encoding="utf-8"))
        digest = hashlib.sha256(parquet.read_bytes()).hexdigest()
        assert digest == receipt["files"]["data.parquet"]
        assert digest == manifest["files"]["data.parquet"]

        # Read through a locked-down ephemeral DuckDB connection (same isolation as Noesis Federation)
        db = duckdb.connect(config={"memory_limit": "512MB", "threads": "2"})
        try:
            quoted = "'" + str(parquet).replace("'", "''") + "'"
            db.execute("SET TimeZone = 'UTC'")
            db.execute(f"SET allowed_paths = [{quoted}]")
            db.execute("SET enable_external_access = false")
            db.execute("SET lock_configuration = true")
            row = db.execute(f"SELECT count(*) FROM read_parquet({quoted})").fetchone()
            assert row is not None and row[0] == manifest["history"][-1]["rows"] and row[0] > 0
        finally:
            db.close()

    # Zero-copy read wrote nothing to /srv/data/metron
    after = sorted(
        (str(p.relative_to(root)), p.stat().st_size, p.stat().st_mtime_ns)
        for p in root.rglob("*")
        if p.is_file()
    )
    assert after == before
    # Ensure no temporary scratch duckdb files were left in the lakehouse root
    assert not any(name.endswith(".duckdb") for name, _, _ in after)
    assert os.access(root, os.R_OK)
