---
type: Testing
title: Tests and checks
description: How to run the checks, what each group of tests proves, which ones need Bubblewrap or start real processes, and where a new test belongs.
tags: [testing, ci, pytest, mypy, ruff]
verified:
  - by: openwiki/0.11.0
    at: 2026-12-23T21:23:43.898Z
sources:
  - id: openwiki-source-164e2da859b5277df81c7d94
    resource: repo://.github/workflows/ci.yml
  - id: openwiki-source-05ccef8d4cf1698187f20464
    resource: repo://pyproject.toml
  - id: openwiki-source-c7091884ef4782f3b4aa5334
    resource: repo://tests/mcp/test_mcp_sandbox.py
  - id: openwiki-source-928ca9b2cf7dbe4e27b75b37
    resource: repo://tests/mcp/test_mcp_tools.py
  - id: openwiki-source-0cac8e7a6cacf331f822c232
    resource: repo://tests/orchestrator/conftest.py
  - id: openwiki-source-0c88b2d07de9ed0ac5c56b86
    resource: repo://tests/orchestrator/test_daemon.py
  - id: openwiki-source-dcedd2b2eb3bc81a2dae3adf
    resource: repo://tests/packs/test_public_packs.py
  - id: openwiki-source-50e69e8f9da97544b092890d
    resource: repo://tests/wap_sabotage/test_sabotage.py
generated: { by: "claude-code", at: "2026-12-23T21:23:43.898Z" }
---

# Tests and checks

```bash
pip install -e '.[dev]'
ruff check .
mypy
pytest -q
```

CI runs the same three on Python 3.11 and 3.14, the oldest and the newest supported version. mypy is strict and covers
`src/metron`. Ruff leaves out `imported/`, which is old code kept for reuse and is not tested here.

The `dev` extra includes Praxis from GitHub, at a fixed commit, so the installation needs access to that repository. The tests of
Praxis and of pack code need Bubblewrap. On Ubuntu, unprivileged user namespaces must be allowed; CI does that with
`sysctl kernel.apparmor_restrict_unprivileged_userns=0`.

## What the groups prove

| Tests | What they prove |
|---|---|
<!-- openwiki: broken internal link [../architecture/publish-gate.md] file "../architecture/publish-gate.md" does not exist. Fix the href or restore the target, then delete this comment. -->
| `tests/test_wap.py`, `test_refinery.py`, `test_conservation.py` | [the gate](../architecture/publish-gate.md): checks, receipts, and that no row vanishes |
| `tests/wap_sabotage/` | spoiled tables are never published, and clean ones always are |
<!-- openwiki: broken internal link [../architecture/storage-and-catalog.md] file "../architecture/storage-and-catalog.md" does not exist. Fix the href or restore the target, then delete this comment. -->
| `tests/test_catalog.py`, `test_compact.py`, `test_ducklake.py` | [storage](../architecture/storage-and-catalog.md): publication, branches, expiry, the DuckLake copy |
<!-- openwiki: broken internal link [../architecture/schema-registry.md] file "../architecture/schema-registry.md" does not exist. Fix the href or restore the target, then delete this comment. -->
| `tests/test_registry.py` | [schema versions and crosswalks](../architecture/schema-registry.md) |
<!-- openwiki: broken internal link [../architecture/compiler.md] file "../architecture/compiler.md" does not exist. Fix the href or restore the target, then delete this comment. -->
| `tests/compiler/` | [lineage and plan](../architecture/compiler.md) |
<!-- openwiki: broken internal link [../workflows/orchestration.md] file "../workflows/orchestration.md" does not exist. Fix the href or restore the target, then delete this comment. -->
| `tests/orchestrator/`, `tests/test_orchestrator.py`, `test_workers.py` | [orchestration](../workflows/orchestration.md): staleness, waves, sensors, circuits, crashes, delivery |
<!-- openwiki: broken internal link [../workflows/packs.md] file "../workflows/packs.md" does not exist. Fix the href or restore the target, then delete this comment. -->
| `tests/test_packs.py`, `test_matcher.py`, `test_monitors.py` | [packs](../workflows/packs.md) |
<!-- openwiki: broken internal link [../integrations/assets-and-consumers.md] file "../integrations/assets-and-consumers.md" does not exist. Fix the href or restore the target, then delete this comment. -->
| `tests/packs/` | [the shipped tables](../integrations/assets-and-consumers.md), on small samples |
<!-- openwiki: broken internal link [../integrations/mcp-servers.md] file "../integrations/mcp-servers.md" does not exist. Fix the href or restore the target, then delete this comment. -->
| `tests/mcp/` | [the MCP servers](../integrations/mcp-servers.md), with attacks on the sandbox |

## How they are built

- **Sabotage with random places.** `test_sabotage.py` takes clean tables of several shapes and spoils them in one way: a repeated
  key, a date in the future, missing required values, or an API token. Fifteen random cases of each must be refused, and the
  rule must be the right one. Clean tables must pass, or a gate that refuses everything would look good.
- **An experiment for lineage.** The test changes input values, runs the query, and compares which output columns changed with
  what the lineage says.
- **Real processes where it counts.** The Praxis tests start a host and kill the orchestrator with `kill -9`. The HTTP tests start
  a server with mutual TLS. The Compose job in CI runs the demo pack in the container.
- **Attacks twice.** The tests of the SQL sandbox run each attack against the check, and then with the check left out, so that
  each wall is proven by itself.
- **No public source is asked.** The shipped tables are built from files in `tests/packs/samples`.

`tests/orchestrator/conftest.py` has the small lakehouse that most of these tests share: `bronze` reads a file, `silver` and
`monthly` read month by month, and `total` reads everything.

## Where a new test belongs

- A new check of the gate: a kind of sabotage in `tests/wap_sabotage/`, and an exact case in `test_wap.py`.
- A new SQL construct in the lineage: `tests/compiler/test_lineage.py`.
- A new MCP tool: `test_mcp_tools.py`. The number of tools, and of those that change something, is checked there.
- A new shipped table: a sample and an entry in `FILES` in `tests/packs/test_public_packs.py`.
