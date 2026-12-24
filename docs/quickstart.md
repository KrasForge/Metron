---
type: Guide
title: Metron quickstart
description: What Metron does, how a table gets from its source to a published snapshot, the ideas behind it, and which page or file to open for a task.
tags: [quickstart, overview, architecture]
verified:
  - by: openwiki/0.11.0
    at: 2026-12-23T21:23:43.898Z
sources:
  - id: openwiki-source-7c8480bcc7cb685f2ecea5c6
    resource: repo://src/metron/cli.py
  - id: openwiki-source-799b88a4ff150e4da29dea67
    resource: repo://src/metron/orchestrator/planner.py
generated: { by: "claude-code", at: "2026-12-23T21:23:43.898Z" }
---

# Metron quickstart

Metron is a small data refinery. It fetches tables, checks every row against a written contract, and publishes the result as
Parquet snapshots. Bad data is refused and kept for inspection. What was published before stays readable.

```bash
pip install -e '.[dev]'
metron build eurostat_unemployment
metron path eurostat_unemployment       # the current Parquet file
metron quarantine eurostat_unemployment # what was set aside, and why
metron doctor                           # is everything as the receipts say?
```

The [README](../README.md) lists all commands. This wiki explains how the parts work and why they are built this way.

## From a source to a reader

```mermaid
flowchart LR
  D["asset.toml or a pack"] --> G
  S[Source or other tables] --> G["Gate: read, transform, judge, audit"]
  G -- good rows --> P["Snapshot + receipt"]
  G -- bad rows --> Q[Quarantine]
  P --> C[("catalog.db")]
  C --> R["Readers: Parquet, DuckLake, MCP, S3"]
  O["metron orchestrate"] --> G
```

## The ideas

- **No row vanishes.** Rows in = rows published + rows in quarantine, each with the rule it broke.
- **All or nothing.** A refused run changes nothing. A reader never sees half a table.
- **Snapshots never change.** So a table can be read as it was at an earlier time.
- **Content decides what is stale.** If a table is built again and its rows are the same, nothing below it is built.
- **A breaking change needs a new version** and a crosswalk from the old one.
- **Plain files and SQLite.** There is no server to run for the data. Any program that reads Parquet can read a table.

## Words

| Word | Meaning |
|---|---|
| asset | the definition of a table: `asset.toml`, or a `[[tables]]` entry of a pack |
| snapshot | one published state of a table, a Parquet file that never changes |
| receipt | the record beside a snapshot: what was read, checked, set aside, and the digests |
| quarantine | the rows that broke a rule, and the receipts of refused runs |
| branch | a set of snapshots that are not current yet; `main` is what readers see |
| partition | a part of a table, such as a month, that can be built by itself |
| wave | partitions of several tables that become current together |
| circuit | the stop for everything below a table whose shape changed |

## Where to look

| You want to | Page | Code in `src/metron/` |
|---|---|---|
| know why a run was refused, or add a check | [Publish gate](architecture/publish-gate.md) | `refinery.py`, `wap/` |
| know what lies on disk, or how a table becomes current | [Storage and catalog](architecture/storage-and-catalog.md) | `catalog.py`, `ducklake.py` |
| change columns of a published table | [Schema registry](architecture/schema-registry.md) | `registry/`, `contract.py` |
| know what a change breaks | [Compiler, lineage and plan](architecture/compiler.md) | `compiler/` |
| build a table in parts, or know why one is stale | [Partitions](architecture/partitions.md) | `partitions.py`, `cells.py`, `orchestrator/planner.py` |
| run it as a service, backfill, reset a circuit | [Orchestration](workflows/orchestration.md) | `orchestrator/` |
| bring tables from another repository, match, monitor | [Packs](workflows/packs.md) | `packs/`, `matcher.py`, `monitors.py` |
| add a table here, or see who reads one | [Shipped tables](integrations/assets-and-consumers.md) | `assets/`, `consumers/` in the root |
| let a program or a model use the lakehouse | [MCP servers](integrations/mcp-servers.md) | `mcp/`, `commands/serve.py` |
| run the container | [Deployment](operations/deployment.md) | `Dockerfile`, `deploy/compose/` in the root |
| run or write tests | [Tests and checks](testing.md) | `tests/` in the root |

## The command line

`cli.py` reads the definitions, opens the lakehouse at `--root` or `$METRON_ROOT`, and hands over to a command. `build`, `list`,
`doctor`, `orchestrate`, `alive`, `path` and `quarantine` are in that file. Each module in `commands/` adds more with a function
`add()`, and is found by itself. So a new command is a new file there.

A definition or a pack that cannot be read is reported and left out; the others still work. An error that Metron expects gives
exit code 2.

## Not part of this wiki

`imported/` holds pipeline code that came from Noesis (Airflow, dbt, Spark and others). It is kept for reuse, is not part of the
package, and is not tested.
