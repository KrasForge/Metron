---
type: Workflow
title: Orchestration
description: The loop that builds what is due or stale, and its waves, backfills, sensors, circuits and runs on a Praxis host, with the crash behaviour of each.
tags: [orchestrator, waves, backfill, sensors, circuits, praxis]
verified:
  - by: openwiki/0.11.0
    at: 2026-12-23T21:23:43.898Z
sources:
  - id: openwiki-source-7144ed71af6036950056fe48
    resource: repo://src/metron/compiler/praxis.py
  - id: openwiki-source-c012406ac85813f792fcfb49
    resource: repo://src/metron/orchestrator/backfill.py
  - id: openwiki-source-8e154b40520e130c5b68100e
    resource: repo://src/metron/orchestrator/circuit.py
  - id: openwiki-source-629ed4c3c6b41b2f9238a842
    resource: repo://src/metron/orchestrator/ledger.py
  - id: openwiki-source-9e2abfa3c2c3ed8cd919a43d
    resource: repo://src/metron/orchestrator/loop.py
  - id: openwiki-source-799b88a4ff150e4da29dea67
    resource: repo://src/metron/orchestrator/planner.py
  - id: openwiki-source-7c4b129bd81154a07ab4265e
    resource: repo://src/metron/orchestrator/remote.py
  - id: openwiki-source-867718dc2130571a61e4ac37
    resource: repo://src/metron/orchestrator/sensors.py
  - id: openwiki-source-bcbbc2cd799577456772ae49
    resource: repo://src/metron/orchestrator/wave.py
  - id: openwiki-source-5ed4a2953ddbd34fa6eb9530
    resource: repo://tests/orchestrator/test_sensors.py
  - id: openwiki-source-58aec1742bfdc6c7853ada7f
    resource: repo://tests/orchestrator/test_waves.py
  - id: openwiki-source-7c77a98ab7a9999cb61457f2
    resource: repo://tests/test_workers.py
generated: { by: "claude-code", at: "2026-12-23T21:23:43.898Z" }
---

# Orchestration

`metron orchestrate` is a loop over all tables. It builds what has to be built and delivers what was published. One process
works on a lakehouse; a file lock keeps a second one out. The code is in `src/metron/orchestrator/`:

| Module | Part |
|---|---|
| `loop.py` | the rounds, the workers, one wave of a backfill between two rounds |
| `planner.py` | the state of each partition, and how often a source is asked |
| `ledger.py` | `orchestrator.db`: attempts, waves, cursors, circuits, approvals |
| `wave.py` | partitions that become current together |
| `backfill.py`, `sensors.py`, `circuit.py`, `remote.py` | see below |

## One round

```mermaid
flowchart TD
  A[For each table, parents first] --> B{Open circuit above it?}
  B -- yes --> N[Skip it]
  B -- no --> C[Ask its sensor, if it is time]
  C --> D{Unfinished run, due, or stale?}
  D -- no --> N
  D -- yes --> E[Build through the gate]
  E --> F[Matchers and monitors of the packs]
  F --> G[Deliver snapshots, announce circuits]
  G --> H[One wave of the oldest backfill]
```

- **A table with a source** is built when its last attempt is older than its interval, or at once if its definition is new.
- **A table that reads others** is built when partitions are missing or [stale](../architecture/partitions.md#what-makes-a-partition-stale),
  and only these partitions. If it has a `[schedule]`, that means "not more often than this".
- A refused or failed table does not hold up unrelated tables. It is tried again when it is next due.

The interval of a source is the smaller of its `every_minutes` and 75 % of the lag that a table below it allows
(`[freshness] max_lag_minutes`). The other 25 % is left for the builds. Without both, the interval of the loop counts
(`--every`, 60 minutes).

`--workers N` builds N tables at a time, each with its own `--memory` and `--threads`. A table still waits for those it reads.

**A run that finds nothing new writes no snapshot.** Only `orchestrator.db` notes when the source was asked.

## What the ledger is for

Which partition was built from what stands in the receipt of the snapshot, not in the ledger. So `metron build` needs no
ledger, and a lost ledger costs one more look at the sources. The ledger holds what nothing else says: runs that published
nothing, times, and work under way.

Each run is written down before it starts and deleted when it has ended. After a crash the next process, once it has the
lock, puts everything that was "running" back into the queue under the same name.

## Waves

A wave is a set of partitions of some tables that become current together, or not at all. It is built on a branch of its own,
which is then promoted. If one table is refused, the branch is dropped and nothing has changed.

## Backfills

```bash
metron backfill --assets bronze+ --range 2024 --chunk-size 2 --dry-run
metron backfill --assets bronze+ --range 2024
metron backfill --resume <backfill>
```

`a,b+` means a, b, and all that read b. The partitions are cut into chunks, and each chunk is a wave. A table without
partitions gets a wave of its own: before the others if one of them reads it, else after them. Tables that are partitioned
in different ways cannot share a backfill.

A backfill is written to the ledger before the work begins. If an orchestrator runs, it does the work, one wave between two
rounds; otherwise the command does it itself. A failed wave leaves the others alone, and `--resume` repeats only the failed
ones. An open circuit stops a backfill too.

A large backfill that was asked for [over MCP](../integrations/mcp-servers.md#a-backfill-in-two-steps) is `HELD` until
somebody else approves it.

## Sensors

A sensor is a cheap look that says whether a source has something new, so nobody downloads it to find out.

| `kind` | It looks at |
|---|---|
| `http` | the ETag or `Last-Modified` of an https address |
| `s3` | names and ETags below a prefix |
| `nats` | the number of the newest message of a JetStream subject |

The result is a cursor. When it changes, a run becomes pending, and all changes within `burst_seconds` (60) after the first
become one run. The cursor stays pending until that run has ended, so a crash repeats the run and loses nothing. The run is
named after the cursor.

A source with a sensor, but without a schedule and without a promise below it, is asked only when the sensor says so. If that
run did not end well, it is repeated at the interval of the loop. Only a table with a source can have a sensor.

## Circuits

A circuit stops a table and everything below it until a person has looked. Two things trip it:

- **A source changed its shape.** A column is gone, or a column has the wrong type in every row. The second needs at least
  ten rows: in fewer, it may be some bad values.
- **A table above had a breaking change, and the query below is still the old one.** Such a query may well run, and give euros
  as thousands of euros.

What was published before stays current and readable. The event `metron.circuit.tripped` is sent until a stream has taken it.

```bash
metron circuit                                    # what stopped, and why
metron circuit reset <asset> --reason "..."
```

The reason is required and kept. After a reset the same change does not trip the circuit again; another one does.

## Praxis

Waves can run on a [Praxis](https://github.com/KrasForge/Praxis) host, in its sandbox. This needs `metron[praxis]`. The
processes there have no network and must not publish, so the work is split into three steps:

| Step | Who | What |
|---|---|---|
| `prepare` | Metron | pins all that a build reads below `<root>/_praxis/<wave>/`: definitions, fetched source files, snapshots of other tables |
| `step` | Praxis | builds one table. It sees the lakehouse read-only and writes only below `_praxis/` |
| `adopt` | Metron | checks receipts and files again, then signs and publishes on a branch, and promotes it |

Only `adopt` signs, so a process in the sandbox needs no key. A process can write in the directories of other tables of the
waves; that is why `adopt` compares each file with its receipt, and accepts only receipts whose digest was approved. It also
refuses the wave if `main` has moved since it was prepared.

The host needs two things from `metron.compiler.praxis`: the executor `metron` and the validator `metron-receipt`. A host
without the validator approves nothing. `tests/orchestrator/praxis_host.py` is a complete host.

There are two ways to use it:

- `metron compile --target praxis --assets bronze+` prints a wave as a plan. After it ran, `metron adopt` publishes it.
- With `METRON_PRAXIS_URL`, `METRON_PRAXIS_TOKEN` and `METRON_PRAXIS_PROGRAM` the orchestrator sends its waves there itself.
  Host and orchestrator must see the lakehouse at the same path.

A submission is written down before it is sent, under a name made from the wave. If Metron dies in between, the host answers the
second request with the process it already has. If the host does not answer for ten minutes, the wave has failed; that of a
backfill can be resumed.

## Tests

- `tests/orchestrator/test_partitions.py`: only what is stale is built.
- `tests/orchestrator/test_waves.py`: all or nothing, resume, and adoption only of what was verified.
- `tests/orchestrator/test_sensors.py`: bursts, crashes, and a sensor that fails.
- `tests/orchestrator/test_circuit.py`: what trips a circuit, and what a reset does.
- `tests/orchestrator/test_daemon.py`: `kill -9` in a backfill, a lost host, a wrong token.
- `tests/test_workers.py`: several tables at a time.
