---
type: Architecture
title: Partitions and staleness
description: Why a partitioned table stays one Parquet file, how a run carries the partitions it does not build, and how Metron decides from content which partitions are stale.
tags: [partitions, staleness, planner, backfill]
verified:
  - by: openwiki/0.11.0
    at: 2026-12-23T21:23:43.898Z
sources:
  - id: openwiki-source-dae21735312ff10e9289f32f
    resource: repo://src/metron/cells.py
  - id: openwiki-source-799b88a4ff150e4da29dea67
    resource: repo://src/metron/orchestrator/planner.py
  - id: openwiki-source-876d2e43a258b601a4102feb
    resource: repo://src/metron/partitions.py
  - id: openwiki-source-7eed9441eded154649671e1c
    resource: repo://src/metron/refinery.py
  - id: openwiki-source-3f8e9ea2ca2f3a2eb6c6108b
    resource: repo://src/metron/wap/audit.py
  - id: openwiki-source-76b2cf30a2d90c391b1df8fb
    resource: repo://src/metron/wap/snapshots.py
  - id: openwiki-source-251aef171ed279c604fdd280
    resource: repo://tests/orchestrator/test_partitions.py
generated: { by: "claude-code", at: "2026-12-23T21:23:43.898Z" }
---

# Partitions and staleness

A table can be built, checked and explained in parts. A part is a *partition*: one month, or one country. A table without
`[partitions]` has a single partition, `*`.

```toml
[partitions]
column = "month"          # a column of the table
by = "month"              # day, month or year ...
start = "2015-01"         # ... from this one to the current one
# values = ["DE", "FR"]   # or, in place of by and start: a fixed list
same = ["prices"]         # inputs that are read partition by partition
lookback = 2              # for a source with {from}: read the last ones again
```

The column has to be required or in the key. Partitions over time need a date or a timestamp; a list of values needs a
text or an integer. The definition is refused otherwise.

## One file, not one file per partition

Each snapshot is still one `data.parquet` with the whole table. A run that builds some partitions writes their new rows and
copies ("carries") the rows of the others from the snapshot before. The reasons:

- Every reader stays simple. `metron path`, the copy in S3, the event and other programs all name one file.
- A change of several partitions becomes visible at once, or not at all.
- A snapshot is complete. Reading an old state, expiry, diff and audit need no rule for parts.

The price is that each run writes the whole table. For a table that is too large for this, make two assets of it.

## What a run builds

`prepare()` in `refinery.py` fixes what a run reads and builds before it starts:

- If the caller names partitions, it builds these.
- If not, it builds all of them. The exception is a source with `{from}` or `{to}` in its address. Then it builds what is
  new: the newest partition with rows, `lookback` partitions before it, and those never read. A changed definition reads
  everything again.

Rows of partitions that are not built can only be carried if they still fit. After a new version, a breaking change, a new
required column or other partitions, all partitions have to be built in one run. Metron says so and stops.

An input is read as a whole unless `same` names it. For an input in `same`, the query sees only the partitions that the run
builds. Both tables need the same `by` and `values`.

> **Write such a query with care.** It must give the same rows for a partition, whatever else is in the run. `GROUP BY` the
> partition is right; a running total over all months is not. Nothing checks this. In doubt, leave the input out of `same`.

## What makes a partition stale

The receipt of a snapshot says for each partition what it was made of:

| Field | Digest of |
|---|---|
| `sha256` | its rows |
| `code_sha256` | the definition: parsed SQL, source, schema, event time, partitions, foreign keys |
| `upstream_sha256` | the rows it read from other tables |

A partition is `VERIFIED` if the last two are what they would be now. The comparison is by content and not by run. So if a
table is built again and its rows are the same, nothing below it is stale, and the work stops there. A new comment in the
SQL changes nothing either; see [the code digest](compiler.md#the-graph).

Foreign keys count as something that is read, because they decide which rows are set aside. For a table with a source they
do not count: a change of a neighbour is no reason to download again.

## States

`survey()` in `orchestrator/planner.py` computes the state when somebody asks. It is not stored, so it cannot be out of date.

| State | Meaning |
|---|---|
| `VERIFIED` | made of what it would be made of now |
| `STALE` | the definition or the rows it read have changed, or a table above is about to be built (`pending`) |
| `MISSING` | never built |
| `QUARANTINED` | the last run with these same digests was refused; it waits until something changes or it is due |
| `IN_FLIGHT` | a run is building it |
| `CIRCUIT_TRIPPED` | an [open circuit](../workflows/orchestration.md#circuits) stops it |

`metron partitions` shows the states, and `metron partitions <id> [partition]` shows the reasons.

One case needs the ledger, `orchestrator.db`. A run that finds the same rows publishes nothing, so the receipt still names
the old digests. The ledger then keeps the new ones, and they count while the rows are those of the receipt.

## Consequences to know

- A run of several partitions is audited as one. One bad month refuses all of them. Build it alone to see the others.
- `min_rows` counts only when no partition is missing. Size and distribution are compared over the partitions that both
  snapshots have. So a backfill raises no false alarm.
- If the partition column is not in the key, a partial run checks that no key is both in a built and in a carried partition.
- A row outside all partitions breaks the rule `<column>:outside_partitions`. It goes to the
  [quarantine](publish-gate.md#the-quarantine) and is not lost.

## Tests

`tests/orchestrator/test_partitions.py` checks that a partial run gives the same table as a whole one, that a change of one
month goes down as one month, that a stale table with the same rows stops the wave, and that a partial run sees only its
own partitions of an input in `same`. `tests/orchestrator/test_waves.py` covers `{from}`, `{to}` and `lookback`.
