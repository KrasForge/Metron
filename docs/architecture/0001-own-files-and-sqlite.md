# 0001: Own Parquet files and a SQLite catalog, not DuckLake

Status: accepted, 2026-12-22. The roadmap (METRON-002) named DuckLake or Iceberg.

## Decision

A snapshot is a directory with a Parquet file and a receipt. `<root>/catalog.db`, a SQLite database in WAL mode, says
which snapshot is current on which branch and since when. After each change of `main` the same facts are exported to
`<asset>/current_manifest.json`.

## Why

- **The files are already an interface.** The copy in S3, the tests of Oikos and other programs read
  `current_manifest.json` and then one Parquet file. DuckLake has its own layout, and a reader needs its catalog.
- **A reader needs no library of ours.** Anything that reads JSON and Parquet can read a table.
- **It starts offline.** DuckLake with SQLite needs two DuckDB extensions, which DuckDB downloads on first use.
  SQLite is part of Python.
- **We need little.** Metron replaces whole tables. The strengths of DuckLake (many small writes, row deletes, changes
  of partitions, file statistics) would be unused. We need branches that are audited and then promoted. We found
  none in the documentation of DuckLake.

## What it costs

- We maintain about 500 lines that decide what is current. They are tested with killed processes and with readers and
  writers in parallel, but DuckLake and Iceberg have many more users who find the errors.
- Each snapshot is a full copy. A large table that changes a little each day wastes space.
- No SQL such as `AT (TIMESTAMP => ...)`: a reader asks `metron path --as-of` for the file first.
- SQLite in WAL mode and the file locks need a local disk and one host. Do not put the lakehouse on a network share.
  S3 holds a copy, not the catalog.

## What would change the decision

- Tables that must be changed in part: appends of partitions, deletes of rows, or snapshots too large to copy.
- Writers on more than one host.
- Several consumers that already speak DuckLake or Iceberg.

The way there stays open: the files are plain Parquet, and the history in the database is one table.

## How it works

- **Order.** Files are complete and synced, then one transaction moves the pointer, then the manifest is replaced. If
  the process dies before the transaction, nothing happened. If it dies after it, the manifest still shows the old
  state, which is whole, and the next use of the catalog writes it again.
- **Time.** `recorded_at` in the history is the time a snapshot became current: the end of its run, or its promotion.
  It never goes backwards. The answer to `as_of` for a past second stays the same, with one limit: a commit takes some
  milliseconds, and a question about the second in which it happens can be asked before it ends.
- **Branches.** A branch shows main until it publishes an asset itself. A build on it is compared with main, because
  main is what it will replace. A promotion moves all its tables in one transaction. It is refused if main moved, for
  one of them, after the build on the branch. Programs that read the manifest files see the tables change one
  after the other.
- **Expiry.** `metron expire` deletes a snapshot if main replaced it more than 90 days ago, it is not among the 10
  newest, no branch uses it, and it is not pinned. Files that nothing refers to go after one day. The history keeps the
  entry with `expired_at`, so a question about that time gets an error and not another snapshot. Copies in S3 stay.
- **Old lakehouses.** Without a database, the history is imported from the manifests. If the lakehouse cannot be
  written to, it is read from the manifests, without branches.
