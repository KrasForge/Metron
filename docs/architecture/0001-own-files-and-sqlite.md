# 0001: Own Parquet files and a SQLite catalog, published as DuckLake

Status: accepted, 2026-12-22. Changed 2026-12-23: the published tables are also a DuckLake catalog (#45).

## Decision

A snapshot is a directory with a Parquet file and a receipt. `<root>/catalog.db`, a SQLite database in WAL mode, says
which snapshot is current on which branch and since when. After each change of `main` the same facts are exported to
`<asset>/current_manifest.json`.

With `METRON_DUCKLAKE=on` they also go to `<root>/ducklake.db`, a DuckLake catalog over the same Parquet files. It is on
in the image of `deploy/compose`, and off for the command alone, because DuckDB downloads two extensions the first time.
`metron ducklake` does it once and shows the SQL that opens it.

## Why the catalog stays our own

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
- SQLite in WAL mode and the file locks need a local disk and one host. Do not put the lakehouse on a network share.
  S3 holds a copy, not the catalog.

## What would change the decision

- Tables that must be changed in part: appends of partitions, deletes of rows, or snapshots too large to copy.
- Writers on more than one host.

The way there stays open: the files are plain Parquet, and the history in the database is one table.

## DuckLake

- **It is a copy of what main says**, as the manifests are. If it fails, the table is published all the same, a line
  on stderr says so, and the next publication, `metron doctor` or `metron ducklake` makes up for it. If `ducklake.db` is
  lost, it is made again, without the older versions.
- **A backup can find it one publication behind**, because `catalog.db` gets a publication first. `metron doctor` notes
  that. It is a problem only if DuckLake cannot be brought up to date, has a snapshot that main never had, or cannot
  read its rows.
- **One publication is one version**, also when a promotion changes many tables. Branches are not in it.
- **No byte is copied.** A version names the Parquet file of the snapshot. The paths are relative, so the lakehouse can be
  moved or mounted elsewhere; then the reader gives its own `DATA_PATH` with `OVERRIDE_DATA_PATH true`.
- **Each publication makes a new table of the same name.** A `DELETE` would read all rows. So `AT` works, and
  `ducklake_table_changes` does not go across publications.
- **`AT (TIMESTAMP => ...)` means the time DuckLake got it**, a moment after `recorded_at`. For the exact answer, and for
  the time before DuckLake was on, ask `metron path --as-of`.
- **Only `metron expire` deletes files.** It also takes away the versions of DuckLake that need them. A version covers all
  tables, so `AT` can lose an old version of a table whose file is still there. `metron path --as-of` still finds that one.
- **Open it `READ_ONLY`.** Who writes to it with DuckDB makes tables that Metron does not know, and the next
  publication drops them.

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
