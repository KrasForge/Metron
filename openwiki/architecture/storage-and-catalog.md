---
type: Architecture
title: Storage and catalog
description: Where snapshots, the SQLite catalog, manifests and the DuckLake copy live, why Metron keeps its own catalog, and what happens at a crash, a promotion or an expiry.
tags: [catalog, snapshots, sqlite, ducklake, branches, expiry]
verified:
  - by: openwiki/0.11.0
    at: 2026-12-23T21:23:43.898Z
sources:
  - id: openwiki-source-becc5373450ad3709a2fc54b
    resource: repo://src/metron/catalog.py
  - id: openwiki-source-2f7f074d62fa7a1901fc7272
    resource: repo://src/metron/commands/expire.py
  - id: openwiki-source-ce634fa0643ede5e181e05f8
    resource: repo://src/metron/ducklake.py
  - id: openwiki-source-7eed9441eded154649671e1c
    resource: repo://src/metron/refinery.py
  - id: openwiki-source-3150e5b8de1f93a6083a824c
    resource: repo://tests/test_catalog.py
  - id: openwiki-source-1dd93d47159f9981f2d5be6f
    resource: repo://tests/test_ducklake.py
generated: { by: "claude-code", at: "2026-12-23T21:23:43.898Z" }
---

# Storage and catalog

A *lakehouse* is one directory. A *snapshot* is one state of one table, and never changes. The catalog says which snapshot is
current, on which branch, and since when.

```text
<root>/catalog.db                             the source of truth (SQLite, WAL)
<root>/ducklake.db                            the same facts for DuckDB, if METRON_DUCKLAKE=on
<root>/orchestrator.db                        what the orchestrator has to remember
<root>/<asset>/snapshots/<snapshot id>/       data.parquet, receipt.json
<root>/<asset>/current_manifest.json          the state of main, for other programs
<root>/_quarantine/<asset>/<run id>.parquet   rejected rows
```

## Why its own catalog

- **The files are already an interface.** The copy in S3 and other programs read `current_manifest.json` and then one Parquet
  file. A reader needs no library of Metron.
- **It starts offline.** SQLite is part of Python. DuckLake needs two DuckDB extensions, which DuckDB downloads the first time.
- **Metron needs little.** It replaces whole tables. It needs branches that are audited and then promoted; many small
  writes and deletes of rows, the strength of DuckLake, would be unused.

It has a price:

- Metron maintains the code that decides what is current.
- Each snapshot is a full copy. A large table that changes a little each day wastes space.
- SQLite in WAL mode and the file locks need a local disk and one host. **Do not put the lakehouse on a network share.** S3
  holds a copy, not the catalog.

Two things would change the decision: tables that must be changed in part, or writers on more than one host.

## How a publication works

1. The files of the snapshot are complete and synced to the disk.
2. One SQLite transaction moves the pointer. It also asks the [schema registry](schema-registry.md) again.
3. The manifest is written from the database.
4. If it is on, DuckLake gets the same change.

So readers never wait for a writer and never see half a table. If the process dies before step 2, nothing happened. If it
dies after step 2, the manifest shows the old state, which is still whole, and the next use of the catalog writes it again.
Tests kill the publisher at every step to check this.

`recorded_at` is the time a snapshot became current. It never goes backwards, even if the clock does. So the answer to
`metron path <id> --as-of <time>` stays the same for ever. If that snapshot was deleted, the answer is an error and never
another snapshot.

A lakehouse from before the database is imported from its manifests. One that cannot be written to is read through a copy in
memory.

## Branches

A branch shows `main` until it publishes a table itself. A build on a branch is compared with `main`, because `main` is what
it will replace. `metron branch promote` makes all its tables current in one transaction. It is refused if `main` has moved
for one of them since the build, since nobody compared the two. Before that, the receipts and the digests of the files are
checked. [Waves](../workflows/orchestration.md) use branches too, to publish several tables at once.

Programs that read the manifest files see the tables of a promotion change one after the other.

## Expiry

`metron compact` (also `metron expire`) lists what can be deleted; `--apply` deletes it. A snapshot goes only if all of this
is true:

- `main` replaced it more than 90 days ago (`--days`);
- it is not among the 10 newest (`--keep`);
- no branch uses it, and it is not pinned (`metron pin`);
- no current table was made from it;
- no evidence bundle names it (`--evidence`). A bundle that cannot be read stops the command, because it could name any
  snapshot.

Old rejected rows go by the same number of days, unless a kept snapshot names them. Files that nothing refers to go after one
day, because they may belong to a run that has not ended. The history keeps the entry with `expired_at`. First the record is
written, then the files are deleted: a crash leaves files, not a dead pointer. Copies in S3 stay.

## DuckLake

With `METRON_DUCKLAKE=on`, DuckDB can read the tables by name and version. `metron ducklake` makes the catalog once and prints
the SQL that opens it.

```sql
FROM lake.prices AT (VERSION => 3)
```

It is a copy of what `main` says, and points to the same Parquet files. No data is written twice.

- **A failure does not stop a publication.** A line on stderr says that DuckLake is behind. The next publication or
  `metron ducklake` makes up for it. If `ducklake.db` is lost, it is made again, without the older versions.
- **One publication is one version,** also for a promotion of many tables. Branches are not in it.
- **Paths are relative,** so the lakehouse can be moved or mounted elsewhere.
- **Each publication makes a new table of the same name,** because a `DELETE` would read all rows. So `AT` works, but
  `ducklake_table_changes` does not go across publications.
- **`AT (TIMESTAMP => ...)` means the time DuckLake got it,** a moment after `recorded_at`. For the exact answer use
  `metron path --as-of`.
- **Only `metron expire` deletes files.** It also removes the versions that need them. A version covers all tables, so an old
  version of another table can go with it; `--as-of` still finds that one.
- **Open it `READ_ONLY`.** Metron drops tables that it does not know.

## Check it

`metron doctor` finds a damaged database, a manifest that says something else, a missing file, and a DuckLake that holds what
`main` never had. DuckLake that is only behind is a note, not a problem.

## Tests

- `tests/test_catalog.py`: killed publishers, readers beside writers, branches, expiry, import.
- `tests/test_ducklake.py`: versions, moving, failures, a backup between the two databases, killed publishers.
- `tests/test_compact.py`: snapshots named by evidence bundles.
