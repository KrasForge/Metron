# 0003: Partitions are parts of one file, and staleness is a comparison of content

Status: accepted, 2026-12-22 (METRON-007A).

**A table with `[partitions]` still is one `data.parquet` per snapshot.** A run that builds some partitions writes
their new rows and copies the rows of the others from the snapshot before. So

- every reader stays as it is: `metron path`, the copy in S3, the event, the catalog, any program that reads the file;
- a change of several partitions becomes visible at once, or not at all;
- a snapshot is complete, so `--as-of`, `expire`, `diff` and `audit` need no rule for parts.

The price is that each run writes the whole table. For a few million rows that is seconds and tens of megabytes. One
file per partition would write less, but the bucket copy, `metron path`, the hash in the receipt and every program
outside would have to follow a list of files. When a table is too large for this, it should be split into two assets
first. Oikos and other readers need no change.

**What a partition was made of stands in the receipt**, for each one: its rows, the digest of its content, the digest
of the definition (parsed SQL, source, columns, event time, partitions) and the digest of what it read. A partition is
stale if one of the last two is not what it would be now. Upstream digests are of rows and not of runs: a table that
is built again with the same rows makes nothing stale. A foreign key counts as something that is read, except for a
table with a source: a change of a neighbour is no reason to download again.

An input is read as a whole unless it is named in `same`. Then a run sees only the partitions of it that are built.
The query has to give the same rows for a partition whatever else is in the run: `GROUP BY` the partition is right, a
running total over all months is not. Nothing checks this. If in doubt, leave the input out of `same`.

**`orchestrator.db` holds what the snapshots cannot say**: runs that published nothing, when a source was last asked,
work under way, circuits, cursors. It may be lost. Then sources are asked once more, and tripped circuits close.

States: `MISSING`, `STALE`, `IN_FLIGHT`, `VERIFIED`, `QUARANTINED` (the last run with these digests was refused),
`CIRCUIT_TRIPPED`. They are computed when somebody asks, not stored, so they cannot be out of date.

Consequences to know:

- A run of several partitions is audited as one. One bad month refuses them all; build it alone to see the others.
- `min_rows` counts only when no partition is missing. Size and distribution are compared over the partitions both
  snapshots have, so a backfill is no false alarm.
- If the partition column is not in the key, a run of some partitions checks that no key is in two of them.
- A row outside all partitions breaks the rule `<column>:outside_partitions`. It is set aside, not lost.
- After a new version, new partitions or a new required column all partitions are built in one run.
