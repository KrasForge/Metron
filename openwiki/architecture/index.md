# Files

- [Compiler, lineage and plan](compiler.md) - How Metron orders its tables, follows each column through the SQL, and names every column and every outside program that a changed definition breaks.
- [Partitions and staleness](partitions.md) - Why a partitioned table stays one Parquet file, how a run carries the partitions it does not build, and how Metron decides from content which partitions are stale.
- [The publish gate](publish-gate.md) - How a run stages, judges, audits and signs a table before it becomes current, where rejected rows go, and which checks can refuse a run.
- [Schema registry and crosswalks](schema-registry.md) - How versions and revisions of a table's schema are kept, what counts as a breaking change, and how a crosswalk is written, checked against real rows and registered.
- [Storage and catalog](storage-and-catalog.md) - Where snapshots, the SQLite catalog, manifests and the DuckLake copy live, why Metron keeps its own catalog, and what happens at a crash, a promotion or an expiry.
