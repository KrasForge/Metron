# 0006: Packs lie on top of assets, and share one matcher and one set of monitors

Status: accepted, 2026-12-23 (specification v1.2, issues #34 to #43).

**A pack is another way to write assets, not another engine.** Its stages become one query:

```sql
WITH bronze AS (<10_bronze.sql>), silver AS (<20_silver.sql>) SELECT * FROM (<30_gold.sql>)
```

So lineage, partitions, circuits, receipts, branches and waves for Praxis work as they did, and `asset.toml` stays. The
price: only gold is stored. To keep a stage as a table of its own, make it a table of the pack that another one reads.

```text
<packs>/areas/<area>/     --packs, $METRON_PACKS, or /srv/packs
    sources.toml          pack_api = "v1", area = "<area>", and [[tables]] with the fields of asset.toml
    sql/                  10_bronze.sql, 20_silver.sql, 30_gold.sql, 40_audits.sql
    sql/<table>/          the same, if there are several tables
    connector.py          def fetch(settings, target), for a source with connector = "connector.py"
    match.toml            src/metron/matcher.py says how
    monitors.toml         src/metron/monitors.py says how
    hooks.py              comparators for match.toml
```

The first stage reads `raw`, or the inputs of the table. `40_audits.sql` holds queries over `gold`, each of which finds rows
that are wrong. The JSON Schemas are in `src/metron/schemas/`; `metron validate-packs` checks them and the rest. An error sets
the whole pack aside. `tests/fixtures/demo_pack` is a complete one.

## Rows the SQL leaves out

Metron follows each row of a source through plain SELECTs, CTEs and stages. If the SQL leaves rows out, or may do so where
nobody can count (`GROUP BY`, `DISTINCT`, joins), the run is refused, unless `[checks] may_leave_out` says why it is right.
The reason and the count are in the receipt. This holds for `transform.sql` too. It does not hold for tables that read other
tables: those rows are published already. An `unnest` of an empty list is not noticed.

## Python in packs

It runs in a process of its own in Bubblewrap: the system and the pack read-only, an empty environment, limits for time,
memory and file size, and a network only for a connector. Without Bubblewrap it does not run. In a
container Bubblewrap needs profiles for seccomp and AppArmor that let it make namespaces and mounts, and cannot mount `/proc`:
`deploy/compose` has both profiles and sets `METRON_PACK_SANDBOX=no-proc`. The one for AppArmor must be loaded on the host
once, as root; the commands are in `apparmor-metron`. `METRON_PACK_SANDBOX=none` turns the walls off; code of a pack can then change
the lakehouse.

## Matching and monitoring

The matcher publishes `<id>_clusters` and `<id>_review` through the usual gate, so their history, receipts and events are
those of any table. Noesis reads the pairs to review from the second one. A monitor looks only at published tables. Its
alerts are events on `metron.monitor.alert`, and a stream has to have that subject.

## Dates and origin

`current_manifest.json` has `valid_as_of` (the newest event time, or the time of the run), `published_at`, `pack_commit_sha`
and the digests of the files. Snapshots from before keep the manifest they had.

## Not done

- **The areas of `noesis-packs`** are still Python (#44).
