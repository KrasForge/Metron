---
type: Workflow
title: Packs, matching and monitoring
description: How another repository brings tables as staged SQL, a connector, a matcher and monitors, how pack Python is sandboxed, and what sets a pack aside.
tags: [packs, matcher, monitors, sandbox, connector]
verified:
  - by: openwiki/0.11.0
    at: 2026-12-23T21:23:43.898Z
sources:
  - id: openwiki-source-7c8480bcc7cb685f2ecea5c6
    resource: repo://src/metron/cli.py
  - id: openwiki-source-89609992ebf0ca7fc0ee3e69
    resource: repo://src/metron/commands/packs.py
  - id: openwiki-source-41c3d527c0628da5f5548be3
    resource: repo://src/metron/matcher.py
  - id: openwiki-source-00a364a0bf2d8ff2ffd14d1d
    resource: repo://src/metron/monitors.py
  - id: openwiki-source-9e2abfa3c2c3ed8cd919a43d
    resource: repo://src/metron/orchestrator/loop.py
  - id: openwiki-source-dbe0f47baf40200b02a4b1fc
    resource: repo://src/metron/packs/__init__.py
  - id: openwiki-source-74bde9f9c9133e94940736ec
    resource: repo://src/metron/packs/code.py
  - id: openwiki-source-419bf2568c5d5ac89f295977
    resource: repo://src/metron/packs/runner.py
  - id: openwiki-source-63180ee2c2226da77bbc68a9
    resource: repo://tests/test_matcher.py
  - id: openwiki-source-98a76f1cabbbd811f91fe15a
    resource: repo://tests/test_packs.py
generated: { by: "claude-code", at: "2026-12-23T21:23:43.898Z" }
---

# Packs, matching and monitoring

A pack is the tables, matchers and monitors of one area, in a directory that usually is another repository. Metron finds packs
at `--packs`, `$METRON_PACKS`, or `/srv/packs`:

```text
<packs>/areas/<area>/
    sources.toml          pack_api = "v1", area = "<area>", and [[tables]] with the fields of asset.toml
    sql/                  10_bronze.sql, 20_silver.sql, 30_gold.sql, 40_audits.sql
    sql/<table>/          the same, if the pack has several tables
    connector.py          optional: fetches what no plain download can
    match.toml            optional: which rows mean the same thing
    monitors.toml         optional: whether the published tables are well
    hooks.py              optional: comparators for match.toml
```

`tests/fixtures/demo_pack` is a complete one. The JSON Schemas are in `src/metron/schemas/`.

## Stages become one query

**A pack is another way to write assets, not another engine.** The first stage reads `raw`, or the inputs of its table. Each
later stage reads the one before it by its name. A stage may be missing, but not all three. Metron joins them:

```sql
WITH bronze AS (<10_bronze.sql>), silver AS (<20_silver.sql>) SELECT * FROM (<30_gold.sql>)
```

So everything that works for the query of an `asset.toml` works here: lineage, partitions, circuits, receipts, branches, and
the count of the rows that the SQL leaves out. The price is that only the last stage is stored. To keep a stage, make it a
table of the pack that another one reads.

Each stage is exactly one SELECT. `40_audits.sql` holds queries over `gold` that find rows that are wrong; one row found stops
the table.

## When a pack is wrong

`metron validate-packs` reads every pack and exits with 1 if one is set aside. An error anywhere in a pack sets the *whole*
pack aside, and the others are built. Errors are, for example:

- a file that breaks its schema, or an SQL file with another name than the four;
- a table id that exists already, or a second pack for one area;
- a path that leaves the directory of the pack;
- a table that no definition describes. If a pack falls, packs that name its tables fall with it.

## Python in a pack

`connector.py` has `fetch(settings, target)` and writes what it fetched to `target`. `hooks.py` has functions that say how alike
two values are, from 0 to 1. Metron does not trust this code. It runs in a process of its own, inside Bubblewrap:

- the system, Python and the pack are read-only; only a work directory can be written;
- the environment is empty, except for variables that the source names in `env`. Names that begin with `METRON_`, `AWS_`, `LD_`
  or `PYTHON` are refused, because what Metron is trusted with is not for packs;
- only a connector has a network;
- memory (2 GiB), time and the size of files are limited.

**Without Bubblewrap the code does not run.** `METRON_PACK_SANDBOX` changes that:

| Value | Meaning |
|---|---|
| `full` | the default |
| `no-proc` | no `/proc` in the sandbox; for a container, which may not mount it. See [deployment](../operations/deployment.md#the-sandbox-inside-the-container) |
| `none` | the limits only, no walls. The code can then change the lakehouse |

The digest of the connector is part of the definition of its table, so new code builds the table again.

## Matching

`metron match` finds rows of a published table that mean the same thing. All packs share one matcher, set up by `match.toml`:

```toml
[[matchers]]
id = "firms"
asset = "registry"
blocking = [["country", "left(lower(name), 4)"], ["vat_id"]]
auto_merge = 0.92
review_band_min = 0.75
[[matchers.compare]]
column = "name"
method = "jaro_winkler"    # or exact_non_null, token_set, relative_tolerance, hook
weight = 3
```

1. **Blocking.** Two rows are compared only if they agree in every expression of at least one rule. A block with more than 500
   rows is passed over and reported, because its key says too little. More than 20 million pairs stop the run.
2. **Comparing.** The score is the weighted mean of the comparators. A missing value counts as 0, so little evidence never
   merges anything. `when_missing = "ignore"` takes the comparator out, with its weight.
3. **Result.** From `auto_merge` on, two rows are the same. Clusters are transitive and named after their smallest key. From
   `review_band_min` on, a person should look.

It publishes two tables through [the gate](../architecture/publish-gate.md): `<id>_clusters` has each row with its cluster, and
`<id>_review` the pairs to look at, with the score of each comparator. Both are built on one branch and become current at
once. So their history, receipts and events are those of any table. A matcher runs again only when the snapshot, `match.toml` or
its hooks changed.

## Monitoring

The checks of a contract stop a bad table before it is published. A monitor looks at what *was* published, and stops nothing. Its
limits can be tighter, and it notices when nothing is published any more:

| `monitors.toml` | Alert when |
|---|---|
| `max_age_hours` | the last good run is older |
| `max_row_delta` | the row count moved further, up or down, between two snapshots |
| `max_drift` | the values of a number moved further |

A run that found nothing new counts as a good run. An alert opens once and closes when its reason is gone. Both are events on
`metron.monitor.alert`, repeated until a stream has taken them. `<root>/_monitors.json` holds the alerts that are open or not
sent. `metron monitor` only looks: it sends and remembers nothing.

`metron orchestrate` does all of this after the tables of each round; see [orchestration](orchestration.md). A matcher that
failed is not tried again before the interval of the loop is over.

## Where a table came from

The manifest of a snapshot names the commit of the pack: `$METRON_PACK_COMMIT`, or what `git` says, with `-dirty` if files were
changed since.

## Tests

- `tests/test_packs.py`: the demo pack from file to table, each kind of broken pack, and what a connector can see.
- `tests/test_matcher.py`: the band, missing values, large blocks, and a hundred thousand rows in little memory.
- `tests/test_monitors.py`: opening, closing and repeated sending of alerts.
