# Metron

A small data refinery. It fetches a public table, checks every row against a written contract, and publishes the
result as a Parquet snapshot. Bad data is refused and kept for inspection; what was published before stays readable.

Metron is separate from [Noesis](https://github.com/KrasForge/Noesis), which holds documents and evidence.

How it works inside: the [wiki](openwiki/quickstart.md), written with [OpenWiki](https://github.com/langchain-ai/openwiki)
from the source and the tests.

## Use

```bash
pip install -e '.[dev]'
metron build                              # every asset, or: metron build eurostat_unemployment
metron list
metron path eurostat_unemployment         # the current Parquet file
metron path eurostat_unemployment --as-of 2026-12-20T18:00:00
metron quarantine eurostat_unemployment   # what was set aside, and why
metron doctor
```

Read a table with anything that reads Parquet:

```sql
SELECT * FROM read_parquet('lakehouse/eurostat_unemployment/snapshots/<id>/data.parquet');
```

## Run it as a service

```bash
metron orchestrate              # builds what is due or stale, until stopped (--daemon); one process per lakehouse
metron orchestrate --once       # one round
metron orchestrate --workers 3  # three tables at a time, each with --memory and --threads of its own
```

An asset sets its own rhythm in `asset.toml` (`[schedule]`, `every_minutes = 1440`). After a table is published, two
optional things follow, each repeated until it worked:

| Setting | What happens |
|---|---|
| `METRON_S3_BUCKET`, `METRON_S3_ENDPOINT` (`pip install 'metron[s3]'`) | the snapshot is copied to the bucket, then its manifest |
| `METRON_NATS_URL`, `METRON_NATS_STREAM` (`metron[nats]`) | an event on `metron.asset.materialized`, with the address of the Parquet file |

## Branches, versions and old snapshots

```bash
metron init                                  # an empty lakehouse; no network, safe to repeat
metron branch create trial                   # then: metron build --branch trial
metron branch promote trial                  # all its tables at once; refused if main has moved since
metron registry check                        # may the changed definitions follow what is published?
metron registry convert <id> --version 1 --output old.parquet
metron compact                               # what could be deleted, by which rule; --apply deletes it
metron compact --evidence bundles/           # the same, but keep what evidence bundles of Noesis name
metron pin <id> <snapshot>                   # never delete this one
metron ducklake                              # make the tables a DuckLake catalog, and show how to open it
```

`lakehouse/catalog.db` (SQLite) is the source of truth; `current_manifest.json` is written from it, and with
`METRON_DUCKLAKE=on` also `ducklake.db`: then DuckDB reads the published tables by name, `FROM lake.prices AT (VERSION =>
3)`, from the same Parquet files. Why it is built
this way: [storage and catalog](openwiki/architecture/storage-and-catalog.md). How a crosswalk is written:
[schema registry](openwiki/architecture/schema-registry.md).

## Tables

| Asset | Source | Rows (2026-12-20) |
|---|---|---|
| `eurostat_unemployment` | Eurostat `une_rt_m`, monthly | 5,249 |
| `eurostat_house_prices` | Eurostat `prc_hpi_q`, quarterly | 3,107 |
| [`macro_vintages`](assets/macro_vintages/README.md) | ECB Real Time Database: every release of GDP, unemployment, inflation | 15,687 (2026-12-22) |
| [`market_equities`](assets/market_equities/README.md) | OECD share price indices, monthly | 15,494 (2026-12-22) |
| `vienna_josefstadt_buildings` | Stadt Wien, building parts with heights | 862 (2026-12-22) |
| `vienna_josefstadt_heights` | made from it: what stands on the ground, with one height, for a scene in Chora | 666 (2026-12-23) |

Bank statements get a lakehouse for each owner: [personal_ledgers](assets/personal_ledgers/README.md). A table with
shapes becomes GeoParquet with `metron geoparquet <asset> --output tile.parquet` (needs duckdb 1.5).

## Add a table

Make a directory below `assets/` with two files: `asset.toml` (source, columns, key, checks) and, if the source
needs reshaping, `transform.sql`, a query over `raw`. `metron build <id>` does the rest.

## Packs

Tables can also come from another repository, with SQL in stages, a connector, a matcher and monitors:

```bash
metron --packs ../my-packs validate-packs     # or $METRON_PACKS; the default is /srv/packs
metron --packs ../my-packs build
metron --packs ../my-packs match              # find rows that mean the same; publishes clusters and pairs to review
metron --packs ../my-packs monitor            # are the published tables fresh, and like the ones before?
```

`metron orchestrate` does all of it. How a pack is written: [packs](openwiki/workflows/packs.md). To run it on one host with
Docker: [deploy/compose](deploy/compose/compose.yaml).

## Partitions

A table can be built in parts. It stays one file ([why](openwiki/architecture/partitions.md)).

```toml
[partitions]
column = "day"              # a column that is required or in the key
by = "month"                # day, month or year, from start to today. Or: values = ["DE", "FR"]
start = "2015-01"
same = ["prices"]           # these [inputs] are read partition by partition; the others as a whole

[freshness]
max_lag_minutes = 60        # the sources below are asked often enough for this
```

```bash
metron partitions                            # VERIFIED, STALE, MISSING, QUARANTINED, IN_FLIGHT, CIRCUIT_TRIPPED
metron partitions <id> [partition]           # why: code, upstream, missing, circuit
metron build <id> --partitions 2026-01..2026-03
```

`metron orchestrate` builds only what is stale. A new query for one table builds that table, not the ones it reads.

## Backfills, sensors, circuits

```bash
metron backfill --assets bronze,silver --range 2024-01..2024-06 --chunk-size 2 --dry-run
metron backfill --assets bronze+ --range 2024   # bronze and all that read it; each wave is current at once
metron backfill                                 # list them; --resume <backfill> repeats the failed waves
metron backfill --approve <backfill>            # one that was asked for over MCP and is large; or --reject
metron circuit                                  # tables that stopped because a source changed its shape
metron circuit reset <id> --reason "..."
metron compile --target praxis --assets bronze+ # a wave as a plan for Praxis; then: metron adopt
```

```toml
[source]
url = "https://example.org/data?from={from}&to={to}"   # only new days are asked for; needs [partitions]
format = "csv"

[sensor]                    # look for a change instead of downloading: http (ETag), s3 or nats
kind = "http"
url = "https://example.org/data"
```

How they work, and how to run waves on a Praxis host:
[orchestration](openwiki/workflows/orchestration.md). All settings of a sensor: `src/metron/orchestrator/sensors.py`.

## MCP servers

```bash
pip install 'metron[server]'
metron serve                                   # metron-mcp over stdio, read only
metron serve --surface orchestrator --scope metron:read --scope metron:materialize:economics
metron serve --http --tokens-file tokens.json  # both, at 127.0.0.1:8150/metron/mcp and /orchestrator/mcp
```

`metron-mcp` has contracts, lineage, SQL over one old snapshot, quarantined rows, previews and promotion.
`orchestrator-mcp` has the state of partitions, backfills and circuits. HTTP does not start without a token file, and
on any address but loopback not without mutual TLS. Settings, scopes and limits:
[MCP servers](openwiki/integrations/mcp-servers.md).

## What a run guarantees

- **No row vanishes.** Rows in = rows published + rows in quarantine, each with the rule it broke. SQL that leaves out rows
  of a source is refused, unless the definition says why.
- **All or nothing.** A run that fails its checks changes nothing. Readers never see a half-written table.
- **History stays.** Snapshots never change, so a table can be read as it was at any earlier time.
- **Breaking changes need a new version and a crosswalk.** A dropped column, a narrower type or another unit is
  refused otherwise.

## Checks and receipts

```bash
metron audit <snapshot>                      # run the checks again, on the files as they are now
metron diff <old> <new>                      # schema, rows, keys, quantiles; --json
metron quarantine inspect <run>              # the rows a run set aside, each with its line in the source
```

Always checked: types, key, required values, quotes and fields of each CSV line, secrets, personal data, and against
the snapshot before: size, share of missing values, distribution of numbers. The rest is set in `asset.toml`:

| `[checks]` | Default |
|---|---|
| `event_time`: a column without a time after the run | none |
| `on_row_violation`: `quarantine`, or `fail_closed` | `quarantine`, with `max_quarantine_ratio = 0` |
| `max_shrink_ratio`, `max_growth_ratio` | 0.5, and tenfold from 1,000 rows on |
| `max_drift`: 0 to 1, 1 is off. How it is measured: `src/metron/wap/audit.py` | 0.3 |
| `may_leave_out`: why the SQL may leave out rows of the source | it may not |
| `may_contain`: `secrets`, `random_text`, `personal_data`; also for one column | nothing |

A column may have `max_null_ratio`. `[[foreign_keys]]` has `columns`, `asset` and `references`. A secret is never
allowed by a ratio, and the quarantine file holds `[removed]` in its place.

Rejected rows lie in `<root>/_quarantine/<asset>/<run>.parquet`, no longer in the snapshot, so they are not copied to
S3. With `METRON_RECEIPT_KEY` (or `METRON_RECEIPT_KEY_FILE`, 32 characters or more) receipts are signed with an HMAC:
it shows a change by anybody without the key. Without one, `signature` is null.

## What a change breaks

`metron plan` (`pip install 'metron[lineage]'`) compares the definitions with what is published. It follows
each column through the SQL and names every column below a change, and every program in `consumers/*.toml`
that reads one: `breaks`, `widened` or `recompute`. It exits with 1 if something breaks. `--select <asset>+`
shows an asset and what reads it, `--json` is for machines. SQL it cannot follow counts as affected. Assets
are SQL; there are no Python assets.

## `imported/`

Data pipeline code moved from Noesis (Airflow, dbt, Spark, lineage, CDC, data quality), kept for reuse. It is not
part of the `metron` package and is not tested here. `imported/PROVENANCE.tsv` says where each file came from. The Compose stacks these pipelines ran on are in
[Oikos](https://github.com/KrasForge/Oikos/tree/main/legacy/metron-pipelines).
