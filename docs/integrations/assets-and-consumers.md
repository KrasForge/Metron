---
type: Integration
title: Shipped tables and their readers
description: The tables this repository defines, private bank ledgers with a lakehouse for each owner, the declared consumers, and the GeoParquet export.
tags: [assets, consumers, geoparquet, personal-ledgers, eurostat, ecb]
verified:
  - by: openwiki/0.11.0
    at: 2026-12-23T21:23:43.898Z
sources:
  - id: openwiki-source-00eae32b389b9ca14e35054e
    resource: repo://assets/geospatial_tiles/vienna_josefstadt_buildings/transform.sql
  - id: openwiki-source-ce862c8bdbf5783ed952972a
    resource: repo://assets/geospatial_tiles/vienna_josefstadt_heights/transform.sql
  - id: openwiki-source-599fc4dd47906f1386aaf60a
    resource: repo://assets/macro_vintages/asset.toml
  - id: openwiki-source-46b9003f3410c6ee5212b8a0
    resource: repo://assets/macro_vintages/README.md
  - id: openwiki-source-5c2d02d4aa541ecd7f24d22d
    resource: repo://assets/market_equities/README.md
  - id: openwiki-source-e5336d7e7777432042e8ccf1
    resource: repo://assets/personal_ledgers/csv_camt/asset.template.toml
  - id: openwiki-source-07fa9bc6a8da0e28c40fb249
    resource: repo://assets/personal_ledgers/csv_camt/transform.sql
  - id: openwiki-source-b277729b29d1869f4777d988
    resource: repo://assets/personal_ledgers/new_owner.sh
  - id: openwiki-source-4ca7604cdad2bd53fc706739
    resource: repo://assets/personal_ledgers/README.md
  - id: openwiki-source-9141c5a6280a192459b3fbde
    resource: repo://consumers/noesis.toml
  - id: openwiki-source-7c8480bcc7cb685f2ecea5c6
    resource: repo://src/metron/cli.py
  - id: openwiki-source-ebf1c43c0023e5e7f0fc75b0
    resource: repo://src/metron/commands/geoparquet.py
  - id: openwiki-source-db7ab31b4fde5c2d1fa2cd9e
    resource: repo://tests/packs/test_personal_ledgers.py
  - id: openwiki-source-dcedd2b2eb3bc81a2dae3adf
    resource: repo://tests/packs/test_public_packs.py
generated: { by: "claude-code", at: "2026-12-23T21:23:43.898Z" }
---

# Shipped tables and their readers

An asset is a directory below `assets/` with an `asset.toml` and, if the source needs reshaping, a `transform.sql` over
`raw`. `metron build` finds each file with that name. A definition that cannot be read is reported, and the others are
built.

| Asset | Source | One row is |
|---|---|---|
| `eurostat_unemployment` | Eurostat `une_rt_m` | a country and a month |
| `eurostat_house_prices` | Eurostat `prc_hpi_q` | a country and a quarter |
| `macro_vintages` | ECB Real Time Database | one release of one value |
| `market_equities` | OECD financial market indicators | a country and a month |
| `vienna_josefstadt_buildings` | Stadt Wien, a WFS map server | a part of a building |
| `vienna_josefstadt_heights` | made from the table above | a part that stands on the ground, with one height |

`[meta]` names the publisher and the licence. Each definition also sets `min_rows` and `max_shrink_ratio`, so an answer that
was cut short does not replace a full table. What these checks do is in [the publish gate](../architecture/publish-gate.md).

## Choices to know

**`macro_vintages` has two times.** `period_start` is what the value is about. `released_at` is when the ECB database began
to show it. To read a value as it was known at a date, take the newest row with `released_at` up to that date. An empty
`value` means that the value was withdrawn at that time; it does not mean "no change". GDP levels of two releases can have
two reference years, so compare growth across releases, not levels. The table starts in 2010, because the server needs
minutes for older periods and failed once with them.

**`market_equities` has national indices, not single shares.** No source for single shares was found that is free, needs no
key and allows redistribution. The README of the asset lists the other sources that were left out, with the reasons.

**The Vienna map is checked for completeness.** The server says how many shapes match and how many it returned. If the two
differ, the SQL raises an error and the run stops. `vienna_josefstadt_heights` leaves out parts that start above the ground
and parts without a height.

**A changed unit is caught.** The SQL of `macro_vintages` and `market_equities` gives no unit, or no value, for a unit or a
base year it does not know. The column is required, so the gate refuses the row.

## GeoParquet

`metron geoparquet <asset> --output tile.parquet [--as-of TIME]` writes a published table with shapes for map programs.

- A snapshot holds shapes as GeoJSON text in a column `geometry`, with the unit `GeoJSON, OGC:CRS84`. The export looks for
  exactly this unit.
- The file has the shapes as WKB, with the metadata of GeoParquet 1.1. The keys `metron` and `snapshot_id` name the
  snapshot, so a map can be traced back to it. Chora refuses a layer without `snapshot_id`.
- The export uses functions in the core of DuckDB 1.5 or newer, not the extension `spatial`. That extension is downloaded at
  run time, so an export would need the network and would depend on the version of the day.
- Coordinates outside the range of longitude and latitude, and collections of shapes, are refused.

## Personal ledgers

`assets/personal_ledgers` has templates for bank statements: CSV of the German savings banks ("CSV-CAMT"), and OFX 1 and 2.
Both give the same columns.

**One owner, one lakehouse.** Metron has no users and no rights: a person who can read a lakehouse can read all of it. So
`new_owner.sh DIRECTORY csv_camt|ofx` makes a new directory that only its owner can open, and refuses one that exists. The
definition, statement, tables, quarantine and receipts all stay inside. The templates are named `asset.template.toml`, so a
normal `metron build` in this repository never builds a ledger into the shared lakehouse.

Do not set `METRON_S3_BUCKET` or `METRON_NATS_URL` for a ledger, and do not give it to Noesis: both would take data out of
the private directory.

**The checks for personal data stay on.** An IBAN may stand only in `counterparty_account`. The SQL replaces e-mail
addresses and German IBANs in `purpose`; if any other is left, the run is refused. Of the owner's own account only the last
four characters are kept.

The statement is the whole ledger, so `max_shrink_ratio` is 0 and a shorter file is refused. Two equal payments on one day
both count: the CSV has no id, so the SQL makes one from the whole line and a number. Lines that are not booked yet are left
out, and the receipt counts them. The formats were tested on generated files, not on a real export.

## Consumers

A file `consumers/<name>.toml` says which columns a program outside Metron reads. [The plan](../architecture/compiler.md#consumers)
names that program when a change reaches one of them.

`consumers/noesis.toml` is the only one. The statistics server of Noesis reads seven columns of `macro_vintages`, to check a
claim against the value that was known at a date. Noesis can also select any column of any table in the lakehouse it is
given; the file says that this relies on no column, so the plan cannot warn about it.

## To add a table

1. Make a directory below `assets/` with `asset.toml`, and `transform.sql` if needed.
2. State publisher and licence in `[meta]`.
3. Run `metron build <id>`, then `metron quarantine <id>` if rows were set aside.
4. If a program will read the table, declare it in `consumers/`.

The first directory below `assets/` is the namespace of the table for permissions; see [MCP servers](mcp-servers.md). Tables
from another repository are [packs](../workflows/packs.md).

## Tests

- `tests/packs/test_public_packs.py` builds the public tables from small samples: no row is lost, a value is read as it was
  known at a date, another unit is refused, and GeoPandas can read the GeoParquet file.
- `tests/packs/test_personal_ledgers.py` checks that owners do not see each other, where an IBAN may stand, and equal
  payments.
- `tests/packs/test_consumer.py` breaks `macro_vintages` and expects the plan to name Noesis.
