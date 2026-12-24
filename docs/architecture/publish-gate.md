---
type: Architecture
title: The publish gate
description: How a run stages, judges, audits and signs a table before it becomes current, where rejected rows go, and which checks can refuse a run.
tags: [write-audit-publish, quarantine, audit, receipts, hygiene]
verified:
  - by: openwiki/0.11.0
    at: 2026-12-23T21:23:43.898Z
sources:
  - id: openwiki-source-084888c739e81293d2c4990b
    resource: repo://src/metron/contract.py
  - id: openwiki-source-7eed9441eded154649671e1c
    resource: repo://src/metron/refinery.py
  - id: openwiki-source-a42a6d7888ebc843060b0c6e
    resource: repo://src/metron/sources.py
  - id: openwiki-source-3f8e9ea2ca2f3a2eb6c6108b
    resource: repo://src/metron/wap/audit.py
  - id: openwiki-source-e544c9a1a0dde19471449e3f
    resource: repo://src/metron/wap/receipts.py
  - id: openwiki-source-14d447948ca23ff72cbcc589
    resource: repo://src/metron/wap/rows.py
  - id: openwiki-source-76b2cf30a2d90c391b1df8fb
    resource: repo://src/metron/wap/snapshots.py
generated: { by: "claude-code", at: "2026-12-23T21:23:43.898Z" }
---

# The publish gate

Metron writes a table, audits what it wrote, and only then makes it current. This is *write, audit, publish*. A run that
fails changes nothing: what was current stays current. `src/metron/refinery.py` holds the steps, `src/metron/wap/` the rules.

```mermaid
flowchart TD
  F[Fetch the source, or pin the inputs] --> T[Run transform.sql]
  T --> J[Judge each row]
  J -->|keeps every rule| D[data.parquet]
  J -->|breaks one| Q[quarantine.parquet]
  D --> A[Audit the written files]
  Q --> A
  A -->|a check fails| R[Refused: receipt and rejected rows are kept]
  A -->|same rows as before| U[Unchanged: no new snapshot]
  A -->|all pass| P[Sign, move, make current]
```

## The steps

1. `prepare()` fixes what the run reads: one snapshot of each other table, for the whole run, and the
   [partitions](partitions.md) to build.
2. `fetch()` puts the raw file into a staging directory. See [sources](#sources).
3. `produce()` writes `data.parquet` and `quarantine.parquet` into that directory and judges them. It writes nowhere else.
   This is why a [wave](../workflows/orchestration.md) can run it in a sandbox.
4. `settle()` signs the receipt and moves the files to their places. Nothing is current by that.
5. The [catalog](storage-and-catalog.md) moves the pointer in one transaction.

One writer works on a table at a time. A second build of the same table stops with an error.

## No row vanishes

Every row either is published or goes to the quarantine with the rule it broke. After the files are written, Metron counts
the rows *in the files* and checks:

```text
rows in + rows carried = rows published + rows in quarantine
```

It counts what is written and not what was meant to be written, so an error in Metron itself is found too.

**Rows the SQL leaves out.** A `WHERE` in `transform.sql` could lose rows of a source without a word. So Metron adds the row
number of `raw` to plain SELECTs, CTEs and subqueries, and counts which rows come out. Some SQL cannot be traced this way, for
example with `GROUP BY`, `DISTINCT` or a join. If it could lose rows, that alone is a reason to refuse. `[checks]
may_leave_out` allows both cases, and has to say why in words; the reason goes into the receipt. The rule holds only for
tables with a source. It does not notice an `unnest` of an empty list.

## Sources

A source is a file beside the definition, one HTTPS download of up to 500 MB, or a [connector of a
pack](../workflows/packs.md). The formats are CSV, JSON, Parquet and OFX (bank statements).

Metron reads CSV itself. The reader of DuckDB guesses, and a wrong guess loses rows without a word. It can take a line that
begins with `#` for a comment, for example. Metron counts each line. A line with wrong quotes, too many or too few fields, or
bytes that are not UTF-8 goes to the quarantine with its number. For a title above the header, `header = "Year,Jan"` in
`[source]` says how the header begins, so that nothing is guessed here either.

## Rules for a row

A row gets the first rule it breaks:

| Rule | Meaning |
|---|---|
| `<column>:no_such_column` | the source or the SQL does not give this column |
| `<column>:secret_…`, `<column>:personal_…` | the text holds a secret or personal data |
| `<column>:not_<type>` | the text is not of the declared type |
| `<column>:missing` | a required column or a part of the key is empty |
| `<column>:in_the_future` | the event time lies after the run |
| `<column>:outside_partitions` | no partition takes the row |
| `<columns>:not_in_<asset>` | a foreign key points to nothing |
| `key:repeated` | more than one row has this key; all of them are set aside |

Types are strict on purpose. `1.5` is no integer, though a cast would make 2 of it. `NaN` is no number, because it would be a
missing value in disguise. A time with an offset is converted to UTC.

## Checks for the table

| Check | Refuses |
|---|---|
| `rejected_rows` | a larger share of bad rows than `max_quarantine_ratio` (default 0); with `on_row_violation = "fail_closed"`, any |
| `secrets` | any secret in the source; no ratio allows it |
| `schema` | a breaking change without consent; see [schema registry](schema-registry.md) |
| `min_rows`, `nulls:<column>` | too few rows, or more missing values than `max_null_ratio` |
| `shrink`, `growth` | a loss of more than half the rows, or growth to more than tenfold from 1,000 rows on |
| `null_rise:<column>` | a rise of missing values by more than 10 points and four standard errors |
| `drift:<column>` | numbers whose distribution moved by more than `max_drift` (default 0.3) |
| `audit:<n>` | a row found by a query in `40_audits.sql` of a pack |

The last four groups compare with the snapshot before, or read the written table. Drift is the Kolmogorov-Smirnov distance.
A z-score of the mean was the alternative, but one outlier moves a mean, and prices and counts are full of outliers.

> **A small table is not protected against drift.** Below about 15 rows on both sides no distance can raise an alarm. Set
> `min_rows`, `max_null_ratio` and rules for rows there.

A new version of a table says that its meaning changed. Then missing values and distributions are not compared.

## The quarantine

Rejected rows go to `<root>/_quarantine/<asset>/<run id>.parquet`, also when the run is refused. Each has its rule
(`violated_rule_id`) and its place in the source (`source_locator`, for example `line 17`). They lie outside the snapshot, so
they are not copied to S3. `metron quarantine inspect <run>` shows them.

A secret is never written down again. Metron names its rule, column and row; the file holds `[removed]` in its place, and
error messages are scrubbed. `may_contain` allows `secrets`, `random_text` or `personal_data` for a table or one column. The
search for random text is a guess: it misses some, and a column of base64 identifiers needs `may_contain`.

## Receipts

The receipt says what a run read, checked, set aside and decided. It lies beside the table as `receipt.json`, and holds the
definition, the pinned inputs, every check with its value and limit, and the digest of the Parquet file.

With `METRON_RECEIPT_KEY` or `METRON_RECEIPT_KEY_FILE` (32 characters or more) it is signed with HMAC-SHA256. That shows to
holders of the key that nobody without it changed the receipt, or the file the digest covers. It proves nothing to a third
party: whoever can check can also sign. Where there is a key, an unsigned receipt is not trusted.

`metron audit <snapshot>` runs the checks again on the files as they are now. It judges event times against the time of the
run: what lay in the future then was wrong, even if it is past today. If the definition has another schema by now, only
types, keys and secrets are judged. `metron diff <old> <new>` compares two snapshots of a table.

## Tests

- `tests/test_conservation.py`: damaged lines, open quotes, generated files, and SQL that leaves out rows.
- `tests/test_refinery.py` and `tests/test_wap.py`: refusals, foreign keys, signatures, audit and diff.
- `tests/wap_sabotage/test_sabotage.py`: damages tables on purpose and expects each damage to be found.
