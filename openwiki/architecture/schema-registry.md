---
type: Architecture
title: Schema registry and crosswalks
description: How versions and revisions of a table's schema are kept, what counts as a breaking change, and how a crosswalk is written, checked against real rows and registered.
tags: [schema, registry, crosswalk, versions]
verified:
  - by: openwiki/0.11.0
    at: 2026-12-23T21:23:43.898Z
sources:
  - id: openwiki-source-becc5373450ad3709a2fc54b
    resource: repo://src/metron/catalog.py
  - id: openwiki-source-084888c739e81293d2c4990b
    resource: repo://src/metron/contract.py
  - id: openwiki-source-ff48e690455333d64b355711
    resource: repo://src/metron/registry/__init__.py
  - id: openwiki-source-5fa58a97f0a0e23a76dda820
    resource: repo://tests/test_registry.py
generated: { by: "claude-code", at: "2026-12-23T21:23:43.898Z" }
---

# Schema registry and crosswalks

A table can change its columns only with consent. The registry keeps what each version of a table looked like, and how to get
from one version to the next. The code is in `src/metron/registry/`; the records are in `catalog.db`.

## Versions and revisions

A schema is the version, the key and the columns with type, unit and whether they are required. It is recorded when it is
published on `main`. `demo@2.1` is revision 1 of version 2.

- A **revision** may only add to the one before. A new optional column is one.
- A **breaking change** needs a new version and a crosswalk.

A recorded schema never changes. Triggers in the database refuse an update or a delete.

These changes are breaking:

- a column is gone;
- its type changes, except from integer to number or from date to timestamp;
- its unit changes;
- a required column may now be empty;
- the key changes.

A unit counts because a wrong unit does more harm than a missing column: the reader's program still runs, and gives wrong
numbers. A version never goes back.

## Write a crosswalk

A crosswalk is a file beside the definition, so that one review sees both. For a change from version 1 to version 2, write
`crosswalks/1-2.toml`:

```toml
reason = "the source reports in thousands now"
lossy = ["flag"]            # columns of version 1 that cannot be brought back

[forward]                   # column of version 2 = SQL over the columns of version 1
amount = "amount / 1000"

[reverse]                   # column of version 1 = SQL over the columns of version 2
amount = "amount * 1000"
```

- A column that is not named keeps its value, or is empty if the other version does not have it.
- `forward` has to name every column whose type or unit changed, and each new column that is required or in the key.
- `reverse` has to bring back every changed or removed column, or `lossy` has to name it.
- If there is no conversion, for example from euros to dollars without a rate, write `amount = "NULL"` and call `amount`
  lossy.

Then run `metron registry check`. The name of the file goes from the published version to the new one. A lakehouse that is
still at version 1 when version 3 arrives needs `crosswalks/1-3.toml`.

## How it is checked

1. `check()` looks at the file alone: unknown entries, missing columns, and whether DuckDB accepts the SQL.
2. `rehearse()` takes the *current table* to the new version and back. Each column that is not lossy must be as it was, and
   required columns must have a value. For numbers, a relative error of 1e-9 is allowed, because arithmetic on them changes
   the last digits.

A crosswalk that only looks right can fail on real rows. The rehearsal finds this before anything is published.

The catalog asks again inside the transaction that moves the pointer. It refuses a breaking change without a registered
crosswalk to this very schema. So no caller can go around the registry, not even one that never asked it. A crosswalk can be
corrected until its version is published; after that it never changes.

A build on a branch is checked against `main`, because `main` is what it will replace.

## Read an old version

Snapshots never change, so a migration does not touch them. `metron registry convert` writes a snapshot as an older or newer
version into a new file:

```bash
metron registry convert <id> --version 1 --output old.parquet
```

It follows the crosswalks step by step and checks required columns and the key of the result. The new file appears only when
it is complete. There is no rollback and no checkpoint, because the original is still there.

## Related

- [The compiler](compiler.md) says before a build which columns and programs a change breaks.
- [Circuits](../workflows/orchestration.md#circuits) stop a query that was written for the old version.
- [The publish gate](publish-gate.md) reports a refusal as the check `schema`.

## Tests

`tests/test_registry.py` covers revisions, each kind of breaking change, wrong crosswalks, and the way there and back. One
test publishes a break directly through the catalog and expects a refusal.
