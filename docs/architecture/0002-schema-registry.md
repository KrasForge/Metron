# 0002: The schema registry, taken from Noesis and made small

Status: accepted, 2026-12-22 (METRON-001).

Noesis keeps schemas, ontologies, vocabularies, crosswalks and migrations of stored objects in one registry. Metron has
tables that never change after they are published. From the old design it takes what applies to tables.

- **Schemas are recorded when they are published on main** and never change. `demo@2.1` is revision 1 of version 2.
  Inside a version a revision may only add to the one before. A unit is part of the schema.
- **A breaking change needs a new version and a crosswalk** (METRON-INV-04): a column that is gone, a narrower type,
  another unit or another key. The refinery asks `Registry.problems` before it publishes. The catalog checks again inside
  the transaction, so no caller can go around it.
- **A crosswalk is a file beside the definition**, so one review sees both. For a change from version 1 to 2 it is
  `crosswalks/1-2.toml`:

```toml
reason = "the source reports in thousands now"
lossy = ["flag"]            # columns of version 1 that cannot be brought back

[forward]                   # column of version 2 = SQL over the columns of version 1
amount = "amount / 1000"

[reverse]                   # column of version 1 = SQL over the columns of version 2
amount = "amount * 1000"
```

A column that is not named keeps its value, or is empty if the other version does not have it. If there is no
conversion (euros to dollars without a rate), write `amount = "NULL"` and call `amount` lossy.

Before a crosswalk is accepted, the current table is taken to the new version and back. Every column that is not
called lossy must be as it was. After its version is published, a crosswalk never changes.

**A migration changes no data.** `metron registry convert` writes a snapshot as an older or newer version into a new
file. So there are no checkpoints and no rollback, which Noesis needs because it changes objects in place.

A crosswalk leads from the version that is published to the version that follows it. A lakehouse that is still at
version 1 when version 3 arrives needs `crosswalks/1-3.toml`.

Not taken over: ontologies and vocabularies, version ranges, deprecation, scopes and actors (there is no server here), and
the list of consumers of a schema (METRON-005 finds them from the SQL).
