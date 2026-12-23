---
type: Architecture
title: Compiler, lineage and plan
description: How Metron orders its tables, follows each column through the SQL, and names every column and every outside program that a changed definition breaks.
tags: [compiler, lineage, plan, consumers]
verified:
  - by: openwiki/0.11.0
    at: 2026-12-23T21:23:43.898Z
sources:
  - id: openwiki-source-6e4723b074682304224e2be9
    resource: repo://src/metron/compiler/consumers.py
  - id: openwiki-source-768ce139e92e62fb91158a66
    resource: repo://src/metron/compiler/graph.py
  - id: openwiki-source-4f9c9ee8a6a314072c7dd99e
    resource: repo://src/metron/compiler/lineage.py
  - id: openwiki-source-11bed845f5494f5016deca8d
    resource: repo://src/metron/compiler/plan.py
  - id: openwiki-source-0714c113a4e86ea31e45bf56
    resource: repo://tests/compiler/test_foreign_key_order.py
generated: { by: "claude-code", at: "2026-12-23T21:23:43.898Z" }
---

# Compiler, lineage and plan

The code in `src/metron/compiler/` reads definitions. It does not build tables. It answers four questions:

| Question | Module |
|---|---|
| Which table must be built before which? | `graph.py` |
| Where does each output column come from? | `lineage.py` |
| What does a change of the definitions break? | `plan.py` |
| Which programs outside Metron read these columns? | `consumers.py` |

`praxis.py` is in the same directory. It writes a wave as a plan for another program; see
[orchestration](../workflows/orchestration.md).

## The graph

The parents of a table are the tables in its `[inputs]` and the tables its foreign keys point to. A foreign key counts
because the build needs the other table's keys to judge the rows. `order()` sorts the tables so that each one comes after
its parents. The same definitions always give the same order. A table that reads something no definition describes, or
tables that read each other in a circle, are an error.

`code_sha256` is a digest of what the SQL means. DuckDB parses the query, the positions in the text are taken out, and the
rest is hashed with the inputs. So a new comment, new white space or another case of the keywords is not a change. DuckDB
cannot serialize every statement; `PIVOT` is one. Then the text itself is hashed, and each edit counts. The
[planner of the orchestrator](../workflows/orchestration.md) uses the same digest, through `cells.py`, to decide what is
stale.

## Column lineage

`lineage()` needs `metron[lineage]`, because it uses sqlglot. Two programs look at each query:

1. DuckDB describes it over empty tables with the declared columns. This runs without access to files, and gives the true
   names of the output columns.
2. sqlglot parses it and resolves the names. Metron then follows each expression to the inputs.

An origin is one of three kinds:

| Kind | Meaning | Example |
|---|---|---|
| direct | the value is computed from it | `price * 2` |
| influence | it chooses or orders what this one column is computed from | `OVER (ORDER BY day)` |
| rows | it decides which rows there are, so it influences every column | `WHERE`, `JOIN ... ON`, `GROUP BY` |

`(input, "*")` stands for the rows of an input as such. `count(*)` reads no column, but it depends on these rows.

**In doubt, everything counts.** If the two programs disagree about the output columns, or if the SQL has a part that
Metron does not follow (`PIVOT`, `USING`, `SAMPLE` of a subquery), the lineage is *unknown*. Then each output depends on
all that the query reads. A wrong "nothing is affected" would do harm; a report that names too much only costs a look.
A query that DuckDB refuses raises `Broken`.

Nobody declares the columns of `raw`, the source of a table without inputs. `source_lineage()` finds them: it tries the
query, reads the missing column out of DuckDB's error, adds it and tries again.

The lineage describes the SQL only. It does not cover the [publish gate](publish-gate.md), where one bad value sets the
whole row aside.

## The plan

`metron plan` compares the definitions in the working tree with what is published on the branch. The other side of the
comparison is the schema in the catalog and the definition in the receipt of the current snapshot. A receipt from before
receipts held a definition has only a digest; then the plan can say that the SQL or the source changed, but not which.

```mermaid
flowchart LR
  D[Definitions] --> C[Differences: causes]
  P[Published schema and receipt] --> C
  C --> L[Carry along the column lineage]
  L --> A[Affected columns]
  L --> O[Affected consumers]
  R[Schema registry] --> X[Problems: would be refused]
```

Each difference is a *cause*. It has one effect, and the strongest effect wins where several causes meet:

| Effect | When |
|---|---|
| `breaks` | a column is gone, has another unit or an incompatible type, the key changes, or the SQL fails |
| `widened` | integer becomes number, or date becomes timestamp |
| `recompute` | the values may differ, the meaning does not: new SQL, new source, a column that may now be empty |

A new column is listed, but has no effect on readers. A wider type is `widened` only for columns computed from it. For
columns that it only filters or orders, it becomes `recompute`.

If an input lost a column, the lineage over the new tables no longer shows who used it. So the plan also follows the query
over the tables as they are published, and joins the two results.

The plan asks the [schema registry](schema-registry.md) with `register=False` if it would accept the change, and lists a
refusal under `problems`. It writes nothing. `breaks` is true if there is a problem or a broken column, and the command
then exits with 1. `stale` is the smallest set of tables to build after the change.

`--select <asset>+` shows a part of the plan. The causes may lie outside that part, and stay named.

## Consumers

A program outside Metron that reads a table has a file `consumers/<name>.toml`. It names the columns, and the type and
unit where the program relies on them. The plan treats such a need like a column below the table. A reader of numbers can
read integers, so that is no problem; the other direction is `widened`. An unknown field in the file is an error, because
a misspelt need would protect nothing. The file for Noesis is `consumers/noesis.toml`; see
[assets and consumers](../integrations/assets-and-consumers.md).

The lineage and the plan are also tools of `metron-mcp`; see [MCP servers](../integrations/mcp-servers.md).

## To change it

- **A new SQL construct:** extend `_table`, `_select` or `_origin` in `lineage.py`. Raise `_Unresolved` for each part you do
  not follow. Do not guess.
- **A new kind of change:** add it to `_changes` in `plan.py` with an effect. The gate has its own rule,
  `breaking_changes` in `contract.py`; keep the two in agreement.

## Tests

- `tests/compiler/test_lineage.py` has exact expected origins, and an experiment: it changes input values, runs the query,
  and checks that every output column that changed is in the lineage.
- `tests/compiler/test_plan.py` runs `metron plan` over a small lakehouse, for renamed, retyped, filtered and unknown
  columns, and for consumers.
- `tests/compiler/test_foreign_key_order.py` checks that the table a foreign key points to comes first.
