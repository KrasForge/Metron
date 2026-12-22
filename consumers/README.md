# Programs that read Metron's tables

One file for each program, `consumers/<name>.toml`. `metron plan` checks it against the definitions and names the
program when a change reaches a column it reads.

```toml
title = "What it is"

[[reads]]
asset = "eurostat_unemployment"

[[reads.columns]]
name = "rate"
type = "number"                        # leave out type or unit if the program does not rely on it
unit = "percent of the labour force"
```

There is no file yet, because no program has a contract yet. On 2026-12-22 the statistics server of Noesis reads its
own warehouse (`dataset_series`, `dataset_observations`), not a table of Metron. Chora does not exist yet.
