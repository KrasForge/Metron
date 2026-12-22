# Programs that read Metron's tables

One file for each program, `consumers/<name>.toml`. `metron plan` checks it against the definitions and
names the program when a change reaches a column it reads.

```toml
title = "What it is"

[[reads]]
asset = "eurostat_unemployment"

[[reads.columns]]
name = "rate"
type = "number"                        # leave out type or unit if the program does not rely on it
unit = "percent of the labour force"
```

`noesis.toml` is what Noesis reads when `NOESIS_METRON_ROOT` names a lakehouse; without it, it reads nothing here.
Chora does not exist yet, so nobody has said which columns of `vienna_josefstadt_buildings` it needs.
