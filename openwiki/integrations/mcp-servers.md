---
type: Integration
title: MCP servers
description: The two MCP servers of metron serve, with their tools, settings, token file, scopes, limits, the sandbox for a caller's SQL, and the audit log.
tags: [mcp, security, scopes, sandbox, audit, http]
verified:
  - by: openwiki/0.11.0
    at: 2026-12-23T21:35:28.119Z
sources:
  - id: openwiki-source-61e9c3d18a15b8040a881a2a
    resource: repo://src/metron/commands/serve.py
  - id: openwiki-source-372930e92765deb4aee0616b
    resource: repo://src/metron/mcp/access.py
  - id: openwiki-source-54f8c1421f127af7dd7f7f8e
    resource: repo://src/metron/mcp/answers.py
  - id: openwiki-source-7500c2ac88c8b00eea13cbd3
    resource: repo://src/metron/mcp/data.py
  - id: openwiki-source-0bcf76607a64aa9047b77b8e
    resource: repo://src/metron/mcp/orchestration.py
  - id: openwiki-source-b2c33ba5fe8173b155902158
    resource: repo://src/metron/mcp/sandbox.py
  - id: openwiki-source-a5b690dec1866df3638873db
    resource: repo://src/metron/mcp/server.py
  - id: openwiki-source-da6e2621e2d60232aba54804
    resource: repo://src/metron/mcp/worker.py
  - id: openwiki-source-629ed4c3c6b41b2f9238a842
    resource: repo://src/metron/orchestrator/ledger.py
  - id: openwiki-source-21aeb1097f9f8646da3eaf65
    resource: repo://tests/mcp/test_mcp_start.py
generated: { by: "claude-code", at: "2026-12-23T21:35:28.119Z" }
---

# MCP servers

`metron serve` gives other programs access to a lakehouse over the Model Context Protocol. It needs
`pip install 'metron[server]'`. There are two servers with seven tools each:

| Server | Tools that only read | Tools that change something |
|---|---|---|
| `metron-mcp` (data) | `list_assets_and_lineage`, `get_contract_and_schema`, `validate_schema_evolution`, `preview_transform_branch`, `query_published_vintage`, `inspect_quarantine` | `promote_staged_snapshot` |
| `orchestrator-mcp` | `inspect_partition_matrix`, `explain_staleness`, `plan_backfill` | `execute_backfill`, `decide_backfill`, `resume_failed_wave`, `reset_circuit_breaker` |

Over stdio one of them serves the program that started it. With `--http` one process serves both, at `/metron/mcp` and
`/orchestrator/mcp`. What keeps permissions apart is the scope of the caller, checked at each call, and not the address. A
caller sees only the tools they may use; the call of another tool is refused as well.

**The server builds no published table.** `execute_backfill` writes a backfill to `orchestrator.db`. `metron orchestrate`
works on it, on the same machine and lakehouse; see [orchestration](../workflows/orchestration.md#backfills). If no
orchestrator came round in the last 15 minutes, the answer says so.

## Settings

| Flag | Environment | Default |
|---|---|---|
| `--http` | | stdio |
| `--surface metron\|orchestrator` | | stdio: `metron`, HTTP: both |
| `--host` | `METRON_MCP_HTTP_HOST` | `127.0.0.1` |
| `--port` | `METRON_MCP_HTTP_PORT` | `8150` |
| `--health-port` | `METRON_MCP_HEALTH_PORT` | none |
| `--tokens-file` | `METRON_MCP_AUTH_TOKENS_FILE` | none; HTTP needs it |
| `--tls-cert`, `--tls-key`, `--tls-client-ca` | `METRON_TLS_CERT_FILE`, `METRON_TLS_KEY_FILE`, `METRON_TLS_CLIENT_CA_FILE` | none; all three or none |
| `--max-partitions-per-call` | `METRON_MCP_MAX_PARTITIONS_PER_CALL` | `24` |
| `--spill-bytes` | `METRON_MCP_SPILL_BYTES` | `2048`; `0` means never |
| `--consumers` | | `./consumers` |
| `--scope` (stdio only, may be repeated) | | `metron:read` |

The definitions are read once. Changed assets or consumers, and a new client CA, need a restart. A renewed server
certificate is taken over within about 30 seconds.

### When HTTP does not start

The process ends before anything listens if:

- there is no token file, or it is empty, malformed, writable by the group, or open to others;
- only some of the TLS files are given;
- the address is not loopback and there is no TLS, because a token would cross the network in clear text;
- `--scope` is given. Over HTTP the token file says what a caller may do.

No flag turns these checks off. With TLS each client must show a certificate of the client CA, and a token as well.

`GET /health` needs no token. It gives 200, or 503 if the catalog cannot be read, and tells nothing else. On the main port it
needs a client certificate when TLS is on. `--health-port` answers it in plain HTTP, and answers nothing but it.

The MCP paths take only `POST`, up to 1 MiB, without sessions: each request carries its own token, so there is no session for
somebody else to continue. A missing or wrong token gives 401.

## The token file

The format is the one of Noesis:

```json
{"<token>": {"client_id": "techne", "scopes": ["metron:read", "metron:materialize:economics"]}}
```

A token has 32 ASCII characters or more. Each `client_id` occurs once. A changed file counts at the next request. If the
change is broken, nobody gets in until it is mended.

| Scope | Allows |
|---|---|
| `metron:read` | every tool that changes nothing |
| `metron:materialize:<namespace>` | `execute_backfill` and `resume_failed_wave`, and `preview_transform_branch` for a table with a source |
| `metron:promote` | `promote_staged_snapshot` |
| `metron:circuit:reset` | `reset_circuit_breaker` |
| `metron:approve` | `decide_backfill`, for a backfill that somebody else asked for |

A namespace is the first directory below the assets directory, for example `economics`; for a pack it is the area. `*` is all
of them. A backfill needs the scope for each of its tables. A misspelt scope that begins with `metron:` is an error; scopes
of other programs are ignored, so one file can serve several programs.

A preview of a table with a source needs more than `metron:read`, because it asks the source again, and somebody else pays
for that.

## A backfill in two steps

```mermaid
sequenceDiagram
  participant A as Caller A
  participant S as orchestrator-mcp
  participant B as Caller B
  participant O as metron orchestrate
  A->>S: plan_backfill
  S-->>A: partitions, waves, plan_token
  A->>S: execute_backfill(plan_token)
  alt up to 24 partitions
    S->>O: QUEUED in orchestrator.db
  else more
    S-->>A: HELD
    B->>S: decide_backfill(approve)
    S->>O: QUEUED in orchestrator.db
  end
```

The `plan_token` works once, for ten minutes, for the same caller. It is void when anything that the plan depends on has
changed: definitions, snapshots, states of partitions, circuits, or an unfinished backfill of the same tables. So a caller
starts exactly what they saw. A restart of the server forgets all tokens.

A held backfill can also be approved by an operator, with `metron backfill --approve <id>`. Whoever asked for it cannot
approve it. `resume_failed_wave` refuses more partitions than the limit. The limit is for one call; a caller may make several.

`promote_staged_snapshot` needs the exact snapshot ids of the branch, so nobody promotes something they have not seen. It
refuses the branch of a wave, which the orchestrator promotes by itself.

## SQL of a caller

`query_published_vintage` runs one SELECT over one published snapshot. The caller must say which: `as_of` or `snapshot_id`. The
SQL runs in `mcp/worker.py`, a process of its own with an empty environment. Three walls stand between the query and the
machine:

1. **The check.** DuckDB's own parser must find one SELECT that names only the given tables, and only `range`,
   `generate_series` and `unnest` as functions in `FROM`. What runs is written again from what was checked.
2. **DuckDB's settings.** It may open only the files of these tables, loads no extension, and its settings are locked.
3. **The kernel.** Memory, processor time and file size are limited, and the parent stops the process in time.

| Limit | Value |
|---|---|
| Time | 10 s |
| Memory of DuckDB | 512 MB |
| Queries at a time | 2; others wait up to 20 s |
| Answer | up to 1000 rows and 256 KiB; `cut_off` says what ended it |

The process runs as the same user as the server.

`preview_transform_branch` uses the same sandbox. It builds a table twice from the first rows of its inputs (at most 10,000 of
each): with the present query and with the proposed one. Both are judged by the contract and compared, in a temporary
directory that is then deleted. The sample has no other tables and not all partitions, so foreign keys and `min_rows` are not
checked.

## Answers

An answer larger than `--spill-bytes` becomes a digest with the address of a resource, `metron://answers/<id>`. This keeps a
large result out of the context of a model that needs only its size. Short values, for example a `plan_token`, stay in the
digest. The whole answer is kept in memory for an hour, up to 64 MiB in all, and only its caller can read it. Nothing is
written to a second place. After a restart, call the tool again.

Quarantined rows are shown without secrets and personal data. Rows of published snapshots are shown as they are.

## The audit log

Each call of a tool that changes something is written to `<root>/mcp-audit.jsonl` (mode 0600): first `started`, then `done` or
`failed`; or only `refused`. A line has the time, an id, the caller, the tool, its arguments and the result or the problem.
**If the line `started` cannot be written, nothing is changed.** Of a `plan_token` only the first characters are kept.

An error of Metron itself is not told to the caller. They get an id, and the log of the server says more under it.

## To add a tool

Add a `Tool` with a scope to `TOOLS` in `mcp/data.py` or `mcp/orchestration.py`. Set `changes=True` if it changes anything: that
switches on the audit log and the hint for clients. The arguments are checked against its JSON Schema before it runs.

## Tests

- `tests/mcp/test_mcp_sandbox.py` tries attacks on the whole sandbox, and then most of them on DuckDB alone,
  with the check left out.
- `tests/mcp/test_mcp_http.py` starts real servers with mutual TLS: tokens, scopes, renewed certificates, hostile SQL.
- `tests/mcp/test_mcp_start.py` has each configuration that must not start.
- `tests/mcp/test_mcp_tools.py` covers plan tokens, approvals, namespaces and the audit log.
