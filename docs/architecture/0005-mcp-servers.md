# 0005: MCP servers

Status: accepted, 2026-12-22 (METRON-008).

**One process, two servers.** `metron serve --http` answers at `/metron/mcp` (data, 7 tools) and `/orchestrator/mcp`
(partitions, backfills and circuits, 7 tools). `--surface` leaves one out. What keeps permissions apart is the scope of
the token, checked at every call, not the address. A caller sees only the tools they may use.

**The server builds nothing.** `execute_backfill` writes a backfill to `orchestrator.db`, and `metron orchestrate` works
on it. Both use the same lakehouse on the same machine at the same time.

## Settings

| Flag | Environment | Default |
|---|---|---|
| `--http` | | stdio |
| `--surface metron\|orchestrator` | | stdio: `metron`, HTTP: both |
| `--host` | `METRON_MCP_HTTP_HOST` | `127.0.0.1` |
| `--port` | `METRON_MCP_HTTP_PORT` | `8150` |
| `--health-port` | `METRON_MCP_HEALTH_PORT` | none |
| `--tokens-file` | `METRON_MCP_AUTH_TOKENS_FILE` | none; needed for HTTP |
| `--tls-cert`, `--tls-key`, `--tls-client-ca` | `METRON_TLS_CERT_FILE`, `METRON_TLS_KEY_FILE`, `METRON_TLS_CLIENT_CA_FILE` | none; all three or none |
| `--max-partitions-per-call` | `METRON_MCP_MAX_PARTITIONS_PER_CALL` | `24` |
| `--spill-bytes` | `METRON_MCP_SPILL_BYTES` | `2048`; `0`: never |
| `--consumers` | | `./consumers` |
| `--scope` (stdio only, may be repeated) | | `metron:read` |

`METRON_ROOT`, `METRON_ASSETS` and `METRON_RECEIPT_KEY` or `METRON_RECEIPT_KEY_FILE` are those of the other commands.
The server needs the key of the receipts only to promote. It has no use for the settings of S3, NATS and Praxis.

HTTP does not start (exit code 2, nothing listens) without a token file, with one that is empty, malformed or readable
by others, with some but not all TLS files, or on an address other than loopback without TLS. No flag turns this off.

`GET /health` needs no token: 200 `{"status": "ok"}`, or 503 if the catalog cannot be read. With TLS it needs a client
certificate like everything on that port. `--health-port` answers `/health`, and only that, in plain HTTP on the same host.

The MCP paths take only `POST`, without sessions, up to 1 MiB. A missing or wrong token gives 401. A renewed server
certificate is taken over within 30 seconds. A new client CA, changed assets or consumers need a restart.

## The token file

The format of Noesis. A token has 32 ASCII characters or more, and each `client_id` occurs once:

```json
{"<token>": {"client_id": "techne", "scopes": ["metron:read", "metron:materialize:economics"]}}
```

Only the owner may write the file, only owner and group may read it. A changed file counts at the next request. If the
change is broken, nobody gets in until it is mended.

| Scope | Allows |
|---|---|
| `metron:read` | every tool that changes nothing |
| `metron:materialize:<namespace>` | `execute_backfill`, `resume_failed_wave`, and `preview_transform_branch` of a table with a source |
| `metron:promote` | `promote_staged_snapshot` |
| `metron:circuit:reset` | `reset_circuit_breaker` |
| `metron:approve` | `decide_backfill`, for a backfill of another caller |

A namespace is the first directory below the assets directory, for example `economics`. `*` is all of them. A backfill
needs the scope for each of its tables. Another scope that begins with `metron:` is an error; others are ignored.

## Limits

- **Backfills.** `plan_backfill` gives a `plan_token`. It works once, for ten minutes, for the same caller, and only while
  definitions, snapshots, states of partitions, circuits and backfills of these tables are as they were. A restart voids it.
  With more partitions than `--max-partitions-per-call` it is `HELD`: nothing is built until another caller approves it with
  `decide_backfill`, or an operator with `metron backfill --approve`. `resume_failed_wave` refuses more than the limit. The
  limit is for a call: a caller may make several.
- **SQL.** Each query runs in a process of its own, with an empty environment: 10 seconds, 512 MB, 2 at a time, answers up
  to 1000 rows and 256 KiB. `cut_off` says what ended the answer. Only one SELECT over the named tables is taken, and
  DuckDB itself may open only their files, with its settings locked. The process runs as the same user as the server.
- **Previews** build in a temporary directory from at most 10,000 rows of each input, and delete it.
- **Quarantined rows** are scrubbed of secrets and personal data. Rows of published snapshots are shown as they are.
- **Answers.** One of more than `--spill-bytes` becomes a digest with the URI of a resource, `metron://answers/<id>`, which
  holds the whole answer. Only its caller can read it, for an hour, and not after a restart. The limit is for the JSON; the
  protocol sends it twice, as text and as structured content.

## The audit log

Each call of a tool that changes something is in `<root>/mcp-audit.jsonl` (mode 0600) and on stderr: `at`, `id`,
`caller`, `tool`, `arguments`, `outcome` (`started`, then `done` or `failed`; or `refused`), and `result` or `problem`.
If the line `started` cannot be written, nothing is changed. The file is never shortened by Metron.
