---
type: Operations
title: Deployment
description: The container image, the Compose stack with its seccomp and AppArmor profiles, the two resource profiles, health checks, delivery to S3 and NATS, and what to back up.
tags: [deployment, docker, compose, apparmor, bubblewrap, operations]
verified:
  - by: openwiki/0.11.0
    at: 2026-12-23T21:23:43.898Z
sources:
  - id: openwiki-source-164e2da859b5277df81c7d94
    resource: repo://.github/workflows/ci.yml
  - id: openwiki-source-6f5d0d2ce650448ea4bb2ac4
    resource: repo://.github/workflows/image.yml
  - id: openwiki-source-0088162a7df6c86f47d96146
    resource: repo://deploy/compose/.env.compact
  - id: openwiki-source-1c3727d5e46778bed363e5dd
    resource: repo://deploy/compose/.env.expanded
  - id: openwiki-source-ae8fed6f87684daa5f57ed22
    resource: repo://deploy/compose/apparmor-metron
  - id: openwiki-source-37ae6cb58f1395d567e0e177
    resource: repo://deploy/compose/compose.yaml
  - id: openwiki-source-bb1ebe868e35e9e500714501
    resource: repo://Dockerfile
  - id: openwiki-source-7c8480bcc7cb685f2ecea5c6
    resource: repo://src/metron/cli.py
  - id: openwiki-source-6a9aab10d7cc513093f38051
    resource: repo://src/metron/delivery.py
  - id: openwiki-source-629ed4c3c6b41b2f9238a842
    resource: repo://src/metron/orchestrator/ledger.py
  - id: openwiki-source-9e2abfa3c2c3ed8cd919a43d
    resource: repo://src/metron/orchestrator/loop.py
generated: { by: "claude-code", at: "2026-12-23T21:23:43.898Z" }
---

# Deployment

Metron is one program, `metron`, and one directory, `METRON_ROOT`. The service is `metron orchestrate`, one process for each
lakehouse. The MCP server is a second, optional process; see [MCP servers](../integrations/mcp-servers.md).

## The image

The `Dockerfile` starts from a Python image pinned by digest and installs Metron with the extras `s3`, `nats` and `server`, a
fixed DuckDB version, and Bubblewrap for the Python code of packs. It loads the DuckDB extensions for DuckLake at build time.
DuckDB would otherwise download them at the first use.

It runs as the user 1000. The shipped tables and consumers lie in `/opt/metron`. `METRON_ROOT` is `/state`, the only place it
writes to besides `/tmp`, so the file system can be read-only. The default command is `metron list`.

There is no `git` in the image. Set `METRON_PACK_COMMIT` to the commit of the packs, or manifests cannot name it.

## Compose on one host

```bash
sudo install -d -o 1000 -g 1000 /srv/metron     # DATA_DIR: it must exist and belong to the user 1000
cd deploy/compose
PACKS_DIR=/path/to/packs DATA_DIR=/srv/metron docker compose --env-file .env.compact up -d
```

The service `metron-worker` runs `metron orchestrate`. `PACKS_DIR` is mounted read-only; without it, the demo pack is used.
Set `METRON_ASSETS=/opt/metron/assets` to build the shipped tables too. Another container can mount `DATA_DIR` read-only and
read the tables. DuckLake is on, so DuckDB finds them by name.

Two files hold the resources:

| | `.env.compact` | `.env.expanded` |
|---|---|---|
| For a host with | 8 cores and 15 GB that does other work | 16 cores and 64 GB or more |
| Container memory | 3500 MB | 16 GB |
| DuckDB memory for each worker | 2.5 GB | 4 GB |
| Threads for each worker | 3 | 4 |
| Workers | 1 | 3 |
| CPUs | 3 | 12 |

The limit of DuckDB is for each worker, so workers × memory must stay below the memory of the container. Swap is off: a build
that needs too much fails, and the host stays usable. Compose stops with an error if no env file is given.

### The sandbox inside the container

The container has no capabilities, no new privileges, a read-only file system, and a limit of 256 processes. Bubblewrap must
still build a sandbox in it for `connector.py` and `hooks.py` ([packs](../workflows/packs.md#python-in-a-pack)). Docker's
default profiles forbid that, so two profiles come with the stack:

- `seccomp.json` is Docker's default plus `clone`, `unshare`, `mount`, `umount2` and `pivot_root`.
- `apparmor-metron` is Docker's default plus mounts, `pivot_root` and user namespaces.

Because there are no capabilities, these calls work only inside a new user namespace. A container may not mount `/proc`, so
`METRON_PACK_SANDBOX` is `no-proc`, and the code of a pack has no `/proc`.

**On a host with AppArmor (Debian, Ubuntu), load the profile once, as root, before the first start.** Without it the
container does not start:

```bash
sudo cp deploy/compose/apparmor-metron /etc/apparmor.d/metron-container
sudo apparmor_parser -r /etc/apparmor.d/metron-container
```

Docker ignores the setting on hosts without AppArmor.

## Health

`metron alive --within SECONDS` exits with 0 if the loop touched `<root>/.alive` recently. Compose asks each minute and allows
1800 seconds, because one long build is not a failure. `metron doctor` is the thorough check: it reads each definition, table and
database, compares row counts and digests with the receipts, and exits with 1 if something is wrong.

`SIGTERM` lets a running build end; its result is delivered after the restart. After a crash the next process takes over
what was unfinished.

## Delivery

After a publication two optional things follow. Both are repeated in the next rounds until they worked:

| Setting | What happens |
|---|---|
| `METRON_S3_BUCKET`, `METRON_S3_ENDPOINT`, `AWS_*` | the snapshot is copied to the bucket, and its manifest last |
| `METRON_NATS_URL`, `METRON_NATS_STREAM` | an event on `metron.asset.materialized` |

The manifest comes last, so a reader of the bucket never sees a table that is not complete. `<root>/<asset>/delivered.json`
remembers the last snapshot that was delivered. Events have a message id, so a repeated one is harmless. Open circuits go to
`metron.circuit.tripped` and alerts to `metron.monitor.alert`. A stream must have these subjects, or the events stay pending.

## Settings of the process

| Variable | Meaning | Default |
|---|---|---|
| `METRON_ROOT` | the lakehouse | `lakehouse` |
| `METRON_ASSETS`, `METRON_PACKS` | more directories, separated by `:` | none; packs also `/srv/packs` if it exists |
| `METRON_DUCKDB_MEM`, `METRON_THREADS`, `METRON_MAX_WORKERS` | for each build; tables at a time | `2GB`, `3`, `1` |
| `METRON_RECEIPT_KEY` or `METRON_RECEIPT_KEY_FILE` | signs [receipts](../architecture/publish-gate.md#receipts) | unsigned |
| `METRON_DUCKLAKE` | `on`: keep a [DuckLake catalog](../architecture/storage-and-catalog.md#ducklake) | off |
| `METRON_EVIDENCE_DIR` | snapshots that evidence bundles name are never deleted | none |
| `METRON_PRAXIS_URL`, `METRON_PRAXIS_TOKEN`, `METRON_PRAXIS_PROGRAM` | run [waves on a Praxis host](../workflows/orchestration.md#praxis) | in this process |

Definitions are read once, at the start. Restart the service after you change them.

## Keep and delete

The truth is `METRON_ROOT`: `catalog.db`, the snapshots with their receipts, and the quarantine. Back up all of it together.
`orchestrator.db` can be lost: then the sources are asked once more. Old snapshots stay until `metron compact --apply` runs;
nothing does that by itself. See [expiry](../architecture/storage-and-catalog.md#expiry).

## CI

`ci.yml` runs ruff, mypy and the tests on the oldest and the newest supported Python (3.11 and 3.14). A second job loads the
AppArmor profile on the runner and builds the demo pack inside the Compose stack. It also checks that the container cannot
write to kernel settings. `image.yml` uses the publish workflow of [Oikos](https://github.com/KrasForge/Oikos): it builds and
tests the image on pull requests, and on `main` also pushes, signs and describes it. The cluster admits only such images.
