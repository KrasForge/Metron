"""orchestrator-mcp: the state of partitions, backfills and circuits.

This server builds nothing. ``execute_backfill`` writes a backfill to the ledger, and ``metron orchestrate``
works on it. It needs the ``plan_token`` of a dry run: a random text that is known here for ten minutes, for
one use, one caller and one plan. It is void if anything the plan depends on has changed: definitions,
snapshots, the state of the partitions, circuits, or a backfill of the same tables. A restart forgets all
tokens.
"""

from __future__ import annotations

import hashlib
import json
import logging
import secrets
import shlex
import threading
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import islice
from typing import Any

from .. import cells
from ..catalog import CatalogError
from ..contract import ContractError
from ..orchestrator import backfill, circuit, explain, matrix, planner
from ..orchestrator.ledger import APPROVED, DONE, FAILED, REJECTED
from ..registry import Registry
from ..wap.hygiene import scrub
from .access import APPROVE, MATERIALIZE, READ, RESET, Caller, Denied
from .tools import Lake, Tool, number, spans, text

logger = logging.getLogger("metron.mcp")

VALID_SECONDS = 600
MOST_TOKENS = 1000
MOST_RUNS = 100
_changing = threading.Lock()  # between the check of a plan and its start nobody else starts one


@dataclass(frozen=True)
class Promise:
    caller: str
    until: float
    ids: str
    range: str
    chunk_size: int
    digest: str


_promises: dict[bytes, Promise] = {}


def partition_matrix(lake: Lake, caller: Caller, asset: str | None = None) -> dict[str, Any]:
    if asset:
        known = lake.asset(asset)
        caller.need_read(lake.namespaces[asset], known)
    found = matrix(lake.assets, lake.catalog, lake.ledger)
    found["assets"] = [
        row
        | {"namespace": lake.namespaces[row["asset"]], "runs": row["runs"][-MOST_RUNS:]}
        | ({"cut_off": f"{len(row['runs']) - MOST_RUNS} older runs"} if len(row["runs"]) > MOST_RUNS else {})
        for row in found["assets"]
        if asset in (None, row["asset"])
        and caller.may_read(lake.namespaces[row["asset"]], lake.assets.get(row["asset"]))
    ]
    names = reversed(lake.ledger.backfills())
    known_runs = (_short(backfill.status(lake.ledger, name)) for name in islice(names, 20))
    found["backfills"] = [
        run
        for run in known_runs
        if (asset is None or asset in run["assets"])
        and all(
            caller.may_read(lake.namespaces.get(a, a), lake.assets.get(a)) for a in run["assets"]
        )
    ]
    return found


def staleness(lake: Lake, caller: Caller, asset: str, partition: str | None = None) -> dict[str, Any]:
    known = lake.asset(asset)
    caller.need_read(lake.namespaces[asset], known)
    found = explain(lake.assets, lake.catalog, lake.ledger, asset, partition)
    return found | {
        "cells": [
            {"state": cell["state"], **spans(cell["partitions"]), "reasons": cell["reasons"]}
            for cell in found["cells"][:MOST_RUNS]
        ]
    }


def plan(lake: Lake, caller: Caller, assets: str, range: str = "..", chunk_size: int = 12) -> dict[str, Any]:
    found, digest = _look(lake, assets, range, chunk_size, _now())
    caller.need_read_assets(found["assets"], lake.namespaces, lake.assets)
    if not found["waves"]:
        raise ContractError(f"{range} names no partition")
    promise = Promise(caller.id, time.monotonic() + VALID_SECONDS, assets, range, chunk_size, digest)
    with _changing:
        for old in [key for key, one in _promises.items() if one.until < time.monotonic()]:
            del _promises[old]
        if len(_promises) >= MOST_TOKENS:
            raise CatalogError("too many plans are open; try again in some minutes")
        _promises[_key(token := secrets.token_urlsafe(32))] = promise
    missing = sorted(
        {
            lake.namespaces[key]
            for key in found["assets"]
            if not caller.may_build(lake.namespaces[key], lake.assets.get(key))
        }
    )
    problems = [f"needs the scope {MATERIALIZE}{name}" for name in missing]
    if found["blocked_by"]:
        problems.append(f"the circuit of {', '.join(found['blocked_by'])} is open")
    return {
        "assets": found["assets"],
        "partitions": found["partitions"],
        "waves": len(found["waves"]),
        "first_waves": [_cells(wave) for wave in found["waves"][:20]],
        "stale_afterwards": found["stale_afterwards"],
        "blocked_by": found["blocked_by"],
        "max_partitions_per_call": lake.max_partitions_per_call,
        "would_be_refused": problems,
        "needs_approval": found["partitions"] > lake.max_partitions_per_call,
        "plan_token": token,
        "valid_seconds": VALID_SECONDS,
    }


def execute(lake: Lake, caller: Caller, plan_token: str) -> dict[str, Any]:
    with _changing:
        promise = _promises.get(_key(plan_token))
        if promise is None or promise.caller != caller.id:
            raise Denied(
                "this plan_token is not known: it was used, it is not yours, or the server has restarted. "
                "Call plan_backfill"
            )
        del _promises[_key(plan_token)]
        if promise.until < time.monotonic():
            raise Denied("this plan_token is too old. Call plan_backfill again")
        now = _now()
        found, digest = _look(lake, promise.ids, promise.range, promise.chunk_size, now)
        caller.need_build_assets(found["assets"], lake.namespaces, lake.assets)
        if digest != promise.digest:
            raise Denied("the lakehouse has changed since this plan was made. Call plan_backfill again")
        held = caller.id if found["partitions"] > lake.max_partitions_per_call else None
        started = backfill.start(
            lake.assets, lake.catalog, lake.ledger, promise.ids, promise.range, promise.chunk_size, now, held
        )
    if held:
        extra: dict[str, Any] = {}
        try:
            card = backfill.escalate_held(lake.ledger, started["backfill"])
            extra["inbox_card"] = {
                "external_id": card["external_id"],
                "kind": card["kind"],
                "artifact_sha256": card["artifact_sha256"],
            }
        except OSError as error:
            logger.warning("failed to escalate held backfill %s to Modulo Inbox: %s", started["backfill"], error)
            extra["escalation_error"] = scrub(str(error))[:300]
        return _short(started) | extra | {
            "waits_for": f"more than {lake.max_partitions_per_call} partitions: somebody else has to approve it, "
            f"with decide_backfill or: {shlex.join(['metron', 'backfill', '--approve', started['backfill']])}",
        }
    return _short(started) | _who_builds(lake)


def resume(lake: Lake, caller: Caller, backfill_id: str) -> dict[str, Any]:
    with _changing:
        found = backfill.status(lake.ledger, backfill_id)
        if unknown := sorted(set(found["assets"]) - set(lake.namespaces)):
            raise ContractError(f"there is no asset {', '.join(unknown)} any more")
        caller.need_build_assets(found["assets"], lake.namespaces, lake.assets)
        if found["state"] != FAILED:  # so no wave can fail while this one looks
            raise CatalogError(
                f"{backfill_id} is {found['state']}: only one that has ended with failures is resumed"
            )
        failed = [wave for wave in found["waves"] if wave["state"] == FAILED]
        count = sum(len(keys) for wave in failed for keys in wave["cells"].values())
        if count > lake.max_partitions_per_call:
            raise Denied(
                f"{count} partitions failed, a call may build {lake.max_partitions_per_call}. "
                f"An operator can run: {shlex.join(['metron', 'backfill', '--resume', backfill_id])}"
            )
        return _short(backfill.resume(lake.ledger, backfill_id)) | _who_builds(lake)


def decide(
    lake: Lake,
    caller: Caller,
    backfill_id: str,
    approve: bool | None = None,
    reason: str | None = None,
    signoff: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if signoff is not None:
        decided = backfill.decide_with_signoff(lake.ledger, backfill_id, signoff)
        approved = decided["signoff"]["outcome"] == APPROVED
        if approve is not None and approve != approved:
            raise CatalogError("approve argument disagrees with the signed modulo.signoff-v1 outcome")
        return _short(decided) | ({"signoff": decided["signoff"]}) | (_who_builds(lake) if approved else {})
    if approve is None or reason is None or not reason.strip():
        raise CatalogError("say why; it is kept")
    lake.ledger.decide(backfill_id, APPROVED if approve else REJECTED, caller.id, scrub(reason.strip()))
    found = _short(backfill.status(lake.ledger, backfill_id))
    return found | (_who_builds(lake) if approve else {})


def reset(lake: Lake, caller: Caller, asset: str, reason: str) -> dict[str, Any]:
    if asset.startswith("pack:"):
        area = asset.removeprefix("pack:")
        targets = circuit.tripped_packs(lake.assets, lake.ledger).get(area, [])
        if not targets:
            raise CatalogError(f"no circuit of pack {area} is open")
        for target in targets:
            if target in lake.assets and (
                problems := Registry(lake.catalog).problems(
                    lake.asset(target), lake.catalog.manifest(target), register=False
                )
            ):
                raise CatalogError("its definition could not be published yet: " + scrub("; ".join(problems)))
    else:
        if asset not in lake.ledger.tripped():
            raise CatalogError(f"the circuit of {asset} is not open")
        if asset in lake.assets and (
            problems := Registry(lake.catalog).problems(
                lake.asset(asset), lake.catalog.manifest(asset), register=False
            )
        ):
            raise CatalogError("its definition could not be published yet: " + scrub("; ".join(problems)))
    return circuit.reset(
        lake.assets,
        lake.ledger,
        asset,
        f"{scrub(reason.strip())} ({caller.id}, MCP)" if reason.strip() else "",
    )


def _look(lake: Lake, ids: str, text: str, chunk_size: int, now: datetime) -> tuple[dict[str, Any], str]:
    """The plan, and a digest of it and of everything it depends on."""
    found = backfill.plan(lake.assets, lake.catalog, lake.ledger, ids, text, chunk_size, now)
    survey = planner.survey(lake.assets, lake.catalog, lake.ledger, now)
    chosen = set(found["assets"])
    runs = [backfill.status(lake.ledger, name) for name in lake.ledger.backfills()]
    state = [
        found,
        {
            key: [
                cells.code(lake.assets[key]),
                (lake.catalog.manifest(key) or {"current": None})["current"],
                {
                    part: [cell.state, cell.reasons, cell.code_sha256, cell.upstream_sha256]
                    for part, cell in survey[key].items()
                },
            ]
            for key in found["assets"]
        },
        [run for run in runs if run["state"] != DONE and chosen & set(run["assets"])],
    ]
    return found, hashlib.sha256(json.dumps(state, sort_keys=True).encode()).hexdigest()


def _who_builds(lake: Lake) -> dict[str, Any]:
    try:
        runs = time.time() - (lake.catalog.root / ".alive").stat().st_mtime < 900
    except OSError:
        runs = False
    return {
        "orchestrator": "it builds this between two rounds"
        if runs
        else "none has come round in the last 15 minutes: this stays queued until metron orchestrate runs"
    }


def _short(run: dict[str, Any]) -> dict[str, Any]:
    waves = [
        wave | {"cells": _cells(wave["cells"]), "problem": scrub(wave["problem"] or "") or None}
        for wave in run["waves"]
    ]
    failed = [wave for wave in waves if wave["state"] == FAILED]
    counts = {state: sum(w["state"] == state for w in waves) for state in sorted({w["state"] for w in waves})}
    return run | {"waves": counts, "failed_waves": failed[:20]}


def _cells(chosen: dict[str, list[str]]) -> dict[str, Any]:
    return {asset: spans(keys) for asset, keys in chosen.items()}


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def _key(token: str) -> bytes:
    return hashlib.sha256(token.encode("utf-8", "surrogatepass")).digest()


ASSET = text("asset id, for example eurostat_unemployment")

TOOLS = [
    Tool(
        "inspect_partition_matrix",
        "The state of every partition of every table (VERIFIED, STALE, MISSING, IN_FLIGHT, "
        "QUARANTINED, CIRCUIT_TRIPPED), neighbours with the same state as one run, and the last backfills.",
        READ,
        partition_matrix,
        {"asset": ASSET},
    ),
    Tool(
        "explain_staleness",
        "Why partitions of a table are not VERIFIED: the definition changed, what they read "
        "changed or is missing, the last run was refused, or a circuit is open.",
        READ,
        staleness,
        {"asset": ASSET, "partition": text("only this one, for example 2026-01")},
        ("asset",),
    ),
    Tool(
        "plan_backfill",
        "What a backfill would build, in how many waves, and which tables become stale by it. Starts "
        "nothing. The plan_token it returns is needed for execute_backfill.",
        READ,
        plan,
        {
            "assets": text("a,b+ (with + also every table that reads b)", 2000),
            "range": text("2024-01..2024-06, 2024, or .. for all; default: .."),
            "chunk_size": number("partitions in a wave", 1, 1000, 12),
        },
        ("assets",),
    ),
    Tool(
        "execute_backfill",
        "Start the backfill of a plan_token. The token works once, for a few minutes, and only "
        "while nothing has changed. With more partitions than a call may build it is HELD until somebody "
        "else approves it.",
        MATERIALIZE,
        execute,
        {"plan_token": text("from plan_backfill")},
        ("plan_token",),
        changes=True,
    ),
    Tool(
        "decide_backfill",
        "Approve or reject a backfill that is HELD. Not for one you asked for yourself. Accepts either "
        "local approve/reason or a Modulo modulo.signoff-v1 Ed25519 signoff receipt. What it would build "
        "is in inspect_partition_matrix.",
        APPROVE,
        decide,
        {
            "backfill_id": text("bf-...", 60),
            "approve": {"type": "boolean", "description": "false: reject it, for good"},
            "reason": text("why; it is kept", 500),
            "signoff": {
                "type": "object",
                "description": "optional Modulo modulo.signoff-v1 Ed25519 signed receipt envelope",
            },
        },
        ("backfill_id",),
        changes=True,
    ),
    Tool(
        "resume_failed_wave",
        "Build the failed waves of a backfill again; those that are done stay done.",
        MATERIALIZE,
        resume,
        {"backfill_id": text("bf-...", 60)},
        ("backfill_id",),
        changes=True,
    ),
    Tool(
        "reset_circuit_breaker",
        "Let a table and those below it go on after its source changed its shape. Do it when "
        "the change was looked at and the definition fits.",
        RESET,
        reset,
        {"asset": ASSET, "reason": text("why it may go on; it is kept", 500)},
        ("asset", "reason"),
        changes=True,
    ),
]
