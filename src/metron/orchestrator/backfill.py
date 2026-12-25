"""Backfills: a range of partitions, in waves that each become current at once or not at all.

A backfill is written to the ledger before it starts. Each wave is a chunk of partitions of the chosen tables. One
that fails leaves the others alone; ``resume`` repeats only those. Tables below that were not chosen are not part of
it: the orchestrator finds them stale afterwards and builds what really changed.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from .. import signoff
from ..catalog import Catalog, CatalogError
from ..compiler.graph import downstream, order, parents
from ..contract import Asset, ContractError
from ..integrations import ModuloInbox, backfill_card
from ..partitions import WHOLE, within
from ..trusted_keys import TrustedKeyRing
from . import circuit, planner
from .ledger import APPROVED, DONE, FAILED, HELD, QUEUED, REJECTED, Ledger


def select(assets: Mapping[str, Asset], text: str) -> list[str]:
    """``a,b+``: a, b and everything that reads b, in the order they are built."""
    usable, wrong = planner.complete(assets)
    found: set[str] = set()
    for item in filter(None, (part.strip() for part in text.split(","))):
        key = item.removesuffix("+")
        if key not in usable:
            raise ContractError(f"{key}: {wrong.get(key, 'there is no such asset')}")
        found |= set(downstream(usable, [key])) if item.endswith("+") else {key}
    if not found:
        raise ContractError("name at least one asset")
    return [key for key in order(usable) if key in found]


def cells(assets: Mapping[str, Asset], ids: list[str], text: str, now: datetime) -> dict[str, list[str]]:
    """The partitions of ``ids`` in the range; a table without partitions counts as a whole."""
    found = {key: within(assets[key].partitions, planner.partitions(assets[key], now), text) for key in ids}
    return {key: keys for key, keys in found.items() if keys}


def plan(assets: Mapping[str, Asset], catalog: Catalog, ledger: Ledger, ids: str, text: str = "..",
         chunk_size: int = 12, now: datetime | None = None) -> dict[str, Any]:
    """What ``start`` would do. Nothing is written."""
    now = now or datetime.now(UTC).replace(tzinfo=None)
    if chunk_size < 1:
        raise ContractError("a chunk has at least one partition")
    names = select(assets, ids)
    usable, _ = planner.complete(assets)
    chosen = cells(usable, names, text, now)
    parts = {key: keys for key, keys in chosen.items() if usable[key].partitions}
    shapes = {json.dumps([s.by, s.values]) for key in parts if (s := usable[key].partitions)}
    if len(shapes) > 1:
        raise ContractError("these tables are partitioned in different ways: backfill them one after the other")
    every = sorted(set().union(*parts.values())) if parts else []
    if parts and (spec := usable[next(iter(parts))].partitions) and spec.values:
        every = [value for value in spec.values if value in every]
    waves: list[dict[str, list[str]]] = []
    for start in range(0, len(every), chunk_size):
        chunk = set(every[start:start + chunk_size])
        waves.append({key: kept for key, keys in parts.items() if (kept := [k for k in keys if k in chunk])})
    whole = [key for key in chosen if key not in parts]
    # A table without partitions is built once: before the others if one of them reads it, else after them.
    above = {key for key in whole if any(key in parents(usable[p]) for p in parts)}
    if first := {key: [WHOLE] for key in whole if key in above}:
        waves.insert(0, first)
    if last := {key: [WHOLE] for key in whole if key not in above}:
        waves.append(last)
    tripped = ledger.tripped()
    return {"assets": names, "range": text, "chunk_size": chunk_size, "waves": waves,
            "partitions": sum(len(keys) for one in waves for keys in one.values()),
            "stale_afterwards": [k for k in downstream(usable, names) if k not in names],
            "blocked_by": sorted({t for t in tripped if set(names) & set(circuit.stopped(usable, t))} if tripped else [])}


def start(assets: Mapping[str, Asset], catalog: Catalog, ledger: Ledger, ids: str, text: str = "..",
          chunk_size: int = 12, now: datetime | None = None, held_for: str | None = None) -> dict[str, Any]:
    """Queue a backfill. The orchestrator works on it: the one that runs, or ``metron backfill`` itself.

    ``held_for``: who asks for it, if somebody else has to approve it first.
    """
    found = plan(assets, catalog, ledger, ids, text, chunk_size, now)
    if found["blocked_by"]:
        raise CatalogError(f"the circuit of {', '.join(found['blocked_by'])} is open: see metron circuit")
    if not found["waves"]:
        raise ContractError(f"{text} names no partition")
    key = f"bf-{datetime.now(UTC):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"
    ledger.queue(key, found["assets"], text, found["waves"], held_for)
    return status(ledger, key)


def escalate_held(ledger: Ledger, key: str, *, modulo: ModuloInbox | None = None) -> dict[str, Any]:
    """Build (and optionally emit to Modulo Reviewer Inbox) the approval card for a HELD backfill."""
    run = status(ledger, key)
    if run["state"] != HELD:
        raise CatalogError(f"{key} is {run['state']}, not HELD")
    card = backfill_card(run)
    sink = modulo if modulo is not None else ModuloInbox.from_environment()
    if sink is not None:
        card = sink.emit(card)
    return card


def decide_with_signoff(
    ledger: Ledger,
    key: str,
    envelope: Mapping[str, Any],
    *,
    trusted_keys: TrustedKeyRing | Mapping[str, bytes] | None = None,
    verify_artifact: bool = False,
) -> dict[str, Any]:
    """Approve or reject a HELD backfill using a verified ``modulo.signoff-v1`` Ed25519 receipt."""
    run = status(ledger, key)
    expected_artifact = backfill_card(run)["artifact_sha256"] if verify_artifact else None
    verified = signoff.verify(
        envelope,
        trusted_keys,
        expected_source="metron",
        expected_kind="large_backfill",
        expected_external_id=key,
        expected_artifact_sha256=expected_artifact,
    )
    decision = APPROVED if verified.outcome == "APPROVED" else REJECTED
    reason = f"{verified.rationale} [Modulo receipt {verified.receipt_id}]"
    ledger.decide(
        key,
        decision,
        verified.principal,
        reason,
        signoff={
            "receipt_id": verified.receipt_id,
            "key_id": verified.key_id,
            "digest": verified.digest,
            "envelope": dict(envelope),
        },
    )
    return status(ledger, key) | {"signoff": verified.as_dict()}


def status(ledger: Ledger, key: str) -> dict[str, Any]:
    run, waves = ledger.backfill(key)
    states = [w["state"] for w in waves]
    state = QUEUED if any(s not in (DONE, FAILED) for s in states) else FAILED if FAILED in states else DONE
    if HELD in states:
        state = HELD
    asked = ledger.approval(key)
    receipt = ledger.signoff(key)
    return {"backfill": key, **({"approval": asked} if asked else {}),
            **({"signoff_receipt_id": receipt["receipt_id"]} if receipt else {}),
            "assets": json.loads(run["target_assets"]), "range": run["range_expr"], "state": state,
            "waves": [{"number": w["number"], "state": w["state"], "attempts": w["attempt"], "problem": w["problem"],
                       "cells": json.loads(w["cells"])} for w in waves]}


def resume(ledger: Ledger, key: str) -> dict[str, Any]:
    """Queue the failed waves of a backfill again. Those that are done stay done."""
    ledger.backfill(key)  # raises if there is none
    if (asked := ledger.approval(key)) and asked["decision"] != APPROVED:
        raise CatalogError(f"{key} was not approved")
    ledger.requeue(key)
    return status(ledger, key)
