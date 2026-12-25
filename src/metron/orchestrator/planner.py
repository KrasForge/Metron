"""The state of every partition: is it there, and was it made of what it would be made of now?

A partition is VERIFIED if the digests of its definition and of what it read are the present ones. The comparison is
by content: if a table is built again and its rows are the same, nothing that reads it is stale. So the subgraph
that is built is the smallest one, and it is known for certain only when the tables above are done. Until then a
partition below a stale one counts as STALE too, with ``pending`` in its reason.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import groupby
from typing import Any

from .. import cells
from ..catalog import Catalog
from ..compiler.graph import downstream, order, parents
from ..contract import Asset, ContractError
from ..partitions import WHOLE
from . import circuit as breaker
from .ledger import QUARANTINED, VERIFIED, Ledger

MISSING, STALE, IN_FLIGHT, CIRCUIT_TRIPPED = "MISSING", "STALE", "IN_FLIGHT", "CIRCUIT_TRIPPED"
#: A source is asked again when this much of the lag that is allowed is used up; the rest is for the builds.
SHARE_OF_LAG = 0.75


@dataclass(frozen=True)
class Cell:
    state: str
    reasons: tuple[dict[str, Any], ...] = ()
    ready: bool = True  # False: a table or a partition it reads is not there
    code_sha256: str = ""
    upstream_sha256: str = ""


Survey = dict[str, dict[str, Cell]]


def complete(assets: Mapping[str, Asset]) -> tuple[dict[str, Asset], dict[str, str]]:
    """The assets that can be ordered, and why the others cannot."""
    found: dict[str, Asset] = {}
    while more := {k: a for k, a in assets.items() if k not in found and parents(a) <= set(found)}:
        found |= more
    wrong = {}
    for key in sorted(set(assets) - set(found)):
        missing = sorted(parents(assets[key]) - set(assets))
        waits = sorted(parents(assets[key]) - set(found))
        wrong[key] = (f"it reads {', '.join(missing)}, which no definition describes" if missing else
                      f"it reads {', '.join(waits)}, which cannot be built, or they read each other in a circle")
    return found, wrong


def partitions(asset: Asset, now: datetime) -> list[str]:
    return asset.partitions.keys(now) if asset.partitions else [WHOLE]


def state(asset: Asset, catalog: Catalog, ledger: Ledger, now: datetime) -> dict[str, Cell]:
    """The partitions of one asset against the tables it reads as they are now."""
    keys, code, facts = partitions(asset, now), cells.code(asset), ledger.facts(asset.id)
    made: dict[str, dict[str, Any]] = {}
    if manifest := catalog.manifest(asset.id):
        last = cells.read(catalog.directory(asset.id) / "snapshots" / manifest["current"])
        shape = asset.partitions.shape() if asset.partitions else None
        made = last.get("partitions", {}) if last.get("partitioned_by") == shape else {}
        if not made and not shape:  # from before there were partitions
            made = {WHOLE: {"sha256": manifest["history"][-1]["data_sha256"], "code_sha256": "", "upstream_sha256": ""}}
    pins = cells.pins(catalog, asset)
    if pins is None:
        gone = [{"kind": "upstream", "asset": p, "missing": True}
                for p in sorted(parents(asset)) if catalog.manifest(p) is None]
        return {key: Cell(MISSING, ({"kind": "missing"}, *gone), ready=False, code_sha256=code) for key in keys}
    found = {}
    for key in keys:
        up, there, fact = cells.upstream(asset, key, pins), made.get(key), facts.get(key)
        holes = [other for name, other in sorted(asset.inputs.items()) if asset.partitions
                 and name in asset.partitions.same and key not in pins[other].receipt.get("partitions", {})]
        reasons: list[dict[str, Any]] = []
        if fact and fact["state"] == QUARANTINED and (fact["code_sha256"], fact["upstream_digest"]) == (code, up):
            found[key] = Cell(QUARANTINED, ({"kind": "quarantined", "problem": fact["problem"], "at": fact["updated_at"]},),
                              code_sha256=code, upstream_sha256=up)
            continue
        if there is None:
            reasons.append({"kind": "missing"})
        else:
            known = [(there["code_sha256"], there["upstream_sha256"])]
            # A run that found the same rows published nothing, so the receipt still names what it was made of before.
            if fact and fact["state"] == VERIFIED and fact["data_sha256"] == there["sha256"]:
                known.append((fact["code_sha256"], fact["upstream_digest"]))
            if (code, up) not in known:
                was = known[-1]
                reasons += [{"kind": "code", "was": was[0], "is": code}] if was[0] != code else []
                reasons += [{"kind": "upstream", "was": was[1], "is": up, "assets": sorted(parents(asset))}] \
                    if was[1] != up else []
        reasons += [{"kind": "upstream", "asset": other, "missing": True} for other in holes]
        name = MISSING if there is None else STALE if reasons else VERIFIED
        found[key] = Cell(name, tuple(reasons), ready=not holes, code_sha256=code, upstream_sha256=up)
    return found


def survey(assets: Mapping[str, Asset], catalog: Catalog, ledger: Ledger, now: datetime | None = None) -> Survey:
    """The state of every partition of every asset, in the order they are built."""
    now = now or datetime.now(UTC).replace(tzinfo=None)
    usable, _ = complete(assets)
    running, found, stopped = ledger.running(), Survey(), circuits(usable, ledger)
    for key in order(usable):
        asset, mine = usable[key], state(usable[key], catalog, ledger, now)
        same = {asset.inputs[n] for n in asset.partitions.same} if asset.partitions else set()
        for part, cell in mine.items():
            waits = [p for p in sorted(parents(asset)) if any(
                c.state in (STALE, IN_FLIGHT) for k, c in found[p].items() if p not in same or k == part)]
            if key in stopped:
                mine[part] = Cell(CIRCUIT_TRIPPED, stopped[key], ready=False)
            elif {(key, part), (key, "")} & running:
                mine[part] = Cell(IN_FLIGHT, cell.reasons)
            elif cell.state == VERIFIED and waits:
                mine[part] = Cell(STALE, tuple({"kind": "upstream", "asset": p, "pending": True} for p in waits))
        found[key] = mine
    return found


def circuits(assets: Mapping[str, Asset], ledger: Ledger) -> dict[str, tuple[dict[str, Any], ...]]:
    """Every asset that an open circuit stops (including same-pack siblings and downstream), with the reasons."""
    found: dict[str, tuple[dict[str, Any], ...]] = {}
    for open_, row in ledger.tripped().items():
        pack = breaker.pack_of(assets, open_)
        reason: dict[str, Any] = {
            "kind": "circuit",
            "asset": open_,
            "problem": row["reason"],
            "at": row["tripped_at"],
            **({"pack": pack} if pack else {}),
        }
        for key in breaker.stopped(assets, open_) if open_ in assets else []:
            found[key] = (*found.get(key, ()), reason)
    return found


# How often a source is asked

def demands(assets: Mapping[str, Asset]) -> dict[str, float]:
    """asset -> the largest lag in seconds that it or a table below it allows, found from the leaves upwards."""
    found = {k: a.max_lag_minutes * 60 for k, a in assets.items() if a.max_lag_minutes}
    for key in reversed(order(assets)):
        for parent in parents(assets[key]) if key in found else ():
            found[parent] = min(found[key], found.get(parent, found[key]))
    return found


def interval(asset: Asset, demand: float | None, every_minutes: float) -> float | None:
    """Seconds between two looks at a source. None: only its sensor says when."""
    every = asset.schedule.get("every_minutes")
    if every is None and demand is None:
        return None if asset.sensor else every_minutes * 60
    wanted = [float(every) * 60] if every is not None else []
    return min(wanted + ([demand * SHARE_OF_LAG] if demand is not None else []))


def freshness(assets: Mapping[str, Asset], ledger: Ledger, now: float) -> dict[str, dict[str, Any]]:
    """For each asset with a demand: how old its oldest source may be, and how old it is."""
    times, wanted, sources = ledger.times(), demands(assets), dict[str, set[str]]()
    for key in order(assets):
        above = parents(assets[key])
        sources[key] = set().union(*(sources[p] for p in above)) if above else {key}
    found = {}
    for key, lag in sorted(wanted.items()):
        checked = [times[s]["checked_at"] if s in times else None for s in sources[key]]
        known = [c for c in checked if c is not None]
        age = now - min(known) if len(known) == len(checked) else None
        found[key] = {"max_lag_seconds": lag, "lag_seconds": age, "fresh": age is not None and age <= lag}
    return found


# For people and programs: everything below is ready for JSON

def matrix(assets: Mapping[str, Asset], catalog: Catalog, ledger: Ledger, now: datetime | None = None) -> dict[str, Any]:
    """The state of every partition, neighbours with the same state in one run of ``count``."""
    now = now or datetime.now(UTC).replace(tzinfo=None)
    usable, wrong = complete(assets)
    fresh = freshness(usable, ledger, now.replace(tzinfo=UTC).timestamp())
    rows = []
    for key, found in survey(assets, catalog, ledger, now).items():
        spec, runs = assets[key].partitions, []
        for name, group in groupby(found.items(), key=lambda item: item[1].state):
            keys = [part for part, _ in group]
            runs.append({"state": name, "from": keys[0], "to": keys[-1], "count": len(keys)})
        rows.append({"asset": key, "partitions": spec.shape() if spec else None, "runs": runs}
                    | ({"freshness": fresh[key]} if key in fresh else {}))
    return {"at": now.isoformat(timespec="seconds"), "assets": rows, "problems": wrong}


def explain(assets: Mapping[str, Asset], catalog: Catalog, ledger: Ledger, asset: str, partition: str | None = None,
            now: datetime | None = None) -> dict[str, Any]:
    """Why a partition (default: each one that is not VERIFIED) has the state it has, and what waits for it."""
    if asset not in assets:
        raise ContractError(f"there is no asset {asset}")
    usable, wrong = complete(assets)
    if asset in wrong:
        raise ContractError(f"{asset}: {wrong[asset]}")
    found = survey(assets, catalog, ledger, now)[asset]
    if partition is not None and partition not in found:
        raise ContractError(f"{asset} has no partition {partition}")
    shown = {k: c for k, c in found.items() if k == partition or partition is None and c.state != VERIFIED}
    # Many partitions with one reason are one entry.
    grouped: dict[str, dict[str, Any]] = {}
    for key, cell in shown.items():
        reasons = [r | {"text": _words(asset, r)} for r in cell.reasons]
        same = json.dumps([cell.state, [r["text"] for r in reasons]])
        grouped.setdefault(same, {"state": cell.state, "partitions": [], "reasons": reasons})["partitions"].append(key)
    return {"asset": asset, "partitions": len(found), "verified": sum(c.state == VERIFIED for c in found.values()),
            "cells": list(grouped.values()), "read_by": downstream(usable, [asset])[1:]}


def _words(asset: str, reason: Mapping[str, Any]) -> str:
    kind = reason["kind"]
    if kind == "code":
        return "the definition changed: its SQL, source, columns or partitions"
    if kind == "missing":
        return "it was never built"
    if kind == "quarantined":
        return f"the last run was refused: {reason['problem']}"
    if kind == "circuit":
        return f"the circuit of {reason['asset']} is open: {reason['problem']}"
    if reason.get("pending"):
        return f"{reason['asset']} is to be built first; if its rows stay the same, {asset} is not"
    if reason.get("missing"):
        return f"{reason['asset']} does not have what it reads yet"
    return f"the rows it read have changed ({', '.join(reason['assets'])})"
