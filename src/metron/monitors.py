"""Whether published tables are well: the monitors that all packs share, set up by ``monitors.toml``.

    [[monitors]]
    asset = "registry"
    max_age_hours = 48      # since the source was last read without an error, or the table was published
    max_row_delta = 0.2     # how far the row count may move between two snapshots, up or down
    max_drift = 0.15        # how far the values of a number may move; measured as in wap/audit.py

The checks of a contract stop a bad table before it is published. A monitor looks at what was published, and stops
nothing. Its limits can be tighter, and it notices when nothing is published any more.

An alert opens once, and closes when its reason is gone. Both are events on ``metron.monitor.alert``, repeated until a
stream has taken them. ``<root>/_monitors.json`` holds the alerts that are open or not yet sent.
"""

from __future__ import annotations

import json
import tempfile
from collections.abc import Callable, Iterable, Mapping
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .catalog import Catalog, write_json
from .contract import Asset
from .delivery import ALERT
from .orchestrator.ledger import Ledger
from .wap import audit
from .wap.rows import literal, session

STATE = "_monitors.json"


def look(monitor: Mapping[str, Any], asset: Asset, catalog: Catalog, ledger: Ledger, now: datetime) -> dict[str, str]:
    """{what is watched: what is wrong with it}"""
    manifest, found = catalog.manifest(asset.id), {}
    limit = monitor.get("max_age_hours")
    if manifest is None:
        return {"freshness": "it was never published"} if limit else {}
    history = manifest["history"]
    if limit:
        seen = ledger.times().get(asset.id)
        good = datetime.fromisoformat(history[-1]["recorded_at"]).replace(tzinfo=UTC).timestamp()
        good = max(good, (seen["checked_at"] or 0) if seen else 0)
        if now.timestamp() - good > limit * 3600:  # without the age itself, which would be new in every round
            found["freshness"] = f"its last good run is more than {limit:g} hours old"
    if len(history) < 2:
        return found
    new, old = history[-1], history[-2]
    limit = monitor.get("max_row_delta")
    if limit is not None and abs(new["rows"] - old["rows"]) > limit * old["rows"]:
        found["rows"] = f"the row count went from {old['rows']} to {new['rows']}, {limit:.0%} is allowed"
    files = [catalog.directory(asset.id) / "snapshots" / e["snapshot_id"] / "data.parquet" for e in (new, old)]
    if "max_drift" in monitor and all(file.is_file() for file in files) and new["schema"]["version"] == old["schema"]["version"]:
        types = {c["name"]: c["type"] for c in old["schema"]["columns"]}
        there = {c["name"] for c in new["schema"]["columns"]}
        names = [c.name for c in asset.columns if c.name in there and c.name not in (*asset.key, asset.event_time)
                 and {c.type, types.get(c.name)} <= audit.NUMBERS]
        strict = replace(asset, max_drift=float(monitor["max_drift"]))
        with tempfile.TemporaryDirectory() as spill, session("512MB", 2, Path(spill)) as db:
            for name in names:
                checked = audit.drift(db, strict, name, *(f"read_parquet({literal(file)})" for file in files))
                if checked.problem:
                    found[f"drift:{name}"] = checked.problem
    return found


def watch(monitors: Iterable[Mapping[str, Any]], assets: Mapping[str, Asset], catalog: Catalog, ledger: Ledger,
          send: Callable[[dict[str, Any]], None] | None = None, now: datetime | None = None) -> dict[str, str]:
    """Look at every table, send what is new, and return it: {asset: what happened}."""
    now = now or datetime.now(UTC)
    path, at = catalog.root / STATE, now.replace(tzinfo=None).isoformat(timespec="seconds")
    before: dict[str, dict[str, Any]] = json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}
    alerts, happened = {key: dict(one) for key, one in before.items()}, dict[str, list[str]]()
    current = {f"{m['asset']}:{what}": (m["asset"], what, problem) for m in monitors if m["asset"] in assets
               for what, problem in look(m, assets[m["asset"]], catalog, ledger, now).items()}
    for key, (asset, what, problem) in current.items():
        if alerts.get(key, {}).get("state") != "OPEN":
            alerts[key] = {"contract": ALERT, "asset": asset, "watched": what, "state": "OPEN", "problem": problem,
                           "since": at, "sent": False}
            happened.setdefault(asset, []).append(f"alert: {problem}")
    for key, one in alerts.items():
        if one["state"] == "OPEN" and key not in current:
            one |= {"state": "CLOSED", "closed_at": at, "sent": False}
            happened.setdefault(one["asset"], []).append(f"alert over: {one['problem']}")
    for one in alerts.values():
        if send and not one["sent"]:
            try:
                send({k: v for k, v in one.items() if k != "sent"})
                one["sent"] = True
            except Exception as error:  # noqa: BLE001 - whatever the network says, the next round tries again
                happened.setdefault(one["asset"], []).append(f"alert not delivered: {error}")
    alerts = {key: one for key, one in alerts.items() if one["state"] == "OPEN" or send and not one["sent"]}
    if alerts != before:
        write_json(path, alerts)
    return {asset: "; ".join(said) for asset, said in happened.items()}
