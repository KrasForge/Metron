"""The circuit breaker: a source or a table that changed its shape stops everything below it, until a person looked.

Two things trip the circuit of an asset. A source no longer has a column, or one column is of another type in every
row. Or a table it reads was published with a breaking change, while its own query is the one written for the old
table: such a query may well run, and give euros as thousands of euros.

What was published before stays current and readable. ``reset`` needs a reason, which is kept. After it the same
change does not trip the circuit again.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from .. import cells
from ..catalog import Catalog, CatalogError
from ..compiler.graph import downstream, parents
from ..contract import Asset, breaking_changes
from ..delivery import TRIPPED
from ..integrations import ModuloInbox, NoesisSink, circuit_card
from .ledger import CLOSED, Ledger

#: Below so many rows, all of them being wrong may be a few bad values and no new shape.
ENOUGH_ROWS = 10


def of_run(receipt: Mapping[str, Any]) -> list[str]:
    """What is broken in the shape of a source, seen from a run that was refused."""
    if receipt["approved"] or "inputs" in receipt["source"]:
        return []
    columns = receipt["checks"].get("columns", {"passed": True})
    found = [columns["problem"]] if not columns["passed"] else []
    if receipt["rows_in"] < ENOUGH_ROWS:
        return found
    return found + [f"no row has a value of the right type: {rule}" for rule, count in receipt["rules"].items()
                    if ":not_" in rule and ":not_in_" not in rule and count == receipt["rows_in"]]


def of_upstream(asset: Asset, catalog: Catalog, coming: Mapping[str, Asset] | None = None) -> list[str]:
    """Breaking changes of the tables ``asset`` reads since it was built, if its query is still the same.

    ``coming``: definitions of tables that are built in the same wave; they are not published yet.
    """
    manifest = catalog.manifest(asset.id)
    if not asset.inputs or manifest is None:
        return []
    last = cells.read(catalog.directory(asset.id) / "snapshots" / manifest["current"])
    if cells.code(asset) not in {cell["code_sha256"] for cell in last.get("partitions", {}).values()}:
        return []
    read = {pin["asset"]: pin["snapshot_id"] for pin in last.get("source", {}).get("inputs", {}).values()}
    found = []
    for name in sorted(parents(asset) & set(read)):
        history = (catalog.manifest(name) or {"history": []})["history"]
        if was := next((e["schema"] for e in history if e["snapshot_id"] == read[name]), None):
            now = coming[name].schema() if coming and name in coming else history[-1]["schema"]
            found += [f"{name}: {change}" for change in breaking_changes(was, now)]
    return found


def trip(ledger: Ledger, asset: str, by: str, diff: list[str]) -> bool:
    """Open the circuit, unless somebody has accepted this very change."""
    known = ledger.circuits().get(asset)
    if known and known["state"] == CLOSED and known["diff"] == diff:
        return False
    ledger.trip(asset, by, "; ".join(diff), diff)
    return True


def pack_of(assets: Mapping[str, Asset], asset: str) -> str | None:
    """The pack area ``asset`` belongs to, or None for a standalone asset."""
    return assets[asset].pack if asset in assets else None


def stopped(assets: Mapping[str, Asset], asset: str) -> list[str]:
    """``asset``, any sibling tables in the same pack (METRON-INV-04), and everything downstream of them."""
    if asset not in assets:
        return [asset]
    pack = assets[asset].pack
    seeds = [asset]
    if pack:
        seeds.extend(key for key, item in assets.items() if item.pack == pack and key != asset)
    return downstream(assets, seeds)


def tripped_packs(assets: Mapping[str, Asset], ledger: Ledger) -> dict[str, list[str]]:
    """Every pack that currently has at least one open circuit: ``{pack_area: [asset_ids...]}``."""
    found: dict[str, list[str]] = {}
    for asset in ledger.tripped():
        if pack := pack_of(assets, asset):
            found.setdefault(pack, []).append(asset)
    return found


def reset(assets: Mapping[str, Asset], ledger: Ledger, asset: str, reason: str) -> dict[str, Any]:
    """Close the circuit of ``asset`` (or all open circuits of ``pack:<area>``); the next round builds them."""
    if not reason.strip():
        raise CatalogError("say why it may go on: --reason")
    cleaned = reason.strip()
    if asset.startswith("pack:"):
        area = asset.removeprefix("pack:")
        targets = tripped_packs(assets, ledger).get(area, [])
        if not targets:
            raise CatalogError(f"no circuit of pack {area} is open")
        released: list[str] = []
        for target in targets:
            ledger.close(target, cleaned)
            ledger.ask_again(target)
            for name in stopped(assets, target):
                if name not in released:
                    released.append(name)
        circuits = ledger.circuits()
        last = circuits[targets[-1]]
        return {
            "asset": asset,
            "pack": area,
            "reset_assets": targets,
            "released": released,
            **{k: v for k, v in last.items() if k in ("reason", "reset_reason", "reset_at")},
        }
    ledger.close(asset, cleaned)
    ledger.ask_again(asset)
    pack = pack_of(assets, asset)
    return {
        "asset": asset,
        **({"pack": pack} if pack else {}),
        "released": stopped(assets, asset),
        **{k: v for k, v in ledger.circuits()[asset].items() if k in ("reason", "reset_reason", "reset_at")},
    }


def event(assets: Mapping[str, Asset], row: Mapping[str, Any]) -> dict[str, Any]:
    asset = row["asset_id"]
    pack = pack_of(assets, asset)
    blocked = [name for name in stopped(assets, asset) if name != asset] if asset in assets else []
    return {
        "contract": TRIPPED,
        "asset": asset,
        **({"pack": pack} if pack else {}),
        "tripped_by": row["tripped_by"],
        "tripped_at": row["tripped_at"],
        "reason": row["reason"],
        "changes": row["diff"],
        "stopped": blocked,
    }


def escalate(
    assets: Mapping[str, Asset],
    row: Mapping[str, Any],
    *,
    modulo: ModuloInbox | None = None,
    noesis: NoesisSink | None = None,
) -> dict[str, Any]:
    """Escalate a tripped circuit breaker to Modulo Reviewer Inbox and Noesis alerts when configured."""
    asset = str(row["asset_id"])
    pack = pack_of(assets, asset)
    blocked = [name for name in stopped(assets, asset) if name != asset] if asset in assets else []
    card = circuit_card(assets, row, blocked)
    if modulo is not None:
        card = modulo.emit(card)
    if noesis is not None:
        noesis.push_alert(
            {
                "kind": "circuit_tripped",
                "area": pack,
                "asset": asset,
                "tripped_by": row["tripped_by"],
                "tripped_at": row["tripped_at"],
                "reason": row["reason"],
                "changes": list(row["diff"]),
                "stopped": blocked,
            }
        )
    return card
