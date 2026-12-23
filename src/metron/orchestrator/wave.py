"""A wave: some partitions of some tables that are built together and become current together, or not at all.

``run`` does it in this process, on a branch. For another program (Praxis) it is done in three steps:

    prepare()   <root>/_praxis/<wave>/ gets everything a build reads that can change: the definitions, the raw files
                of the sources, and which snapshots of other tables count
    step()      builds one table of it, in a sandbox without a network that can write only there
    adopt()     what was built and approved moves into the lakehouse, on a branch, which is then promoted

Only ``adopt`` signs and publishes, so a process in the sandbox needs no key, and nothing it does can move a pointer.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from collections.abc import Mapping
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import Any

from .. import cells, refinery
from ..catalog import Catalog, CatalogError, write_json
from ..compiler.graph import order, parents
from ..contract import Asset, load, save
from ..wap import receipts

HOME = "_praxis"
CONTRACT = "metron-wave-v1"
RECEIPT = "wap_receipt.json"
Cells = Mapping[str, list[str]]


class WaveError(CatalogError):
    """The wave published nothing. ``receipts`` holds those of the tables that were built, and of the refused one."""

    def __init__(self, problem: str, receipts: dict[str, dict[str, Any]] | None = None) -> None:
        super().__init__(problem)
        self.receipts = receipts or {}


def short(key: str) -> str:
    """A name for branches and directories."""
    return "wave-" + hashlib.sha256(key.encode()).hexdigest()[:20]


def run(assets: Mapping[str, Asset], catalog: Catalog, key: str, chosen: Cells, *, memory: str = "2GB",
        threads: int = 3) -> dict[str, dict[str, Any]]:
    """Build the wave on a branch of its own and promote it. Returns the receipts."""
    branch = _fresh_branch(catalog, key)
    found: dict[str, dict[str, Any]] = {}
    try:
        for asset in _in_order(assets, chosen):
            found[asset] = refinery.stage(assets[asset], catalog, branch, partitions=_given(assets[asset], chosen[asset]),
                                          memory=memory, threads=threads)
            if not found[asset]["approved"]:
                raise WaveError(f"{asset} was not published: " + "; ".join(found[asset]["problems"]), found)
        _promote(catalog, branch)
    finally:
        if branch in catalog.branches():
            catalog.drop(branch)
    return found


def prepare(assets: Mapping[str, Asset], catalog: Catalog, key: str, chosen: Cells, now: datetime, *,
            memory: str = "2GB", threads: int = 3) -> dict[str, Any]:
    """Pin everything the wave reads. After a crash the same key gives the same wave: nothing is fetched again."""
    home = catalog.root / HOME / short(key)
    if (home / "wave.json").is_file():
        return read(catalog, key)
    if home.exists():
        shutil.rmtree(home)
    steps = _in_order(assets, chosen)
    outside = sorted(set().union(*(parents(assets[a]) for a in steps)) - set(steps))
    wave: dict[str, Any] = {
        "contract": CONTRACT, "key": key, "now": now.isoformat(), "memory": memory, "threads": threads, "steps": {},
        "pins": {name: cells.pin(catalog, name).entry for name in outside}}
    for name in steps:
        asset, manifest = assets[name], catalog.manifest(name)
        there = home / "definitions" / name
        there.mkdir(parents=True)
        for file in ("asset.toml", "transform.sql"):
            if (asset.directory / file).is_file():
                shutil.copyfile(asset.directory / file, there / file)
        if not (there / "asset.toml").is_file():
            save(asset, there)
        if (asset.directory / "crosswalks").is_dir():
            shutil.copytree(asset.directory / "crosswalks", there / "crosswalks")
        partitions = _given(asset, chosen[name])
        step: dict[str, Any] = {"partitions": partitions, "commit": asset.commit,
                                "main": manifest["current"] if manifest else None,
                                "reads": sorted(parents(asset) & set(steps))}
        if not asset.inputs:
            (home / "raw").mkdir(exist_ok=True)
            plan = refinery.prepare(asset, catalog, now, partitions, pins=_pins(catalog, home, asset, wave))
            step |= {"partitions": plan.partitions, "fetched": refinery.fetch(asset, plan, home / "raw" / name)}
        wave["steps"][name] = step
        (home / "out" / name).mkdir(parents=True)
    write_json(home / "wave.json", wave)  # the last file: with it the wave is complete
    return wave


def read(catalog: Catalog, key: str) -> dict[str, Any]:
    path = catalog.root / HOME / short(key) / "wave.json"
    try:
        wave: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise CatalogError(f"there is no wave {key}: {error}") from error
    return wave


def step(catalog: Catalog, key: str, name: str, workspace: Path) -> dict[str, Any]:
    """Build one table of a prepared wave. A refused one is a result too: whoever verifies it decides."""
    wave, home = read(catalog, key), catalog.root / HOME / short(key)
    work, asset, todo = home / "out" / name, load(home / "definitions" / name), wave["steps"][name]
    for left in work.iterdir():  # of an attempt that was killed
        shutil.rmtree(left) if left.is_dir() else left.unlink()
    plan = refinery.prepare(asset, catalog, datetime.fromisoformat(wave["now"]), todo["partitions"],
                            pins=_pins(catalog, home, asset, wave))
    if not asset.inputs:
        plan.fetched = todo["fetched"]
        if receipts.file_sha256(home / "raw" / name) != plan.fetched["sha256"]:
            raise WaveError(f"{name}: the raw file is not the one that was fetched")
        os.symlink(home / "raw" / name, work / "raw")
    receipt = refinery.produce(asset, catalog, plan, work, wave["memory"], wave["threads"])
    text = json.dumps(receipt, indent=2, sort_keys=True).encode()
    (work / RECEIPT).write_bytes(text)
    (workspace / RECEIPT).write_bytes(text)
    return {"asset": name, "approved": receipt["approved"], "receipt_sha256": hashlib.sha256(text).hexdigest()}


def judge(catalog: Catalog, key: str, name: str, text: bytes) -> str | None:
    """Why the receipt of a step may not be published, or None. It is compared with the files, not only read."""
    work = catalog.root / HOME / short(key) / "out" / name
    try:
        receipt = json.loads(text)
        if (work / RECEIPT).read_bytes() != text:
            return "the receipt is not the one beside the table"
        if receipt["asset"] != name or receipt["contract"] != receipts.CONTRACT:
            return "the receipt is of something else"
        bad = [check for check, found in receipt["checks"].items() if found["passed"] is not True]
        if receipt["approved"] is not True or receipt["problems"] or bad or not receipt["checks"]:
            return "; ".join(receipt["problems"]) or "the receipt does not approve the table"
        if receipt["rows_in"] + receipt["carried"] != receipt["rows"] + receipt["quarantined"]:
            return "rows were lost"
        if receipts.file_sha256(work / "data.parquet") != receipt["files"]["data.parquet"]:
            return "the file is not the one that was audited"
    except (OSError, ValueError, KeyError, TypeError) as error:
        return f"the receipt cannot be read: {type(error).__name__}"
    return None


def adopt(catalog: Catalog, key: str, approved: Mapping[str, str]) -> dict[str, dict[str, Any]]:
    """Publish a wave. ``approved``: asset -> the digest of the receipt that was verified; every step has to be there.

    To repeat it after a crash is harmless.
    """
    signing, wave, home = receipts.signing_key(), read(catalog, key), catalog.root / HOME / short(key)
    found: dict[str, dict[str, Any]] = {}
    texts: dict[str, bytes] = {}
    for name in wave["steps"]:
        texts[name] = (home / "out" / name / RECEIPT).read_bytes() if name in approved else b""
        if hashlib.sha256(texts[name]).hexdigest() != approved.get(name):
            raise WaveError(f"{name}: nobody has verified this result")
        if problem := judge(catalog, key, name, texts[name]):
            raise WaveError(f"{name}: {problem}")
        found[name] = json.loads(texts[name])
    branch = _fresh_branch(catalog, key)
    new = [name for name, receipt in found.items() if receipt["status"] == "published"]
    if new and all(catalog.knows(name, found[name]["snapshot_id"]) for name in new):
        return found  # a process published it and died before it could say so
    heads = {name: (catalog.manifest(name) or {"current": None})["current"] for name in found}
    if moved := [name for name, todo in wave["steps"].items() if heads[name] != todo["main"]]:
        raise WaveError(f"main has moved since the wave was prepared: {', '.join(moved)}")
    catalog.create(branch)
    try:
        for name in wave["steps"]:
            found[name] = _settle(catalog.on(branch), home, name, found[name] | {"branch": branch}, signing,
                                  wave["steps"][name].get("commit"))
        _promote(catalog, branch)
    finally:
        if branch in catalog.branches():
            catalog.drop(branch)
    return found


def reject(catalog: Catalog, key: str, name: str) -> dict[str, Any] | None:
    """Keep the rejected rows and the receipt of a step that was refused, as a run in this process does."""
    home = catalog.root / HOME / short(key)
    try:
        receipt = json.loads((home / "out" / name / RECEIPT).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None  # it did not get that far
    return None if receipt["approved"] else _settle(catalog, home, name, receipt, receipts.signing_key())


def _settle(view: Catalog, home: Path, name: str, receipt: dict[str, Any], key: bytes | None,
            commit: str | None = None) -> dict[str, Any]:
    out = home / "out" / name
    with view.writing(name), refinery.staging(view, name) as work:
        for file in ("data.parquet", "quarantine.parquet"):
            if (out / file).exists():
                os.link(out / file, work / file)
        asset = replace(load(home / "definitions" / name), commit=commit)
        receipt = refinery.settle(asset, view, receipt, work, key)
        if receipt["status"] == "published":
            view.publish(name, receipt)
    return receipt


def discard(catalog: Catalog, key: str) -> None:
    """The wave is over, however it ended."""
    shutil.rmtree(catalog.root / HOME / short(key), ignore_errors=True)


def _in_order(assets: Mapping[str, Asset], chosen: Cells) -> list[str]:
    return [name for name in order(assets) if name in chosen]


def _given(asset: Asset, partitions: list[str]) -> list[str] | None:
    """An empty list: the run finds out by itself what is new."""
    return partitions if asset.partitions and partitions else None


def _pins(catalog: Catalog, home: Path, asset: Asset, wave: dict[str, Any]) -> dict[str, cells.Pin]:
    found = {}
    for name in parents(asset):
        if name in wave["pins"]:
            there = catalog.directory(name) / "snapshots" / wave["pins"][name]["snapshot_id"]
            found[name] = cells.Pin(cells.read(there) | wave["pins"][name], there / "data.parquet")
        else:
            out = home / "out" / name
            receipt = json.loads((out / RECEIPT).read_text(encoding="utf-8"))
            found[name] = cells.Pin(receipt, out / "data.parquet")
    return found


def _fresh_branch(catalog: Catalog, key: str) -> str:
    branch = short(key)
    if branch in catalog.branches():  # a process died in the middle
        catalog.drop(branch)
    return branch


def _promote(catalog: Catalog, branch: str) -> None:
    if catalog.branches()[branch]:  # empty: every table is what main has
        refinery.promote(catalog, branch)
