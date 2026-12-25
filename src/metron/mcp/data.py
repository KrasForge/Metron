"""metron-mcp: tables, their contracts and what is in them."""

from __future__ import annotations

import json
import re
import time
from collections.abc import Mapping
from dataclasses import replace
from typing import Any

import duckdb

from .. import cells, chora_hydrator, refinery
from ..catalog import QUARANTINE, CatalogError
from ..compiler.graph import downstream, order
from ..contract import NAME, TYPES, Asset, Column, ContractError
from ..orchestrator import planner
from ..registry import Registry
from ..wap import receipts
from ..wap.hygiene import scrub
from . import sandbox
from .access import PROMOTE, READ, Caller, Denied
from .tools import Lake, Tool, number, text

LONGEST_VALUE = 500
#: The orchestrator builds a wave on a branch with such a name, and promotes it when all its tables are done.
OF_A_WAVE = re.compile("wave-[0-9a-f]{20}")
RULES = [
    ("breaking: a column that is gone, another unit, a narrower type, another key, "
    "a required column that may be empty"),
    "a breaking change needs a higher version and crosswalks/<from>-<to>.toml beside asset.toml",
    "integer to number, date to timestamp and new columns are no breaking changes",
    "a published schema and a published snapshot never change",
]


def list_assets(lake: Lake, caller: Caller, asset: str | None = None) -> dict[str, Any]:
    from ..compiler.plan import compile_assets

    usable, wrong = planner.complete(lake.assets)
    if asset:
        known = lake.asset(asset)
        caller.need_read(lake.namespaces[asset], known)
        selected = [asset]
    else:
        selected = [key for key in order(usable) if caller.may_read(lake.namespaces[key], usable[key])]
    fresh = planner.freshness(usable, lake.ledger, time.time())
    rows = []
    for key in selected:
        manifest = lake.catalog.manifest(key)
        last = manifest["history"][-1] if manifest else None
        row: dict[str, Any] = {
            "asset": key,
            "title": usable[key].title,
            "namespace": lake.namespaces[key],
            "reads": sorted({*usable[key].inputs.values(), *(k.asset for k in usable[key].foreign_keys)}),
            "read_by": downstream(usable, [key])[1:],
            "current": {name: last[name] for name in ("snapshot_id", "recorded_at", "rows")}
            if last
            else None,
        }
        if usable[key].decimal_id:
            row["decimal_id"] = usable[key].decimal_id
        if usable[key].decimal_class:
            row["decimal_class"] = usable[key].decimal_class
        if usable[key].decimal_division:
            row["decimal_division"] = usable[key].decimal_division
        if last and (mark := cells.pin(lake.catalog, key).receipt.get("watermark")):
            row["watermark"] = mark
        if key in fresh:
            row["freshness"] = fresh[key]
        rows.append(row)
    found: dict[str, Any] = {"assets": rows}
    if asset:
        lineage = compile_assets(usable)[asset]
        inputs = usable[asset].inputs
        found["columns"] = {
            name: {
                how: sorted(f"{inputs.get(t, t)}.{c}" for t, c in sources)
                for how, sources in (("made_of", origin.direct), ("influenced_by", origin.influence))
            }
            for name, origin in lineage.columns.items()
        }
        found["every_column_is_influenced_by"] = sorted(f"{inputs.get(t, t)}.{c}" for t, c in lineage.rows)
        if lineage.unknown:
            found["origins_unknown"] = lineage.unknown
    else:
        if READ in caller.scopes:
            found["branches"] = {
                n: tables for n, tables in lake.catalog.branches().items() if not OF_A_WAVE.fullmatch(n)
            }
        else:
            found["branches"] = {
                n: filtered
                for n, tables in lake.catalog.branches().items()
                if not OF_A_WAVE.fullmatch(n)
                and (
                    filtered := {
                        t: snap
                        for t, snap in tables.items()
                        if caller.may_read(lake.namespaces.get(t, t), lake.assets.get(t))
                    }
                )
            }
        found["problems"] = wrong | {f"unreadable {n}": what for n, what in enumerate(lake.unreadable, 1)}
    return found


def trace_column_lineage(
    lake: Lake, caller: Caller, asset: str, column: str | None = None
) -> dict[str, Any]:
    """Column-level upstream origins and downstream impact for ``asset`` (and optionally one ``column``)."""
    from ..compiler.plan import compile_assets

    usable, _ = planner.complete(lake.assets)
    known = lake.asset(asset)
    caller.need_read(lake.namespaces[asset], known)
    compiled = compile_assets(usable)
    lineage = compiled[asset]
    inputs = known.inputs
    all_columns = {
        name: {
            how: sorted(f"{inputs.get(t, t)}.{c}" for t, c in sources)
            for how, sources in (("made_of", origin.direct), ("influenced_by", origin.influence))
        }
        for name, origin in lineage.columns.items()
    }
    if column is not None:
        if column not in all_columns and column not in {c.name for c in known.columns}:
            raise ContractError(f"{asset} has no column {column}")
        shown_columns = {column: all_columns[column]} if column in all_columns else {}
    else:
        shown_columns = all_columns

    # Trace downstream columns that depend (directly or transitively) on this asset / column.
    affected: dict[str, set[str]] = {asset: {column} if column is not None else set(all_columns)}
    downstream_impacts: list[dict[str, Any]] = []
    for down in downstream(usable, [asset])[1:]:
        down_asset = usable[down]
        down_lineage = compiled[down]
        down_inputs = down_asset.inputs
        hit_columns: dict[str, list[str]] = {}
        row_hits = {
            f"{down_inputs.get(t, t)}.{c}"
            for t, c in down_lineage.rows
            if (parent := down_inputs.get(t, t)) in affected and c in affected[parent]
        }
        for col_name, origin in down_lineage.columns.items():
            sources = {
                f"{down_inputs.get(t, t)}.{c}"
                for t, c in (*origin.direct, *origin.influence)
                if (parent := down_inputs.get(t, t)) in affected and c in affected[parent]
            } | row_hits
            if sources:
                hit_columns[col_name] = sorted(sources)
        if hit_columns:
            affected[down] = set(hit_columns)
            downstream_impacts.append({"asset": down, "columns": hit_columns})

    found: dict[str, Any] = {
        "asset": asset,
        **({"column": column} if column is not None else {}),
        "columns": shown_columns,
        "every_column_is_influenced_by": sorted(f"{inputs.get(t, t)}.{c}" for t, c in lineage.rows),
        "downstream": downstream_impacts,
    }
    if lineage.unknown:
        found["origins_unknown"] = lineage.unknown
    return found


def get_contract(lake: Lake, caller: Caller, asset: str, version: int | None = None) -> dict[str, Any]:
    known = lake.asset(asset)
    caller.need_read(lake.namespaces[asset], known)
    registry = Registry(lake.catalog)
    published = registry.schemas(asset)
    spec = known.partitions
    found: dict[str, Any] = {
        "asset": asset,
        "title": known.title,
        "namespace": lake.namespaces[asset],
        "schema": registry.schema(asset, version) if version else known.schema(),
        "published": [{"id": one["id"], "recorded_at": one["recorded_at"]} for one in published],
        "definition_is_published": bool(published) and published[-1]["schema"] == known.schema(),
        "checks": {
            name: getattr(known, name)
            for name in (
                "event_time",
                "on_row_violation",
                "max_quarantine_ratio",
                "min_rows",
                "max_shrink_ratio",
                "max_growth_ratio",
                "max_drift",
            )
        }
        | {
            "max_null_ratio": {
                c.name: c.max_null_ratio for c in known.columns if c.max_null_ratio is not None
            }
        },
        "foreign_keys": [
            {"columns": list(k.columns), "asset": k.asset, "references": list(k.references)}
            for k in known.foreign_keys
        ],
        "partitions": spec.shape() if spec else None,
        "sla": {
            "max_lag_minutes": known.max_lag_minutes,
            "every_minutes": known.schedule.get("every_minutes"),
        },
        "crosswalks": [
            {"from": a, "to": b, "reason": body.get("reason"), "lossy": body.get("lossy", [])}
            for (a, b), body in registry.crosswalks(asset).items()
        ],
        "compatibility": RULES,
    }
    if known.decimal_id:
        found["decimal_id"] = known.decimal_id
    if known.decimal_class:
        found["decimal_class"] = known.decimal_class
    if known.decimal_division:
        found["decimal_division"] = known.decimal_division
    return found


def validate_evolution(lake: Lake, caller: Caller, asset: str, schema: dict[str, Any]) -> dict[str, Any]:
    from ..compiler.consumers import load_all
    from ..compiler.plan import plan, select

    usable, _ = planner.complete(lake.assets)
    known = lake.asset(asset)
    caller.need_read(lake.namespaces[asset], known)
    proposed = _proposal(known, schema)
    whole = plan({**usable, asset: proposed}, lake.catalog, load_all(lake.consumers))
    found = select(whole, set(downstream(usable, [asset]))).to_json()
    problems = [scrub(p["what"]) for p in found["problems"] if p["asset"] == asset]
    return {
        "asset": asset,
        "publishable": not problems,
        "problems": problems,
        "breaks_readers": found["breaks"],
        "to_build": found["stale"],
        **{key: found[key] for key in ("changed", "affected", "consumers")},
        "problems_below": [p for p in found["problems"] if p["asset"] != asset],
    }


def _proposal(asset: Asset, schema: Mapping[str, Any]) -> Asset:
    """``asset`` with another schema. The names go into SQL, so they are held to the rules of asset.toml."""
    columns = tuple(
        Column(c["name"], c["type"], c.get("required", False), c.get("unit")) for c in schema["columns"]
    )
    names = [c.name for c in columns]
    if not all(NAME.fullmatch(name) for name in names) or len(set(names)) != len(names):
        raise ContractError("column names are lower-case words joined by underscores, each used once")
    if set(schema["key"]) - set(names):
        raise ContractError("the key names columns of the table")
    needed = {
        asset.event_time,
        asset.partitions.column if asset.partitions else None,
        *(name for key in asset.foreign_keys for name in key.columns),
    } - {None}
    if gone := sorted(str(name) for name in needed - set(names)):
        raise ContractError(
            f"{', '.join(gone)}: used by the checks, partitions or foreign keys of {asset.id}"
        )
    return replace(asset, version=schema["version"], key=tuple(schema["key"]), columns=columns)


def preview(
    lake: Lake, caller: Caller, asset: str, transform: str, sample_rows: int = 1000
) -> dict[str, Any]:
    known = lake.asset(asset)
    caller.need_read(lake.namespaces[asset], known)
    if known.inputs:
        caller.need_read_assets(known.inputs.values(), lake.namespaces, lake.assets)
    else:  # its source is asked again, which somebody else pays for
        caller.need_build_assets([asset], lake.namespaces, lake.assets)
    return sandbox.preview(known, lake.catalog, transform, sample_rows)


def query(
    lake: Lake,
    caller: Caller,
    asset: str,
    sql: str,
    as_of: str | None = None,
    snapshot_id: str | None = None,
    max_rows: int = 100,
) -> dict[str, Any]:
    if (as_of is None) == (snapshot_id is None):
        raise CatalogError("say which vintage: either as_of or snapshot_id")
    caller.need_read(lake.namespaces.get(asset, asset), lake.assets.get(asset))
    if as_of:
        entry = lake.catalog.snapshot(asset, as_of)
    else:
        history = (lake.catalog.manifest(asset) or {"history": []})["history"]
        entry = next((e for e in history if e["snapshot_id"] == snapshot_id), {})
        if not entry:
            raise CatalogError(f"{asset} has no published snapshot {snapshot_id}")
        if "expired_at" in entry:
            raise CatalogError(f"{snapshot_id} was deleted by metron expire at {entry['expired_at']}")
    file = lake.catalog.directory(asset) / "snapshots" / entry["snapshot_id"] / "data.parquet"
    found = sandbox.query(sql, asset, file, max_rows)
    if found["cut_off"]:
        found["note"] = f"CUT OFF after {len(found['rows'])} rows: there are more than " + (
            f"{max_rows} rows" if found["cut_off"] == "rows" else f"{sandbox.BYTES} bytes"
        )
    return {"asset": asset, "snapshot_id": entry["snapshot_id"], "recorded_at": entry["recorded_at"], **found}


def inspect_quarantine(
    lake: Lake, caller: Caller, asset: str, run_id: str | None = None, max_rows: int = 20
) -> dict[str, Any]:
    if not NAME.fullmatch(asset) or run_id and not refinery.RUN_ID.fullmatch(run_id):
        raise CatalogError("that is no asset id or no run id")
    caller.need_read(lake.namespaces.get(asset, asset), lake.assets.get(asset))
    aside = lake.catalog.root / QUARANTINE / asset
    runs = sorted((path.stem for path in aside.glob("*.json")), reverse=True)
    if not runs or run_id and run_id not in runs:
        raise CatalogError(
            f"no run {run_id or ''} of {asset} set rows aside or was refused".replace("  ", " ")
        )
    receipt = json.loads((aside / f"{run_id or runs[0]}.json").read_text(encoding="utf-8"))
    rows, file = [], aside / f"{run_id or runs[0]}.parquet"
    if receipt["quarantine"] and file.is_file():
        with duckdb.connect() as db:
            found = db.execute("SELECT * FROM read_parquet(?) LIMIT ?", [str(file), max_rows])
            names = [column[0] for column in found.description or []]
            for rule, where, *values in found.fetchall():
                rows.append(
                    {
                        "rule": rule,
                        "where": where,
                        "values": {
                            name: _short(scrub(str(value)))
                            for name, value in zip(names[2:], values, strict=True)
                            if value is not None
                        },
                    }
                )
    return {
        "asset": asset,
        **{
            key: receipt[key]
            for key in ("run_id", "status", "recorded_at", "rows_in", "rows", "quarantined", "rules")
        },
        "problems": [scrub(problem) for problem in receipt["problems"]],
        "sample": rows,
        "cut_off": "rows" if receipt["quarantined"] > len(rows) else None,
        "runs": runs[:20],
    }


def _short(value: str) -> str:
    return value if len(value) <= LONGEST_VALUE else value[:LONGEST_VALUE] + " [cut off]"


def promote(lake: Lake, caller: Caller, branch: str, snapshots: dict[str, str]) -> dict[str, Any]:
    if OF_A_WAVE.fullmatch(branch):
        raise Denied("the orchestrator is building this branch and promotes it by itself")
    there = lake.catalog.branches().get(branch)
    if there is None:
        raise CatalogError(f"there is no branch {branch}")
    if there != snapshots:
        raise CatalogError(f"{branch} holds other snapshots than you name: {json.dumps(there)}")
    key = receipts.verification_keys()
    done = refinery.promote(lake.catalog, branch)
    return {"branch": branch, "promoted": done, "signatures_checked": bool(key)}


def hydrate_chora(
    lake: Lake,
    caller: Caller,
    model: dict[str, Any],
    bindings: dict[str, dict[str, Any]],
    hmac_key_id: str | None = None,
) -> dict[str, Any]:
    """Hydrate ``chora.model-v1`` parameter slots from published Metron WAP snapshots with HMAC attestation."""
    datasets: list[str] = []
    for raw_binding in bindings.values():
        parsed = chora_hydrator.parse_metron_handle(raw_binding["source_ref"])
        datasets.append(parsed.dataset)
    for dataset in sorted(set(datasets)):
        caller.need_read(lake.namespaces.get(dataset, dataset), lake.assets.get(dataset))

    key = receipts.verification_keys()
    if key is None:
        raise chora_hydrator.HydrationError(
            "no WAP HMAC signing key configured "
            f"(set {receipts.KEY}, {receipts.KEY_FILE}, or {receipts.TRUSTED_KEYS_FILE})"
        )
    return chora_hydrator.hydrate_chora_model(
        model,
        bindings,
        lake.catalog,
        hmac_key=key,
        hmac_key_id=hmac_key_id,
    )


def verify_chora(
    lake: Lake,
    caller: Caller,
    model: dict[str, Any],
    require_all_bound: bool = False,
) -> dict[str, Any]:
    """Recompute Parquet row digests, WAP HMAC attestations, and ``input_provenance_merkle_root``."""
    params = model.get("parameters")
    if isinstance(params, Mapping):
        datasets: set[str] = set()
        for slot in params.values():
            if (
                isinstance(slot, Mapping)
                and slot.get("source_kind") == chora_hydrator.SOURCE_KIND_METRON
                and isinstance(slot.get("source_ref"), str)
            ):
                datasets.add(chora_hydrator.parse_metron_handle(slot["source_ref"]).dataset)
        for dataset in sorted(datasets):
            caller.need_read(lake.namespaces.get(dataset, dataset), lake.assets.get(dataset))

    key = receipts.verification_keys()
    if key is None:
        raise chora_hydrator.ProvenanceTamperError(
            "no WAP HMAC verification key configured "
            f"(set {receipts.KEY}, {receipts.KEY_FILE}, or {receipts.TRUSTED_KEYS_FILE})"
        )
    result = chora_hydrator.verify_hydrated_model_provenance(
        model,
        lake.catalog,
        hmac_key=key,
        require_all_bound=require_all_bound,
    )
    return {
        "valid": result.valid,
        "input_provenance_merkle_root": result.input_provenance_merkle_root,
        "verified_parameters": list(result.verified_parameters),
        "unbound_parameters": list(result.unbound_parameters),
        "recomputed_digests": dict(result.recomputed_digests),
    }


ASSET = text("asset id, for example eurostat_unemployment")
SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "required": ["version", "key", "columns"],
    "description": "the whole proposed schema, in the form get_contract_and_schema gives it",
    "properties": {
        "version": {"type": "integer", "minimum": 1},
        "key": {"type": "array", "items": {"type": "string"}, "minItems": 1, "maxItems": 100},
        "columns": {
            "type": "array",
            "minItems": 1,
            "maxItems": 1000,
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["name", "type"],
                "properties": {
                    "name": {"type": "string", "maxLength": 100},
                    "type": {"enum": sorted(TYPES)},
                    "required": {"type": "boolean"},
                    "unit": {"type": ["string", "null"], "maxLength": 200},
                },
            },
        },
    },
}

TOOLS = [
    Tool(
        "list_assets_and_lineage",
        "All tables: what they read, who reads them, their current snapshot and how fresh "
        "it is, and the open branches. With `asset`: also where each of its columns comes from.",
        READ,
        list_assets,
        {"asset": ASSET},
    ),
    Tool(
        "get_contract_and_schema",
        "The contract of a table: columns with types and units, key, checks, service "
        "levels, published versions and the rules for changing it.",
        READ,
        get_contract,
        {
            "asset": ASSET,
            "version": {
                "type": "integer",
                "minimum": 1,
                "description": "a published version; default: the definition",
            },
        },
        ("asset",),
    ),
    Tool(
        "validate_schema_evolution",
        "May this schema follow what is published, and which columns and programs "
        "below would it break? Changes nothing.",
        READ,
        validate_evolution,
        {"asset": ASSET, "schema": SCHEMA},
        ("asset", "schema"),
    ),
    Tool(
        "preview_transform_branch",
        "Run another transform.sql for a table on the first rows of what it reads, judge "
        "the result by its contract and compare it with the present query on the same rows. Nothing is "
        "published. A table with a source is asked for its rows again and needs metron:materialize for its "
        "namespace; its rows are in the table `raw`.",
        READ,
        preview,
        {
            "asset": ASSET,
            "transform": text("one SELECT over the names in [inputs], or over raw", 20_000),
            "sample_rows": number("rows read of each input", 1, 10_000, 1000),
        },
        ("asset", "transform"),
    ),
    Tool(
        "query_published_vintage",
        "One SELECT over one published snapshot; the table is called like the asset. "
        f"Ends after {sandbox.SECONDS} s or {sandbox.MEMORY_MB} MB. `cut_off` says if there is more than "
        "was returned.",
        READ,
        query,
        {
            "asset": ASSET,
            "sql": text("DuckDB SQL, one SELECT", 20_000),
            "as_of": text("ISO time, UTC: the snapshot that was current then", 40),
            "snapshot_id": text("or this snapshot"),
            "max_rows": number("rows to return", 1, 1000, 100),
        },
        ("asset", "sql"),
    ),
    Tool(
        "inspect_quarantine",
        "The rows a run set aside: how many by the rule they broke, and the first of them, "
        "without secrets and personal data.",
        READ,
        inspect_quarantine,
        {
            "asset": ASSET,
            "run_id": text("default: the last run that has some", 40),
            "max_rows": number("rows to show", 0, 100, 20),
        },
        ("asset",),
    ),
    Tool(
        "promote_staged_snapshot",
        "Make all tables of a branch current on main, if their receipts approve them and "
        "the files are those that were audited.",
        PROMOTE,
        promote,
        {
            "branch": text("name of the branch", 100),
            "snapshots": {
                "type": "object",
                "additionalProperties": {"type": "string"},
                "minProperties": 1,
                "maxProperties": 1000,
                "description": "asset -> snapshot id, exactly as list_assets_and_lineage shows the branch",
            },
        },
        ("branch", "snapshots"),
        changes=True,
    ),
]

#: Canonical METRON-009 spec tool names for the data surface (exposed on the unified surface and as aliases on /metron/mcp).
CANONICAL_TOOLS = [
    Tool(
        "list_assets",
        "List all published and defined assets with their dependencies, current snapshots, freshness, "
        "and open branches (canonical alias for list_assets_and_lineage).",
        READ,
        list_assets,
        {"asset": ASSET},
    ),
    Tool(
        "inspect_quarantine_sample",
        "Inspect quarantined rows from a run, grouped by violated rule with secrets and personal data "
        "scrubbed (canonical alias for inspect_quarantine).",
        READ,
        inspect_quarantine,
        {
            "asset": ASSET,
            "run_id": text("default: the last run that has some", 40),
            "max_rows": number("rows to show", 0, 100, 20),
        },
        ("asset",),
    ),
    Tool(
        "trace_column_lineage",
        "Trace sqlglot column-level upstream origins and downstream impact for an asset or a single column.",
        READ,
        trace_column_lineage,
        {
            "asset": ASSET,
            "column": text("optional column name to trace", 100),
        },
        ("asset",),
    ),
    Tool(
        "hydrate_chora_model",
        "Hydrate chora.model-v1 parameter slots from metron://<dataset>/<query_sha256> handles with "
        "empirical distribution/quantile/shock-vector estimates, canonical row-level SHA-256 digests, "
        "WAP HMAC-SHA256 attestations, and input_provenance_merkle_root (ADR-0017 / METRON-180).",
        READ,
        hydrate_chora,
        {
            "model": {
                "type": "object",
                "description": "chora.model-v1 manifest whose parameter slots will be hydrated",
            },
            "bindings": {
                "type": "object",
                "description": "parameter_key -> binding spec (source_ref, column, kind, optional stat/order_by/transform/sql/snapshot_id/as_of)",
                "additionalProperties": {
                    "type": "object",
                    "required": ["source_ref", "column", "kind"],
                    "properties": {
                        "source_ref": text("metron://<dataset>/<query_sha256> handle", 300),
                        "column": text("numeric column to estimate from", 128),
                        "kind": {
                            "enum": ["lognormal", "student_t", "quantiles", "shock_vector", "scalar"],
                        },
                        "stat": text("scalar statistic name (e.g. p95, mean, median, std)", 32),
                        "order_by": text("ordering column for shock_vector series", 128),
                        "transform": {"enum": ["raw", "diff", "pct_change", "log_return"]},
                        "limit": number("optional max length for shock_vector", 1, 100_000, 1000),
                        "sql": text("optional read-only SELECT SQL matching source_ref query_sha256", 20_000),
                        "snapshot_id": text("optional published snapshot_id pin", 128),
                        "as_of": text("optional UTC ISO-8601 vintage timestamp", 40),
                        "allow_overwrite": {"type": "boolean"},
                    },
                    "additionalProperties": False,
                },
            },
            "hmac_key_id": text("optional active key_id from trusted key ring", 128),
        },
        ("model", "bindings"),
    ),
    Tool(
        "verify_chora_provenance",
        "Verify a hydrated chora.model-v1 manifest by recomputing underlying Parquet row-level SHA-256 "
        "digests, WAP HMAC-SHA256 attestations, and input_provenance_merkle_root (ADR-0017 / METRON-180).",
        READ,
        verify_chora,
        {
            "model": {
                "type": "object",
                "description": "hydrated chora.model-v1 manifest to verify",
            },
            "require_all_bound": {
                "type": "boolean",
                "description": "fail closed if any parameter remains unbound",
                "default": False,
            },
        },
        ("model",),
    ),
]

ALIASES = {tool.name: tool for tool in CANONICAL_TOOLS}
