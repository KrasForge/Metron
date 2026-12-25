"""What a table must look like: its columns, its key, and the checks it passes before it is published."""

from __future__ import annotations

import hashlib
import json
import re
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .partitions import Partitions
from .wap.hygiene import found_in

TYPES = {"text": "VARCHAR", "integer": "BIGINT", "number": "DOUBLE", "boolean": "BOOLEAN", "date": "DATE",
         "timestamp": "TIMESTAMP"}
NAME = re.compile(r"[a-z][a-z0-9_]*")
DECIMAL_CLASS = re.compile(r"[0-9]00")
DECIMAL_DIVISION = re.compile(r"[0-9]{3}")
DECIMAL_ID = re.compile(r"d[0-9]{3}_[a-z][a-z0-9_]*")
#: Types a column may be changed to without losing a value.
WIDER = {("integer", "number"), ("date", "timestamp")}
#: What a text can hold that is refused unless ``may_contain`` allows it. See ``wap/hygiene.py``.
HYGIENE = ("secrets", "random_text", "personal_data")
#: Named checksum standards enforced on non-null text columns. See ``wap/rows.py``.
CHECKSUMS = ("iso_17442_lei",)
#: Columns the quarantine file adds to those of the table.
RESERVED = {"violated_rule_id", "source_locator", "source_text"}
CHECKS = {"event_time", "on_row_violation", "max_quarantine_ratio", "min_rows", "max_shrink_ratio",
          "max_growth_ratio", "max_drift", "may_contain", "may_leave_out"}
#: The definition of a table that has no ``asset.toml`` of its own, written by ``save``.
SAVED = "definition.json"


class ContractError(ValueError):
    """An asset's definition is wrong, or a change of it would break the tables already published."""


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    required: bool = False
    unit: str | None = None
    max_null_ratio: float | None = None  # None: only a sudden rise against the last snapshot is refused
    may_contain: tuple[str, ...] = ()
    pattern: str | None = None  # regex full-match for non-null text values
    checksum: str | None = None  # named checksum for non-null text values (see CHECKSUMS)
    unique: bool = False  # non-null values must be unique across the table


@dataclass(frozen=True)
class ForeignKey:
    """Values of ``columns`` exist as ``references`` in the published table of ``asset``. An empty one is allowed."""

    columns: tuple[str, ...]
    asset: str
    references: tuple[str, ...]


@dataclass(frozen=True)
class Asset:
    id: str
    title: str
    directory: Path
    version: int
    columns: tuple[Column, ...]
    key: tuple[str, ...]
    source: dict[str, Any]
    event_time: str | None = None  # no value of it may lie after the run
    max_quarantine_ratio: float = 0.0
    min_rows: int = 1
    max_shrink_ratio: float = 0.5  # refuse a snapshot that lost more of its rows than this
    transform: str = "SELECT * FROM raw"
    meta: dict[str, Any] = field(default_factory=dict)
    schedule: dict[str, Any] = field(default_factory=dict)  # every_minutes, for ``metron orchestrate``
    #: name in ``transform.sql`` -> id of the asset it reads. An asset has a source or inputs, not both.
    inputs: dict[str, str] = field(default_factory=dict)
    on_row_violation: str = "quarantine"  # or "fail_closed": one bad row stops the run
    max_growth_ratio: float | None = None  # None: refuse a table of 1,000 rows or more that grew more than tenfold
    max_drift: float = 0.3  # how far the values of a number may move between snapshots; 1 turns it off
    may_contain: tuple[str, ...] = ()  # of HYGIENE, for every column
    foreign_keys: tuple[ForeignKey, ...] = ()
    partitions: Partitions | None = None
    max_lag_minutes: float | None = None  # [freshness]: how old the sources below this table may be
    sensor: dict[str, Any] = field(default_factory=dict)  # see orchestrator/sensors.py
    may_leave_out: str | None = None  # why the SQL may drop rows of the source; None: it may not
    audits: str = ""  # queries over the table ``gold``; a row that one returns is an error
    commit: str | None = None  # of the repository the definition came from
    pack: str | None = None  # pack area when loaded from areas/<area>/sources.toml
    decimal_id: str | None = None  # ADR-008 decimal pack id, e.g. d330_economics_markets
    decimal_class: str | None = None  # ADR-008 main class, e.g. "300"
    decimal_division: str | None = None  # ADR-008 three-digit division, e.g. "330"
    raw: dict[str, Any] = field(default_factory=dict, repr=False)  # what the definition was read from

    @property
    def windowed(self) -> bool:
        """The source is asked for a window of time."""
        return any(mark in str(text) for mark in ("{from}", "{to}") for text in self.source.values())

    def schema(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "key": list(self.key),
            "columns": [{"name": c.name, "type": c.type, "required": c.required, "unit": c.unit} for c in self.columns],
        }

    def digest(self) -> str:
        constraints = [
            {
                "name": c.name,
                **({"pattern": c.pattern} if c.pattern is not None else {}),
                **({"checksum": c.checksum} if c.checksum is not None else {}),
                **({"unique": True} if c.unique else {}),
            }
            for c in self.columns
            if c.pattern is not None or c.checksum is not None or c.unique
        ]
        parts = [self.schema(), self.source, self.transform, self.event_time, *([self.inputs] if self.inputs else []),
                 *([self.partitions.shape()] if self.partitions else []), *([constraints] if constraints else [])]
        text = json.dumps(parts, sort_keys=True)
        return hashlib.sha256(text.encode()).hexdigest()


def load(directory: Path) -> Asset:
    """Read ``asset.toml`` and, where present, ``transform.sql`` and ``audits.sql`` beside it."""
    path, sql, audits = directory / "asset.toml", directory / "transform.sql", directory / "audits.sql"
    if (directory / SAVED).is_file():
        saved = json.loads((directory / SAVED).read_text(encoding="utf-8"))
        return define(saved["raw"], saved["transform"], directory, directory / SAVED, saved["audits"])
    try:
        raw = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError) as error:
        raise ContractError(f"{path}: {error}") from error
    checks = audits.read_text(encoding="utf-8") if audits.is_file() else ""
    if checks:
        from .packs import statements

        statements(checks, audits)
    return define(raw, sql.read_text(encoding="utf-8") if sql.is_file() else None, directory, path, checks)


def save(asset: Asset, directory: Path) -> None:
    """Write a definition so that ``load`` reads the same one."""
    text = json.dumps({"raw": asset.raw, "transform": asset.transform, "audits": asset.audits}, sort_keys=True)
    (directory / SAVED).write_text(text, encoding="utf-8")


def define(raw: dict[str, Any], sql: str | None, directory: Path, path: Path, audits: str = "") -> Asset:
    """Make an asset of the content of its definition. ``path`` is named in errors."""
    try:
        columns = tuple(Column(**{**item, "may_contain": tuple(item.get("may_contain", ()))})
                        for item in raw["columns"])
        checks = raw.get("checks", {})
        meta = dict(raw.get("meta", {}))
        asset = Asset(
            id=raw["id"], title=raw["title"], directory=directory, version=int(raw["version"]), columns=columns,
            key=tuple(raw["key"]), source=dict(raw.get("source", {})), event_time=checks.get("event_time"),
            max_quarantine_ratio=float(checks.get("max_quarantine_ratio", 0.0)),
            min_rows=int(checks.get("min_rows", 1)), max_shrink_ratio=float(checks.get("max_shrink_ratio", 0.5)),
            transform="SELECT * FROM raw" if sql is None else sql, audits=audits, raw=raw,
            may_leave_out=checks.get("may_leave_out"),
            meta=meta, schedule=dict(raw.get("schedule", {})),
            inputs=dict(raw.get("inputs", {})),
            on_row_violation=checks.get("on_row_violation", "quarantine"),
            max_growth_ratio=float(checks["max_growth_ratio"]) if "max_growth_ratio" in checks else None,
            max_drift=float(checks.get("max_drift", 0.3)), may_contain=tuple(checks.get("may_contain", ())),
            foreign_keys=tuple(
                ForeignKey(tuple(item["columns"]), item["asset"], tuple(item.get("references", item["columns"])))
                for item in raw.get("foreign_keys", [])),
            partitions=_partitions(raw["partitions"]) if "partitions" in raw else None,
            max_lag_minutes=raw.get("freshness", {}).get("max_lag_minutes"), sensor=dict(raw.get("sensor", {})),
            decimal_id=raw["decimal_id"] if "decimal_id" in raw else meta.get("decimal_id"),
            decimal_class=raw["decimal_class"] if "decimal_class" in raw else meta.get("decimal_class"),
            decimal_division=(
                raw["decimal_division"] if "decimal_division" in raw else meta.get("decimal_division")
            ),
        )
    except (KeyError, TypeError, ValueError) as error:
        raise ContractError(f"{path}: {type(error).__name__}: {error}") from error
    names = [c.name for c in columns]
    if not NAME.fullmatch(asset.id) or not all(NAME.fullmatch(n) for n in names):
        raise ContractError(f"{path}: ids and column names are lower-case words joined by underscores")
    if len(set(names)) != len(names) or not names:
        raise ContractError(f"{path}: a table has columns, each named once")
    if unknown := sorted({c.type for c in columns} - set(TYPES)):
        raise ContractError(f"{path}: unknown column types {unknown}")
    if bool(asset.source) == bool(asset.inputs):
        raise ContractError(f"{path}: an asset has either a [source] or [inputs]")
    if not all(NAME.fullmatch(n) and isinstance(i, str) and NAME.fullmatch(i) for n, i in asset.inputs.items()):
        raise ContractError(f"{path}: inputs are name = \"asset id\"")
    if asset.id in asset.inputs.values():
        raise ContractError(f"{path}: an asset does not read itself")
    if asset.inputs and sql is None:
        raise ContractError(f"{path}: an asset with inputs needs a transform.sql")
    if not asset.key or set(asset.key) - set(names):
        raise ContractError(f"{path}: the key names columns of the table")
    every = asset.schedule.get("every_minutes", 1)
    if set(asset.schedule) - {"every_minutes"} or type(every) not in (int, float) or every <= 0:
        raise ContractError(f"{path}: a schedule is every_minutes, a number above zero")
    if asset.event_time and asset.event_time not in names:
        raise ContractError(f"{path}: event_time names a column of the table")
    if wrong := _wrong_checks(asset, checks) or _wrong_partitions(asset) or _wrong_decimal(asset):
        raise ContractError(f"{path}: {wrong}")
    if set(raw.get("freshness", {})) - {"max_lag_minutes"} or "freshness" in raw and (
            type(asset.max_lag_minutes) not in (int, float) or not asset.max_lag_minutes
            or asset.max_lag_minutes < 0):
        raise ContractError(f"{path}: freshness is max_lag_minutes, a number above zero")
    if asset.sensor and asset.inputs:
        raise ContractError(f"{path}: a sensor watches a [source]; an asset with [inputs] follows them anyway")
    if asset.sensor:
        from .orchestrator.sensors import options

        options(asset)
    return asset


def _is_private_asset(asset: Asset) -> bool:
    """Owner-private operational vaults (e.g. personal_ledgers) never map to public decimal packs."""
    if asset.id in ("personal_ledger", "personal_ledgers") or asset.id.startswith("personal_ledger_"):
        return True
    if "personal_ledgers" in asset.directory.parts:
        return True
    if asset.meta.get("private") is True:
        return True
    if str(asset.meta.get("gate", "")).strip().lower() == "private":
        return True
    for key in ("licence", "license"):
        if str(asset.meta.get(key, "")).strip().lower().startswith("private"):
            return True
    return False


def _wrong_decimal(asset: Asset) -> str | None:
    """Validate optional ADR-008 decimal classification fields and protect owner-private assets."""
    fields = (asset.decimal_id, asset.decimal_class, asset.decimal_division)
    if not any(value is not None for value in fields):
        return None
    if _is_private_asset(asset):
        return "owner-private assets must not have a public decimal pack mapping"
    for name, value, pattern, expected in (
        ("decimal_class", asset.decimal_class, DECIMAL_CLASS, "a 3-digit class like '300'"),
        ("decimal_division", asset.decimal_division, DECIMAL_DIVISION, "a 3-digit division like '330'"),
        ("decimal_id", asset.decimal_id, DECIMAL_ID, "a decimal pack id like 'd330_economics_markets'"),
    ):
        if value is not None and (not isinstance(value, str) or not pattern.fullmatch(value)):
            return f"{name} must be {expected}"
    if asset.decimal_class and asset.decimal_division and asset.decimal_division[0] != asset.decimal_class[0]:
        return f"decimal_division {asset.decimal_division} does not belong to decimal_class {asset.decimal_class}"
    if asset.decimal_id and asset.decimal_division and not asset.decimal_id.startswith(f"d{asset.decimal_division}_"):
        return f"decimal_id {asset.decimal_id} does not match decimal_division {asset.decimal_division}"
    if asset.decimal_id and asset.decimal_class and asset.decimal_id[1] != asset.decimal_class[0]:
        return f"decimal_id {asset.decimal_id} does not belong to decimal_class {asset.decimal_class}"
    return None


def _partitions(raw: dict[str, Any]) -> Partitions:
    return Partitions(**{**raw, "values": tuple(raw.get("values", ())), "same": tuple(raw.get("same", ()))})


def _wrong_partitions(asset: Asset) -> str | None:
    spec, windowed = asset.partitions, asset.windowed
    if spec is None:
        return "a source with {from} or {to} needs [partitions] over time" if windowed else None
    column = next((c for c in asset.columns if c.name == spec.column), None)
    if column is None or not (column.required or column.name in asset.key):
        return "partitions go by a column that is required or in the key"
    if column.type not in (("date", "timestamp") if spec.by else ("text", "integer")):
        return "partitions by day, month or year need a date or a timestamp, values need a text or an integer"
    if windowed and not spec.by:
        return "a source with {from} or {to} needs [partitions] over time"
    if set(spec.same) - set(asset.inputs):
        return "same names [inputs]"
    if spec.lookback and not windowed:
        return "lookback is for a source with {from}; any other source is read as a whole"
    return None


def _wrong_checks(asset: Asset, checks: dict[str, Any]) -> str | None:
    """A misspelt or impossible check would pass everything, so it is an error."""
    types = {c.name: c.type for c in asset.columns}
    shares = [asset.max_quarantine_ratio, asset.max_shrink_ratio, asset.max_drift,
              *(c.max_null_ratio for c in asset.columns if c.max_null_ratio is not None)]
    # Both are written to the receipt, which is copied to S3.
    if any(found_in(str(text), ("random_text", "personal_data")) for text in (asset.transform, *asset.source.values())):
        return "the source or transform.sql holds what looks like a secret"
    if unknown := sorted(set(checks) - CHECKS):
        return f"unknown checks {unknown}"
    if taken := sorted(RESERVED & set(types)):
        return f"the quarantine file needs the column names {taken}"
    if asset.event_time and types[asset.event_time] not in ("date", "timestamp"):
        return "event_time is a date or a timestamp"
    if not all(0 <= share <= 1 for share in shares) or (asset.max_growth_ratio or 0) < 0:
        return "a ratio lies between 0 and 1, max_growth_ratio is 0 or more"
    if "may_leave_out" in checks and not (isinstance(asset.may_leave_out, str) and asset.may_leave_out.strip()):
        return "may_leave_out says in words why the SQL may drop rows of the source"
    if asset.on_row_violation not in ("quarantine", "fail_closed"):
        return "on_row_violation is quarantine or fail_closed"
    if asset.on_row_violation == "fail_closed" and asset.max_quarantine_ratio:
        return "an asset that fails closed has no max_quarantine_ratio"
    if set(asset.may_contain).union(*(c.may_contain for c in asset.columns)) - set(HYGIENE):
        return f"may_contain is a list of {list(HYGIENE)}"
    for column in asset.columns:
        if column.pattern is not None:
            if column.type != "text":
                return f"pattern on {column.name} requires a text column"
            if not isinstance(column.pattern, str) or not column.pattern:
                return f"pattern on {column.name} is a non-empty regular expression"
            try:
                re.compile(column.pattern)
            except re.error as error:
                return f"pattern on {column.name} is not a valid regular expression: {error}"
        if column.checksum is not None:
            if column.type != "text":
                return f"checksum on {column.name} requires a text column"
            if column.checksum not in CHECKSUMS:
                return f"checksum on {column.name} is one of {list(CHECKSUMS)}"
        if not isinstance(column.unique, bool):
            return f"unique on {column.name} is true or false"
    for key in asset.foreign_keys:
        if not key.columns or set(key.columns) - set(types) or len(key.columns) != len(key.references):
            return "a foreign key names columns of the table, and as many references"
        if not NAME.fullmatch(key.asset) or key.asset == asset.id or not all(map(NAME.fullmatch, key.references)):
            return "a foreign key points to columns of another asset"
    return None


def breaking_changes(old: dict[str, Any], new: dict[str, Any]) -> list[str]:
    """Why a reader of tables published under ``old`` could fail on, or misread, tables under ``new``."""
    was, now = ({c["name"]: c for c in s["columns"]} for s in (old, new))
    found = [f"column {name} is gone" for name in was if name not in now]
    for name in was.keys() & now.keys():
        a, b = was[name], now[name]
        if a["type"] != b["type"] and (a["type"], b["type"]) not in WIDER:
            found.append(f"column {name} changes from {a['type']} to {b['type']}")
        if a["unit"] != b["unit"]:
            found.append(f"column {name} changes its unit from {a['unit']} to {b['unit']}")
        if a.get("required") and not b.get("required"):
            found.append(f"column {name} may now be empty")
    if old["key"] != new["key"]:
        found.append("the key changes")
    return sorted(found)
