"""ADR-0017 (METRON-180) Empirical Parameter & Shock-Vector Hydrator for ``chora.model-v1``.

Resolves ``metron://<dataset>/<query_sha256>`` handles over Parquet, DuckDB, and WAP Catalog datasets,
computes deterministic empirical distribution parameters (``lognormal``, ``student_t``, empirical
quantile tables ``p05..p99``, scalar statistics, and ordered historical shock vectors), stamps
canonical row-level SHA-256 digests and WAP HMAC-SHA256 attestations directly into ``chora.model-v1``
manifests, and verifies end-to-end provenance via a deterministic ``input_provenance_merkle_root``.

Fail-closed guarantees:
- Unmapped ``unbound`` parameter slots are never guessed or modified.
- Unknown target parameter keys are rejected rather than silently invented.
- Mutating a single row in an underlying Parquet/DuckDB dataset deterministically changes the
  canonical row-level digest and invalidates ``input_provenance_merkle_root`` verification
  (raising :class:`ProvenanceTamperError`).
"""

from __future__ import annotations

import copy
import hashlib
import hmac
import itertools
import json
import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal

import duckdb

from .catalog import Catalog, CatalogError, utc
from .trusted_keys import ACTIVE, HMAC_SHA256, TrustedKeyRing
from .wap import receipts
from .wap.hygiene import scrub

CHORA_MODEL_SCHEMA = "chora.model-v1"
SOURCE_KIND_METRON = "metron_attested"
SOURCE_KIND_UNBOUND = "unbound"
STATUS_BOUND = "bound"
STATUS_UNBOUND = "unbound"

ATTESTATION_VERSION = "metron.chora-attestation-v1"
MERKLE_ALGORITHM = "sha256-binary-merkle-v1"
DATASET_DIGEST_PREFIX = "metron.dataset-rows-v1"
EMPTY_MERKLE_SEED = b"metron.provenance-merkle-empty-v1"

DEFAULT_QUANTILE_LEVELS: tuple[tuple[str, float], ...] = (
    ("p05", 0.05),
    ("p25", 0.25),
    ("p50", 0.50),
    ("p75", 0.75),
    ("p95", 0.95),
    ("p99", 0.99),
)

type HydrationKind = Literal["lognormal", "student_t", "quantiles", "shock_vector", "scalar"]
type ShockTransform = Literal["raw", "diff", "pct_change", "log_return"]

_DATASET_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9_.-]{0,127}$")
_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")
_SHA256_PREFIXED_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_QUANTILE_NAME_RE = re.compile(r"^p([0-9]{1,2}(?:\.[0-9]+)?)$")
_ALLOWED_TABLE_FUNCTIONS = frozenset({"range", "generate_series", "unnest"})
_METRON_SCHEME = "metron://"


class HydrationError(CatalogError):
    """Raised when a ``chora.model-v1`` manifest, handle, binding, or estimator fails validation."""


class ProvenanceTamperError(HydrationError):
    """Raised fail-closed when dataset digest, WAP HMAC, or Merkle root verification fails."""


# ---------------------------------------------------------------------------
# Handle parsing & canonical serialization helpers
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class MetronHandle:
    """Parsed ``metron://<dataset>/<query_sha256>`` handle."""

    dataset: str
    query_sha256: str
    raw: str


def _canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _canonical_json_bytes(value: Any) -> bytes:
    return _canonical_json(value).encode("utf-8")


def _normalize_sql(sql: str) -> str:
    cleaned = sql.strip().rstrip(";").strip()
    if not cleaned:
        raise HydrationError("SQL query must be a non-empty SELECT statement")
    return cleaned


def compute_query_sha256(query: str | Mapping[str, Any]) -> str:
    """Compute a deterministic lowercase SHA-256 hex digest for a SQL query or structured query spec."""
    if isinstance(query, str):
        payload = _normalize_sql(query).encode("utf-8")
    elif isinstance(query, Mapping):
        payload = _canonical_json_bytes(dict(query))
    else:
        raise HydrationError(f"unsupported query spec type: {type(query).__name__}")
    return hashlib.sha256(payload).hexdigest()


def parse_metron_handle(uri: str) -> MetronHandle:
    """Parse and validate a ``metron://<dataset>/<query_sha256>`` handle. Fails closed."""
    if not isinstance(uri, str) or not uri.startswith(_METRON_SCHEME):
        raise HydrationError(f"invalid metron handle (must start with {_METRON_SCHEME!r}): {uri!r}")
    rest = uri.removeprefix(_METRON_SCHEME)
    if "/" not in rest or "\\" in rest or ".." in rest:
        raise HydrationError(f"invalid metron handle format: {uri!r}")
    parts = rest.split("/")
    if len(parts) != 2:
        raise HydrationError(
            f"metron handle must have exactly '<dataset>/<query_sha256>' segments: {uri!r}"
        )
    dataset, query_sha256 = parts
    if not _DATASET_RE.fullmatch(dataset):
        raise HydrationError(f"invalid dataset identifier in metron handle: {dataset!r}")
    if not _SHA256_HEX_RE.fullmatch(query_sha256):
        raise HydrationError(
            f"invalid query_sha256 in metron handle (expected 64 lowercase hex chars): {query_sha256!r}"
        )
    return MetronHandle(dataset=dataset, query_sha256=query_sha256, raw=uri)


def format_metron_handle(
    dataset: str,
    query: str | Mapping[str, Any] | None = None,
    *,
    query_sha256: str | None = None,
) -> str:
    """Format a canonical ``metron://<dataset>/<query_sha256>`` handle."""
    if not _DATASET_RE.fullmatch(dataset):
        raise HydrationError(f"invalid dataset identifier: {dataset!r}")
    if query_sha256 is not None and query is not None:
        derived = compute_query_sha256(query)
        if not hmac.compare_digest(derived, query_sha256):
            raise HydrationError(
                f"provided query_sha256 {query_sha256!r} does not match query digest {derived!r}"
            )
        digest = query_sha256
    elif query_sha256 is not None:
        if not _SHA256_HEX_RE.fullmatch(query_sha256):
            raise HydrationError(f"invalid query_sha256: {query_sha256!r}")
        digest = query_sha256
    elif query is not None:
        digest = compute_query_sha256(query)
    else:
        digest = compute_query_sha256(f"SELECT * FROM {dataset}")
    return f"{_METRON_SCHEME}{dataset}/{digest}"


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _sql_literal(value: str | Path) -> str:
    return "'" + str(value).replace("'", "''") + "'"


# ---------------------------------------------------------------------------
# Dataset Store & Resolution (Parquet / DuckDB / Metron WAP Catalog)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DatasetSource:
    """Backing storage for a dataset in :class:`DatasetStore`."""

    dataset: str
    kind: Literal["parquet", "duckdb", "catalog"]
    parquet_path: Path | None = None
    duckdb_path: Path | None = None
    duckdb_connection: duckdb.DuckDBPyConnection | None = None
    duckdb_table: str | None = None
    catalog: Catalog | None = None
    wap_snapshot_id: str | None = None
    wap_receipt_sha256: str | None = None
    wap_receipt: Mapping[str, Any] | None = None

    def __post_init__(self) -> None:
        if not _DATASET_RE.fullmatch(self.dataset):
            raise HydrationError(f"invalid dataset name: {self.dataset!r}")
        if self.kind == "parquet" and self.parquet_path is None:
            raise HydrationError(f"dataset {self.dataset!r} of kind 'parquet' requires parquet_path")
        if self.kind == "duckdb" and self.duckdb_table is None:
            raise HydrationError(f"dataset {self.dataset!r} of kind 'duckdb' requires duckdb_table")
        if self.kind == "duckdb" and self.duckdb_path is None and self.duckdb_connection is None:
            raise HydrationError(
                f"dataset {self.dataset!r} of kind 'duckdb' requires duckdb_path or duckdb_connection"
            )
        if self.kind == "catalog" and self.catalog is None:
            raise HydrationError(f"dataset {self.dataset!r} of kind 'catalog' requires catalog")


@dataclass(frozen=True)
class ResolvedDataset:
    """Concrete resolved dataset + validated query ready for digesting and estimation."""

    handle: MetronHandle
    source: DatasetSource
    sql: str | None = None
    parquet_path: Path | None = None
    wap_snapshot_id: str | None = None
    wap_receipt_sha256: str | None = None


class DatasetStore:
    """Registry resolving ``metron://<dataset>/<query_sha256>`` over Parquet, DuckDB, and WAP Catalogs."""

    def __init__(
        self,
        *,
        catalog: Catalog | None = None,
        root_dir: Path | None = None,
    ) -> None:
        self._sources: dict[str, DatasetSource] = {}
        self._queries: dict[tuple[str, str], str] = {}
        self._catalog: Catalog | None = catalog
        self._root_dir: Path | None = Path(root_dir) if root_dir is not None else None

    def register_parquet(
        self,
        dataset: str,
        path: Path | str,
        *,
        wap_snapshot_id: str | None = None,
        wap_receipt: Mapping[str, Any] | None = None,
    ) -> DatasetSource:
        resolved_path = Path(path)
        receipt_sha = (
            "sha256:" + hashlib.sha256(_canonical_json_bytes(dict(wap_receipt))).hexdigest()
            if wap_receipt is not None
            else None
        )
        source = DatasetSource(
            dataset=dataset,
            kind="parquet",
            parquet_path=resolved_path,
            wap_snapshot_id=wap_snapshot_id,
            wap_receipt_sha256=receipt_sha,
            wap_receipt=dict(wap_receipt) if wap_receipt is not None else None,
        )
        self._sources[dataset] = source
        return source

    def register_duckdb(
        self,
        dataset: str,
        table: str,
        *,
        db_path: Path | str | None = None,
        connection: duckdb.DuckDBPyConnection | None = None,
    ) -> DatasetSource:
        source = DatasetSource(
            dataset=dataset,
            kind="duckdb",
            duckdb_path=Path(db_path) if db_path is not None else None,
            duckdb_connection=connection,
            duckdb_table=table,
        )
        self._sources[dataset] = source
        return source

    def register_catalog(self, catalog: Catalog) -> None:
        self._catalog = catalog

    def register_query(self, dataset: str, sql: str) -> str:
        """Register a SQL query for ``dataset`` and return its canonical ``metron://<dataset>/<sha256>``."""
        normalized = _normalize_sql(sql)
        digest = compute_query_sha256(normalized)
        self._queries[(dataset, digest)] = normalized
        return format_metron_handle(dataset, query_sha256=digest)

    def lookup_query(self, dataset: str, query_sha256: str) -> str | None:
        return self._queries.get((dataset, query_sha256))

    @classmethod
    def from_input(
        cls,
        dataset_store: DatasetStore | Catalog | Path | Mapping[str, Path | str | DatasetSource],
    ) -> DatasetStore:
        """Coerce a ``DatasetStore``, ``Catalog``, directory ``Path``, or ``{dataset: path}`` mapping."""
        if isinstance(dataset_store, DatasetStore):
            return dataset_store
        if isinstance(dataset_store, Catalog):
            return cls(catalog=dataset_store)
        if isinstance(dataset_store, Path):
            if (dataset_store / "catalog.db").is_file():
                return cls(catalog=Catalog(dataset_store))
            return cls(root_dir=dataset_store)
        if isinstance(dataset_store, Mapping):
            store = cls()
            for name, target in dataset_store.items():
                if isinstance(target, DatasetSource):
                    store._sources[name] = target
                elif isinstance(target, (Path, str)):
                    p = Path(target)
                    if p.suffix.lower() in (".duckdb", ".ddb"):
                        store.register_duckdb(name, name, db_path=p)
                    else:
                        store.register_parquet(name, p)
                else:
                    raise HydrationError(
                        f"unsupported dataset store entry for {name!r}: {type(target).__name__}"
                    )
            return store
        raise HydrationError(f"unsupported dataset_store type: {type(dataset_store).__name__}")

    def _resolve_source(
        self,
        dataset: str,
        *,
        snapshot_id: str | None = None,
        as_of: str | None = None,
    ) -> tuple[DatasetSource, Path | None, str | None, str | None]:
        if dataset in self._sources:
            src = self._sources[dataset]
            if src.kind == "parquet":
                assert src.parquet_path is not None
                if not src.parquet_path.is_file():
                    raise HydrationError(
                        f"dataset {dataset!r} Parquet file does not exist: {src.parquet_path}"
                    )
                return src, src.parquet_path, src.wap_snapshot_id, src.wap_receipt_sha256
            if src.kind == "duckdb":
                return src, None, src.wap_snapshot_id, src.wap_receipt_sha256
            if src.kind == "catalog":
                assert src.catalog is not None
                return self._resolve_from_catalog(
                    src.catalog, dataset, snapshot_id=snapshot_id, as_of=as_of
                )

        if self._catalog is not None:
            return self._resolve_from_catalog(
                self._catalog, dataset, snapshot_id=snapshot_id, as_of=as_of
            )

        if self._root_dir is not None:
            candidate = (self._root_dir / f"{dataset}.parquet").resolve()
            root_resolved = self._root_dir.resolve()
            if not candidate.is_relative_to(root_resolved):
                raise HydrationError(f"dataset {dataset!r} escapes store root directory")
            if candidate.is_file():
                src = DatasetSource(dataset=dataset, kind="parquet", parquet_path=candidate)
                return src, candidate, None, None

        raise HydrationError(f"dataset {dataset!r} not found in dataset_store")

    def _resolve_from_catalog(
        self,
        catalog: Catalog,
        dataset: str,
        *,
        snapshot_id: str | None = None,
        as_of: str | None = None,
    ) -> tuple[DatasetSource, Path, str | None, str | None]:
        if snapshot_id is not None and as_of is not None:
            raise HydrationError("specify either snapshot_id or as_of, not both")
        if snapshot_id is not None:
            manifest = catalog.manifest(dataset)
            history = (manifest or {"history": []})["history"]
            entry = next((e for e in history if e["snapshot_id"] == snapshot_id), None)
            if entry is None:
                raise HydrationError(f"{dataset} has no published snapshot {snapshot_id!r}")
            if "expired_at" in entry:
                raise HydrationError(f"{dataset}: snapshot {snapshot_id!r} was expired")
            snap_id = str(entry["snapshot_id"])
            snap_dir = catalog.directory(dataset) / "snapshots" / snap_id
        else:
            entry = catalog.snapshot(dataset, as_of)
            snap_id = str(entry["snapshot_id"])
            snap_dir = catalog.directory(dataset) / "snapshots" / snap_id

        parquet_file = snap_dir / "data.parquet"
        if not parquet_file.is_file():
            raise HydrationError(f"{dataset}: snapshot {snap_id!r} is missing data.parquet")

        receipt_file = snap_dir / "receipt.json"
        receipt_data: dict[str, Any] | None = None
        receipt_sha: str | None = None
        if receipt_file.is_file():
            receipt_data = json.loads(receipt_file.read_text(encoding="utf-8"))
            receipt_sha = "sha256:" + receipts.file_sha256(receipt_file)

        src = DatasetSource(
            dataset=dataset,
            kind="parquet",
            parquet_path=parquet_file,
            wap_snapshot_id=snap_id,
            wap_receipt_sha256=receipt_sha,
            wap_receipt=receipt_data,
        )
        return src, parquet_file, snap_id, receipt_sha

    def resolve(
        self,
        handle: str | MetronHandle,
        *,
        sql: str | None = None,
        snapshot_id: str | None = None,
        as_of: str | None = None,
    ) -> ResolvedDataset:
        """Resolve a ``metron://<dataset>/<query_sha256>`` handle and validate any associated SQL."""
        parsed = handle if isinstance(handle, MetronHandle) else parse_metron_handle(handle)
        source, parquet_path, snap_id, receipt_sha = self._resolve_source(
            parsed.dataset, snapshot_id=snapshot_id, as_of=as_of
        )

        registered_sql = self.lookup_query(parsed.dataset, parsed.query_sha256)
        effective_sql: str | None = None
        if sql is not None:
            normalized = _normalize_sql(sql)
            actual_sha = compute_query_sha256(normalized)
            if not hmac.compare_digest(actual_sha, parsed.query_sha256):
                raise HydrationError(
                    f"SQL query digest {actual_sha} does not match handle query_sha256 "
                    f"{parsed.query_sha256} for {parsed.raw!r}"
                )
            if registered_sql is not None and registered_sql != normalized:
                raise HydrationError(f"SQL query conflicts with registered query for {parsed.raw!r}")
            effective_sql = normalized
        elif registered_sql is not None:
            actual_sha = compute_query_sha256(registered_sql)
            if not hmac.compare_digest(actual_sha, parsed.query_sha256):
                raise HydrationError(f"registered query digest mismatch for {parsed.raw!r}")
            effective_sql = registered_sql

        return ResolvedDataset(
            handle=parsed,
            source=source,
            sql=effective_sql,
            parquet_path=parquet_path,
            wap_snapshot_id=snap_id,
            wap_receipt_sha256=receipt_sha,
        )


# ---------------------------------------------------------------------------
# Safe Read-Only DuckDB Execution & Canonical Row-Level Dataset Digest
# ---------------------------------------------------------------------------


def _validate_single_select(db: duckdb.DuckDBPyConnection, sql: str, table_name: str) -> str:
    """Validate that ``sql`` is a single read-only SELECT referencing only ``table_name``."""
    try:
        serialized = db.execute("SELECT json_serialize_sql(?::VARCHAR)", [sql]).fetchall()[0][0]
    except duckdb.Error as error:
        raise HydrationError(f"invalid SQL query: {scrub(str(error))}") from None
    tree = json.loads(serialized)
    if tree.get("error"):
        raise HydrationError(f"only a SELECT may run here: {tree.get('error_message', 'syntax error')}")
    statements = tree.get("statements") or []
    if len(statements) != 1:
        raise HydrationError("only a single SELECT statement is permitted")

    known = {table_name.lower()}
    seen_tables: set[str] = set()
    seen_funcs: set[str] = set()
    stack: list[Any] = [statements]
    while stack:
        node = stack.pop()
        if isinstance(node, list):
            stack.extend(node)
            continue
        if not isinstance(node, dict):
            continue
        stack.extend(node.values())
        if isinstance(node.get("cte_map"), dict):
            for entry in node["cte_map"].get("map", []):
                cte_name = str(entry.get("key", "")).lower()
                if not cte_name or not cte_name.replace("_", "a").isalnum():
                    raise HydrationError(f"disallowed CTE identifier: {cte_name!r}")
                known.add(cte_name)
        node_type = node.get("type")
        if node_type == "SHOW_REF":
            raise HydrationError("only a SELECT query may run here")
        if node_type == "BASE_TABLE":
            full = ".".join(
                filter(
                    None,
                    (
                        node.get("catalog_name"),
                        node.get("schema_name"),
                        node.get("table_name"),
                    ),
                )
            ).lower()
            seen_tables.add(full)
        elif node_type == "TABLE_FUNCTION":
            fn = node.get("function", {}).get("function_name", "").lower()
            seen_funcs.add(fn)

    disallowed_funcs = sorted(seen_funcs - _ALLOWED_TABLE_FUNCTIONS)
    if disallowed_funcs:
        raise HydrationError(f"disallowed table functions in query: {', '.join(disallowed_funcs)}")
    unknown_tables = sorted(seen_tables - known)
    if unknown_tables:
        raise HydrationError(
            f"query references unauthorized tables ({', '.join(unknown_tables)}); only {table_name!r} allowed"
        )
    deserialized: str = db.execute("SELECT json_deserialize_sql(?::JSON)", [serialized]).fetchall()[0][0]
    return deserialized.rstrip().rstrip(";")


def _fetch_resolved_rows(
    resolved: ResolvedDataset,
) -> tuple[tuple[str, ...], tuple[str, ...], list[tuple[Any, ...]]]:
    """Execute the resolved dataset/query in DuckDB and return ``(col_names, col_types, rows)``."""
    src = resolved.source
    table_alias = resolved.handle.dataset

    if src.kind == "parquet":
        assert resolved.parquet_path is not None
        p_str = str(resolved.parquet_path.resolve())
        with duckdb.connect() as db:
            db.execute(
                "SET threads = 1; "
                "SET memory_limit = '256MB'; "
                "SET TimeZone = 'UTC'; "
                "SET python_enable_replacements = false; "
                f"SET allowed_paths = [{_sql_literal(p_str)}]; "
                "SET autoinstall_known_extensions = false; "
                "SET autoload_known_extensions = false; "
                "SET enable_external_access = false; "
                "SET lock_configuration = true"
            )
            db.execute(
                f"CREATE TEMP VIEW {_quote_ident(table_alias)} AS "
                f"SELECT * FROM read_parquet({_sql_literal(p_str)})"
            )
            query_sql = (
                _validate_single_select(db, resolved.sql, table_alias)
                if resolved.sql is not None
                else f"SELECT * FROM {_quote_ident(table_alias)}"
            )
            cursor = db.execute(query_sql)
            desc = cursor.description or []
            col_names = tuple(str(col[0]) for col in desc)
            col_types = tuple(str(col[1]) for col in desc)
            rows = cursor.fetchall()
            return col_names, col_types, rows

    if src.kind == "duckdb":
        assert src.duckdb_table is not None
        if src.duckdb_connection is not None:
            db = src.duckdb_connection
            base_table = src.duckdb_table
            if resolved.sql is not None:
                validated = _validate_single_select(db, resolved.sql, base_table)
                cursor = db.execute(validated)
            else:
                cursor = db.execute(f"SELECT * FROM {_quote_ident(base_table)}")
            desc = cursor.description or []
            col_names = tuple(str(col[0]) for col in desc)
            col_types = tuple(str(col[1]) for col in desc)
            rows = cursor.fetchall()
            return col_names, col_types, rows

        assert src.duckdb_path is not None
        if not src.duckdb_path.is_file():
            raise HydrationError(f"DuckDB database does not exist: {src.duckdb_path}")
        with duckdb.connect(str(src.duckdb_path), read_only=True) as db:
            db.execute("SET threads = 1; SET TimeZone = 'UTC'")
            base_table = src.duckdb_table
            if resolved.sql is not None:
                validated = _validate_single_select(db, resolved.sql, base_table)
                cursor = db.execute(validated)
            else:
                cursor = db.execute(f"SELECT * FROM {_quote_ident(base_table)}")
            desc = cursor.description or []
            col_names = tuple(str(col[0]) for col in desc)
            col_types = tuple(str(col[1]) for col in desc)
            rows = cursor.fetchall()
            return col_names, col_types, rows

    raise HydrationError(f"unsupported resolved dataset kind: {src.kind!r}")


def _canonical_cell(value: Any) -> Any:
    """Serialize any tabular cell into a deterministic, type-tagged JSON representation."""
    if value is None:
        return ["null", None]
    if isinstance(value, bool):
        return ["bool", value]
    if isinstance(value, int):
        return ["int", value]
    if isinstance(value, float):
        if math.isnan(value):
            return ["float", "NaN"]
        if math.isinf(value):
            return ["float", "+Inf" if value > 0 else "-Inf"]
        # IEEE-754 hex representation captures exact bit-level value (sensitive to 1-ULP changes).
        return ["float", value.hex()]
    if isinstance(value, Decimal):
        return ["decimal", format(value, "f")]
    if isinstance(value, datetime):
        return ["datetime", value.isoformat()]
    if isinstance(value, date):
        return ["date", value.isoformat()]
    if isinstance(value, bytes | bytearray | memoryview):
        return ["bytes", bytes(value).hex()]
    if isinstance(value, str):
        return ["str", value]
    if isinstance(value, list | tuple):
        return ["list", [_canonical_cell(item) for item in value]]
    if isinstance(value, dict):
        return ["dict", [[str(k), _canonical_cell(v)] for k, v in sorted(value.items(), key=lambda kv: str(kv[0]))]]
    return ["other", str(value)]


@dataclass(frozen=True)
class DatasetDigest:
    """Canonical row-level SHA-256 digest of a resolved dataset."""

    source_digest: str
    row_count: int
    column_names: tuple[str, ...]
    parquet_file_sha256: str | None = None


def _digest_rows(
    col_names: tuple[str, ...],
    col_types: tuple[str, ...],
    rows: Sequence[tuple[Any, ...]],
    *,
    parquet_path: Path | None = None,
) -> DatasetDigest:
    """Compute canonical content-addressed row-level SHA-256 digest over ``(schema, rows)``.

    Every row is serialized with type-tagged, bit-exact cell encodings and hashed individually.
    The sorted multiset of per-row digests (preserving duplicates and exact row count) is folded
    with the schema header into a single SHA-256 digest. Mutating, inserting, or deleting any
    single row or cell deterministically changes ``source_digest``.
    """
    schema_header = _canonical_json_bytes(
        {
            "version": DATASET_DIGEST_PREFIX,
            "columns": list(col_names),
            "types": list(col_types),
            "row_count": len(rows),
        }
    )
    row_hashes = sorted(
        hashlib.sha256(_canonical_json_bytes([_canonical_cell(cell) for cell in row])).digest()
        for row in rows
    )
    hasher = hashlib.sha256()
    hasher.update(DATASET_DIGEST_PREFIX.encode("utf-8"))
    hasher.update(b"\n")
    hasher.update(schema_header)
    for digest in row_hashes:
        hasher.update(b"\n")
        hasher.update(digest)
    parquet_sha = (
        "sha256:" + receipts.file_sha256(parquet_path)
        if parquet_path is not None and parquet_path.is_file()
        else None
    )
    return DatasetDigest(
        source_digest="sha256:" + hasher.hexdigest(),
        row_count=len(rows),
        column_names=col_names,
        parquet_file_sha256=parquet_sha,
    )


def compute_dataset_digest(resolved: ResolvedDataset) -> DatasetDigest:
    """Read ``resolved`` and compute its canonical row-level SHA-256 digest."""
    col_names, col_types, rows = _fetch_resolved_rows(resolved)
    return _digest_rows(col_names, col_types, rows, parquet_path=resolved.parquet_path)


# ---------------------------------------------------------------------------
# Deterministic Empirical Estimators (Pure IEEE-754 float64, stdlib math)
# ---------------------------------------------------------------------------


def _extract_finite_floats(values: Sequence[Any], *, label: str) -> list[float]:
    cleaned: list[float] = []
    for raw in values:
        if raw is None:
            continue
        if isinstance(raw, bool):
            raise HydrationError(f"{label}: boolean values are not valid numeric observations")
        try:
            num = float(raw)
        except (TypeError, ValueError) as error:
            raise HydrationError(f"{label}: non-numeric observation {raw!r}") from error
        if not math.isfinite(num):
            raise HydrationError(f"{label}: non-finite observation {raw!r} is disallowed")
        cleaned.append(num)
    if not cleaned:
        raise HydrationError(f"{label}: no non-null numeric observations found")
    return cleaned


def _quantile_sorted(sorted_vals: Sequence[float], q: float) -> float:
    """Type-7 linear interpolation quantile on a pre-sorted non-empty sequence."""
    if not (0.0 <= q <= 1.0):
        raise HydrationError(f"quantile probability must be in [0, 1], got {q!r}")
    n = len(sorted_vals)
    if n == 1:
        return sorted_vals[0]
    pos = q * (n - 1)
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return sorted_vals[lo]
    frac = pos - lo
    return sorted_vals[lo] + frac * (sorted_vals[hi] - sorted_vals[lo])


def fit_lognormal(values: Sequence[Any]) -> dict[str, Any]:
    """Fit a deterministic log-normal distribution (``mu``, ``sigma``) to strictly positive data."""
    nums = _extract_finite_floats(values, label="lognormal")
    if len(nums) < 2:
        raise HydrationError("lognormal estimation requires at least 2 observations")
    if any(x <= 0.0 for x in nums):
        raise HydrationError("lognormal estimation requires strictly positive (> 0) observations")

    logs = [math.log(x) for x in nums]
    n = len(logs)
    mu = math.fsum(logs) / n
    var = math.fsum((y - mu) ** 2 for y in logs) / (n - 1)
    sigma = math.sqrt(var)
    mean = math.fsum(nums) / n
    return {
        "dist": "lognormal",
        "mu": mu,
        "sigma": sigma,
        "n": n,
        "min": min(nums),
        "max": max(nums),
        "mean": mean,
    }


def _student_t_em_for_df(nums: Sequence[float], df: float) -> tuple[float, float, float]:
    """Deterministic EM MLE for ``(loc, scale)`` of Student-t given fixed ``df``; returns ``(loc, scale, ll)``."""
    n = len(nums)
    loc = math.fsum(nums) / n
    var = math.fsum((x - loc) ** 2 for x in nums) / n
    scale = math.sqrt(max(var * max((df - 2.0) / df, 0.1), 1e-18))

    for _ in range(40):
        inv_scale2 = 1.0 / (scale * scale)
        w_sum = 0.0
        wx_sum = 0.0
        for x in nums:
            diff = x - loc
            w = (df + 1.0) / (df + (diff * diff) * inv_scale2)
            w_sum += w
            wx_sum += w * x
        new_loc = wx_sum / w_sum

        wdiff2_sum = 0.0
        for x in nums:
            diff = x - new_loc
            w = (df + 1.0) / (df + (diff * diff) * inv_scale2)
            wdiff2_sum += w * diff * diff
        new_scale = math.sqrt(max(wdiff2_sum / n, 1e-18))
        if abs(new_loc - loc) <= 1e-11 * (1.0 + abs(loc)) and abs(new_scale - scale) <= 1e-11 * (
            1.0 + scale
        ):
            loc, scale = new_loc, new_scale
            break
        loc, scale = new_loc, new_scale

    const = (
        math.lgamma((df + 1.0) * 0.5)
        - math.lgamma(df * 0.5)
        - 0.5 * math.log(math.pi * df)
        - math.log(scale)
    )
    inv_df_s2 = 1.0 / (df * scale * scale)
    ll = n * const - 0.5 * (df + 1.0) * math.fsum(
        math.log1p(((x - loc) ** 2) * inv_df_s2) for x in nums
    )
    return loc, scale, ll


def fit_student_t(values: Sequence[Any]) -> dict[str, Any]:
    """Fit a deterministic Student-t distribution (``df``, ``loc``, ``scale``) via profile MLE."""
    nums = _extract_finite_floats(values, label="student_t")
    n = len(nums)
    if n < 4:
        raise HydrationError("student_t estimation requires at least 4 observations")

    mean = math.fsum(nums) / n
    m2 = math.fsum((x - mean) ** 2 for x in nums) / n
    if m2 <= 0.0:
        raise HydrationError("student_t estimation requires non-zero variance")
    m4 = math.fsum((x - mean) ** 4 for x in nums) / n
    excess_kurtosis = (m4 / (m2 * m2)) - 3.0

    # Deterministic log-spaced coarse grid over df in [2.05, 100.0] followed by golden-section refinement.
    log_lo, log_hi = math.log(2.05), math.log(100.0)
    grid_steps = 24
    grid = [math.exp(log_lo + (log_hi - log_lo) * i / grid_steps) for i in range(grid_steps + 1)]
    best_idx = 0
    best_tuple = _student_t_em_for_df(nums, grid[0])
    for idx in range(1, len(grid)):
        candidate = _student_t_em_for_df(nums, grid[idx])
        if candidate[2] > best_tuple[2]:
            best_idx = idx
            best_tuple = candidate

    a = math.log(grid[max(0, best_idx - 1)])
    b = math.log(grid[min(len(grid) - 1, best_idx + 1)])
    phi = (math.sqrt(5.0) - 1.0) * 0.5
    c = b - phi * (b - a)
    d = a + phi * (b - a)
    fc = _student_t_em_for_df(nums, math.exp(c))
    fd = _student_t_em_for_df(nums, math.exp(d))
    for _ in range(28):
        if fc[2] > fd[2]:
            b = d
            d = c
            fd = fc
            c = b - phi * (b - a)
            fc = _student_t_em_for_df(nums, math.exp(c))
        else:
            a = c
            c = d
            fc = fd
            d = a + phi * (b - a)
            fd = _student_t_em_for_df(nums, math.exp(d))

    best_log_df = 0.5 * (a + b)
    df = math.exp(best_log_df)
    loc, scale, _ = _student_t_em_for_df(nums, df)

    return {
        "dist": "student_t",
        "df": df,
        "loc": loc,
        "scale": scale,
        "n": n,
        "min": min(nums),
        "max": max(nums),
        "mean": mean,
        "excess_kurtosis": excess_kurtosis,
    }


def compute_empirical_quantiles(
    values: Sequence[Any],
    *,
    levels: Mapping[str, float] | None = None,
) -> dict[str, Any]:
    """Compute a deterministic empirical quantile table (default ``p05/p25/p50/p75/p95/p99``)."""
    nums = _extract_finite_floats(values, label="quantiles")
    ordered = sorted(nums)
    chosen = dict(DEFAULT_QUANTILE_LEVELS) if levels is None else dict(levels)
    table: dict[str, Any] = {
        name: _quantile_sorted(ordered, prob) for name, prob in chosen.items()
    }
    table["min"] = ordered[0]
    table["max"] = ordered[-1]
    table["mean"] = math.fsum(ordered) / len(ordered)
    table["n"] = len(ordered)
    return table


def compute_scalar_stat(values: Sequence[Any], stat: str) -> float:
    """Compute a single scalar empirical statistic (e.g. ``p95``, ``mean``, ``median``, ``std``)."""
    nums = _extract_finite_floats(values, label=f"scalar({stat})")
    key = stat.strip().lower()
    if key == "mean":
        return math.fsum(nums) / len(nums)
    if key == "median":
        return _quantile_sorted(sorted(nums), 0.50)
    if key == "min":
        return min(nums)
    if key == "max":
        return max(nums)
    if key == "sum":
        return math.fsum(nums)
    if key == "count":
        return float(len(nums))
    if key == "std":
        if len(nums) < 2:
            raise HydrationError("std requires at least 2 observations")
        mean = math.fsum(nums) / len(nums)
        return math.sqrt(math.fsum((x - mean) ** 2 for x in nums) / (len(nums) - 1))
    if match := _QUANTILE_NAME_RE.fullmatch(key):
        pct = float(match.group(1))
        if not (0.0 <= pct <= 100.0):
            raise HydrationError(f"invalid quantile percentage: {stat!r}")
        return _quantile_sorted(sorted(nums), pct / 100.0)
    raise HydrationError(f"unsupported scalar statistic: {stat!r}")


def _json_index_value(raw: Any) -> str | int | float:
    if isinstance(raw, bool):
        return int(raw)
    if isinstance(raw, int):
        return raw
    if isinstance(raw, float) and math.isfinite(raw):
        return raw
    if isinstance(raw, (datetime, date)):
        return raw.isoformat()
    return str(raw)


def extract_shock_vector(
    series: Sequence[tuple[Any, Any]],
    *,
    order_by: str | None = None,
    transform: ShockTransform = "raw",
    limit: int | None = None,
) -> dict[str, Any]:
    """Build a deterministically ordered historical shock vector or cashflow replay series."""
    if transform not in ("raw", "diff", "pct_change", "log_return"):
        raise HydrationError(f"unsupported shock_vector transform: {transform!r}")
    pairs: list[tuple[Any, float]] = []
    for idx_val, raw_val in series:
        if raw_val is None:
            continue
        if isinstance(raw_val, bool):
            raise HydrationError("shock_vector: boolean values are not valid numeric observations")
        try:
            num = float(raw_val)
        except (TypeError, ValueError) as error:
            raise HydrationError(f"shock_vector: non-numeric observation {raw_val!r}") from error
        if not math.isfinite(num):
            raise HydrationError(f"shock_vector: non-finite observation {raw_val!r}")
        pairs.append((idx_val, num))

    if order_by is not None:
        pairs.sort(key=lambda item: (item[0] is None, _json_index_value(item[0])))

    if limit is not None:
        if limit <= 0:
            raise HydrationError(f"shock_vector limit must be positive, got {limit}")
        pairs = pairs[:limit]

    if not pairs:
        raise HydrationError("shock_vector: no valid numeric observations found")

    raw_indices = [_json_index_value(idx) for idx, _ in pairs]
    raw_values = [val for _, val in pairs]

    if transform == "raw":
        indices = raw_indices
        shocks = raw_values
    else:
        if len(raw_values) < 2:
            raise HydrationError(f"shock_vector transform {transform!r} requires at least 2 observations")
        indices = raw_indices[1:]
        shocks = []
        for prev, curr in itertools.pairwise(raw_values):
            if transform == "diff":
                shocks.append(curr - prev)
            elif transform == "pct_change":
                if prev == 0.0:
                    raise HydrationError("shock_vector pct_change encountered zero denominator")
                shocks.append((curr - prev) / prev)
            elif transform == "log_return":
                if prev <= 0.0 or curr <= 0.0:
                    raise HydrationError("shock_vector log_return requires strictly positive values")
                shocks.append(math.log(curr / prev))

    ordered = sorted(shocks)
    return {
        "kind": "shock_vector",
        "transform": transform,
        "order_by": order_by,
        "length": len(shocks),
        "indices": indices,
        "values": shocks,
        "summary": {
            "min": ordered[0],
            "max": ordered[-1],
            "mean": math.fsum(ordered) / len(ordered),
            "p05": _quantile_sorted(ordered, 0.05),
            "p50": _quantile_sorted(ordered, 0.50),
            "p95": _quantile_sorted(ordered, 0.95),
            "p99": _quantile_sorted(ordered, 0.99),
        },
    }


# ---------------------------------------------------------------------------
# WAP HMAC-SHA256 Attestation & Deterministic Provenance Merkle Tree
# ---------------------------------------------------------------------------


def _resolve_signing_material(
    hmac_key: bytes | str | TrustedKeyRing,
    *,
    key_id: str | None = None,
) -> tuple[bytes, str]:
    if isinstance(hmac_key, TrustedKeyRing):
        if key_id is not None:
            entry = hmac_key.get(key_id)
            if entry is None or entry.algorithm != HMAC_SHA256 or entry.status != ACTIVE:
                raise HydrationError(f"key_id {key_id!r} is not an active hmac-sha256 signing key")
            return entry.material, entry.key_id
        active = hmac_key.active_keys(HMAC_SHA256)
        if not active:
            raise HydrationError("trusted key ring has no active hmac-sha256 key")
        return active[0].material, active[0].key_id

    material = hmac_key.encode("utf-8") if isinstance(hmac_key, str) else bytes(hmac_key)
    if not material:
        raise HydrationError("hmac_key must be non-empty")
    resolved_id = key_id if key_id is not None else "metron-hmac-" + hashlib.sha256(material).hexdigest()[:16]
    if not resolved_id.strip():
        raise HydrationError("hmac_key_id must be non-empty when provided")
    return material, resolved_id


def _attestation_payload(
    *,
    model_id: str,
    parameter_key: str,
    source_kind: str,
    source_ref: str,
    source_digest: str,
    value: Any,
    key_id: str,
    wap_snapshot_id: str | None,
    wap_receipt_sha256: str | None,
) -> dict[str, Any]:
    return {
        "attestation_version": ATTESTATION_VERSION,
        "key_id": key_id,
        "model_id": model_id,
        "parameter_key": parameter_key,
        "source_kind": source_kind,
        "source_ref": source_ref,
        "source_digest": source_digest,
        "value": value,
        "wap_snapshot_id": wap_snapshot_id,
        "wap_receipt_sha256": wap_receipt_sha256,
    }


def _compute_hmac_hex(payload: Mapping[str, Any], secret: bytes) -> str:
    return hmac.new(secret, _canonical_json_bytes(dict(payload)), hashlib.sha256).hexdigest()


def _verify_hmac_attestation(
    payload: Mapping[str, Any],
    claimed_hmac: str,
    hmac_key: bytes | str | TrustedKeyRing,
    *,
    claimed_key_id: str | None,
    signed_at: str | None,
    parameter_key: str,
) -> None:
    if not isinstance(claimed_hmac, str) or not _SHA256_HEX_RE.fullmatch(claimed_hmac):
        raise ProvenanceTamperError(
            f"parameter {parameter_key!r}: malformed wap_hmac_sha256 attestation"
        )

    if isinstance(hmac_key, TrustedKeyRing):
        hmac_keys = hmac_key.keys_for(HMAC_SHA256)
        if not hmac_keys:
            raise ProvenanceTamperError(
                f"parameter {parameter_key!r}: trusted key ring contains no hmac-sha256 keys"
            )
        if claimed_key_id is not None:
            entry = hmac_key.get(claimed_key_id)
            if entry is None or entry.algorithm != HMAC_SHA256:
                raise ProvenanceTamperError(
                    f"parameter {parameter_key!r}: unknown or non-HMAC key_id {claimed_key_id!r}"
                )
            if not entry.is_valid_at(signed_at, require_tz=False):
                raise ProvenanceTamperError(
                    f"parameter {parameter_key!r}: key_id {claimed_key_id!r} is retired/expired for {signed_at!r}"
                )
            expected = _compute_hmac_hex(payload, entry.material)
            if not hmac.compare_digest(claimed_hmac, expected):
                raise ProvenanceTamperError(
                    f"parameter {parameter_key!r}: WAP HMAC-SHA256 signature verification failed"
                )
            return
        for entry in hmac_keys:
            if not entry.is_valid_at(signed_at, require_tz=False):
                continue
            expected = _compute_hmac_hex({**payload, "key_id": entry.key_id}, entry.material)
            if hmac.compare_digest(claimed_hmac, expected):
                return
        raise ProvenanceTamperError(
            f"parameter {parameter_key!r}: WAP HMAC-SHA256 signature did not verify against trusted key ring"
        )

    material = hmac_key.encode("utf-8") if isinstance(hmac_key, str) else bytes(hmac_key)
    if not material:
        raise ProvenanceTamperError("hmac_key must be non-empty for verification")
    expected = _compute_hmac_hex(payload, material)
    if not hmac.compare_digest(claimed_hmac, expected):
        raise ProvenanceTamperError(
            f"parameter {parameter_key!r}: WAP HMAC-SHA256 signature verification failed"
        )


def _is_bound_parameter(spec: Mapping[str, Any]) -> bool:
    status = spec.get("status")
    source_kind = spec.get("source_kind")
    return status != STATUS_UNBOUND and source_kind != SOURCE_KIND_UNBOUND


def _merkle_leaf_hash(key: str, source_kind: str, source_digest: str, wap_hmac_sha256: str) -> bytes:
    leaf_payload = _canonical_json_bytes([key, source_kind, source_digest, wap_hmac_sha256])
    return hashlib.sha256(b"\x00" + leaf_payload).digest()


def _merkle_root_from_hashes(leaf_hashes: Sequence[bytes]) -> str:
    if not leaf_hashes:
        return "sha256:" + hashlib.sha256(EMPTY_MERKLE_SEED).hexdigest()
    level = list(leaf_hashes)
    while len(level) > 1:
        next_level: list[bytes] = []
        for idx in range(0, len(level), 2):
            left = level[idx]
            right = level[idx + 1] if idx + 1 < len(level) else left
            next_level.append(hashlib.sha256(b"\x01" + left + right).digest())
        level = next_level
    return "sha256:" + level[0].hex()


def compute_provenance_merkle_root(
    parameters: Mapping[str, Mapping[str, Any]],
    *,
    digest_overrides: Mapping[str, str] | None = None,
) -> tuple[str, list[dict[str, str]]]:
    """Compute deterministic ``input_provenance_merkle_root`` over all bound parameters.

    Each leaf binds ``(key, source_kind, source_digest, wap_hmac_sha256)`` in sorted ``key`` order.
    Unbound parameters (``status == "unbound"`` or ``source_kind == "unbound"``) are excluded.
    """
    overrides = digest_overrides or {}
    leaves: list[dict[str, str]] = []
    leaf_hashes: list[bytes] = []

    for key in sorted(parameters):
        param = parameters[key]
        if not isinstance(param, Mapping) or not _is_bound_parameter(param):
            continue
        source_kind = str(param.get("source_kind", ""))
        source_digest = str(overrides.get(key, param.get("source_digest") or ""))
        wap_hmac = str(param.get("wap_hmac_sha256") or "")
        leaf_digest = _merkle_leaf_hash(key, source_kind, source_digest, wap_hmac)
        leaf_hashes.append(leaf_digest)
        leaves.append(
            {
                "key": key,
                "source_kind": source_kind,
                "source_digest": source_digest,
                "wap_hmac_sha256": wap_hmac,
                "leaf_sha256": "sha256:" + leaf_digest.hex(),
            }
        )

    return _merkle_root_from_hashes(leaf_hashes), leaves


# ---------------------------------------------------------------------------
# Hydration Binding Spec & Model Hydrator
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ParameterBinding:
    """Declarative binding mapping one ``chora.model-v1`` parameter slot to a ``metron://`` handle."""

    source_ref: str
    column: str
    kind: HydrationKind
    stat: str | None = None
    order_by: str | None = None
    transform: ShockTransform = "raw"
    limit: int | None = None
    sql: str | None = None
    snapshot_id: str | None = None
    as_of: str | None = None
    quantile_levels: Mapping[str, float] | None = None
    allow_overwrite: bool = False

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> ParameterBinding:
        if not isinstance(raw, Mapping):
            raise HydrationError("each parameter binding must be a mapping")
        source_ref = raw.get("source_ref")
        column = raw.get("column")
        kind = raw.get("kind")
        if not isinstance(source_ref, str) or not source_ref:
            raise HydrationError("binding requires a non-empty 'source_ref'")
        if not isinstance(column, str) or not column:
            raise HydrationError("binding requires a non-empty 'column'")
        if kind not in ("lognormal", "student_t", "quantiles", "shock_vector", "scalar"):
            raise HydrationError(f"unsupported binding kind: {kind!r}")
        transform = raw.get("transform", "raw")
        if transform not in ("raw", "diff", "pct_change", "log_return"):
            raise HydrationError(f"unsupported shock_vector transform: {transform!r}")
        limit_val = raw.get("limit")
        if limit_val is not None and (not isinstance(limit_val, int) or isinstance(limit_val, bool)):
            raise HydrationError("binding 'limit' must be an integer")
        return cls(
            source_ref=source_ref,
            column=column,
            kind=kind,
            stat=raw.get("stat"),
            order_by=raw.get("order_by"),
            transform=transform,
            limit=limit_val,
            sql=raw.get("sql"),
            snapshot_id=raw.get("snapshot_id"),
            as_of=raw.get("as_of"),
            quantile_levels=raw.get("quantile_levels"),
            allow_overwrite=bool(raw.get("allow_overwrite", False)),
        )


def _coerce_typed_scalar(value: float, slot_type: str | None, param_key: str) -> int | float:
    if slot_type in ("u64", "i64", "fixed_u256", "fixed_i128"):
        if not math.isfinite(value):
            raise HydrationError(f"parameter {param_key!r}: non-finite value cannot bind to {slot_type}")
        rounded = round(value)
        if slot_type in ("u64", "fixed_u256") and rounded < 0:
            raise HydrationError(f"parameter {param_key!r}: negative value {value} cannot bind to {slot_type}")
        return int(rounded)
    return float(value)


def _compute_binding_value(
    binding: ParameterBinding,
    col_names: tuple[str, ...],
    rows: Sequence[tuple[Any, ...]],
    slot_type: str | None,
    param_key: str,
) -> Any:
    if binding.column not in col_names:
        raise HydrationError(
            f"parameter {param_key!r}: column {binding.column!r} not found in dataset "
            f"(available: {', '.join(col_names)})"
        )
    col_idx = col_names.index(binding.column)

    if binding.kind == "shock_vector":
        if binding.order_by is not None:
            if binding.order_by not in col_names:
                raise HydrationError(
                    f"parameter {param_key!r}: order_by column {binding.order_by!r} not found in dataset"
                )
            ord_idx = col_names.index(binding.order_by)
            series = [(row[ord_idx], row[col_idx]) for row in rows]
        else:
            series = [(i, row[col_idx]) for i, row in enumerate(rows)]
        return extract_shock_vector(
            series,
            order_by=binding.order_by,
            transform=binding.transform,
            limit=binding.limit,
        )

    col_values = [row[col_idx] for row in rows]
    if binding.kind == "lognormal":
        return fit_lognormal(col_values)
    if binding.kind == "student_t":
        return fit_student_t(col_values)
    if binding.kind == "quantiles":
        return compute_empirical_quantiles(col_values, levels=binding.quantile_levels)
    if binding.kind == "scalar":
        if not binding.stat:
            raise HydrationError(f"parameter {param_key!r}: kind='scalar' requires 'stat' (e.g. 'p95', 'mean')")
        scalar = compute_scalar_stat(col_values, binding.stat)
        return _coerce_typed_scalar(scalar, slot_type, param_key)

    raise HydrationError(f"unsupported binding kind: {binding.kind!r}")


def _validate_chora_model(model: Mapping[str, Any]) -> tuple[str, dict[str, Any]]:
    if not isinstance(model, Mapping):
        raise HydrationError("chora model manifest must be a JSON object")
    if model.get("schema") != CHORA_MODEL_SCHEMA:
        raise HydrationError(
            f"expected schema {CHORA_MODEL_SCHEMA!r}, got {model.get('schema')!r}"
        )
    model_id = model.get("model_id")
    if not isinstance(model_id, str) or not model_id.strip():
        raise HydrationError("chora.model-v1 manifest requires a non-empty 'model_id'")
    params = model.get("parameters")
    if not isinstance(params, Mapping):
        raise HydrationError("chora.model-v1 manifest requires a 'parameters' object")
    return model_id, copy.deepcopy(dict(model))


def hydrate_chora_model(
    model: Mapping[str, Any],
    bindings: Mapping[str, ParameterBinding | Mapping[str, Any]],
    dataset_store: DatasetStore | Catalog | Path | Mapping[str, Path | str | DatasetSource],
    *,
    hmac_key: bytes | str | TrustedKeyRing,
    hmac_key_id: str | None = None,
) -> dict[str, Any]:
    """Hydrate requested parameter slots of a ``chora.model-v1`` manifest from Metron datasets.

    - Leaves all unmapped ``unbound`` slots untouched (zero-guess law: ``CHORA-INV-03``).
    - Refuses unknown parameter keys not declared in ``model["parameters"]``.
    - Stamps ``source_kind: "metron_attested"``, ``source_ref``, ``source_digest``,
      ``wap_hmac_sha256``, ``wap_hmac_key_id``, ``wap_attestation``, and ``status: "bound"``.
    - Computes deterministic ``input_provenance_merkle_root`` over all bound parameters.
    """
    model_id, hydrated = _validate_chora_model(model)
    store = DatasetStore.from_input(dataset_store)
    secret, resolved_key_id = _resolve_signing_material(hmac_key, key_id=hmac_key_id)
    parameters: dict[str, dict[str, Any]] = hydrated["parameters"]
    hydrated_at = utc()
    read_cache: dict[
        tuple[str, str | None, str | None, str | None],
        tuple[ResolvedDataset, tuple[str, ...], list[tuple[Any, ...]], DatasetDigest],
    ] = {}

    for param_key in sorted(bindings):
        if param_key not in parameters:
            raise HydrationError(
                f"binding targets unknown parameter slot {param_key!r} (not declared in model.parameters)"
            )
        slot = parameters[param_key]
        if not isinstance(slot, dict):
            raise HydrationError(f"parameter slot {param_key!r} must be a JSON object")

        raw_binding = bindings[param_key]
        binding = (
            raw_binding
            if isinstance(raw_binding, ParameterBinding)
            else ParameterBinding.from_mapping(raw_binding)
        )

        # Fail closed rather than silently clobbering an already-bound non-Metron parameter.
        if (
            _is_bound_parameter(slot)
            and slot.get("source_kind") != SOURCE_KIND_METRON
            and not binding.allow_overwrite
        ):
            raise HydrationError(
                f"parameter {param_key!r} is already bound with source_kind={slot.get('source_kind')!r}; "
                "set allow_overwrite=True to replace"
            )

        cache_key = (binding.source_ref, binding.sql, binding.snapshot_id, binding.as_of)
        if cache_key in read_cache:
            resolved, col_names, rows, digest = read_cache[cache_key]
        else:
            resolved = store.resolve(
                binding.source_ref,
                sql=binding.sql,
                snapshot_id=binding.snapshot_id,
                as_of=binding.as_of,
            )
            col_names, col_types, rows = _fetch_resolved_rows(resolved)
            digest = _digest_rows(col_names, col_types, rows, parquet_path=resolved.parquet_path)
            read_cache[cache_key] = (resolved, col_names, rows, digest)
        computed_value = _compute_binding_value(
            binding, col_names, rows, slot.get("type"), param_key
        )

        payload = _attestation_payload(
            model_id=model_id,
            parameter_key=param_key,
            source_kind=SOURCE_KIND_METRON,
            source_ref=resolved.handle.raw,
            source_digest=digest.source_digest,
            value=computed_value,
            key_id=resolved_key_id,
            wap_snapshot_id=resolved.wap_snapshot_id,
            wap_receipt_sha256=resolved.wap_receipt_sha256,
        )
        mac_hex = _compute_hmac_hex(payload, secret)

        attestation: dict[str, Any] = {
            "version": ATTESTATION_VERSION,
            "algorithm": HMAC_SHA256,
            "key_id": resolved_key_id,
            "hmac_sha256": mac_hex,
            "estimator": binding.kind,
            "column": binding.column,
            "row_count": digest.row_count,
            "attested_at": hydrated_at,
            "snapshot_id": resolved.wap_snapshot_id,
            "receipt_sha256": resolved.wap_receipt_sha256,
        }
        if digest.parquet_file_sha256 is not None:
            attestation["parquet_file_sha256"] = digest.parquet_file_sha256
        if resolved.sql is not None:
            attestation["query_sql"] = resolved.sql

        updated_slot = dict(slot)
        updated_slot["value"] = computed_value
        updated_slot["source_kind"] = SOURCE_KIND_METRON
        updated_slot["source_ref"] = resolved.handle.raw
        updated_slot["source_digest"] = digest.source_digest
        updated_slot["wap_hmac_sha256"] = mac_hex
        updated_slot["wap_hmac_key_id"] = resolved_key_id
        updated_slot["wap_attestation"] = attestation
        updated_slot["status"] = STATUS_BOUND
        parameters[param_key] = updated_slot

    merkle_root, leaves = compute_provenance_merkle_root(parameters)
    unbound = sorted(key for key, spec in parameters.items() if not _is_bound_parameter(spec))
    hydrated["input_provenance_merkle_root"] = merkle_root
    hydrated["provenance"] = {
        "merkle_algorithm": MERKLE_ALGORITHM,
        "input_provenance_merkle_root": merkle_root,
        "leaf_count": len(leaves),
        "leaves": leaves,
        "unbound_parameters": unbound,
        "hydrated_by": "metron",
        "hydrated_at": hydrated_at,
    }
    return hydrated


# ---------------------------------------------------------------------------
# Verification & Mandatory Sabotage Gate
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ProvenanceVerificationResult:
    """Verified provenance audit result for a hydrated ``chora.model-v1`` manifest."""

    valid: bool
    input_provenance_merkle_root: str
    verified_parameters: tuple[str, ...]
    unbound_parameters: tuple[str, ...] = field(default_factory=tuple)
    recomputed_digests: Mapping[str, str] = field(default_factory=dict)


def verify_hydrated_model_provenance(
    hydrated_model: Mapping[str, Any],
    dataset_store: DatasetStore | Catalog | Path | Mapping[str, Path | str | DatasetSource],
    *,
    hmac_key: bytes | str | TrustedKeyRing,
    require_all_bound: bool = False,
) -> ProvenanceVerificationResult:
    """Recompute Parquet/DuckDB row digests, WAP HMACs, and ``input_provenance_merkle_root``.

    **Mandatory sabotage gate (METRON-180):** mutating even 1 row in an underlying Parquet file
    recomputes a different canonical row-level digest and Merkle root, deterministically failing
    closed with :class:`ProvenanceTamperError`.
    """
    try:
        model_id, _ = _validate_chora_model(hydrated_model)
    except HydrationError as error:
        raise ProvenanceTamperError(str(error)) from error

    claimed_root = hydrated_model.get("input_provenance_merkle_root")
    if not isinstance(claimed_root, str) or not _SHA256_PREFIXED_RE.fullmatch(claimed_root):
        raise ProvenanceTamperError(
            f"missing or malformed input_provenance_merkle_root: {claimed_root!r}"
        )

    prov_block = hydrated_model.get("provenance")
    if isinstance(prov_block, Mapping) and "input_provenance_merkle_root" in prov_block:
        nested_root = prov_block.get("input_provenance_merkle_root")
        if not isinstance(nested_root, str) or not hmac.compare_digest(nested_root, claimed_root):
            raise ProvenanceTamperError(
                "provenance.input_provenance_merkle_root disagrees with top-level input_provenance_merkle_root"
            )

    store = DatasetStore.from_input(dataset_store)
    parameters: Mapping[str, Any] = hydrated_model["parameters"]
    unbound_keys: list[str] = []
    verified_keys: list[str] = []
    recomputed_digests: dict[str, str] = {}
    verify_cache: dict[
        tuple[str, str | None, str | None],
        tuple[ResolvedDataset, DatasetDigest],
    ] = {}

    for param_key in sorted(parameters):
        slot = parameters[param_key]
        if not isinstance(slot, Mapping):
            raise ProvenanceTamperError(f"parameter {param_key!r} must be a JSON object")

        if not _is_bound_parameter(slot):
            unbound_keys.append(param_key)
            if require_all_bound:
                raise ProvenanceTamperError(
                    f"parameter {param_key!r} is unbound (require_all_bound=True)"
                )
            continue

        if slot.get("source_kind") != SOURCE_KIND_METRON:
            continue

        if slot.get("status") != STATUS_BOUND:
            raise ProvenanceTamperError(
                f"metron_attested parameter {param_key!r} must have status='bound', got {slot.get('status')!r}"
            )
        source_ref = slot.get("source_ref")
        claimed_digest = slot.get("source_digest")
        claimed_hmac = slot.get("wap_hmac_sha256")
        if not isinstance(source_ref, str):
            raise ProvenanceTamperError(f"parameter {param_key!r}: missing source_ref")
        if not isinstance(claimed_digest, str) or not _SHA256_PREFIXED_RE.fullmatch(claimed_digest):
            raise ProvenanceTamperError(
                f"parameter {param_key!r}: missing or malformed source_digest {claimed_digest!r}"
            )
        if not isinstance(claimed_hmac, str) or not _SHA256_HEX_RE.fullmatch(claimed_hmac):
            raise ProvenanceTamperError(
                f"parameter {param_key!r}: missing or malformed wap_hmac_sha256"
            )

        attestation = slot.get("wap_attestation")
        if attestation is not None and not isinstance(attestation, Mapping):
            raise ProvenanceTamperError(f"parameter {param_key!r}: wap_attestation must be an object")

        claimed_key_id = slot.get("wap_hmac_key_id")
        if attestation is not None:
            att_hmac = attestation.get("hmac_sha256")
            if att_hmac is not None and not hmac.compare_digest(str(att_hmac), claimed_hmac):
                raise ProvenanceTamperError(
                    f"parameter {param_key!r}: wap_attestation.hmac_sha256 disagrees with wap_hmac_sha256"
                )
            att_key_id = attestation.get("key_id")
            if claimed_key_id is not None and att_key_id is not None and str(att_key_id) != str(claimed_key_id):
                raise ProvenanceTamperError(
                    f"parameter {param_key!r}: wap_attestation.key_id disagrees with wap_hmac_key_id"
                )
            if claimed_key_id is None and isinstance(att_key_id, str):
                claimed_key_id = att_key_id

        snap_id = attestation.get("snapshot_id") if isinstance(attestation, Mapping) else None
        receipt_sha = attestation.get("receipt_sha256") if isinstance(attestation, Mapping) else None
        query_sql = attestation.get("query_sql") if isinstance(attestation, Mapping) else None
        signed_at = attestation.get("attested_at") if isinstance(attestation, Mapping) else None

        query_sql_str = query_sql if isinstance(query_sql, str) else None
        snap_id_str = snap_id if isinstance(snap_id, str) else None
        v_key = (source_ref, query_sql_str, snap_id_str)
        try:
            if v_key in verify_cache:
                resolved, live_digest_obj = verify_cache[v_key]
            else:
                resolved = store.resolve(
                    source_ref,
                    sql=query_sql_str,
                    snapshot_id=snap_id_str,
                )
                live_digest_obj = compute_dataset_digest(resolved)
                verify_cache[v_key] = (resolved, live_digest_obj)
        except HydrationError as error:
            raise ProvenanceTamperError(
                f"parameter {param_key!r}: failed to re-resolve dataset {source_ref!r}: {error}"
            ) from error

        recomputed_digests[param_key] = live_digest_obj.source_digest
        if not hmac.compare_digest(live_digest_obj.source_digest, claimed_digest):
            live_root, _ = compute_provenance_merkle_root(
                parameters, digest_overrides=recomputed_digests
            )
            raise ProvenanceTamperError(
                f"parameter {param_key!r} ({source_ref}): underlying dataset digest mismatch "
                f"(expected {claimed_digest}, recomputed {live_digest_obj.source_digest}; "
                f"recomputed input_provenance_merkle_root {live_root} != {claimed_root})"
            )

        if (
            receipt_sha is not None
            and resolved.wap_receipt_sha256 is not None
            and not hmac.compare_digest(str(receipt_sha), resolved.wap_receipt_sha256)
        ):
            raise ProvenanceTamperError(
                f"parameter {param_key!r}: WAP receipt SHA-256 mismatch "
                f"(expected {receipt_sha}, live {resolved.wap_receipt_sha256})"
            )

        # Recompute and verify WAP HMAC-SHA256 using live_digest_obj.source_digest and stamped value.
        key_id_for_payload = str(claimed_key_id) if isinstance(claimed_key_id, str) else ""
        if not key_id_for_payload and not isinstance(hmac_key, TrustedKeyRing):
            mat = hmac_key.encode("utf-8") if isinstance(hmac_key, str) else bytes(hmac_key)
            key_id_for_payload = "metron-hmac-" + hashlib.sha256(mat).hexdigest()[:16]

        payload = _attestation_payload(
            model_id=model_id,
            parameter_key=param_key,
            source_kind=SOURCE_KIND_METRON,
            source_ref=source_ref,
            source_digest=live_digest_obj.source_digest,
            value=slot.get("value"),
            key_id=key_id_for_payload,
            wap_snapshot_id=snap_id if isinstance(snap_id, str) else None,
            wap_receipt_sha256=receipt_sha if isinstance(receipt_sha, str) else None,
        )
        _verify_hmac_attestation(
            payload,
            claimed_hmac,
            hmac_key,
            claimed_key_id=str(claimed_key_id) if isinstance(claimed_key_id, str) else None,
            signed_at=str(signed_at) if isinstance(signed_at, str) else None,
            parameter_key=param_key,
        )
        verified_keys.append(param_key)

    recomputed_root, _ = compute_provenance_merkle_root(
        parameters, digest_overrides=recomputed_digests
    )
    if not hmac.compare_digest(recomputed_root, claimed_root):
        raise ProvenanceTamperError(
            f"input_provenance_merkle_root mismatch: claimed {claimed_root}, recomputed {recomputed_root}"
        )

    return ProvenanceVerificationResult(
        valid=True,
        input_provenance_merkle_root=recomputed_root,
        verified_parameters=tuple(verified_keys),
        unbound_parameters=tuple(unbound_keys),
        recomputed_digests=recomputed_digests,
    )
