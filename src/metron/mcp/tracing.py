"""ADR-0014 MCP observability: W3C ``_meta.traceparent`` extraction and zero-content spans.

Implements:
- W3C ``traceparent`` / ``tracestate`` extraction from JSON-RPC ``params._meta`` with HTTP header fallback.
- Child span naming ``<mcp.method> <tool_name>`` (e.g. ``tools/call metron/query_published_vintage``).
- Disjoint ``mcp.tool.outcome`` classification (``ok | tool_error | abstain | protocol_error``).
- ``OBS-INV-01``: zero raw SQL, prompts, completions, secrets, or row text in telemetry spans; only digests,
  counts, and safe operational metadata.
- ``OBS-INV-02``: custody-tagged routing that fails closed and never forwards ``owner_private``,
  ``engagement_airgap``, or ``tlp_restricted`` spans (including ``personal_ledgers``) to remote OTLP
  collectors (``OTEL_EXPORTER_OTLP_ENDPOINT`` / ``OTEL_EXPORTER_OTLP_TRACES_ENDPOINT``).
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import fcntl
import hashlib
import json
import logging
import os
import re
import secrets
import threading
import urllib.error
import urllib.request
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, Protocol
from urllib.parse import unquote

from mcp import McpError, types

from .. import __version__
from ..contract import Asset, _is_private_asset
from ..orchestrator import backfill
from ..wap.hygiene import scrub
from .access import Caller
from .tools import Lake

logger = logging.getLogger("metron.mcp.tracing")

# ---------------------------------------------------------------------------
# Canonical ADR-0014 enums & attribute keys
# ---------------------------------------------------------------------------

type ToolOutcome = Literal["ok", "tool_error", "abstain", "protocol_error"]
type SpanStatus = Literal["UNSET", "OK", "ERROR"]
type CustodyClass = Literal[
    "public_reference",
    "topical_corpus",
    "engagement_airgap",
    "owner_private",
    "tlp_restricted",
]
type TraceSource = Literal["meta", "http", "generated"]
type PrimitiveValue = str | int | float | bool
type AttributeValue = PrimitiveValue | tuple[PrimitiveValue, ...]

OUTCOME_OK: ToolOutcome = "ok"
OUTCOME_TOOL_ERROR: ToolOutcome = "tool_error"
OUTCOME_ABSTAIN: ToolOutcome = "abstain"
OUTCOME_PROTOCOL_ERROR: ToolOutcome = "protocol_error"
TOOL_OUTCOMES: frozenset[str] = frozenset(
    {OUTCOME_OK, OUTCOME_TOOL_ERROR, OUTCOME_ABSTAIN, OUTCOME_PROTOCOL_ERROR}
)

STATUS_UNSET: SpanStatus = "UNSET"
STATUS_OK: SpanStatus = "OK"
STATUS_ERROR: SpanStatus = "ERROR"
_OTLP_STATUS_CODE: dict[SpanStatus, int] = {STATUS_UNSET: 0, STATUS_OK: 1, STATUS_ERROR: 2}

CUSTODY_PUBLIC_REFERENCE: CustodyClass = "public_reference"
CUSTODY_TOPICAL_CORPUS: CustodyClass = "topical_corpus"
CUSTODY_ENGAGEMENT_AIRGAP: CustodyClass = "engagement_airgap"
CUSTODY_OWNER_PRIVATE: CustodyClass = "owner_private"
CUSTODY_TLP_RESTRICTED: CustodyClass = "tlp_restricted"

REMOTE_ALLOWED_CUSTODY_CLASSES: frozenset[str] = frozenset(
    {CUSTODY_PUBLIC_REFERENCE, CUSTODY_TOPICAL_CORPUS}
)
RESTRICTED_CUSTODY_CLASSES: frozenset[str] = frozenset(
    {CUSTODY_ENGAGEMENT_AIRGAP, CUSTODY_OWNER_PRIVATE, CUSTODY_TLP_RESTRICTED}
)
CUSTODY_CLASSES: frozenset[str] = REMOTE_ALLOWED_CUSTODY_CLASSES | RESTRICTED_CUSTODY_CLASSES
_CUSTODY_RANK: dict[str, int] = {
    CUSTODY_PUBLIC_REFERENCE: 0,
    CUSTODY_TOPICAL_CORPUS: 1,
    CUSTODY_OWNER_PRIVATE: 2,
    CUSTODY_ENGAGEMENT_AIRGAP: 3,
    CUSTODY_TLP_RESTRICTED: 4,
}

ATTR_MCP_METHOD = "mcp.method"
ATTR_MCP_TOOL_NAME = "mcp.tool.name"
ATTR_MCP_TOOL_OUTCOME = "mcp.tool.outcome"
ATTR_MCP_SURFACE = "mcp.surface"
ATTR_MCP_CALLER_ID = "mcp.caller.id"
ATTR_CUSTODY_CLASS = "aristoteles.custody.class"
ATTR_ARTIFACT_SHA256 = "aristoteles.artifact.sha256"
ATTR_SPILL_BYTES = "aristoteles.techne.spill_bytes"
ATTR_SCRUBBER_REDACTIONS = "aristoteles.techne.scrubber_redactions"
ATTR_ARGS_SHA256 = "aristoteles.mcp.arguments.sha256"
ATTR_RESULT_BYTES = "aristoteles.mcp.result.bytes"
ATTR_RESULT_ROWS = "aristoteles.mcp.result.row_count"
ATTR_ERROR_TYPE = "error.type"
ATTR_HTTP_STATUS_CODE = "http.response.status_code"
ATTR_JSONRPC_ERROR_CODE = "rpc.jsonrpc.error_code"

#: Safe scalar propagation keys accepted from incoming ``params._meta`` per ADR-0014 §2.2.
_PROPAGATED_META_KEYS: dict[str, type[str | int]] = {
    "aristoteles.praxis.process_id": str,
    "aristoteles.praxis.node_id": str,
    "aristoteles.praxis.attempt_id": int,
    "aristoteles.techne.profile": str,
    "aristoteles.techne.phase": str,
}

#: OBS-INV-01 forbidden attribute names and suffixes (never record plaintext prompts, SQL, or row data).
FORBIDDEN_ATTRIBUTE_KEYS: frozenset[str] = frozenset(
    {
        "gen_ai.prompt",
        "gen_ai.completion",
        "gen_ai.input.messages",
        "gen_ai.output.messages",
        "gen_ai.system_instructions",
        "db.statement",
        "db.query.text",
        "sql",
        "query",
        "rows",
        "result",
        "output",
        "payload",
        "body",
        "content",
        "arguments",
        "params",
        "prompt",
        "completion",
        "text",
        "raw",
        "sample",
        "secret",
        "token",
        "authorization",
        "mcp.tool.arguments",
        "mcp.tool.result",
        "tool.arguments",
        "tool.result",
    }
)
FORBIDDEN_ATTRIBUTE_SUFFIXES: tuple[str, ...] = (
    ".prompt",
    ".completion",
    ".content",
    ".body",
    ".payload",
    ".sql",
    ".query",
    ".rows",
    ".result",
    ".arguments",
    ".params",
    ".raw",
    ".sample",
    ".secret",
    ".token",
    ".authorization",
    ".statement",
)

#: Epistemic abstention markers (ADR-0014 §2.1: Noesis ABSTAIN, Logos UNKNOWN_OR_TIMEOUT).
ABSTAIN_MARKERS: frozenset[str] = frozenset({"abstain", "abstained", "unknown_or_timeout"})
_ABSTAIN_FIELDS: tuple[str, ...] = ("mcp.tool.outcome", "outcome", "verdict", "status", "decision")

#: Unfiltered listing tools that touch all assets readable by the caller when no ``asset`` filter is passed.
_UNFILTERED_LIST_TOOLS: frozenset[str] = frozenset(
    {"list_assets", "list_assets_and_lineage", "inspect_partition_matrix"}
)

MAX_ATTR_STRING_LENGTH = 256
MAX_TRACESTATE_LENGTH = 512
DEFAULT_OTLP_TIMEOUT_SECONDS = 2.0

_HEX_2 = re.compile(r"^[0-9a-f]{2}$")
_HEX_16 = re.compile(r"^[0-9a-f]{16}$")
_HEX_32 = re.compile(r"^[0-9a-f]{32}$")
_ZERO_TRACE_ID = "0" * 32
_ZERO_SPAN_ID = "0" * 16


# ---------------------------------------------------------------------------
# W3C Trace Context parsing & extraction
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class TraceContext:
    """Extracted or newly generated W3C trace context for a single span."""

    trace_id: str
    parent_span_id: str | None
    trace_flags: str = "01"
    tracestate: str | None = None
    source: TraceSource = "generated"

    def format_traceparent(self, span_id: str) -> str:
        """Format a W3C ``traceparent`` header for ``span_id`` within this trace."""
        return f"00-{self.trace_id}-{span_id}-{self.trace_flags}"


def new_trace_id() -> str:
    """Generate a non-zero 128-bit W3C trace identifier (32 lowercase hex chars)."""
    while True:
        candidate = secrets.token_hex(16)
        if candidate != _ZERO_TRACE_ID:
            return candidate


def new_span_id() -> str:
    """Generate a non-zero 64-bit W3C span identifier (16 lowercase hex chars)."""
    while True:
        candidate = secrets.token_hex(8)
        if candidate != _ZERO_SPAN_ID:
            return candidate


def parse_traceparent(value: Any) -> tuple[str, str, str] | None:
    """Parse a W3C ``traceparent`` string into ``(trace_id, parent_span_id, trace_flags)`` or ``None``."""
    if not isinstance(value, str):
        return None
    cleaned = value.strip()
    parts = cleaned.split("-")
    if len(parts) < 4:
        return None
    version, trace_id, parent_id, trace_flags = parts[0], parts[1], parts[2], parts[3]
    if not _HEX_2.fullmatch(version) or version == "ff":
        return None
    if version == "00" and len(parts) != 4:
        return None
    if not _HEX_32.fullmatch(trace_id) or trace_id == _ZERO_TRACE_ID:
        return None
    if not _HEX_16.fullmatch(parent_id) or parent_id == _ZERO_SPAN_ID:
        return None
    if not _HEX_2.fullmatch(trace_flags):
        return None
    return trace_id, parent_id, trace_flags


def sanitize_tracestate(value: Any) -> str | None:
    """Validate and bound a W3C ``tracestate`` string."""
    if not isinstance(value, str):
        return None
    cleaned = value.strip()
    if not cleaned:
        return None
    if not all(0x20 <= ord(ch) <= 0x7E for ch in cleaned):
        return None
    return cleaned[:MAX_TRACESTATE_LENGTH]


def extract_meta_mapping(meta: Any) -> dict[str, Any]:
    """Normalize MCP ``params._meta`` (Pydantic model, mapping, or ``params`` wrapper) into a plain dict."""
    if meta is None:
        return {}
    if isinstance(meta, Mapping):
        if "_meta" in meta and isinstance(meta["_meta"], Mapping):
            return dict(meta["_meta"])
        return dict(meta)
    model_dump = getattr(meta, "model_dump", None)
    if callable(model_dump):
        dumped = model_dump(by_alias=True, exclude_none=True)
        if isinstance(dumped, Mapping):
            if "_meta" in dumped and isinstance(dumped["_meta"], Mapping):
                return dict(dumped["_meta"])
            return dict(dumped)
    extra = getattr(meta, "model_extra", None)
    if isinstance(extra, Mapping):
        return dict(extra)
    inner = getattr(meta, "meta", None)
    if inner is not None and inner is not meta:
        return extract_meta_mapping(inner)
    return {}


def extract_http_headers(headers_or_request: Any) -> dict[str, str]:
    """Extract lowercase HTTP headers from a mapping, Starlette ``Request``, or ASGI ``headers`` sequence."""
    if headers_or_request is None:
        return {}
    raw_headers = getattr(headers_or_request, "headers", None)
    if raw_headers is not None and raw_headers is not headers_or_request:
        return extract_http_headers(raw_headers)
    if isinstance(headers_or_request, Mapping):
        found: dict[str, str] = {}
        for key, value in headers_or_request.items():
            if isinstance(key, bytes):
                k = key.decode("latin-1").lower()
            else:
                k = str(key).lower()
            if isinstance(value, bytes):
                v = value.decode("latin-1")
            else:
                v = str(value)
            found[k] = v
        return found
    if isinstance(headers_or_request, Iterable) and not isinstance(headers_or_request, str | bytes):
        found = {}
        for item in headers_or_request:
            if isinstance(item, tuple) and len(item) == 2:
                raw_k, raw_v = item
                k = raw_k.decode("latin-1").lower() if isinstance(raw_k, bytes) else str(raw_k).lower()
                v = raw_v.decode("latin-1") if isinstance(raw_v, bytes) else str(raw_v)
                found[k] = v
        return found
    return {}


def extract_trace_context(meta: Any = None, headers: Any = None) -> TraceContext:
    """Extract W3C ``traceparent`` / ``tracestate`` from JSON-RPC ``params._meta``, with HTTP fallback."""
    meta_dict = extract_meta_mapping(meta)
    lowered_meta = {str(k).lower(): v for k, v in meta_dict.items()}
    if parsed := parse_traceparent(lowered_meta.get("traceparent")):
        trace_id, parent_span_id, trace_flags = parsed
        return TraceContext(
            trace_id=trace_id,
            parent_span_id=parent_span_id,
            trace_flags=trace_flags,
            tracestate=sanitize_tracestate(lowered_meta.get("tracestate")),
            source="meta",
        )

    header_dict = extract_http_headers(headers)
    if parsed := parse_traceparent(header_dict.get("traceparent")):
        trace_id, parent_span_id, trace_flags = parsed
        return TraceContext(
            trace_id=trace_id,
            parent_span_id=parent_span_id,
            trace_flags=trace_flags,
            tracestate=sanitize_tracestate(header_dict.get("tracestate")),
            source="http",
        )

    return TraceContext(trace_id=new_trace_id(), parent_span_id=None, trace_flags="01", source="generated")


# ---------------------------------------------------------------------------
# Span naming & outcome classification
# ---------------------------------------------------------------------------


def qualify_tool_name(tool_name: str, surface: str | None = None) -> str:
    """Qualify a Metron MCP tool name with its surface prefix (e.g. ``metron/query_published_vintage``)."""
    if "/" in tool_name:
        return tool_name
    prefix = "metron" if surface in (None, "", "metron", "unified") else surface
    return f"{prefix}/{tool_name}"


def format_span_name(method: str, tool_name: str | None = None, surface: str | None = None) -> str:
    """Format an MCP span name as ``<mcp.method> <tool_name>`` per ADR-0014 §2.1."""
    if not tool_name:
        return method
    return f"{method} {qualify_tool_name(tool_name, surface)}"


def _payload_mapping(result: Any) -> Mapping[str, Any] | None:
    if isinstance(result, Mapping):
        return result
    if isinstance(result, types.CallToolResult):
        if isinstance(result.structuredContent, Mapping):
            return result.structuredContent
        for block in result.content:
            if isinstance(block, types.TextContent):
                with contextlib.suppress(ValueError, TypeError):
                    parsed = json.loads(block.text)
                    if isinstance(parsed, Mapping):
                        return parsed
    return None


def classify_outcome(
    *,
    result: Any = None,
    is_error: bool | None = None,
    error: BaseException | None = None,
    http_status: int | None = None,
    jsonrpc_error: Mapping[str, Any] | int | None = None,
) -> ToolOutcome:
    """Classify an MCP interaction into ``ok | tool_error | abstain | protocol_error`` (ADR-0014 §2.1)."""
    if http_status is not None and http_status >= 400:
        return OUTCOME_PROTOCOL_ERROR
    if jsonrpc_error is not None or isinstance(result, types.ErrorData):
        return OUTCOME_PROTOCOL_ERROR
    if error is not None:
        if isinstance(
            error,
            (
                McpError,
                TimeoutError,
                ConnectionError,
                json.JSONDecodeError,
                PermissionError,
                asyncio.CancelledError,
            ),
        ):
            return OUTCOME_PROTOCOL_ERROR
        return OUTCOME_TOOL_ERROR

    if is_error is True:
        return OUTCOME_TOOL_ERROR
    if isinstance(result, types.CallToolResult) and result.isError:
        return OUTCOME_TOOL_ERROR
    if isinstance(result, Mapping) and result.get("isError") is True:
        return OUTCOME_TOOL_ERROR

    payload = _payload_mapping(result)
    if payload is not None:
        if payload.get("abstain") is True or payload.get("abstained") is True:
            return OUTCOME_ABSTAIN
        for field_name in _ABSTAIN_FIELDS:
            marker = payload.get(field_name)
            if isinstance(marker, str) and marker.strip().lower() in ABSTAIN_MARKERS:
                return OUTCOME_ABSTAIN

    return OUTCOME_OK


# ---------------------------------------------------------------------------
# OBS-INV-01: Zero-content-by-default sanitization & digests
# ---------------------------------------------------------------------------


def _canonical_json_bytes(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")


def content_sha256(value: Any) -> str:
    """Return a canonical SHA-256 hex digest of ``value`` without storing plaintext."""
    return hashlib.sha256(_canonical_json_bytes(value)).hexdigest()


def serialized_byte_length(value: Any) -> int:
    """Return the UTF-8 byte length of the canonical JSON serialization of ``value``."""
    return len(_canonical_json_bytes(value))


def is_forbidden_attribute_key(key: str) -> bool:
    """Whether ``key`` is disallowed under OBS-INV-01 (raw prompts, completions, SQL, rows, secrets)."""
    lowered = key.strip().lower()
    if not lowered or lowered in FORBIDDEN_ATTRIBUTE_KEYS:
        return True
    return lowered.endswith(FORBIDDEN_ATTRIBUTE_SUFFIXES)


def _sanitize_scalar(value: Any) -> PrimitiveValue | None:
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return value
    if isinstance(value, str):
        return scrub(value)[:MAX_ATTR_STRING_LENGTH]
    return None


def sanitize_attributes(raw: Mapping[str, Any]) -> dict[str, AttributeValue]:
    """Enforce OBS-INV-01 on span attributes: drop forbidden keys, drop structured payloads, scrub strings."""
    clean: dict[str, AttributeValue] = {}
    for key, value in raw.items():
        if not isinstance(key, str) or is_forbidden_attribute_key(key) or value is None:
            continue
        scalar = _sanitize_scalar(value)
        if scalar is not None:
            clean[key] = scalar
            continue
        if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
            items: list[PrimitiveValue] = []
            for element in value[:32]:
                coerced = _sanitize_scalar(element)
                if coerced is not None:
                    items.append(coerced)
            if items and len({type(item) for item in items}) == 1:
                clean[key] = tuple(items)
    return clean


def extract_result_metrics(found: Any, fitted: Any = None) -> dict[str, AttributeValue]:
    """Extract OBS-INV-01 compliant result digests and counts (never raw rows or SQL output)."""
    raw_bytes = _canonical_json_bytes(found)
    metrics: dict[str, AttributeValue] = {
        ATTR_RESULT_BYTES: len(raw_bytes),
        ATTR_SPILL_BYTES: 0,
        ATTR_ARTIFACT_SHA256: hashlib.sha256(raw_bytes).hexdigest(),
    }
    if isinstance(fitted, Mapping):
        spilled = fitted.get("spilled")
        if isinstance(spilled, Mapping):
            spilled_bytes = spilled.get("bytes")
            if isinstance(spilled_bytes, int) and not isinstance(spilled_bytes, bool):
                metrics[ATTR_SPILL_BYTES] = spilled_bytes
            spilled_sha = spilled.get("sha256")
            if isinstance(spilled_sha, str) and len(spilled_sha) == 64:
                metrics[ATTR_ARTIFACT_SHA256] = spilled_sha
    if isinstance(found, Mapping):
        for count_key in ("rows", "sample", "assets"):
            items = found.get(count_key)
            if isinstance(items, list):
                metrics[ATTR_RESULT_ROWS] = len(items)
                break
    return metrics


def base_tool_attributes(
    *,
    method: str,
    tool_name: str,
    surface: str,
    caller_id: str,
    custody_class: str,
    arguments: Mapping[str, Any] | None = None,
    meta: Any = None,
) -> dict[str, Any]:
    """Build zero-content base attributes for an MCP tool span."""
    attrs: dict[str, Any] = {
        ATTR_MCP_METHOD: method,
        ATTR_MCP_TOOL_NAME: qualify_tool_name(tool_name, surface),
        ATTR_MCP_SURFACE: surface,
        ATTR_MCP_CALLER_ID: caller_id,
        ATTR_CUSTODY_CLASS: custody_class,
        ATTR_ARGS_SHA256: content_sha256(dict(arguments) if arguments is not None else {}),
    }
    meta_dict = extract_meta_mapping(meta)
    for key, expected_type in _PROPAGATED_META_KEYS.items():
        value = meta_dict.get(key)
        if expected_type is int and isinstance(value, int) and not isinstance(value, bool):
            attrs[key] = value
        elif expected_type is str and isinstance(value, str) and value.strip():
            attrs[key] = value.strip()
    return attrs


# ---------------------------------------------------------------------------
# OBS-INV-02: Custody classification & fail-closed routing
# ---------------------------------------------------------------------------


def is_remote_export_allowed(custody_class: Any) -> bool:
    """Whether a span with ``custody_class`` may be forwarded to a remote OTLP collector (OBS-INV-02).

    Fails closed: ``owner_private``, ``engagement_airgap``, ``tlp_restricted``, missing, or unrecognized
    custody classes are never forwarded remotely.
    """
    return isinstance(custody_class, str) and custody_class in REMOTE_ALLOWED_CUSTODY_CLASSES


def _normalize_custody(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    cleaned = value.strip().lower()
    if not cleaned:
        return None
    if cleaned in CUSTODY_CLASSES:
        return cleaned
    # Fail closed on unrecognized custody labels.
    return CUSTODY_TLP_RESTRICTED


def most_restrictive_custody(*candidates: str | None) -> str:
    """Combine custody class signals, always preserving the most restrictive classification."""
    chosen: str = CUSTODY_PUBLIC_REFERENCE
    best_rank = _CUSTODY_RANK[chosen]
    for raw in candidates:
        normalized = _normalize_custody(raw)
        if normalized is None:
            continue
        rank = _CUSTODY_RANK.get(normalized, _CUSTODY_RANK[CUSTODY_TLP_RESTRICTED])
        if rank > best_rank:
            chosen, best_rank = normalized, rank
    return chosen


def is_private_asset_name(name: str) -> bool:
    """Whether an asset id or namespace refers to an owner-private operational vault (e.g. personal_ledgers)."""
    lowered = name.strip().lower()
    if not lowered:
        return False
    if lowered in ("personal_ledger", "personal_ledgers") or lowered.startswith("personal_ledger_"):
        return True
    parts = [part for part in lowered.replace("\\", "/").split("/") if part]
    return "personal_ledgers" in parts


def asset_custody_class(
    asset: Asset | None = None,
    *,
    asset_id: str | None = None,
    namespace: str | None = None,
) -> str:
    """Determine the ADR-0014 custody class for a Metron asset/namespace."""
    signals: list[str | None] = []
    if asset is not None:
        for meta_key in ("custody_class", "custody"):
            raw = asset.meta.get(meta_key)
            if isinstance(raw, str) and raw.strip():
                signals.append(raw)
        if _is_private_asset(asset):
            signals.append(CUSTODY_OWNER_PRIVATE)
    if asset_id and is_private_asset_name(asset_id):
        signals.append(CUSTODY_OWNER_PRIVATE)
    if namespace and is_private_asset_name(namespace):
        signals.append(CUSTODY_OWNER_PRIVATE)
    return most_restrictive_custody(*signals)


def _referenced_asset_ids(lake: Lake | None, arguments: Mapping[str, Any] | None) -> list[str]:
    if not arguments:
        return []
    ids: list[str] = []
    single = arguments.get("asset")
    if isinstance(single, str) and single.strip():
        ids.append(single.strip().removeprefix("pack:"))
    many = arguments.get("assets")
    if isinstance(many, str) and many.strip():
        for part in many.split(","):
            cleaned = part.strip().rstrip("+")
            if cleaned:
                ids.append(cleaned)
    snapshots = arguments.get("snapshots")
    if isinstance(snapshots, Mapping):
        for key in snapshots:
            if isinstance(key, str) and key.strip():
                ids.append(key.strip())
    # ADR-0017 (METRON-180): extract dataset names from metron://<dataset>/<query_sha256> handles
    # in hydrate_chora_model / verify_chora_provenance so OBS-INV-02 custody escalation applies.
    bindings = arguments.get("bindings")
    if isinstance(bindings, Mapping):
        for binding in bindings.values():
            if isinstance(binding, Mapping):
                ref = binding.get("source_ref")
                if isinstance(ref, str) and ref.startswith("metron://"):
                    dataset = ref.removeprefix("metron://").split("/", 1)[0].strip()
                    if dataset:
                        ids.append(dataset)
    model = arguments.get("model")
    if isinstance(model, Mapping):
        params = model.get("parameters")
        if isinstance(params, Mapping):
            for slot in params.values():
                if isinstance(slot, Mapping):
                    ref = slot.get("source_ref")
                    if isinstance(ref, str) and ref.startswith("metron://"):
                        dataset = ref.removeprefix("metron://").split("/", 1)[0].strip()
                        if dataset:
                            ids.append(dataset)
    if lake is not None:
        branch = arguments.get("branch")
        if isinstance(branch, str) and branch.strip():
            with contextlib.suppress(Exception):
                branch_tables = lake.catalog.branches().get(branch)
                if isinstance(branch_tables, Mapping):
                    ids.extend(str(k) for k in branch_tables)
        backfill_id = arguments.get("backfill_id")
        if isinstance(backfill_id, str) and backfill_id.strip():
            with contextlib.suppress(Exception):
                status = backfill.status(lake.ledger, backfill_id)
                for key in status.get("assets", ()):
                    if isinstance(key, str):
                        ids.append(key)
    return ids


def resolve_custody_from_headers(headers: Any = None, meta: Any = None) -> str:
    """Resolve custody class from incoming ``_meta``, HTTP headers, and environment defaults."""
    meta_dict = extract_meta_mapping(meta)
    header_dict = extract_http_headers(headers)
    signals: list[str | None] = [
        meta_dict.get(ATTR_CUSTODY_CLASS) if isinstance(meta_dict.get(ATTR_CUSTODY_CLASS), str) else None,
        meta_dict.get("custody_class") if isinstance(meta_dict.get("custody_class"), str) else None,
        header_dict.get("x-aristoteles-custody-class"),
        os.environ.get("METRON_CUSTODY_CLASS"),
        os.environ.get("ARISTOTELES_CUSTODY_CLASS"),
    ]
    return most_restrictive_custody(*signals)


def resolve_custody_class(
    *,
    lake: Lake | None = None,
    caller: Caller | None = None,
    tool_name: str | None = None,
    arguments: Mapping[str, Any] | None = None,
    meta: Any = None,
    headers: Any = None,
) -> str:
    """Resolve the fail-closed ADR-0014 custody class for a Metron MCP request."""
    signals: list[str | None] = [resolve_custody_from_headers(headers=headers, meta=meta)]
    referenced = _referenced_asset_ids(lake, arguments)
    for asset_id in referenced:
        asset = lake.assets.get(asset_id) if lake is not None else None
        namespace = lake.namespaces.get(asset_id) if lake is not None else None
        signals.append(asset_custody_class(asset, asset_id=asset_id, namespace=namespace))

    if (
        lake is not None
        and not referenced
        and tool_name in _UNFILTERED_LIST_TOOLS
    ):
        for asset_id, asset in lake.assets.items():
            namespace = lake.namespaces.get(asset_id, asset_id)
            if caller is None or caller.may_read(namespace, asset):
                signals.append(asset_custody_class(asset, asset_id=asset_id, namespace=namespace))

    return most_restrictive_custody(*signals)


def refine_custody_from_result(lake: Lake | None, current_custody: str, result: Any) -> str:
    """Escalate ``current_custody`` if a tool result references private assets (e.g. ``execute_backfill``)."""
    if not isinstance(result, Mapping):
        return current_custody
    referenced: list[str] = []
    single = result.get("asset")
    if isinstance(single, str) and single.strip():
        referenced.append(single.strip())
    many = result.get("assets")
    if isinstance(many, list):
        for item in many:
            if isinstance(item, str) and item.strip():
                referenced.append(item.strip())
            elif isinstance(item, Mapping):
                nested = item.get("asset")
                if isinstance(nested, str) and nested.strip():
                    referenced.append(nested.strip())
    if not referenced:
        return current_custody
    signals: list[str | None] = [current_custody]
    for asset_id in referenced:
        asset = lake.assets.get(asset_id) if lake is not None else None
        namespace = lake.namespaces.get(asset_id) if lake is not None else None
        signals.append(asset_custody_class(asset, asset_id=asset_id, namespace=namespace))
    return most_restrictive_custody(*signals)


# ---------------------------------------------------------------------------
# Span record, OTLP/HTTP JSON wire format, exporters & tracer router
# ---------------------------------------------------------------------------


def _otlp_value(value: AttributeValue) -> dict[str, Any]:
    if isinstance(value, bool):
        return {"boolValue": value}
    if isinstance(value, int):
        return {"intValue": str(value)}
    if isinstance(value, float):
        return {"doubleValue": value}
    if isinstance(value, str):
        return {"stringValue": value}
    return {"arrayValue": {"values": [_otlp_value(item) for item in value]}}


@dataclass(frozen=True)
class SpanRecord:
    """Completed OpenTelemetry-compatible span record."""

    name: str
    trace_id: str
    span_id: str
    parent_span_id: str | None
    trace_flags: str
    tracestate: str | None
    start_time_unix_nano: int
    end_time_unix_nano: int
    status: SpanStatus
    status_description: str = ""
    attributes: dict[str, AttributeValue] = field(default_factory=dict)
    service_name: str = "metron-mcp"
    kind: str = "SERVER"

    @property
    def outcome(self) -> str | None:
        raw = self.attributes.get(ATTR_MCP_TOOL_OUTCOME)
        return raw if isinstance(raw, str) else None

    @property
    def custody_class(self) -> str | None:
        raw = self.attributes.get(ATTR_CUSTODY_CLASS)
        return raw if isinstance(raw, str) else None

    @property
    def traceparent(self) -> str:
        return f"00-{self.trace_id}-{self.span_id}-{self.trace_flags}"

    def to_dict(self) -> dict[str, Any]:
        """Flat JSON-serializable representation for local storage and diagnostics."""
        return {
            "name": self.name,
            "trace_id": self.trace_id,
            "span_id": self.span_id,
            "parent_span_id": self.parent_span_id,
            "trace_flags": self.trace_flags,
            "tracestate": self.tracestate,
            "start_time_unix_nano": self.start_time_unix_nano,
            "end_time_unix_nano": self.end_time_unix_nano,
            "status": self.status,
            "status_description": self.status_description,
            "service_name": self.service_name,
            "kind": self.kind,
            "attributes": {
                k: list(v) if isinstance(v, tuple) else v for k, v in self.attributes.items()
            },
        }

    def to_otlp_dict(self) -> dict[str, Any]:
        """Serialize to an OTLP/HTTP JSON ``ExportTraceServiceRequest`` payload."""
        span_payload: dict[str, Any] = {
            "traceId": self.trace_id,
            "spanId": self.span_id,
            "name": self.name,
            "kind": 2,  # SPAN_KIND_SERVER
            "startTimeUnixNano": str(self.start_time_unix_nano),
            "endTimeUnixNano": str(self.end_time_unix_nano),
            "attributes": [
                {"key": key, "value": _otlp_value(value)} for key, value in sorted(self.attributes.items())
            ],
            "status": (
                {"code": _OTLP_STATUS_CODE[self.status], "message": self.status_description}
                if self.status_description
                else {"code": _OTLP_STATUS_CODE[self.status]}
            ),
        }
        if self.parent_span_id is not None:
            span_payload["parentSpanId"] = self.parent_span_id
        if self.tracestate:
            span_payload["traceState"] = self.tracestate
        return {
            "resourceSpans": [
                {
                    "resource": {
                        "attributes": [
                            {"key": "service.name", "value": {"stringValue": self.service_name}},
                            {"key": "service.version", "value": {"stringValue": __version__}},
                        ]
                    },
                    "scopeSpans": [
                        {
                            "scope": {"name": "metron.mcp.tracing", "version": __version__},
                            "spans": [span_payload],
                        }
                    ],
                }
            ]
        }


def build_span(
    *,
    name: str,
    trace_context: TraceContext,
    start_time_unix_nano: int,
    end_time_unix_nano: int,
    status: SpanStatus,
    status_description: str = "",
    attributes: Mapping[str, Any] | None = None,
    service_name: str = "metron-mcp",
) -> SpanRecord:
    """Build a sanitized ``SpanRecord`` enforcing OBS-INV-01 and ADR-0014 scrubber escalation."""
    clean_attrs = sanitize_attributes(attributes or {})
    if ATTR_CUSTODY_CLASS not in clean_attrs:
        clean_attrs[ATTR_CUSTODY_CLASS] = CUSTODY_PUBLIC_REFERENCE
    final_status = status
    final_description = scrub(status_description)[:MAX_ATTR_STRING_LENGTH] if status_description else ""
    redactions = clean_attrs.get(ATTR_SCRUBBER_REDACTIONS)
    if isinstance(redactions, int) and not isinstance(redactions, bool) and redactions > 0:
        final_status = STATUS_ERROR
        if not final_description:
            final_description = "scrubber_redaction"
    return SpanRecord(
        name=name,
        trace_id=trace_context.trace_id,
        span_id=new_span_id(),
        parent_span_id=trace_context.parent_span_id,
        trace_flags=trace_context.trace_flags,
        tracestate=trace_context.tracestate,
        start_time_unix_nano=start_time_unix_nano,
        end_time_unix_nano=max(end_time_unix_nano, start_time_unix_nano),
        status=final_status,
        status_description=final_description,
        attributes=clean_attrs,
        service_name=service_name,
    )


class SpanExporter(Protocol):
    """Minimal exporter interface for local sinks and remote OTLP collectors."""

    def export(self, span: SpanRecord) -> bool: ...


class InMemorySpanExporter:
    """Thread-safe in-memory span recorder for local inspection and deterministic tests."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._spans: list[SpanRecord] = []

    @property
    def spans(self) -> list[SpanRecord]:
        with self._lock:
            return list(self._spans)

    def clear(self) -> None:
        with self._lock:
            self._spans.clear()

    def export(self, span: SpanRecord) -> bool:
        with self._lock:
            self._spans.append(span)
        return True


class LocalJsonlSpanExporter:
    """Appends spans locally with ``0o600`` permissions (accepts all custody classes, including restricted)."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)

    def export(self, span: SpanRecord) -> bool:
        line = json.dumps(span.to_dict(), ensure_ascii=False, sort_keys=True).encode("utf-8") + b"\n"
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            fd = os.open(self.path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
            try:
                os.chmod(fd, 0o600)
                fcntl.flock(fd, fcntl.LOCK_EX)
                os.write(fd, line)
                os.fsync(fd)
            finally:
                os.close(fd)
            return True
        except OSError as error:
            logger.warning("failed to write local trace span to %s: %s", self.path, error)
            return False


type OtlpTransport = Callable[[str, bytes, dict[str, str], float], Any]


def _default_otlp_transport(url: str, payload: bytes, headers: dict[str, str], timeout: float) -> int:
    request = urllib.request.Request(url, data=payload, headers=headers, method="POST")
    with urllib.request.urlopen(request, timeout=timeout) as response:
        status_code: int = int(getattr(response, "status", 200))
        return status_code


def _resolve_otlp_traces_url(endpoint: str, *, append_traces_path: bool = True) -> str:
    cleaned = endpoint.strip()
    if not append_traces_path:
        return cleaned
    if cleaned.rstrip("/").endswith("/v1/traces"):
        return cleaned
    return cleaned.rstrip("/") + "/v1/traces"


def _parse_otlp_headers(raw: str | None) -> dict[str, str]:
    if not raw:
        return {}
    parsed: dict[str, str] = {}
    for entry in raw.split(","):
        key, sep, value = entry.partition("=")
        if sep and key.strip():
            parsed[unquote(key.strip())] = unquote(value.strip())
    return parsed


class OtlpHttpSpanExporter:
    """OTLP/HTTP JSON remote exporter enforcing OBS-INV-01 and OBS-INV-02 at the egress boundary."""

    def __init__(
        self,
        endpoint: str,
        *,
        headers: Mapping[str, str] | None = None,
        timeout: float = DEFAULT_OTLP_TIMEOUT_SECONDS,
        append_traces_path: bool = True,
        transport: OtlpTransport | None = None,
    ) -> None:
        self.url = _resolve_otlp_traces_url(endpoint, append_traces_path=append_traces_path)
        self.headers = {"Content-Type": "application/json", **(dict(headers) if headers else {})}
        self.timeout = timeout
        self._transport: OtlpTransport = transport or _default_otlp_transport
        self._lock = threading.Lock()
        self._dropped_count = 0
        self._exported_count = 0

    @property
    def dropped_count(self) -> int:
        with self._lock:
            return self._dropped_count

    @property
    def exported_count(self) -> int:
        with self._lock:
            return self._exported_count

    def export(self, span: SpanRecord) -> bool:
        # OBS-INV-02 fail-closed gate: never forward restricted or unknown custody spans remotely.
        if not is_remote_export_allowed(span.custody_class):
            with self._lock:
                self._dropped_count += 1
            return False

        # Re-verify OBS-INV-01 before serialization as defense in depth.
        safe_span = SpanRecord(
            name=span.name,
            trace_id=span.trace_id,
            span_id=span.span_id,
            parent_span_id=span.parent_span_id,
            trace_flags=span.trace_flags,
            tracestate=span.tracestate,
            start_time_unix_nano=span.start_time_unix_nano,
            end_time_unix_nano=span.end_time_unix_nano,
            status=span.status,
            status_description=span.status_description,
            attributes=sanitize_attributes(span.attributes),
            service_name=span.service_name,
            kind=span.kind,
        )
        payload = json.dumps(safe_span.to_otlp_dict(), separators=(",", ":")).encode("utf-8")
        try:
            self._transport(self.url, payload, dict(self.headers), self.timeout)
        except (OSError, urllib.error.URLError, ValueError) as error:
            logger.warning("remote OTLP export to %s failed: %s", self.url, type(error).__name__)
            return False
        with self._lock:
            self._exported_count += 1
        return True


class Tracer:
    """Routes completed spans to local sinks (all custody classes) and remote OTLP sinks (OBS-INV-02 gated)."""

    def __init__(
        self,
        *,
        local_exporters: Sequence[SpanExporter] = (),
        remote_exporters: Sequence[SpanExporter] = (),
        service_name: str = "metron-mcp",
    ) -> None:
        self.local_exporters: list[SpanExporter] = list(local_exporters)
        self.remote_exporters: list[SpanExporter] = list(remote_exporters)
        self.service_name = service_name
        self._lock = threading.Lock()
        self._dropped_remote_count = 0

    @property
    def dropped_remote_count(self) -> int:
        with self._lock:
            return self._dropped_remote_count

    def emit(self, span: SpanRecord) -> SpanRecord:
        """Sanitize (OBS-INV-01), record locally, and conditionally forward remotely (OBS-INV-02)."""
        sanitized = SpanRecord(
            name=span.name,
            trace_id=span.trace_id,
            span_id=span.span_id,
            parent_span_id=span.parent_span_id,
            trace_flags=span.trace_flags,
            tracestate=span.tracestate,
            start_time_unix_nano=span.start_time_unix_nano,
            end_time_unix_nano=span.end_time_unix_nano,
            status=span.status,
            status_description=span.status_description,
            attributes=sanitize_attributes(span.attributes),
            service_name=span.service_name or self.service_name,
            kind=span.kind,
        )
        for exporter in self.local_exporters:
            try:
                exporter.export(sanitized)
            except (OSError, ValueError, TypeError, RuntimeError, urllib.error.URLError):
                logger.warning("local span exporter %s failed", type(exporter).__name__)

        if not self.remote_exporters:
            return sanitized

        if not is_remote_export_allowed(sanitized.custody_class):
            with self._lock:
                self._dropped_remote_count += 1
            return sanitized

        for exporter in self.remote_exporters:
            try:
                exporter.export(sanitized)
            except (OSError, ValueError, TypeError, RuntimeError, urllib.error.URLError):
                logger.warning("remote span exporter %s failed", type(exporter).__name__)
        return sanitized


# ---------------------------------------------------------------------------
# Environment configuration & scoped tracer override
# ---------------------------------------------------------------------------

_ACTIVE_TRACER: contextvars.ContextVar[Tracer | None] = contextvars.ContextVar(
    "metron_mcp_active_tracer", default=None
)
_ENV_LOCK = threading.Lock()
_ENV_CACHE: tuple[tuple[str, str, str, str], Tracer] | None = None


def _env_signature() -> tuple[str, str, str, str]:
    return (
        os.environ.get("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "").strip(),
        os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", "").strip(),
        os.environ.get("OTEL_EXPORTER_OTLP_HEADERS", "").strip(),
        os.environ.get("METRON_MCP_TRACES_FILE", "").strip(),
    )


def tracer_from_env(service_name: str = "metron-mcp") -> Tracer:
    """Create a ``Tracer`` configured from standard OTel and Metron environment variables."""
    traces_ep, otlp_ep, raw_headers, traces_file = _env_signature()
    local_exporters: list[SpanExporter] = []
    remote_exporters: list[SpanExporter] = []
    if traces_file:
        local_exporters.append(LocalJsonlSpanExporter(Path(traces_file)))
    headers = _parse_otlp_headers(raw_headers)
    if traces_ep:
        remote_exporters.append(
            OtlpHttpSpanExporter(traces_ep, headers=headers, append_traces_path=False)
        )
    elif otlp_ep:
        remote_exporters.append(
            OtlpHttpSpanExporter(otlp_ep, headers=headers, append_traces_path=True)
        )
    return Tracer(
        local_exporters=local_exporters,
        remote_exporters=remote_exporters,
        service_name=service_name,
    )


def default_tracer() -> Tracer:
    """Return the active context tracer override or an env-configured tracer."""
    if active := _ACTIVE_TRACER.get():
        return active
    global _ENV_CACHE
    signature = _env_signature()
    with _ENV_LOCK:
        if _ENV_CACHE is None or _ENV_CACHE[0] != signature:
            _ENV_CACHE = (signature, tracer_from_env())
        return _ENV_CACHE[1]


@contextlib.contextmanager
def use_tracer(tracer: Tracer) -> Iterator[Tracer]:
    """Temporarily bind ``tracer`` as the active MCP tracer in the current execution context."""
    token = _ACTIVE_TRACER.set(tracer)
    try:
        yield tracer
    finally:
        _ACTIVE_TRACER.reset(token)
