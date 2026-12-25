"""Tests for ADR-0014 (#76 / NOESIS-3401): MCP _meta.traceparent tracing, outcomes, OBS-INV-01 & OBS-INV-02."""

from __future__ import annotations

import asyncio
import hashlib
import json
import threading
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Self

import httpx
import pytest
from mcp import ClientSession, McpError, types
from mcp.client.streamable_http import streamable_http_client
from mcp.shared.memory import create_connected_server_and_client_session as connect
from mcp_lake import SECRET, define, lake_at, make, unpack, write_rows, write_tokens

from metron.cli import main
from metron.mcp import data, server, tracing
from metron.mcp.access import Caller, Tokens
from metron.mcp.tools import Tool

READER = Caller("reader", frozenset({"metron:read"}))
ADMIN = Caller(
    "admin",
    frozenset({"metron:read", "metron:materialize:*", "metron:promote", "metron:circuit:reset"}),
)
SHOP_ONLY = Caller("shop-agent", frozenset({"metron:read:shop"}))

PARENT_TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
PARENT_SPAN_ID = "00f067aa0ba902b7"
TRACEPARENT = f"00-{PARENT_TRACE_ID}-{PARENT_SPAN_ID}-01"
TRACESTATE = "aristoteles=praxis,congo=t61rcWkgMzE"

ALT_TRACE_ID = "11112222333344445555666677778888"
ALT_SPAN_ID = "9999aaaabbbbcccc"
ALT_TRACEPARENT = f"00-{ALT_TRACE_ID}-{ALT_SPAN_ID}-01"

CANARY_ROW = "CANARY_ROW_PAYLOAD_9f8e7d6c5b"
CANARY_SQL_LITERAL = "CANARY_SQL_QUERY_1a2b3c4d"


def _build_lake(tmp_path: Path, *, with_personal: bool = False) -> Any:
    make(tmp_path)
    write_rows(tmp_path, amounts={"P00": 42, "P01": 99}, extra=[f"P02,7,{CANARY_ROW}"])
    targets = ["bronze", "silver", "total"]
    if with_personal:
        define(
            tmp_path,
            "personal_ledgers/personal_ledger",
            '[source]\npath = "rows.csv"\nformat = "csv"\n',
        )
        (tmp_path / "assets/personal_ledgers/personal_ledger/rows.csv").write_text(
            f"place,amount,note\nHOME,12345,{CANARY_ROW}\n",
            encoding="utf-8",
        )
        targets.append("personal_ledger")
    assert (
        main(["--assets", str(tmp_path / "assets"), "--root", str(tmp_path / "lake"), "build", *targets]) == 0
    )
    return lake_at(tmp_path)


class _OtlpCollector:
    """In-process loopback OTLP/HTTP JSON receiver for end-to-end OBS-INV-02 verification."""

    def __init__(self) -> None:
        self.received: list[dict[str, Any]] = []
        self.paths: list[str] = []
        self._lock = threading.Lock()
        collector = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length)
                with collector._lock:
                    collector.paths.append(self.path)
                    collector.received.append(json.loads(body.decode("utf-8")))
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(b"{}")

            def log_message(self, format: str, *args: Any) -> None:
                return

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.endpoint = f"http://127.0.0.1:{self._server.server_address[1]}"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def __enter__(self) -> Self:
        self._thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


# ---------------------------------------------------------------------------
# 1. W3C traceparent / tracestate parsing & extraction
# ---------------------------------------------------------------------------


def test_parse_traceparent_valid_and_invalid_cases():
    assert tracing.parse_traceparent(TRACEPARENT) == (PARENT_TRACE_ID, PARENT_SPAN_ID, "01")
    # Future version (01) with extra trailing fields is allowed by W3C Trace Context spec.
    assert tracing.parse_traceparent(f"01-{PARENT_TRACE_ID}-{PARENT_SPAN_ID}-00-extra") == (
        PARENT_TRACE_ID,
        PARENT_SPAN_ID,
        "00",
    )
    for invalid in (
        None,
        123,
        "",
        "not-a-traceparent",
        f"ff-{PARENT_TRACE_ID}-{PARENT_SPAN_ID}-01",
        f"00-{'0' * 32}-{PARENT_SPAN_ID}-01",
        f"00-{PARENT_TRACE_ID}-{'0' * 16}-01",
        f"00-{PARENT_TRACE_ID.upper()}-{PARENT_SPAN_ID}-01",
        f"00-{PARENT_TRACE_ID}-{PARENT_SPAN_ID}-01-extra",
        f"00-{PARENT_TRACE_ID[:-1]}-{PARENT_SPAN_ID}-01",
    ):
        assert tracing.parse_traceparent(invalid) is None


def test_extract_trace_context_prefers_meta_then_http_then_generates():
    # _meta wins over HTTP headers when both are present.
    ctx = tracing.extract_trace_context(
        meta={"traceparent": TRACEPARENT, "tracestate": TRACESTATE},
        headers={"traceparent": ALT_TRACEPARENT, "tracestate": "other=1"},
    )
    assert ctx.trace_id == PARENT_TRACE_ID
    assert ctx.parent_span_id == PARENT_SPAN_ID
    assert ctx.trace_flags == "01"
    assert ctx.tracestate == TRACESTATE
    assert ctx.source == "meta"

    # Falls back to HTTP headers when _meta is absent or invalid.
    fallback = tracing.extract_trace_context(
        meta={"traceparent": "invalid"},
        headers=[(b"Traceparent", ALT_TRACEPARENT.encode()), (b"Tracestate", b"vendor=abc")],
    )
    assert fallback.trace_id == ALT_TRACE_ID
    assert fallback.parent_span_id == ALT_SPAN_ID
    assert fallback.tracestate == "vendor=abc"
    assert fallback.source == "http"

    # Generates a fresh valid non-zero root trace_id when neither is present.
    fresh = tracing.extract_trace_context()
    assert len(fresh.trace_id) == 32 and fresh.trace_id != "0" * 32
    assert fresh.parent_span_id is None
    assert fresh.source == "generated"


def test_meta_traceparent_over_mcp_protocol_produces_exact_child_span(tmp_path):
    lake = _build_lake(tmp_path)
    snap = lake.catalog.snapshot("bronze")["snapshot_id"]
    local = tracing.InMemorySpanExporter()
    tracer = tracing.Tracer(local_exporters=[local])

    async def talk() -> types.CallToolResult:
        async with connect(server.protocol(lake, "metron", READER, tracer=tracer)) as client:
            return await client.call_tool(
                "query_published_vintage",
                {"asset": "bronze", "sql": "SELECT count(*) AS n FROM bronze", "snapshot_id": snap},
                meta={
                    "traceparent": TRACEPARENT,
                    "tracestate": TRACESTATE,
                    "aristoteles.praxis.process_id": "proc_01JFX9",
                    "aristoteles.praxis.node_id": "r2b_verify",
                    "aristoteles.praxis.attempt_id": 2,
                    "aristoteles.techne.profile": "epistemic-researcher",
                    "aristoteles.techne.phase": "acquire_and_falsify",
                },
            )

    result = asyncio.run(talk())
    assert not result.isError
    assert unpack(result)["rows"] == [[3]]

    assert len(local.spans) == 1
    span = local.spans[0]
    assert span.name == "tools/call metron/query_published_vintage"
    assert span.trace_id == PARENT_TRACE_ID
    assert span.parent_span_id == PARENT_SPAN_ID
    assert len(span.span_id) == 16 and span.span_id != PARENT_SPAN_ID and span.span_id != "0" * 16
    assert span.tracestate == TRACESTATE
    assert span.status == "OK"
    assert span.outcome == "ok"
    assert span.attributes[tracing.ATTR_MCP_METHOD] == "tools/call"
    assert span.attributes[tracing.ATTR_MCP_TOOL_NAME] == "metron/query_published_vintage"
    assert span.attributes[tracing.ATTR_MCP_CALLER_ID] == "reader"
    assert span.attributes[tracing.ATTR_CUSTODY_CLASS] == tracing.CUSTODY_PUBLIC_REFERENCE
    assert span.attributes["aristoteles.praxis.process_id"] == "proc_01JFX9"
    assert span.attributes["aristoteles.praxis.node_id"] == "r2b_verify"
    assert span.attributes["aristoteles.praxis.attempt_id"] == 2
    assert span.attributes["aristoteles.techne.profile"] == "epistemic-researcher"
    assert span.attributes["aristoteles.techne.phase"] == "acquire_and_falsify"
    assert span.end_time_unix_nano >= span.start_time_unix_nano


def test_http_traceparent_header_fallback_and_meta_precedence(tmp_path):
    lake = _build_lake(tmp_path)
    token = "reader-" + "r" * 40
    tokens = Tokens(write_tokens(tmp_path / "tokens.json", {token: ("reader", ["metron:read"])}))
    local = tracing.InMemorySpanExporter()
    tracer = tracing.Tracer(local_exporters=[local])
    app = server.application(lake, ["metron", "orchestrator"], tokens, tracer=tracer)

    async def exercise() -> None:
        # Case 1: Only HTTP traceparent header (no params._meta.traceparent).
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://testserver",
                headers={
                    "Authorization": f"Bearer {token}",
                    "traceparent": ALT_TRACEPARENT,
                    "tracestate": "http_only=1",
                },
            ) as http,
            streamable_http_client("http://testserver/metron/mcp", http_client=http) as (r, w, *_),
            ClientSession(r, w) as session,
        ):
                await session.initialize()
                res = await session.call_tool("list_assets_and_lineage", {})
                assert not res.isError

                # Case 2: Both HTTP header AND params._meta.traceparent -> _meta takes precedence.
                res2 = await session.call_tool(
                    "list_assets_and_lineage",
                    {},
                    meta={"traceparent": TRACEPARENT, "tracestate": TRACESTATE},
                )
                assert not res2.isError

    asyncio.run(exercise())
    assert len(local.spans) == 2

    http_span, meta_span = local.spans
    assert http_span.name == "tools/call metron/list_assets_and_lineage"
    assert http_span.trace_id == ALT_TRACE_ID
    assert http_span.parent_span_id == ALT_SPAN_ID
    assert http_span.tracestate == "http_only=1"
    assert http_span.outcome == "ok"

    assert meta_span.trace_id == PARENT_TRACE_ID
    assert meta_span.parent_span_id == PARENT_SPAN_ID
    assert meta_span.tracestate == TRACESTATE
    assert meta_span.outcome == "ok"


# ---------------------------------------------------------------------------
# 2. Disjoint outcome classification: ok | tool_error | abstain | protocol_error
# ---------------------------------------------------------------------------


def test_classify_outcome_all_four_disjoint_states():
    assert tracing.classify_outcome(result={"rows": [[1]]}) == "ok"
    assert (
        tracing.classify_outcome(
            result=types.CallToolResult(content=[types.TextContent(type="text", text="{}")], isError=False)
        )
        == "ok"
    )
    # Semantic tool errors (isError: true) -> tool_error.
    assert tracing.classify_outcome(is_error=True) == "tool_error"
    assert (
        tracing.classify_outcome(
            result=types.CallToolResult(content=[types.TextContent(type="text", text="boom")], isError=True)
        )
        == "tool_error"
    )
    assert tracing.classify_outcome(error=server.ToolError("bad sql")) == "tool_error"

    # Epistemic abstentions -> abstain.
    for payload in (
        {"verdict": "ABSTAIN", "reason": "insufficient evidence"},
        {"status": "UNKNOWN_OR_TIMEOUT"},
        {"outcome": "abstain"},
        {"abstain": True},
        types.CallToolResult(
            content=[types.TextContent(type="text", text='{"verdict": "ABSTAIN"}')],
            structuredContent={"verdict": "ABSTAIN"},
            isError=False,
        ),
    ):
        assert tracing.classify_outcome(result=payload) == "abstain"

    # Transport, timeout, auth (401/403), and JSON-RPC schema failures -> protocol_error.
    assert tracing.classify_outcome(http_status=401) == "protocol_error"
    assert tracing.classify_outcome(http_status=403) == "protocol_error"
    assert tracing.classify_outcome(http_status=405) == "protocol_error"
    assert tracing.classify_outcome(jsonrpc_error={"code": -32602, "message": "Invalid params"}) == "protocol_error"
    assert tracing.classify_outcome(result=types.ErrorData(code=-32601, message="Method not found")) == "protocol_error"
    assert tracing.classify_outcome(error=McpError(types.ErrorData(code=-32600, message="Invalid"))) == "protocol_error"
    assert tracing.classify_outcome(error=TimeoutError("timed out")) == "protocol_error"
    assert tracing.classify_outcome(error=PermissionError("forbidden")) == "protocol_error"


def test_server_dispatch_emits_ok_tool_error_abstain_and_protocol_error_spans(tmp_path, monkeypatch):
    lake = _build_lake(tmp_path)
    snap = lake.catalog.snapshot("bronze")["snapshot_id"]
    token = "reader-" + "r" * 40
    tokens = Tokens(write_tokens(tmp_path / "tokens.json", {token: ("reader", ["metron:read"])}))
    local = tracing.InMemorySpanExporter()
    tracer = tracing.Tracer(local_exporters=[local])

    # Register a temporary abstain tool in ALIASES to verify live server abstain classification.
    abstain_tool = Tool(
        "epistemic_probe",
        "Returns a valid epistemic abstention.",
        "metron:read",
        lambda _lake, _caller: {"verdict": "ABSTAIN", "reason": "no overlapping vintage"},
    )
    monkeypatch.setitem(data.ALIASES, "epistemic_probe", abstain_tool)

    # 1. ok + tool_error (isError: true) + abstain via MCP protocol.
    async def run_protocol_calls() -> tuple[types.CallToolResult, types.CallToolResult, types.CallToolResult]:
        async with connect(server.protocol(lake, "metron", READER, tracer=tracer)) as client:
            ok_res = await client.call_tool(
                "query_published_vintage",
                {"asset": "bronze", "sql": "SELECT count(*) FROM bronze", "snapshot_id": snap},
                meta={"traceparent": TRACEPARENT},
            )
            err_res = await client.call_tool(
                "query_published_vintage",
                {"asset": "bronze", "sql": "SELECT * FROM nonexistent_table", "snapshot_id": snap},
                meta={"traceparent": TRACEPARENT},
            )
            abstain_res = await client.call_tool(
                "epistemic_probe",
                {},
                meta={"traceparent": TRACEPARENT},
            )
            return ok_res, err_res, abstain_res

    ok_res, err_res, abstain_res = asyncio.run(run_protocol_calls())
    assert not ok_res.isError
    assert err_res.isError
    assert not abstain_res.isError

    # 2. protocol_error via HTTP 401 auth failure, HTTP 405, and malformed JSON-RPC body.
    app = server.application(lake, ["metron"], tokens, tracer=tracer)

    async def run_http_protocol_errors() -> None:
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as http,
        ):
            r401 = await http.post(
                "/metron/mcp",
                headers={"traceparent": ALT_TRACEPARENT, "Accept": "application/json, text/event-stream"},
                json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
            )
            assert r401.status_code == 401

            r405 = await http.get(
                "/metron/mcp",
                headers={"Authorization": f"Bearer {token}", "traceparent": ALT_TRACEPARENT},
            )
            assert r405.status_code == 405

            r400 = await http.post(
                "/metron/mcp",
                headers={
                    "Authorization": f"Bearer {token}",
                    "traceparent": ALT_TRACEPARENT,
                    "Content-Type": "application/json",
                    "Accept": "application/json, text/event-stream",
                },
                content=b"{malformed json",
            )
            assert r400.status_code == 400

    asyncio.run(run_http_protocol_errors())

    assert len(local.spans) == 6
    ok_span, err_span, abstain_span, s401, s405, s400 = local.spans

    assert ok_span.outcome == "ok" and ok_span.status == "OK"
    assert err_span.outcome == "tool_error" and err_span.status == "ERROR"
    assert err_span.attributes[tracing.ATTR_ERROR_TYPE] == "ToolError"
    assert abstain_span.name == "tools/call metron/epistemic_probe"
    assert abstain_span.outcome == "abstain" and abstain_span.status == "OK"

    for proto_span, code in ((s401, 401), (s405, 405), (s400, 400)):
        assert proto_span.name == "mcp/http metron-mcp"
        assert proto_span.outcome == "protocol_error"
        assert proto_span.status == "ERROR"
        assert proto_span.trace_id == ALT_TRACE_ID
        assert proto_span.parent_span_id == ALT_SPAN_ID
        assert proto_span.attributes[tracing.ATTR_HTTP_STATUS_CODE] == code


# ---------------------------------------------------------------------------
# 3. OBS-INV-01: Zero raw SQL, row text, prompts, completions, or secrets
# ---------------------------------------------------------------------------


def test_obs_inv_01_zero_raw_sql_rows_or_secrets_in_spans(tmp_path):
    lake = replace(_build_lake(tmp_path), spill_bytes=128)
    snap = lake.catalog.snapshot("bronze")["snapshot_id"]
    local = tracing.InMemorySpanExporter()
    tracer = tracing.Tracer(local_exporters=[local])

    sql_ok = f"SELECT place, amount, note, '{CANARY_SQL_LITERAL}' AS tag, '{SECRET}' AS tok FROM bronze"
    sql_fail = f"SELECT * FROM '{CANARY_SQL_LITERAL}_{CANARY_ROW}_{SECRET}'"

    async def talk() -> None:
        async with connect(server.protocol(lake, "metron", READER, tracer=tracer)) as client:
            ok_res = await client.call_tool(
                "query_published_vintage",
                {"asset": "bronze", "sql": sql_ok, "snapshot_id": snap},
                meta={"traceparent": TRACEPARENT},
            )
            assert not ok_res.isError
            assert "spilled" in unpack(ok_res)

            err_res = await client.call_tool(
                "query_published_vintage",
                {"asset": "bronze", "sql": sql_fail, "snapshot_id": snap},
                meta={"traceparent": TRACEPARENT},
            )
            assert err_res.isError

    asyncio.run(talk())
    assert len(local.spans) == 2

    ok_span, err_span = local.spans
    for span in (ok_span, err_span):
        serialized_flat = json.dumps(span.to_dict())
        serialized_otlp = json.dumps(span.to_otlp_dict())
        for blob in (serialized_flat, serialized_otlp):
            assert CANARY_ROW not in blob
            assert CANARY_SQL_LITERAL not in blob
            assert SECRET not in blob
            assert "SELECT place" not in blob

    # Digests and counts ARE present on the successful span.
    assert len(str(ok_span.attributes[tracing.ATTR_ARGS_SHA256])) == 64
    assert len(str(ok_span.attributes[tracing.ATTR_ARTIFACT_SHA256])) == 64
    assert int(ok_span.attributes[tracing.ATTR_RESULT_BYTES]) > 0
    assert int(ok_span.attributes[tracing.ATTR_SPILL_BYTES]) > 128
    assert ok_span.attributes[tracing.ATTR_RESULT_ROWS] == 3
    assert err_span.outcome == "tool_error"


def test_obs_inv_01_sanitize_attributes_blocks_content_keys_and_escalates_redactions():
    sanitized = tracing.sanitize_attributes(
        {
            "gen_ai.prompt": "raw user prompt",
            "gen_ai.completion": "raw completion",
            "db.statement": "SELECT * FROM secret",
            "sql": "SELECT 1",
            "rows": [["a", "b"]],
            "mcp.tool.result": "secret row",
            "custom.payload": "hidden",
            "nested": {"row": "nope"},
            tracing.ATTR_MCP_TOOL_OUTCOME: "ok",
            tracing.ATTR_ARTIFACT_SHA256: hashlib.sha256(b"x").hexdigest(),
            "safe.note": f"leaked {SECRET}",
        }
    )
    assert set(sanitized) == {tracing.ATTR_MCP_TOOL_OUTCOME, tracing.ATTR_ARTIFACT_SHA256, "safe.note"}
    assert SECRET not in str(sanitized["safe.note"])

    # ADR-0014 §3 rule 3: scrubber_redactions > 0 escalates span status to ERROR.
    span = tracing.build_span(
        name="tools/call metron/inspect_quarantine",
        trace_context=tracing.extract_trace_context(meta={"traceparent": TRACEPARENT}),
        start_time_unix_nano=100,
        end_time_unix_nano=200,
        status=tracing.STATUS_OK,
        attributes={tracing.ATTR_SCRUBBER_REDACTIONS: 1},
    )
    assert span.status == "ERROR"
    assert span.status_description == "scrubber_redaction"

    # Every canonical ATTR_* key emitted by tracing must pass the OBS-INV-01 allow filter.
    attr_constants = [
        value for name, value in vars(tracing).items() if name.startswith("ATTR_") and isinstance(value, str)
    ]
    assert attr_constants
    for key in attr_constants:
        assert not tracing.is_forbidden_attribute_key(key), f"{key} collides with OBS-INV-01 denylist"


# ---------------------------------------------------------------------------
# 4. OBS-INV-02: Custody-tagged routing (never forward restricted spans remotely)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "restricted",
    [
        tracing.CUSTODY_OWNER_PRIVATE,
        tracing.CUSTODY_ENGAGEMENT_AIRGAP,
        tracing.CUSTODY_TLP_RESTRICTED,
        "unknown_label",
        "",
        None,
    ],
)
def test_obs_inv_02_remote_otlp_exporter_drops_restricted_and_unknown_custody(restricted):
    sent: list[bytes] = []
    exporter = tracing.OtlpHttpSpanExporter(
        "http://collector.invalid:4318",
        transport=lambda _url, payload, _headers, _timeout: sent.append(payload),
    )
    attrs: dict[str, Any] = {tracing.ATTR_MCP_TOOL_OUTCOME: "ok"}
    if restricted is not None:
        attrs[tracing.ATTR_CUSTODY_CLASS] = restricted
    span = tracing.SpanRecord(
        name="tools/call metron/query_published_vintage",
        trace_id=PARENT_TRACE_ID,
        span_id=tracing.new_span_id(),
        parent_span_id=PARENT_SPAN_ID,
        trace_flags="01",
        tracestate=None,
        start_time_unix_nano=100,
        end_time_unix_nano=200,
        status=tracing.STATUS_OK,
        attributes=attrs if restricted is not None else {tracing.ATTR_MCP_TOOL_OUTCOME: "ok"},
    )
    assert exporter.export(span) is False
    assert sent == []
    assert exporter.dropped_count == 1
    assert exporter.exported_count == 0


@pytest.mark.parametrize("allowed", [tracing.CUSTODY_PUBLIC_REFERENCE, tracing.CUSTODY_TOPICAL_CORPUS])
def test_obs_inv_02_remote_otlp_exporter_forwards_public_and_topical_spans(allowed):
    sent: list[tuple[str, dict[str, Any]]] = []
    exporter = tracing.OtlpHttpSpanExporter(
        "http://collector.invalid:4318",
        transport=lambda url, payload, _headers, _timeout: sent.append((url, json.loads(payload))),
    )
    span = tracing.build_span(
        name="tools/call metron/query_published_vintage",
        trace_context=tracing.extract_trace_context(meta={"traceparent": TRACEPARENT}),
        start_time_unix_nano=100,
        end_time_unix_nano=250,
        status=tracing.STATUS_OK,
        attributes={
            tracing.ATTR_MCP_TOOL_OUTCOME: "ok",
            tracing.ATTR_CUSTODY_CLASS: allowed,
        },
    )
    assert exporter.export(span) is True
    assert exporter.exported_count == 1
    assert exporter.dropped_count == 0
    assert len(sent) == 1
    url, body = sent[0]
    assert url == "http://collector.invalid:4318/v1/traces"
    otlp_span = body["resourceSpans"][0]["scopeSpans"][0]["spans"][0]
    assert otlp_span["traceId"] == PARENT_TRACE_ID
    assert otlp_span["parentSpanId"] == PARENT_SPAN_ID
    assert otlp_span["name"] == "tools/call metron/query_published_vintage"


def test_obs_inv_02_personal_ledgers_dropped_from_remote_otlp_endpoint_but_kept_locally(
    tmp_path, monkeypatch
):
    lake = _build_lake(tmp_path, with_personal=True)
    bronze_snap = lake.catalog.snapshot("bronze")["snapshot_id"]
    personal_snap = lake.catalog.snapshot("personal_ledger")["snapshot_id"]
    local_trace_file = tmp_path / "local-traces.jsonl"

    with _OtlpCollector() as collector:
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", collector.endpoint)
        monkeypatch.setenv("METRON_MCP_TRACES_FILE", str(local_trace_file))
        monkeypatch.delenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", raising=False)

        async def talk() -> None:
            async with connect(server.protocol(lake, "metron", ADMIN)) as client:
                # 1. Public asset -> forwarded to remote OTLP collector AND recorded locally.
                pub = await client.call_tool(
                    "query_published_vintage",
                    {"asset": "bronze", "sql": "SELECT count(*) FROM bronze", "snapshot_id": bronze_snap},
                    meta={"traceparent": TRACEPARENT},
                )
                assert not pub.isError

                # 2. Owner-private personal_ledgers asset -> MUST be dropped from remote OTLP collector.
                priv = await client.call_tool(
                    "query_published_vintage",
                    {
                        "asset": "personal_ledger",
                        "sql": "SELECT place, amount, note FROM personal_ledger",
                        "snapshot_id": personal_snap,
                    },
                    meta={"traceparent": TRACEPARENT},
                )
                assert not priv.isError

                # 3. Public asset tagged engagement_airgap in _meta -> MUST also be dropped remotely.
                airgap = await client.call_tool(
                    "query_published_vintage",
                    {"asset": "bronze", "sql": "SELECT count(*) FROM bronze", "snapshot_id": bronze_snap},
                    meta={
                        "traceparent": TRACEPARENT,
                        "aristoteles.custody.class": "engagement_airgap",
                    },
                )
                assert not airgap.isError

        asyncio.run(talk())

        # Remote OTLP collector received ONLY the single public_reference span!
        assert collector.paths == ["/v1/traces"]
        assert len(collector.received) == 1
        otlp_span = collector.received[0]["resourceSpans"][0]["scopeSpans"][0]["spans"][0]
        assert otlp_span["traceId"] == PARENT_TRACE_ID
        assert otlp_span["parentSpanId"] == PARENT_SPAN_ID
        assert otlp_span["name"] == "tools/call metron/query_published_vintage"
        otlp_attrs = {entry["key"]: entry["value"] for entry in otlp_span["attributes"]}
        assert otlp_attrs[tracing.ATTR_CUSTODY_CLASS] == {"stringValue": "public_reference"}
        assert CANARY_ROW not in json.dumps(collector.received)

    # Local 0o600 trace file recorded ALL 3 spans (with zero plaintext row data).
    assert local_trace_file.stat().st_mode & 0o777 == 0o600
    local_records = [json.loads(line) for line in local_trace_file.read_text(encoding="utf-8").splitlines()]
    assert len(local_records) == 3
    assert [r["attributes"][tracing.ATTR_CUSTODY_CLASS] for r in local_records] == [
        "public_reference",
        "owner_private",
        "engagement_airgap",
    ]
    assert CANARY_ROW not in local_trace_file.read_text(encoding="utf-8")


def test_obs_inv_02_unfiltered_list_escalates_only_when_caller_sees_personal_ledgers(tmp_path):
    lake = _build_lake(tmp_path, with_personal=True)

    # Caller scoped strictly to shop cannot see personal_ledgers -> stays public_reference.
    shop_local = tracing.InMemorySpanExporter()
    shop_remote = tracing.InMemorySpanExporter()
    shop_tracer = tracing.Tracer(local_exporters=[shop_local], remote_exporters=[shop_remote])

    # Admin can see personal_ledgers -> escalates to owner_private and drops remote forwarding.
    admin_local = tracing.InMemorySpanExporter()
    admin_remote = tracing.InMemorySpanExporter()
    admin_tracer = tracing.Tracer(local_exporters=[admin_local], remote_exporters=[admin_remote])

    async def talk() -> None:
        async with connect(server.protocol(lake, "metron", SHOP_ONLY, tracer=shop_tracer)) as client:
            res = await client.call_tool("list_assets_and_lineage", {}, meta={"traceparent": TRACEPARENT})
            assert not res.isError
        async with connect(server.protocol(lake, "metron", ADMIN, tracer=admin_tracer)) as client:
            res = await client.call_tool("list_assets_and_lineage", {}, meta={"traceparent": TRACEPARENT})
            assert not res.isError

    asyncio.run(talk())
    assert len(shop_local.spans) == 1 and len(shop_remote.spans) == 1
    assert shop_local.spans[0].custody_class == "public_reference"

    assert len(admin_local.spans) == 1 and len(admin_remote.spans) == 0
    assert admin_local.spans[0].custody_class == "owner_private"
    assert admin_tracer.dropped_remote_count == 1

    # Result-derived custody escalation catches tools whose arguments do not name assets directly (e.g. execute_backfill).
    assert (
        tracing.refine_custody_from_result(
            lake, tracing.CUSTODY_PUBLIC_REFERENCE, {"assets": ["bronze", "personal_ledger"]}
        )
        == tracing.CUSTODY_OWNER_PRIVATE
    )
    assert (
        tracing.refine_custody_from_result(
            lake, tracing.CUSTODY_PUBLIC_REFERENCE, {"assets": ["bronze", "silver"]}
        )
        == tracing.CUSTODY_PUBLIC_REFERENCE
    )
