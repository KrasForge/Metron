"""The two MCP servers: metron-mcp (data) and orchestrator-mcp, over stdio or over HTTP on one port.

Each tool names the scope it needs. A caller sees only the tools they may use, and a call of another one is
refused, whatever name it is called by. Over HTTP each request stands for itself: it carries its token, and
there are no sessions that somebody else could go on with.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import signal
import socket
import ssl
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Self

import anyio
import duckdb
import jsonschema
import uvicorn
from mcp import types
from mcp.server.lowlevel import Server as Protocol
from mcp.server.lowlevel.helper_types import ReadResourceContents
from mcp.server.stdio import stdio_server
from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from starlette.types import Message, Receive, Scope, Send

from .. import __version__
from ..catalog import CatalogError
from ..contract import ContractError
from ..partitions import PartitionError
from ..refinery import Refused
from ..wap.hygiene import scrub
from . import data, orchestration, tracing
from .access import Caller, Denied, Tokens, record
from .answers import ARTIFACT_SCHEME, ARTIFACTS_DIR, SCHEME, Answers
from .tools import Lake, Tool

SURFACES = {"metron": data.TOOLS, "orchestrator": orchestration.TOOLS}
UNIFIED_SURFACE = "unified"
#: Unified metron-mcp surface exposing all canonical METRON-009 spec tools alongside existing tools.
UNIFIED_TOOLS: list[Tool] = list(
    {
        tool.name: tool
        for tool in (*data.CANONICAL_TOOLS, *data.TOOLS, *orchestration.TOOLS)
    }.values()
)
LARGEST_REQUEST = 2**20
FOLLOW_SECONDS = 30.0
#: What went wrong is the caller's business. Any other error is ours, and only the log says more.
EXPECTED = (CatalogError, ContractError, PartitionError, Refused, duckdb.Error)
WHO = "metron.caller"
TRACE_EMITTED = "metron.trace_emitted"

logger = logging.getLogger("metron.mcp")
answers = Answers()


def _artifact_dir(lake: Lake) -> Path:
    if lake.artifact_dir is not None:
        return lake.artifact_dir
    if env := os.environ.get("METRON_MCP_ARTIFACT_DIR", "").strip():
        return Path(env)
    return lake.catalog.root / ARTIFACTS_DIR


def _request_trace_inputs(server: Protocol[Any, Any]) -> tuple[Any, Any, list[bool] | None]:
    try:
        ctx = server.request_context
    except LookupError:
        return None, None, None
    request = ctx.request
    emitted: list[bool] | None = None
    if request is not None:
        scope = getattr(request, "scope", None)
        if isinstance(scope, dict):
            marker = scope.get(TRACE_EMITTED)
            if isinstance(marker, list):
                emitted = marker
    return ctx.meta, request, emitted


def protocol(
    lake: Lake,
    surface: str,
    stdio: Caller | None = None,
    *,
    tracer: tracing.Tracer | None = None,
) -> Protocol[Any, Any]:
    """``stdio``: who is at the other end of the pipe. Over HTTP each request says it."""
    server_name = "metron-mcp" if surface == UNIFIED_SURFACE else f"{surface}-mcp"
    server: Protocol[Any, Any] = Protocol(server_name, version=__version__)
    if surface == UNIFIED_SURFACE:
        listed_tools = {tool.name: tool for tool in UNIFIED_TOOLS}
        callable_tools = listed_tools
    else:
        listed_tools = {tool.name: tool for tool in SURFACES[surface]}
        callable_tools = listed_tools | (data.ALIASES if surface == "metron" else {})
    store = Answers(_artifact_dir(lake))

    def caller() -> Caller:
        if stdio:
            return stdio
        found: Caller = server.request_context.request.scope[WHO]  # type: ignore[union-attr]
        return found

    async def listed() -> list[types.Tool]:
        who = caller()
        return [
            types.Tool(
                name=tool.name,
                description=tool.description,
                inputSchema=tool.schema,
                annotations=types.ToolAnnotations(readOnlyHint=not tool.changes, openWorldHint=False),
            )
            for tool in listed_tools.values()
            if tool.usable_by(who)
        ]

    async def called(name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        meta, request, emitted = _request_trace_inputs(server)
        if emitted is not None:
            emitted[0] = True
        who = caller()
        trace_ctx = tracing.extract_trace_context(meta=meta, headers=request)
        custody = tracing.resolve_custody_class(
            lake=lake,
            caller=who,
            tool_name=name,
            arguments=arguments,
            meta=meta,
            headers=request,
        )
        start_ns = time.time_ns()
        attrs = tracing.base_tool_attributes(
            method="tools/call",
            tool_name=name,
            surface=surface,
            caller_id=who.id,
            custody_class=custody,
            arguments=arguments,
            meta=meta,
        )
        outcome: tracing.ToolOutcome = tracing.OUTCOME_OK
        status: tracing.SpanStatus = tracing.STATUS_OK
        status_description = ""
        try:
            found = await anyio.to_thread.run_sync(call, lake, who, callable_tools.get(name), name, arguments)
            fitted = store.fit(who, found, lake.spill_bytes)
        except BaseException as exc:
            outcome = tracing.classify_outcome(error=exc)
            status = tracing.STATUS_ERROR
            status_description = outcome
            attrs[tracing.ATTR_ERROR_TYPE] = type(exc).__name__
            raise
        else:
            outcome = tracing.classify_outcome(result=found)
            if outcome in (tracing.OUTCOME_TOOL_ERROR, tracing.OUTCOME_PROTOCOL_ERROR):
                status = tracing.STATUS_ERROR
                status_description = outcome
            attrs[tracing.ATTR_CUSTODY_CLASS] = tracing.refine_custody_from_result(lake, custody, found)
            attrs.update(tracing.extract_result_metrics(found, fitted))
            return fitted
        finally:
            attrs[tracing.ATTR_MCP_TOOL_OUTCOME] = outcome
            span = tracing.build_span(
                name=tracing.format_span_name("tools/call", name, surface),
                trace_context=trace_ctx,
                start_time_unix_nano=start_ns,
                end_time_unix_nano=time.time_ns(),
                status=status,
                status_description=status_description,
                attributes=attrs,
                service_name=server_name,
            )
            (tracer or tracing.default_tracer()).emit(span)

    async def read(uri: Any) -> list[ReadResourceContents]:
        return [ReadResourceContents(content=store.get(caller(), str(uri)), mime_type="application/json")]

    async def templates() -> list[types.ResourceTemplate]:
        return [
            types.ResourceTemplate(
                uriTemplate=ARTIFACT_SCHEME + "{sha256}",
                name="artifact",
                mimeType="application/json",
                description="A persisted content-addressed answer that exceeded the spill limit (HARNESS-03).",
            ),
            types.ResourceTemplate(
                uriTemplate=SCHEME + "{id}",
                name="answer",
                mimeType="application/json",
                description="An in-memory fallback answer when artifact storage is read-only.",
            ),
        ]

    server.list_tools()(listed)  # type: ignore[no-untyped-call]
    # call() checks the arguments: the library would use a list of tools that depends on who asked last.
    server.call_tool(validate_input=False)(called)
    server.read_resource()(read)  # type: ignore[no-untyped-call]
    server.list_resource_templates()(templates)  # type: ignore[no-untyped-call]
    return server


class ToolError(Exception):
    """The answer to a call that did not work, fit for the caller."""


def call(
    lake: Lake, caller: Caller, tool: Tool | None, name: str, arguments: dict[str, Any]
) -> dict[str, Any]:
    """Run one tool. A tool that changes something is written down before it starts and after it has ended."""
    if tool is None:
        raise ToolError(f"there is no tool {name[:100]!r} here")
    entry = {
        "id": uuid.uuid4().hex[:12],
        "caller": caller.id,
        "tool": tool.name,
        "arguments": _shown(arguments),
    }

    def note(outcome: str, **more: Any) -> None:
        if tool.changes:
            record(lake.catalog.root, entry | {"outcome": outcome} | more)

    started = False
    try:
        caller.need(tool.scope)
        if wrong := next(jsonschema.Draft202012Validator(tool.schema).iter_errors(arguments), None):
            raise CatalogError(
                f"the arguments are wrong: {'.'.join(map(str, wrong.absolute_path))} {wrong.message[:300]}"
            )
        note("started")
        started = True
        found = tool.call(lake, caller, **arguments)
    except EXPECTED as error:
        problem = scrub(str(error))[:2000]
        with contextlib.suppress(
            CatalogError
        ):  # nothing has changed, or the first line says that it was tried
            note("refused" if isinstance(error, Denied) or not started else "failed", problem=problem)
        raise ToolError(problem) from None
    except Exception:
        logger.exception("%s failed (%s)", tool.name, entry["id"])
        with contextlib.suppress(CatalogError):
            note("failed", problem="internal error")
        raise ToolError(f"internal error; the log of the server says more under {entry['id']}") from None
    try:
        note("done", result=_shown(found))
    except CatalogError:
        logger.error("%s (%s) is done, but the audit log does not say so", tool.name, entry["id"])
    return found


def _shown(value: dict[str, Any]) -> dict[str, str]:
    """For the audit log: short, and without secrets. A plan_token is one, so only its beginning is kept."""
    return {
        key: text[:8] + "..." if key == "plan_token" else scrub(text)[:300]
        for key, item in list(value.items())[:20]
        for text in [item if isinstance(item, str) else json.dumps(item, default=str)]
    }


async def serve_stdio(lake: Lake, surface: str, caller: Caller) -> None:
    server = protocol(lake, surface, caller)
    async with stdio_server() as (incoming, outgoing):
        await server.run(incoming, outgoing, server.create_initialization_options())


# HTTP


@dataclass(frozen=True)
class Tls:
    """The files of mutual TLS. Renewed certificates and rotated client CAs count for new connections."""

    cert: Path
    key: Path
    client_ca: Path


@dataclass(frozen=True)
class Http:
    tokens: Tokens
    host: str
    port: int
    tls: Tls | None = None
    health_port: int | None = None


def application(
    lake: Lake,
    surfaces: list[str],
    tokens: Tokens,
    *,
    tracer: tracing.Tracer | None = None,
) -> Starlette:
    mounted = list(surfaces)
    if set(SURFACES).issubset(mounted) and UNIFIED_SURFACE not in mounted:
        mounted.append(UNIFIED_SURFACE)
    managers = {
        name: StreamableHTTPSessionManager(
            protocol(lake, name, tracer=tracer),
            json_response=True,
            stateless=True,
            max_request_body_size=LARGEST_REQUEST,
        )
        for name in mounted
    }

    @contextlib.asynccontextmanager
    async def lifespan(_: Starlette) -> AsyncIterator[None]:
        async with contextlib.AsyncExitStack() as stack:
            for manager in managers.values():
                await stack.enter_async_context(manager.run())
            yield

    def route_path(name: str) -> str:
        return "/mcp" if name == UNIFIED_SURFACE else f"/{name}/mcp"

    return Starlette(
        lifespan=lifespan,
        routes=[
            Route("/health", health(lake), methods=["GET"]),
            *(
                Route(route_path(name), Guard(manager.handle_request, tokens, surface=name, tracer=tracer))
                for name, manager in managers.items()
            ),
        ],
    )


def _jsonrpc_error_code(raw_body: bytes) -> int | None:
    if not raw_body:
        return None
    with contextlib.suppress(ValueError, TypeError):
        parsed = json.loads(raw_body)
        if isinstance(parsed, dict) and isinstance(parsed.get("error"), dict):
            code = parsed["error"].get("code")
            if isinstance(code, int) and not isinstance(code, bool):
                return code
    return None


class Guard:
    """Lets a request through only with a token of the file, and notes whose it is. It reads no body."""

    def __init__(
        self,
        inner: Callable[[Scope, Receive, Send], Awaitable[None]],
        tokens: Tokens,
        *,
        surface: str = "metron",
        tracer: tracing.Tracer | None = None,
    ) -> None:
        self.inner, self.tokens, self.surface, self.tracer = inner, tokens, surface, tracer

    def _emit_protocol_error(
        self,
        scope: Scope,
        *,
        start_ns: int,
        error_type: str,
        status_code: int | None = None,
        jsonrpc_code: int | None = None,
        caller_id: str | None = None,
    ) -> None:
        raw_headers = scope.get("headers", ())
        trace_ctx = tracing.extract_trace_context(headers=raw_headers)
        custody = tracing.resolve_custody_from_headers(headers=raw_headers)
        server_name = "metron-mcp" if self.surface == UNIFIED_SURFACE else f"{self.surface}-mcp"
        attrs: dict[str, Any] = {
            tracing.ATTR_MCP_METHOD: "mcp/http",
            tracing.ATTR_MCP_SURFACE: self.surface,
            tracing.ATTR_MCP_TOOL_OUTCOME: tracing.OUTCOME_PROTOCOL_ERROR,
            tracing.ATTR_CUSTODY_CLASS: custody,
            tracing.ATTR_ERROR_TYPE: error_type,
        }
        if caller_id is not None:
            attrs[tracing.ATTR_MCP_CALLER_ID] = caller_id
        if status_code is not None:
            attrs[tracing.ATTR_HTTP_STATUS_CODE] = status_code
        if jsonrpc_code is not None:
            attrs[tracing.ATTR_JSONRPC_ERROR_CODE] = jsonrpc_code
        description = f"http_{status_code}" if status_code is not None else tracing.OUTCOME_PROTOCOL_ERROR
        span = tracing.build_span(
            name=f"mcp/http {server_name}",
            trace_context=trace_ctx,
            start_time_unix_nano=start_ns,
            end_time_unix_nano=time.time_ns(),
            status=tracing.STATUS_ERROR,
            status_description=description,
            attributes=attrs,
            service_name=server_name,
        )
        (self.tracer or tracing.default_tracer()).emit(span)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        start_ns = time.time_ns()
        given = [value for name, value in scope["headers"] if name == b"authorization"]
        kind, _, token = (given[0] if len(given) == 1 else b"").decode("latin-1").partition(" ")
        caller = self.tokens.caller(token.strip()) if kind.lower() == "bearer" else None
        if caller is None:
            self._emit_protocol_error(scope, start_ns=start_ns, error_type="Unauthorized", status_code=401)
            answer = Response(status_code=401, headers={"WWW-Authenticate": "Bearer"})
        elif scope["method"] != "POST":  # there is no stream of the server's own, and no session to end
            self._emit_protocol_error(
                scope,
                start_ns=start_ns,
                error_type="MethodNotAllowed",
                status_code=405,
                caller_id=caller.id,
            )
            answer = Response(status_code=405, headers={"Allow": "POST"})
        else:
            emitted = [False]
            status_code: int | None = None
            is_json = False
            body_chunks: list[bytes] = []
            body_size = 0

            async def tracked_send(message: Message) -> None:
                nonlocal status_code, is_json, body_size
                msg_type = message.get("type")
                if msg_type == "http.response.start":
                    status_code = int(message.get("status", 200))
                    for hdr_name, hdr_val in message.get("headers", ()):
                        if hdr_name.lower() == b"content-type" and b"application/json" in hdr_val.lower():
                            is_json = True
                elif msg_type == "http.response.body" and not emitted[0] and is_json and body_size <= 16384:
                    chunk = message.get("body", b"")
                    if isinstance(chunk, bytes) and chunk:
                        body_size += len(chunk)
                        if body_size <= 16384:
                            body_chunks.append(chunk)
                await send(message)

            try:
                await self.inner({**scope, WHO: caller, TRACE_EMITTED: emitted}, receive, tracked_send)
            except BaseException as exc:
                if not emitted[0]:
                    self._emit_protocol_error(
                        scope,
                        start_ns=start_ns,
                        error_type=type(exc).__name__,
                        caller_id=caller.id,
                    )
                raise
            if not emitted[0]:
                jsonrpc_code = _jsonrpc_error_code(b"".join(body_chunks)) if is_json and body_chunks else None
                if status_code is not None and status_code >= 400:
                    self._emit_protocol_error(
                        scope,
                        start_ns=start_ns,
                        error_type=f"Http{status_code}",
                        status_code=status_code,
                        jsonrpc_code=jsonrpc_code,
                        caller_id=caller.id,
                    )
                elif jsonrpc_code is not None:
                    self._emit_protocol_error(
                        scope,
                        start_ns=start_ns,
                        error_type="JsonRpcError",
                        status_code=status_code,
                        jsonrpc_code=jsonrpc_code,
                        caller_id=caller.id,
                    )
            return
        await answer(scope, receive, send)


def health(lake: Lake) -> Callable[[Request], Awaitable[Response]]:
    """Whether the catalog can be read. It says nothing else, so it needs no token."""

    def readable() -> bool:
        try:
            with lake.catalog.database() as db:
                db.execute("SELECT 1 FROM history LIMIT 1").fetchall()
            return True
        except CatalogError:
            return False

    async def answer(_: Request) -> Response:
        good = await anyio.to_thread.run_sync(readable)
        return JSONResponse({"status": "ok" if good else "the catalog cannot be read"}, 200 if good else 503)

    return answer


class _Listener(uvicorn.Server):
    """Two may share the process, so neither takes the signals."""

    @contextlib.contextmanager
    def capture_signals(self) -> Iterator[None]:
        yield


def _build_ssl_context(
    tls: Tls,
    *,
    ssl_version: int = ssl.PROTOCOL_TLS_SERVER,
    ciphers: str | None = None,
    alpn_protocols: list[str] | None = None,
) -> ssl.SSLContext:
    """Build a fresh mutual-TLS ``SSLContext`` from disk, validating cert, key, and client CA store."""
    context = ssl.SSLContext(ssl_version)
    context.load_cert_chain(tls.cert, tls.key)
    context.verify_mode = ssl.CERT_REQUIRED
    context.load_verify_locations(cafile=str(tls.client_ca))
    if not any(context.cert_store_stats().values()):
        raise ssl.SSLError("client CA bundle contains no usable certificates")
    if ciphers:
        context.set_ciphers(ciphers)
    if alpn_protocols:
        context.set_alpn_protocols(alpn_protocols)
    return context


class ReloadingSSLContext(ssl.SSLContext):
    """``ssl.SSLContext`` wrapper supporting atomic swaps to fresh contexts for new connections.

    OpenSSL's ``load_verify_locations`` appends CAs and cannot evict removed ones from an existing
    ``SSLContext``. Swapping the active ``SSLContext`` lets newly accepted connections authenticate
    against a fresh CA trust store while already-established connections continue uninterrupted.
    """

    _active: ssl.SSLContext

    def __new__(cls, initial: ssl.SSLContext) -> Self:
        return super().__new__(cls, ssl.PROTOCOL_TLS_SERVER)

    def __init__(self, initial: ssl.SSLContext) -> None:
        self._active = initial

    @property
    def active(self) -> ssl.SSLContext:
        return self._active

    def swap(self, fresh: ssl.SSLContext) -> None:
        self._active = fresh

    def wrap_bio(
        self,
        incoming: ssl.MemoryBIO,
        outgoing: ssl.MemoryBIO,
        server_side: bool = False,
        server_hostname: str | bytes | None = None,
        session: ssl.SSLSession | None = None,
    ) -> ssl.SSLObject:
        return self._active.wrap_bio(
            incoming,
            outgoing,
            server_side=server_side,
            server_hostname=server_hostname,
            session=session,
        )

    def wrap_socket(
        self,
        sock: socket.socket,
        server_side: bool = False,
        do_handshake_on_connect: bool = True,
        suppress_ragged_eofs: bool = True,
        server_hostname: str | bytes | None = None,
        session: ssl.SSLSession | None = None,
    ) -> ssl.SSLSocket:
        return self._active.wrap_socket(
            sock,
            server_side=server_side,
            do_handshake_on_connect=do_handshake_on_connect,
            suppress_ragged_eofs=suppress_ragged_eofs,
            server_hostname=server_hostname,
            session=session,
        )


async def follow_certificate(
    context: ssl.SSLContext,
    tls: Tls,
    *,
    ssl_version: int = ssl.PROTOCOL_TLS_SERVER,
    ciphers: str | None = None,
    alpn_protocols: list[str] | None = None,
) -> None:
    watched = (tls.cert, tls.key, tls.client_ca)

    def stamp() -> list[tuple[int, int]]:
        return [(found.st_mtime_ns, found.st_ino) for found in map(os.stat, watched)]

    seen = stamp()
    while True:
        await asyncio.sleep(FOLLOW_SECONDS)
        try:
            if (now := stamp()) == seen:
                continue
            fresh = _build_ssl_context(
                tls,
                ssl_version=ssl_version,
                ciphers=ciphers,
                alpn_protocols=alpn_protocols,
            )
            if isinstance(context, ReloadingSSLContext):
                context.swap(fresh)
            else:
                context.load_cert_chain(tls.cert, tls.key)
                context.load_verify_locations(cafile=str(tls.client_ca))
            seen = now
            logger.info("took over the renewed server certificate and client CA store")
        except (OSError, ValueError) as error:
            logger.warning("the renewed TLS material is not usable yet: %s", error)


async def serve_http(lake: Lake, surfaces: list[str], http: Http, stop: asyncio.Event | None = None) -> None:
    common: dict[str, Any] = {
        "host": http.host,
        "server_header": False,
        "log_config": None,
        "timeout_graceful_shutdown": 30,
    }
    files: dict[str, Any] = (
        {
            "ssl_certfile": http.tls.cert,
            "ssl_keyfile": http.tls.key,
            "ssl_ca_certs": str(http.tls.client_ca),
            "ssl_cert_reqs": ssl.CERT_REQUIRED,
        }
        if http.tls
        else {}
    )
    config = uvicorn.Config(
        application(lake, surfaces, http.tokens), port=http.port, lifespan="on", **common, **files
    )
    config.load()  # reads the certificates: wrong ones end the start here
    if http.tls and config.ssl:
        config.ssl = ReloadingSSLContext(config.ssl)
    listeners = [_Listener(config)]
    if http.health_port is not None:
        probe = Starlette(routes=[Route("/health", health(lake), methods=["GET"])])
        listeners.append(_Listener(uvicorn.Config(probe, port=http.health_port, access_log=False, **common)))
    stop = stop or asyncio.Event()
    for number in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(ValueError, RuntimeError):  # a thread cannot, and does not have to
            asyncio.get_running_loop().add_signal_handler(number, stop.set)
    alpn_protocols: list[str] | None = getattr(config.http_protocol_class, "alpn_protocols", None)
    follower = (
        asyncio.create_task(
            follow_certificate(
                config.ssl,
                http.tls,
                ssl_version=config.ssl_version,
                ciphers=config.ssl_ciphers,
                alpn_protocols=alpn_protocols,
            )
        )
        if http.tls and config.ssl
        else None
    )
    stopping, running = asyncio.create_task(stop.wait()), list[asyncio.Task[None]]()
    for listener in listeners:  # that for health comes last: if it answers, the other one does too
        running.append(asyncio.create_task(listener.serve()))
        while not listener.started and not running[-1].done():
            await asyncio.sleep(0.02)
    served = [
        "/mcp" if name == UNIFIED_SURFACE else f"/{name}/mcp"
        for name in (
            [*surfaces, UNIFIED_SURFACE]
            if set(SURFACES).issubset(surfaces) and UNIFIED_SURFACE not in surfaces
            else surfaces
        )
    ]
    logger.info(
        "serving %s on %s://%s:%d",
        " and ".join(served),
        "https" if http.tls else "http",
        http.host,
        http.port,
    )
    await asyncio.wait([stopping, *running], return_when=asyncio.FIRST_COMPLETED)
    for listener in listeners:
        listener.should_exit = True
    try:
        await asyncio.gather(*running)
    finally:
        for task in filter(None, (stopping, follower)):
            task.cancel()
