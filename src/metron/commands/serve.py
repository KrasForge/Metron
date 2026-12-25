"""``metron serve``: the lakehouse as MCP servers, for one program over stdio or for several over HTTP."""

from __future__ import annotations

import argparse
import asyncio
import ipaddress
import logging
import os
import ssl
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

from ..catalog import Catalog, CatalogError
from ..contract import Asset
from ..orchestrator import Ledger

PORT, MAX_PARTITIONS = 8150, 24


def add(sub: Any) -> dict[str, Callable[..., int]]:
    environ = os.environ
    one = sub.add_parser(
        "serve",
        help="MCP servers: unified metron-mcp (/mcp) plus legacy /metron/mcp and /orchestrator/mcp",
        description="Over stdio one surface (metron, orchestrator, or unified), for the program that starts it. "
        "With --http mounts unified /mcp alongside /metron/mcp and /orchestrator/mcp; needs a token file.",
    )
    one.add_argument(
        "--surface",
        choices=["metron", "orchestrator", "unified"],
        help="which surface (default: metron over stdio, all including unified /mcp over HTTP)",
    )
    one.add_argument(
        "--artifacts-dir",
        type=Path,
        default=environ.get("METRON_MCP_ARTIFACT_DIR") or None,
        metavar="DIR",
        help="directory for persisted >2 KiB spilled payloads ($METRON_MCP_ARTIFACT_DIR; default: <root>/_artifacts)",
    )
    one.add_argument(
        "--max-partitions-per-call",
        type=int,
        metavar="N",
        default=environ.get("METRON_MCP_MAX_PARTITIONS_PER_CALL", str(MAX_PARTITIONS)),
        help=f"a backfill with more waits for an approval ($METRON_MCP_MAX_PARTITIONS_PER_CALL, {MAX_PARTITIONS})",
    )
    one.add_argument(
        "--spill-bytes",
        type=int,
        metavar="N",
        default=environ.get("METRON_MCP_SPILL_BYTES", "2048"),
        help="a larger answer is a resource, and the caller gets a digest; 0: never ($METRON_MCP_SPILL_BYTES, 2048)",
    )
    one.add_argument("--consumers", type=Path, default=Path("consumers"), help="default: ./consumers")
    pipe = one.add_argument_group("stdio")
    pipe.add_argument(
        "--scope",
        action="append",
        metavar="SCOPE",
        help="what the program may do; may be repeated (default: metron:read)",
    )
    http = one.add_argument_group("HTTP")
    http.add_argument("--http", action="store_true", help="Streamable HTTP in place of stdio")
    http.add_argument(
        "--host",
        default=environ.get("METRON_MCP_HTTP_HOST", "127.0.0.1"),
        help="any other than loopback needs the TLS files ($METRON_MCP_HTTP_HOST, 127.0.0.1)",
    )
    http.add_argument(
        "--port",
        type=int,
        default=environ.get("METRON_MCP_HTTP_PORT", str(PORT)),
        help=f"$METRON_MCP_HTTP_PORT, {PORT}",
    )
    http.add_argument(
        "--health-port",
        type=int,
        default=environ.get("METRON_MCP_HEALTH_PORT") or None,
        help="GET /health also here, without TLS ($METRON_MCP_HEALTH_PORT)",
    )
    for flag, name, what in (
        (
            "--tokens-file",
            "METRON_MCP_AUTH_TOKENS_FILE",
            "who may call: JSON, see docs/integrations/mcp-servers.md",
        ),
        ("--tls-cert", "METRON_TLS_CERT_FILE", "certificate of the server"),
        ("--tls-key", "METRON_TLS_KEY_FILE", "its key"),
        (
            "--tls-client-ca",
            "METRON_TLS_CLIENT_CA_FILE",
            "the CA of the clients: each has to show a certificate",
        ),
    ):
        http.add_argument(
            flag, type=Path, default=environ.get(name) or None, metavar="FILE", help=f"{what} (${name})"
        )
    return {"serve": _serve}


def _serve(options: argparse.Namespace, assets: dict[str, Asset], catalog: Catalog, wrong: list[str]) -> int:
    try:
        from ..mcp import access, server
        from ..mcp.tools import Lake
    except ImportError as error:
        raise CatalogError(f"metron serve needs an extra: pip install 'metron[server]' ({error})") from error

    if options.max_partitions_per_call < 0:
        raise CatalogError("--max-partitions-per-call is 0 or more")
    if options.spill_bytes and options.spill_bytes < 1024:
        raise CatalogError("--spill-bytes is 0, or 1024 or more")
    # Read before anything listens, so that a wrong file ends the start.
    http = _http(options, access, server) if options.http else None
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("mcp").setLevel(logging.WARNING)
    # As with metron orchestrate the definitions are read once: whoever changes them restarts the process.
    lake = Lake(
        assets,
        wrong,
        catalog,
        Ledger(catalog.root),
        access.namespaces(assets, options.directories),
        options.consumers,
        options.max_partitions_per_call,
        options.spill_bytes,
        options.artifacts_dir,
    )
    if http:
        asyncio.run(
            server.serve_http(lake, [options.surface] if options.surface else list(server.SURFACES), http)
        )
        return 0
    given = set(options.scope or [access.READ])
    try:
        if (scopes := access.known_scopes(given)) != given:
            raise ValueError(f"there is no scope {', '.join(sorted(given - scopes))}")
    except ValueError as error:
        raise CatalogError(str(error)) from None
    asyncio.run(server.serve_stdio(lake, options.surface or "metron", access.Caller("stdio", scopes)))
    return 0


def _http(options: argparse.Namespace, access: Any, server: Any) -> Any:
    if options.scope:
        raise CatalogError("--scope is for stdio; over HTTP the token file says what a caller may do")
    if not options.tokens_file:
        raise CatalogError("HTTP needs a token file: --tokens-file or METRON_MCP_AUTH_TOKENS_FILE")
    tokens = access.Tokens(options.tokens_file)
    files = [options.tls_cert, options.tls_key, options.tls_client_ca]
    if any(files) and not all(file and file.is_file() for file in files):
        raise CatalogError("TLS needs three files that exist: --tls-cert, --tls-key and --tls-client-ca")
    if not any(files) and not _loopback(options.host):
        raise CatalogError(
            f"{options.host} is not loopback: a token would cross the network in clear text. Give "
            "--tls-cert, --tls-key and --tls-client-ca"
        )
    if all(files):
        try:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(options.tls_cert, options.tls_key)
            context.load_verify_locations(options.tls_client_ca)
        except OSError as error:
            raise CatalogError(f"the TLS files are not usable: {error}") from None
    return server.Http(
        tokens, options.host, options.port, server.Tls(*files) if all(files) else None, options.health_port
    )


def _loopback(host: str) -> bool:
    try:
        return host == "localhost" or ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False
