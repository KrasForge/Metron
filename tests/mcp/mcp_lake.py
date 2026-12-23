"""What the tests of ``metron serve`` share: a lakehouse, the server as a process, the official client."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import signal
import socket
import ssl
import subprocess
import sys
import time
from pathlib import Path

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from metron.catalog import Catalog
from metron.cli import find
from metron.mcp.access import namespaces
from metron.mcp.tools import Lake
from metron.orchestrator import Ledger

SRC = Path(__file__).parents[2] / "src"
PLACES = [f"P{n:02}" for n in range(30)]
PARTS = f'[partitions]\ncolumn = "place"\nvalues = {json.dumps(PLACES)}\n'
TOML = """id = "{id}"
title = "{id} title"
version = {version}
key = ["place"]
{origin}
[[columns]]
name = "place"
type = "text"
[[columns]]
name = "amount"
type = "integer"
unit = "EUR"
[[columns]]
name = "note"
type = "text"
[checks]
max_quarantine_ratio = 0.2
max_drift = 1
{more}
"""
SECRET = "ghp_" + "Ab1" * 12  # the form of a token, not one


def define(home, name, origin, sql=None, more="", version=1):
    path = home / "assets" / name
    path.mkdir(parents=True, exist_ok=True)
    (path / "asset.toml").write_text(TOML.format(id=path.name, origin=origin, more=more, version=version))
    if sql:
        (path / "transform.sql").write_text(sql)


def write_rows(home, amounts=None, extra=()):
    amounts = amounts or {place: n for n, place in enumerate(PLACES)}
    lines = [f"{place},{amount},ok" for place, amount in amounts.items()]
    (home / "assets/shop/bronze/rows.csv").write_text("\n".join(["place,amount,note", *lines, *extra, ""]))


def make(home) -> Lake:
    """shop/bronze reads a file, shop/silver and bank/total read bronze."""
    define(home, "shop/bronze", '[source]\npath = "rows.csv"\nformat = "csv"', more=PARTS)
    write_rows(home)
    define(
        home,
        "shop/silver",
        '[inputs]\nups = "bronze"',
        "SELECT place, amount * 2 AS amount, note FROM ups",
        PARTS + 'same = ["ups"]\n',
    )
    define(
        home,
        "bank/total",
        '[inputs]\nups = "bronze"',
        "SELECT 'all' AS place, sum(amount) AS amount, 'x' AS note FROM ups",
    )
    return lake_at(home)


def lake_at(home, limit=24) -> Lake:
    directories = [home / "assets"]
    assets, wrong = find(directories)
    catalog = Catalog(home / "lake")
    return Lake(
        assets,
        wrong,
        catalog,
        Ledger(catalog.root),
        namespaces(assets, directories),
        home / "consumers",
        limit,
    )


def files(root):
    return {
        str(p.relative_to(root)): p.read_bytes()
        for p in Path(root).rglob("*")
        if p.is_file() and p.name[-4:] not in ("-shm", "-wal")
    }


def environment(**more):
    keep = {k: v for k, v in os.environ.items() if not k.startswith("METRON_")}
    return keep | {"PYTHONPATH": str(SRC), "PYTHONUNBUFFERED": "1"} | more


def command(home, *arguments):
    return [
        sys.executable,
        "-m",
        "metron.cli",
        "--assets",
        str(home / "assets"),
        "--root",
        str(home / "lake"),
        *map(str, arguments),
    ]


def free_port():
    with socket.socket() as one:
        one.bind(("127.0.0.1", 0))
        return one.getsockname()[1]


def answers(port):
    with contextlib.suppress(OSError), socket.create_connection(("127.0.0.1", port), 0.2):
        return True
    return False


def orchestrator(home, log):
    """``metron orchestrate``, except that it looks for work more often."""
    code = (
        "import metron.cli as cli; run = cli.Orchestrator.run; "
        "cli.Orchestrator.run = lambda self, once: run(self, once=once, poll_seconds=0.2); cli.main()"
    )
    return process(home, "orchestrate", "--threads", "1", log=log, start=[sys.executable, "-c", code])


@contextlib.contextmanager
def process(home, *arguments, log, start=(), **env):
    line = command(home, *arguments)
    with open(log, "wb") as out:
        running = subprocess.Popen(
            [*start, *line[3:]] if start else line, stdout=out, stderr=out, env=environment(**env), cwd=home
        )
        try:
            yield running
        finally:
            running.send_signal(signal.SIGTERM)
            try:
                running.wait(20)
            except subprocess.TimeoutExpired:
                running.kill()
                raise


def wait_for(what, seconds=30, why=lambda: "it took too long"):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if found := what():
            return found
        time.sleep(0.05)
    raise AssertionError(why())


def write_tokens(path, callers):
    """``callers``: token -> (client_id, scopes)."""
    path.touch(mode=0o600)
    path.write_text(json.dumps({t: {"client_id": c, "scopes": s} for t, (c, s) in callers.items()}))
    return path


class Client:
    """Calls tools with the official MCP client, over real HTTP."""

    def __init__(self, url, token, context: ssl.SSLContext | None = None):
        self.url, self.token, self.context = url, token, context

    async def _with(self, surface, work):
        async with (
            httpx.AsyncClient(
                headers={"Authorization": f"Bearer {self.token}"},
                timeout=40,
                verify=self.context or True,
                trust_env=False,
            ) as http,
            streamable_http_client(f"{self.url}/{surface}/mcp", http_client=http) as (read, write, *_),
            ClientSession(read, write) as session,
        ):
            await session.initialize()
            return await work(session)

    def tools(self, surface):
        async def work(session):
            return [tool.name for tool in (await session.list_tools()).tools]

        return asyncio.run(self._with(surface, work))

    def call(self, surface, tool, **arguments):
        """The whole answer, or the text of the refusal."""

        async def work(session):
            found = unpack(await session.call_tool(tool, arguments))
            if isinstance(found, dict) and "spilled" in found:
                whole = await session.read_resource(found["spilled"]["uri"])
                return json.loads(whole.contents[0].text)
            return found

        return asyncio.run(self._with(surface, work))


def unpack(result):
    return result.content[0].text if result.isError else result.structuredContent


def audit(home):
    path = home / "lake/mcp-audit.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []
