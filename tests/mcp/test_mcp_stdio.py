"""The official client over stdio: one server, and only the scopes given on the command line."""

from __future__ import annotations

import asyncio

import pytest
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from mcp_lake import audit, command, environment, make, unpack

from metron.cli import main
from metron.mcp.server import SURFACES


@pytest.fixture
def home(tmp_path):
    make(tmp_path)
    assert (
        main(["--assets", str(tmp_path / "assets"), "--root", str(tmp_path / "lake"), "build", "bronze"]) == 0
    )
    return tmp_path


def talk(home, work, *arguments):
    program, *rest = command(home, "serve", *arguments)

    async def session():
        async with (
            stdio_client(
                StdioServerParameters(command=program, args=rest, env=environment(), cwd=home)
            ) as pipes,
            ClientSession(*pipes) as client,
        ):
            await client.initialize()
            return await work(client)

    return asyncio.run(asyncio.wait_for(session(), 40))


def test_by_default_it_reads(home):
    async def work(client):
        names = [tool.name for tool in (await client.list_tools()).tools]
        found = unpack(await client.call_tool("list_assets_and_lineage", {}))
        entry = found["assets"][0]["current"]["snapshot_id"]
        rows = unpack(
            await client.call_tool(
                "query_published_vintage",
                {"asset": "bronze", "sql": "SELECT count(*) FROM bronze", "snapshot_id": entry},
            )
        )["rows"]
        promote = unpack(
            await client.call_tool("promote_staged_snapshot", {"branch": "a", "snapshots": {"a": "b"}})
        )
        other = unpack(await client.call_tool("plan_backfill", {"assets": "bronze"}))
        return names, rows, promote, other

    names, rows, promote, other = talk(home, work)
    assert names == [tool.name for tool in SURFACES["metron"] if tool.name != "promote_staged_snapshot"]
    assert rows == [[30]] and "needs the scope metron:promote" in promote and "there is no tool" in other


def test_the_orchestrator_with_a_grant(home):
    async def work(client):
        names = [tool.name for tool in (await client.list_tools()).tools]
        answers = []
        for parts in ("P00..P01", "P00..P02"):
            plan = unpack(await client.call_tool("plan_backfill", {"assets": "bronze", "range": parts}))
            answers.append(
                unpack(await client.call_tool("execute_backfill", {"plan_token": plan["plan_token"]}))
            )
        return names, *answers

    names, good, above = talk(
        home,
        work,
        "--surface",
        "orchestrator",
        "--scope",
        "metron:read",
        "--scope",
        "metron:materialize:shop",
        "--max-partitions-per-call",
        "2",
    )
    assert "execute_backfill" in names and "reset_circuit_breaker" not in names
    assert good["state"] == "QUEUED" and above["state"] == "HELD" and "more than 2" in above["waits_for"]
    assert [(line["caller"], line["outcome"]) for line in audit(home)] == [
        ("stdio", "started"),
        ("stdio", "done"),
        ("stdio", "started"),
        ("stdio", "done"),
    ]


def test_a_wrong_scope_ends_the_start(home, capsys):
    assert (
        main(["--assets", str(home / "assets"), "--root", str(home / "lake"), "serve", "--scope", "read"])
        == 2
    )
