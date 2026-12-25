"""Tests for #68 (METRON-009): unified metron-mcp surface, canonical spec tools, and persistent artifact URIs."""

from __future__ import annotations

import asyncio
import hashlib
import json
from dataclasses import replace

import httpx
import pytest
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client
from mcp.shared.memory import create_connected_server_and_client_session as connect
from mcp_lake import SECRET, define, free_port, make, process, unpack, wait_for, write_rows, write_tokens
from mcp_lake import answers as port_answers

from metron.cli import main
from metron.mcp import answers, server
from metron.mcp.access import Caller, Denied
from metron.orchestrator import circuit

READER = Caller("reader", frozenset({"metron:read"}))
ADMIN = Caller(
    "admin",
    frozenset({"metron:read", "metron:materialize:*", "metron:promote", "metron:circuit:reset", "metron:approve"}),
)
CANONICAL_SPEC_TOOLS = {
    "list_assets",
    "inspect_quarantine_sample",
    "trace_column_lineage",
    "plan_backfill",
    "execute_backfill",
    "reset_circuit_breaker",
}


def test_persisted_artifacts_survive_restart_and_verify_integrity(tmp_path):
    store_dir = tmp_path / "_artifacts"
    payload = {"rows": [[i, "v" * 40] for i in range(120)], "snapshot_id": "snap-1"}
    first = answers.Answers(store_dir)
    short = first.fit(READER, payload, 2048)
    uri = short["spilled"]["uri"]
    digest = short["spilled"]["sha256"]
    assert uri == f"artifact://{digest}"
    assert len(json.dumps(short, indent=2).encode()) <= 2048

    disk_file = first.artifact_path(uri)
    assert disk_file is not None and disk_file.is_file()
    assert hashlib.sha256(disk_file.read_bytes()).hexdigest() == digest

    # Simulate a server restart with a brand-new Answers instance pointing at the same directory.
    restarted = answers.Answers(store_dir)
    assert json.loads(restarted.get(READER, uri)) == payload

    # Different caller cannot read another caller's artifact.
    with pytest.raises(Denied):
        restarted.get(Caller("stranger", READER.scopes), uri)

    # Path traversal is rejected.
    with pytest.raises(Denied):
        restarted.get(READER, "artifact://../../etc/passwd")

    # Tampered artifact fails its SHA-256 check.
    disk_file.write_text('{"tampered": true}', encoding="utf-8")
    with pytest.raises(Denied, match="SHA-256"):
        restarted.get(READER, uri)


def test_unified_surface_exposes_all_canonical_spec_tools_and_survives_restart(tmp_path):
    define(
        tmp_path,
        "shop/bronze",
        '[source]\npath = "rows.csv"\nformat = "csv"\n',
        more='may_contain = ["secrets", "personal_data"]\n[partitions]\ncolumn = "place"\nvalues = ["P00","P01","P02","P03","P04"]\n',
    )
    write_rows(
        tmp_path,
        amounts={"P00": 10, "P01": 20, "P02": 30, "P03": 40, "P04": 50},
        extra=[f"X1,bad,{SECRET}"],
    )
    define(
        tmp_path,
        "shop/silver",
        '[inputs]\nups = "bronze"',
        "SELECT place, amount * 2 AS amount, note FROM ups",
    )
    define(
        tmp_path,
        "bank/total",
        '[inputs]\nups = "bronze"',
        "SELECT 'all' AS place, sum(amount) AS amount, 'x' AS note FROM ups",
    )
    assert main(["--assets", str(tmp_path / "assets"), "--root", str(tmp_path / "lake"), "build", "bronze", "silver", "total"]) == 0
    lake = replace(make_lake_only(tmp_path), spill_bytes=1024)

    async def talk_before_restart():
        async with connect(server.protocol(lake, "unified", ADMIN)) as client:
            listed = {tool.name for tool in (await client.list_tools()).tools}
            assert CANONICAL_SPEC_TOOLS <= listed
            templates = {t.uriTemplate for t in (await client.list_resource_templates()).resourceTemplates}
            assert "artifact://{sha256}" in templates

            assets_res = unpack(await client.call_tool("list_assets", {}))
            assert {row["asset"] for row in assets_res["assets"]} == {"bronze", "silver", "total"}

            quarantine_res = unpack(await client.call_tool("inspect_quarantine_sample", {"asset": "bronze"}))
            assert quarantine_res["quarantined"] == 1 and SECRET not in json.dumps(quarantine_res)

            lineage_up = unpack(await client.call_tool("trace_column_lineage", {"asset": "silver", "column": "amount"}))
            assert lineage_up["columns"]["amount"]["made_of"] == ["bronze.amount"]

            lineage_down = unpack(await client.call_tool("trace_column_lineage", {"asset": "bronze", "column": "amount"}))
            down_map = {entry["asset"]: entry["columns"] for entry in lineage_down["downstream"]}
            assert "amount" in down_map["silver"] and "amount" in down_map["total"]

            plan_res = unpack(await client.call_tool("plan_backfill", {"assets": "bronze", "range": "P00..P01"}))
            exec_res = unpack(await client.call_tool("execute_backfill", {"plan_token": plan_res["plan_token"]}))
            assert exec_res["state"] == "QUEUED"

            circuit.trip(lake.ledger, "bronze", "run-1", ["the source has no column amount"])
            reset_res = unpack(await client.call_tool("reset_circuit_breaker", {"asset": "bronze", "reason": "verified"}))
            assert "bronze" in reset_res["released"]

            # Trigger a >1 KiB spilled response and capture its artifact:// URI.
            spilled_res = unpack(
                await client.call_tool(
                    "query_published_vintage",
                    {
                        "asset": "bronze",
                        "sql": "SELECT place, repeat('z', 200) AS blob FROM bronze",
                        "snapshot_id": lake.catalog.snapshot("bronze")["snapshot_id"],
                    },
                )
            )
            assert spilled_res["spilled"]["uri"].startswith("artifact://")
            return spilled_res["spilled"]["uri"]

    uri = asyncio.run(talk_before_restart())

    # Simulate server restart: brand-new protocol() instance reading the same artifact:// URI.
    async def talk_after_restart():
        async with connect(server.protocol(lake, "unified", ADMIN)) as client:
            whole = await client.read_resource(uri)
            return json.loads(whole.contents[0].text)

    recovered = asyncio.run(talk_after_restart())
    assert len(recovered["rows"]) == 5


def test_unified_http_endpoint_mounted_alongside_legacy_surfaces(tmp_path):
    make(tmp_path)
    assert main(["--assets", str(tmp_path / "assets"), "--root", str(tmp_path / "lake"), "build", "bronze", "silver", "total"]) == 0
    token = "admin-" + "a" * 40
    tokens_file = write_tokens(
        tmp_path / "tokens.json",
        {token: ("admin", ["metron:read", "metron:materialize:*", "metron:promote", "metron:circuit:reset"])},
    )
    port = free_port()
    log = tmp_path / "server.log"
    with process(tmp_path, "serve", "--http", "--port", port, "--tokens-file", tokens_file, log=log):
        wait_for(lambda: port_answers(port), why=log.read_text)

        async def check_unified():
            async with (
                httpx.AsyncClient(headers={"Authorization": f"Bearer {token}"}, timeout=20, trust_env=False) as http,
                streamable_http_client(f"http://127.0.0.1:{port}/mcp", http_client=http) as (read, write, *_),
                ClientSession(read, write) as session,
            ):
                await session.initialize()
                names = {t.name for t in (await session.list_tools()).tools}
                assert CANONICAL_SPEC_TOOLS <= names
                res = unpack(await session.call_tool("trace_column_lineage", {"asset": "silver", "column": "amount"}))
                assert res["columns"]["amount"]["made_of"] == ["bronze.amount"]

        asyncio.run(check_unified())


def make_lake_only(home):
    from mcp_lake import lake_at

    return lake_at(home)
