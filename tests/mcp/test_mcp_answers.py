"""Large answers become a resource that only their caller can read."""

import asyncio
import json
from dataclasses import replace

import pytest
from mcp.shared.memory import create_connected_server_and_client_session as connect
from mcp_lake import make

from metron.cli import main
from metron.mcp import answers, server
from metron.mcp.access import Caller, Denied

READER = Caller("reader", frozenset({"metron:read"}))


def size(found):
    return len(json.dumps(found, indent=2).encode())


@pytest.mark.parametrize("limit", [1024, 2048])
@pytest.mark.parametrize("answer", [
    {"rows": [[n, "x" * 20] for n in range(500)], "columns": ["a", "b"], "snapshot_id": "s"},
    {f"key{n}" * 9: "ä" * 90 for n in range(400)}, {"one": "x" * 100_000}, {str(n): n for n in range(2000)},
])
def test_no_answer_is_larger_than_the_limit(answer, limit):
    store = answers.Answers()
    short = store.fit(READER, answer, limit)
    assert size(short) <= limit and json.loads(store.get(READER, short["spilled"]["uri"])) == answer
    for uri, caller in ((short["spilled"]["uri"], Caller("other", READER.scopes)), ("metron://answers/x", READER)):
        with pytest.raises(Denied):
            store.get(caller, uri)


def test_small_answers_stay_and_old_ones_go(monkeypatch):
    store = answers.Answers()
    assert store.fit(READER, {"a": 1}, 2048) == {"a": 1} and store.fit(READER, {"a": "x" * 9999}, 0)["a"]
    monkeypatch.setattr(answers, "MOST_BYTES", 25_000)
    uris = [store.fit(READER, {"a": "x" * 9999}, 2048)["spilled"]["uri"] for _ in range(4)]
    with pytest.raises(Denied):
        store.get(READER, uris[0])
    assert store.get(READER, uris[3])
    now = answers.time.monotonic()
    monkeypatch.setattr(answers.time, "monotonic", lambda: now + answers.SECONDS + 1)
    with pytest.raises(Denied):
        store.get(READER, uris[3])


def test_over_the_protocol(tmp_path):
    lake = replace(make(tmp_path), spill_bytes=1024)
    assert main(["--assets", str(tmp_path / "assets"), "--root", str(tmp_path / "lake"), "build"]) == 0

    async def talk():
        async with connect(server.protocol(lake, "metron", READER)) as client:
            found = await client.call_tool("query_published_vintage", {"asset": "bronze", "sql": "FROM bronze", "snapshot_id":
                                           lake.catalog.snapshot("bronze")["snapshot_id"]})
            assert all(len(part.text.encode()) <= 1024 for part in found.content) and not found.isError
            whole = await client.read_resource(found.structuredContent["spilled"]["uri"])
            return found.structuredContent, json.loads(whole.contents[0].text)

    short, whole = asyncio.run(talk())
    assert len(whole["rows"]) == 30 and "rows" not in short and "rows" in short["spilled"]["left_out"]
