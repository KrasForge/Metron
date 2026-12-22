"""The exported graph runs on the real LocalProcessExecutor, and only its verification moves the catalog."""

from __future__ import annotations

import asyncio
import json
import shlex
import shutil

import pytest
from conftest import KEYS, NOW
from praxis.executors.isolation import LinuxIsolation
from praxis.kernel.authority import Authority
from praxis.kernel.lifecycle import State
from praxis.kernel.plan import parse_plan
from praxis.kernel.runtime import Kernel
from praxis.storage.sqlite import SQLiteStore
from praxis.workspaces.local import LocalWorkspaces
from praxis_host import PROGRAM, PROGRAMS

from metron.cli import main
from metron.compiler import praxis
from metron.orchestrator import wave

CHOSEN = {"bronze": KEYS, "silver": KEYS, "monthly": KEYS, "total": ["*"]}


def execute(lake, tmp_path, plan, validators=True):
    """What Praxis says about each node; a node starts when its prerequisites are completed."""
    async def go():
        workspaces = LocalWorkspaces(tmp_path / "workspaces")
        kernel = Kernel(SQLiteStore(tmp_path / "praxis.db"), workspaces, {praxis.NAME: praxis.executor(lake.catalog, workspaces, PROGRAMS)},
                        authority=Authority(execution_defaults=frozenset({praxis.NAME})),
                        validators={praxis.CHECK: praxis.Receipts(lake.catalog)} if validators else {})
        specs, results, graph = dict(plan.nodes), {}, plan.graph()
        states = dict.fromkeys(specs, State.PENDING)
        for node in graph.topological():
            if graph.resolve(node, states).state != "runnable":
                continue
            process = kernel.create(specs[node]).process_id
            kernel.start(process)
            await kernel.tasks[process]
            states[node], results[node] = kernel.processes[process].state, kernel.result(process)
        return results
    return asyncio.run(go())


def approved(results):
    return {k: json.loads(r.outcome.stdout)["receipt_sha256"] for k, r in results.items() if r.verification.approved}


def exported(lake, key="w"):
    """The plan as another program reads it: from its JSON."""
    wave.prepare(lake.assets, lake.catalog, key, CHOSEN, NOW)
    return parse_plan(json.dumps(praxis.plan(lake.catalog, key, PROGRAM).to_dict()))


def test_an_approved_graph_moves_the_catalog_and_equals_a_build_here(lake, tmp_path):
    plan = exported(lake)
    edges = {(d.prerequisite, d.dependent) for d in plan.graph().edges}
    assert edges == {("bronze", "silver"), ("silver", "monthly"), ("silver", "total")}
    results = execute(lake, tmp_path, plan)
    assert {k: (r.state.value, r.verification.approved) for k, r in results.items()} == \
        dict.fromkeys(CHOSEN, ("completed", True)), [r.outcome.stderr for r in results.values()]
    assert lake.catalog.assets() == []  # Praxis is done, and nothing is published
    receipts = wave.adopt(lake.catalog, "w", approved(results))
    lake.fetched = 0
    assert lake.tick()[1] == [("bronze", KEYS)]  # the loop only asks the source for the first time
    assert {k: r["snapshot_id"] for k, r in receipts.items()} == \
        {k: lake.catalog.manifest(k)["current"] for k in CHOSEN}


def test_a_refused_table_stops_the_graph_and_moves_nothing(lake, tmp_path):
    lake.define("silver", '[inputs]\nups = "bronze"', "SELECT day, 'x' AS v FROM ups")
    results = execute(lake, tmp_path, exported(lake))
    assert {k: r.verification.approved for k, r in results.items()} == {"bronze": True, "silver": False}
    [found] = results["silver"].verification.results
    assert "v:not_integer" in found.reason and results["silver"].outcome.exit_code == 0
    with pytest.raises(wave.WaveError, match="nobody has verified"):
        wave.adopt(lake.catalog, "w", approved(results))
    assert lake.catalog.assets() == [] and lake.catalog.branches() == {}


def test_a_host_without_the_validator_approves_nothing(lake, tmp_path):
    results = execute(lake, tmp_path, exported(lake), validators=False)
    assert approved(results) == {} and results["bronze"].outcome.exit_code == 0


def test_a_process_can_write_only_where_the_waves_are(lake, tmp_path):
    lake.tick()
    found = praxis.Isolation(LinuxIsolation().runtime_roots, lake.catalog.root)
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (lake.catalog.root / wave.HOME).mkdir()
    script = (f"cat {lake.catalog.path('bronze')} > /dev/null && touch {lake.catalog.root / wave.HOME}/ok; "
              f"touch {lake.catalog.root}/no {lake.catalog.directory('bronze')}/no; ls /sys/class/net 2>/dev/null; true")

    async def go():
        process = await asyncio.create_subprocess_exec(*found.command(["/usr/bin/sh", "-c", script], workspace))
        await process.wait()
    asyncio.run(go())
    assert (lake.catalog.root / wave.HOME / "ok").is_file()
    assert not (lake.catalog.root / "no").exists() and not (lake.catalog.directory("bronze") / "no").exists()


def test_the_commands(lake, tmp_path, capsys):
    common = ["--root", str(lake.catalog.root), "--assets", str(lake.home / "assets")]
    file = tmp_path / "plan.json"
    assert main([*common, "compile", "--target", "praxis", "--assets", "bronze+", "--range", "2026-01..2026-04",
                 "--program", shlex.join(PROGRAM), "--output", str(file)]) == 0
    key = capsys.readouterr().err.split(" ", 1)[1].split(": ")[0]
    results = execute(lake, tmp_path, parse_plan(file.read_text()))
    assert main([*common, "adopt", key, "bronze=0"]) == 2
    assert main([*common, "adopt", key, *(f"{k}={v}" for k, v in approved(results).items())]) == 0
    assert sorted(lake.catalog.assets()) == sorted(CHOSEN)
    assert not list((lake.catalog.root / wave.HOME).iterdir())


def test_bubblewrap_is_here():
    assert shutil.which("bwrap"), "these tests need bubblewrap"
