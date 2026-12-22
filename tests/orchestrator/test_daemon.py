"""kill -9 in the middle of a backfill that runs on a real Praxis host: it goes on, and nothing is sent twice."""

from __future__ import annotations

import os
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path

import praxis_host
import pytest

from metron.catalog import Catalog
from metron.orchestrator import Ledger, backfill, wave
from metron.orchestrator.remote import Praxis

HERE = Path(__file__).parent
SLOW = "SELECT day, v + 0 * (SELECT count(*) FROM range(40000000) t(i) WHERE i % 7 = 3) AS v FROM ups"
MONTHS = '[partitions]\ncolumn = "day"\nby = "month"\nstart = "2026-01"\nsame = ["ups"]\n'


def until(true, seconds=60):
    end = time.monotonic() + seconds
    while not (found := true()):
        assert time.monotonic() < end, "it took too long"
        time.sleep(0.01)
    return found


class Host:
    def __init__(self, home, lake):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            self.port = probe.getsockname()[1]
        self.home, self.lake, self.url = home, lake, f"http://127.0.0.1:{self.port}"
        home.mkdir()
        self.start()

    def start(self):
        path = os.pathsep.join([str(praxis_host.SOURCE), str(HERE)])
        self.process = subprocess.Popen([sys.executable, HERE / "praxis_host.py", self.home, self.lake, str(self.port)],
                                        env=os.environ | {"PYTHONPATH": path})

        def answers():
            with socket.socket() as probe:
                return probe.connect_ex(("127.0.0.1", self.port)) == 0
        until(answers)

    def posts(self):
        path = self.home / "posts"
        return path.read_text().split() if path.exists() else []

    def created(self):
        """The processes the host really made, from its own database."""
        with sqlite3.connect(self.home / "runtime.db") as db:
            [table] = [t for (t,) in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'") if t == "processes"]
            return db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


@pytest.fixture
def host(lake):
    lake.catalog.root.mkdir(exist_ok=True)
    found = Host(lake.home / "host", lake.catalog.root)
    yield found
    found.process.kill()
    found.process.wait()


def daemon(lake, host):
    import shlex

    return subprocess.Popen(
        [sys.executable, "-m", "metron.cli", "--root", str(lake.catalog.root), "--assets", str(lake.home / "assets"),
         "orchestrate", "--daemon"],
        env=os.environ | {"PYTHONPATH": str(praxis_host.SOURCE), "METRON_PRAXIS_URL": host.url,
                          "METRON_PRAXIS_TOKEN": praxis_host.TOKEN, "METRON_PRAXIS_PROGRAM": shlex.join(praxis_host.PROGRAM)},
        stdout=subprocess.DEVNULL)


def test_kill_9_in_the_middle_of_a_backfill(lake, host):
    for name in ("monthly", "total"):
        lake.remove(name)
    lake.define("silver", '[inputs]\nups = "bronze"', SLOW, more=MONTHS)
    ledger = Ledger(lake.catalog.root)
    key = backfill.start(lake.assets, lake.catalog, ledger, "bronze,silver", "2026-01..2026-04", 2)["backfill"]
    # The loop itself has nothing to do: the sources were asked just now and what is stale waits for its schedule.
    for asset in lake.assets.values():
        from metron import cells
        ledger.attempted(asset.id, time.time(), cells.code(asset), None)
    toml = lake.home / "assets/silver/asset.toml"
    toml.write_text(toml.read_text() + "[schedule]\nevery_minutes = 600\n")

    def rows():
        with ledger.database() as db:
            return [dict(r) for r in db.execute("SELECT * FROM submissions ORDER BY rowid")]

    kills = 0
    for name in ("1:1:silver", "2:1:silver"):  # each time while this process runs on the host
        running = daemon(lake, host)
        until(lambda name=name: [r for r in rows() if r["idempotency_key"].endswith(name) and r["cursor"]])
        running.send_signal(signal.SIGKILL)
        running.wait()
        kills += 1
        assert any(w["state"] == "RUNNING" for w in backfill.status(ledger, key)["waves"])
    running = daemon(lake, host)
    try:
        until(lambda: backfill.status(ledger, key)["state"] == "DONE")
    finally:
        running.send_signal(signal.SIGTERM)
        assert running.wait(30) == 0
    assert kills == 2
    names = [f"metron:{key}:{n}:1:{asset}" for n in (1, 2) for asset in ("bronze", "silver")]
    assert Counter(host.posts()) == Counter(names)  # each one sent once
    assert host.created() == len(names)
    assert {w["attempts"] for w in backfill.status(ledger, key)["waves"]} == {1}
    assert lake.table("silver") == lake.table("bronze") == lake.rows
    assert [e["rows"] for e in lake.catalog.manifest("silver")["history"]] == [4, 8]
    assert not list((lake.catalog.root / wave.HOME).iterdir()) and Catalog(lake.catalog.root).branches() == {}


def remote(lake, host, **options):
    return Praxis(lake.catalog, Ledger(lake.catalog.root), host.url, praxis_host.TOKEN, program=praxis_host.PROGRAM, **options)


def test_a_crash_between_sending_and_noting_it_makes_no_second_process(lake, host, monkeypatch):
    loop = lake.orchestrator(praxis=remote(lake, host))
    follow = Ledger.follow

    def dies(*_):
        raise KeyboardInterrupt  # nothing after this line happens, as after kill -9
    monkeypatch.setattr(Ledger, "follow", dies)
    with pytest.raises(KeyboardInterrupt):
        loop.tick()
    monkeypatch.setattr(Ledger, "follow", follow)
    loop.ledger.recover()
    happened = lake.orchestrator(praxis=remote(lake, host)).tick()
    assert all("published" in what for what in happened.values()), happened
    posts = Counter(host.posts())
    assert sorted(posts.values()) == [1, 1, 1, 2] and host.created() == 4  # sent twice, answered with the first


def test_a_table_that_praxis_does_not_approve(lake, host):
    lake.define("silver", '[inputs]\nups = "bronze"', "SELECT day, 'x' AS v FROM ups")
    loop = lake.orchestrator(praxis=remote(lake, host))
    happened = loop.tick()
    assert "published" in happened["bronze"] and "v:not_integer" in happened["silver"]
    assert lake.states("silver") == {"*": "QUARANTINED"} and lake.catalog.manifest("silver") is None
    assert (lake.catalog.root / "silver/last_refusal.json").is_file()
    assert lake.catalog.manifest("bronze") and loop.tick() == {}


def test_a_host_that_restarts_or_is_gone(lake, host):
    host.process.kill()
    host.process.wait()
    loop = lake.orchestrator(praxis=remote(lake, host, silence_seconds=0.5))
    assert "has not answered" in loop.tick()["bronze"] and lake.catalog.assets() == []
    host.start()
    lake.now += 3600
    assert "published" in loop.tick()["bronze"]


def test_a_wrong_token(lake, host):
    loop = lake.orchestrator(praxis=Praxis(lake.catalog, Ledger(lake.catalog.root), host.url, "wrong"))
    assert "401" in loop.tick()["bronze"] and lake.catalog.assets() == []
