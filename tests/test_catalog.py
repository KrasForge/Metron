"""The catalog: one state after a crash, isolated branches, reads of the past that never change."""

from __future__ import annotations

import json
import multiprocessing
import os
import random
import signal
import sqlite3
import time
from datetime import UTC, datetime, timedelta

import duckdb
import pytest
from test_refinery import ASSET, GOOD, NOW

from metron import catalog as module
from metron import sources
from metron.catalog import DATABASE, MANIFEST, Catalog, CatalogError
from metron.cli import main
from metron.contract import load
from metron.delivery import Bucket, Delivery
from metron.orchestrator.ledger import DATABASE as LEDGER
from metron.refinery import build

SPAWN = multiprocessing.get_context("spawn")
SCHEMA = {"version": 1, "key": ["k"], "columns": [{"name": "k", "type": "integer", "required": True, "unit": None}]}


def put(catalog, number, asset="demo", at=None, **options):
    """Publish a table of ``number`` rows without the refinery."""
    name = f"s{number:06}"
    home = catalog.directory(asset) / "snapshots" / name
    home.mkdir(parents=True)
    duckdb.execute(f"COPY (SELECT range AS k FROM range({number})) TO '{home / 'data.parquet'}' (FORMAT parquet)")
    at = at or f"2026-01-01T{number // 60 % 24:02}:{number % 60:02}:00"
    catalog.publish(asset, {"snapshot_id": name, "recorded_at": at, "rows": number, "data_sha256": str(number),
                            "schema": SCHEMA}, **options)
    return name


def rows(catalog, asset="demo", as_of=None):
    return duckdb.execute(f"SELECT count(*) FROM '{catalog.path(asset, as_of)}'").fetchall()[0][0]


def exported(catalog, asset="demo"):
    return json.loads((catalog.directory(asset) / MANIFEST).read_text())


def table(tmp_path, data=GOOD, extra=""):
    home = tmp_path / "assets/demo"
    home.mkdir(parents=True, exist_ok=True)
    (home / "data.csv").write_text(data)
    (home / "asset.toml").write_text(ASSET.format(version=1, type="number", unit="EUR", ratio=0, amount="amount") + extra)
    return load(home)


@pytest.fixture
def lake(tmp_path):
    return Catalog(tmp_path / "lake")


# Starting

def test_init_and_doctor_need_no_network_and_can_run_again(tmp_path, monkeypatch, capsys):
    def no_network(*_):
        raise AssertionError("the network was used")

    monkeypatch.setattr("socket.socket.connect", no_network)
    common = ["--root", str(tmp_path / "lake"), "--assets", str(tmp_path / "assets")]
    assert main([*common, "doctor"]) == 1
    assert "run metron init" in capsys.readouterr().err and not (tmp_path / "lake").exists()
    assert main([*common, "init"]) == 0 and (tmp_path / "assets").is_dir()
    before = (tmp_path / "lake" / DATABASE).read_bytes()
    assert main([*common, "init"]) == 0 and (tmp_path / "lake" / DATABASE).read_bytes() == before
    assert main([*common, "doctor"]) == 0
    assert "0 assets, 0 published, 0 problems" in capsys.readouterr().out
    with sqlite3.connect(tmp_path / "lake" / DATABASE) as db:
        assert db.execute("PRAGMA journal_mode").fetchone() == ("wal",)


def test_doctor_finds_a_lost_file_a_changed_manifest_and_a_broken_database(lake, tmp_path, capsys):
    name = put(lake, 1)
    put(lake, 2)
    common = ["--root", str(lake.root), "--assets", str(tmp_path / "none"), "doctor"]
    assert main(common) == 0
    path = lake.directory("demo") / "snapshots" / name / "data.parquet"
    path.unlink()
    manifest = lake.directory("demo") / MANIFEST
    manifest.write_text(manifest.read_text().replace(name, "other"))
    assert main(common) == 1
    problems = capsys.readouterr().err
    assert f"snapshot {name} is missing" in problems and "does not say what" in problems
    (lake.root / DATABASE).write_bytes(b"no database" * 1000)
    assert main(common) != 0


def test_doctor_finds_a_damaged_page_in_any_snapshot_and_a_broken_ledger(lake, tmp_path, capsys):
    common = ["--root", str(lake.root), "--assets", str(tmp_path / "assets"), "doctor"]
    old = build(table(tmp_path), lake)["snapshot_id"]
    build(table(tmp_path, GOOD + "4,2026-01-04,8\n"), lake)
    assert main(common) == 0
    path = lake.directory("demo") / "snapshots" / old / "data.parquet"
    whole = path.read_bytes()
    path.write_bytes(whole[:8] + bytes([whole[8] ^ 1]) + whole[9:])  # DuckDB still counts its rows
    assert duckdb.execute(f"SELECT count(*) FROM '{path}'").fetchall()[0][0] == 3
    assert main(common) == 1 and f"{old} is not the file of its receipt" in capsys.readouterr().err
    path.write_bytes(whole)
    assert main(common) == 0
    (lake.root / LEDGER).write_bytes(b"no database" * 1000)
    assert main(common) != 0 and LEDGER in capsys.readouterr().err


def test_a_lakehouse_from_before_the_database_is_imported(lake, tmp_path):
    first = put(lake, 1)
    put(lake, 2)
    old = lake.manifest("demo")
    text = (lake.directory("demo") / MANIFEST).read_text()
    for path in lake.root.glob(DATABASE + "*"):
        path.unlink()
    again = Catalog(lake.root)
    assert again.manifest("demo") == old and again.assets() == ["demo"]
    assert (lake.directory("demo") / MANIFEST).read_text() == text
    assert again.path("demo", "2026-01-01T00:01:30").parent.name == first
    put(again, 3)
    assert [h["rows"] for h in exported(again)["history"]] == [1, 2, 3]


@pytest.mark.skipif(os.geteuid() == 0, reason="root may write everywhere")
def test_a_read_only_lakehouse_can_be_read(lake):
    put(lake, 1)
    lake.root.chmod(0o555)
    try:
        assert rows(Catalog(lake.root)) == 1
        with pytest.raises(CatalogError):
            Catalog(lake.root / "none").path("demo")
    finally:
        lake.root.chmod(0o755)


def test_reading_an_empty_place_makes_nothing(lake):
    assert lake.assets() == [] and lake.manifest("demo") is None and not lake.root.exists()


# Time

def test_the_past_does_not_change(lake):
    put(lake, 1, at="2026-01-01T10:00:00")
    before = lake.snapshot("demo", "2026-01-01T11:00:00")
    # A run that began before eleven and ended after it, and one whose clock is wrong.
    home = lake.directory("demo") / "snapshots/late"
    home.mkdir()
    duckdb.execute(f"COPY (SELECT 1 AS k) TO '{home / 'data.parquet'}' (FORMAT parquet)")
    late = {"snapshot_id": "late", "recorded_at": "2026-01-01T10:59:00", "rows": 1, "data_sha256": "", "schema": SCHEMA}
    lake.publish("demo", late, at="2026-01-01T11:01:00")
    put(lake, 3, at="2025-01-01T00:00:00")
    assert lake.snapshot("demo", "2026-01-01T11:00:00") == before
    assert lake.snapshot("demo", "2026-01-01T11:01:00")["snapshot_id"] == "s000003"
    with pytest.raises(CatalogError, match="no published snapshot at"):
        lake.path("demo", "2025-06-01")


def test_a_run_counts_from_its_end(lake, tmp_path, monkeypatch):
    during, fetch = [], sources.fetch

    def slow(*arguments):
        during.append(datetime.now(UTC).isoformat())
        time.sleep(1.1)
        return fetch(*arguments)

    monkeypatch.setattr(sources, "fetch", slow)
    build(table(tmp_path), lake)
    with pytest.raises(CatalogError, match="no published snapshot at"):
        lake.path("demo", during[0])


def test_a_time_may_name_its_zone(lake):
    put(lake, 1, at="2026-01-01T10:00:00")
    assert lake.path("demo", "2026-01-01T10:00:00Z") == lake.path("demo", "2026-01-01T12:00:00+02:00")
    with pytest.raises(CatalogError, match="no published"):
        lake.path("demo", "2026-01-01T11:00:00+02:00")
    with pytest.raises(CatalogError, match="not an ISO time"):
        lake.path("demo", "yesterday")


# Branches

def test_a_branch_is_invisible_until_it_is_promoted_as_a_whole(lake):
    put(lake, 1)
    put(lake, 1, asset="other")
    before = exported(lake)
    lake.create("trial")
    trial = lake.on("trial")
    assert rows(trial) == 1
    put(lake, 2, branch="trial")
    put(trial, 3, asset="new")
    assert (rows(trial), rows(lake), rows(trial, "other")) == (2, 1, 1)
    assert lake.manifest("demo") == before == exported(lake)
    assert lake.assets() == ["demo", "other"] and trial.assets() == ["demo", "new", "other"]
    assert not (lake.directory("new") / MANIFEST).exists()
    assert lake.promote("trial", at="2026-01-02T00:00:00") == {"demo": "s000002", "new": "s000003"}
    assert (rows(lake), rows(lake, "new"), rows(lake, as_of="2026-01-01T23:59:59")) == (2, 3, 1)
    assert exported(lake) == lake.manifest("demo") and lake.branches() == {}
    with pytest.raises(CatalogError, match="no branch trial"):
        trial.manifest("demo")


def test_a_branch_is_not_promoted_over_a_newer_main(lake, tmp_path):
    build(table(tmp_path), lake, now=NOW)
    lake.create("trial")
    trial = lake.on("trial")
    build(table(tmp_path, GOOD + "4,2026-01-04,7\n"), trial, now=NOW + timedelta(hours=1))
    build(table(tmp_path, GOOD + "5,2026-01-05,8\n"), lake, now=NOW + timedelta(hours=2))
    before = lake.manifest("demo")
    with pytest.raises(CatalogError, match="main has moved since trial was built: demo"):
        lake.promote("trial")
    assert lake.manifest("demo") == before and "trial" in lake.branches()
    # The same rows as before on the branch: still a new build, compared with the main of today.
    again = build(table(tmp_path, GOOD + "4,2026-01-04,7\n"), trial, now=NOW + timedelta(hours=3))
    assert again["status"] == "published"
    assert lake.promote("trial")["demo"] == again["snapshot_id"] == lake.manifest("demo")["current"]


def test_a_branch_build_that_finds_what_main_has_leaves_nothing_to_promote(lake, tmp_path):
    build(table(tmp_path), lake, now=NOW)
    lake.create("trial")
    trial = lake.on("trial")
    build(table(tmp_path, GOOD + "4,2026-01-04,7\n"), trial, now=NOW + timedelta(hours=1))
    with pytest.raises(Exception, match="not published"):
        build(table(tmp_path, "id,day,amount\n1,,2\n"), trial, now=NOW + timedelta(hours=2))
    assert rows(trial) == 4  # a refused run changes nothing
    assert build(table(tmp_path), trial, now=NOW + timedelta(hours=3))["status"] == "unchanged"
    assert lake.branches() == {"trial": {}}
    with pytest.raises(CatalogError, match="nothing"):
        lake.promote("trial")


def test_the_branch_commands(tmp_path, capsys):
    table(tmp_path)
    common = ["--root", str(tmp_path / "lake"), "--assets", str(tmp_path / "assets")]
    assert main([*common, "build", "--branch", "trial"]) == 2
    assert main([*common, "branch", "create", "trial"]) == 0
    assert main([*common, "branch", "create", "trial"]) == main([*common, "branch", "create", "main"]) == 2
    assert main([*common, "build", "--branch", "trial"]) == 0
    assert main([*common, "path", "demo"]) == 2
    assert main([*common, "branch", "list"]) == 0 and "demo" in capsys.readouterr().out
    assert main([*common, "branch", "promote", "trial"]) == 0
    assert main([*common, "path", "demo"]) == 0
    assert main([*common, "branch", "create", "trial"]) == main([*common, "branch", "drop", "trial"]) == 0
    assert main([*common, "branch", "drop", "trial"]) == main([*common, "branch", "drop", "main"]) == 2


# Crashes

def _die(root, moment):
    """Publish, and be killed at a moment."""
    lake = Catalog(root)
    put(lake, 1)

    def kill(*_, **__):
        os.kill(os.getpid(), signal.SIGKILL)

    if moment == "before the commit":
        Catalog._insert = staticmethod(kill)
    elif moment == "before the manifest":
        module.write_json = kill
    else:
        real = module.write_json
        module.write_json = lambda *a: (real(*a), kill())
    put(lake, 2)


@pytest.mark.parametrize(("moment", "current"), [("before the commit", 1), ("before the manifest", 2),
                                                 ("after the manifest", 2)])
def test_a_killed_publisher_leaves_one_state(lake, moment, current):
    child = SPAWN.Process(target=_die, args=(lake.root, moment))
    child.start()
    child.join(30)
    assert child.exitcode == -signal.SIGKILL
    if moment == "before the manifest":
        assert exported(lake)["history"][-1]["rows"] == 1  # the old state, whole
    assert rows(lake) == current
    assert exported(lake) == lake.manifest("demo") and not lake.problems()
    put(lake, 3)
    assert exported(lake)["history"][-1]["rows"] == 3


def _publish_for_ever(root):
    lake = Catalog(root)
    number = len((lake.manifest("demo") or {"history": []})["history"]) * 1000
    while True:
        number += 1
        put(lake, number)


def test_a_publisher_killed_at_any_moment(lake):
    chance = random.Random(5)
    for _ in range(6):
        have = len((lake.manifest("demo") or {"history": []})["history"])
        child = SPAWN.Process(target=_publish_for_ever, args=(lake.root,))
        child.start()
        while len((Catalog(lake.root).manifest("demo") or {"history": []})["history"]) < have + 2:
            time.sleep(0.01)
        time.sleep(chance.random() / 20)
        child.kill()
        child.join()
        lake = Catalog(lake.root)
        assert lake.manifest("demo") == exported(lake)
        assert not lake.problems()


# Readers and a writer

def _write(root, assets, seconds, done, queue):
    """Real runs of the refinery, each with more rows, until the time is over."""
    lake, runs, size, end = Catalog(root), [], 60_000, time.time() + seconds
    try:
        while time.time() < end:
            size += 1000
            start = time.time()
            receipt = build(big(assets, size), lake, memory="200MB", threads=1)
            runs.append((start, time.time(), receipt["rows"]))
        queue.put(("writer", runs))
    except Exception as error:  # noqa: BLE001 - the test reports it
        queue.put(("writer failed", repr(error)))
    finally:
        done.set()


def _read(root, when, expected, done, queue):
    reads = []
    try:
        with duckdb.connect() as db:
            db.execute("SET threads = 1; SET memory_limit = '100MB'")
            lake = Catalog(root)
            while not done.is_set():
                start = time.time()
                if len(reads) % 2:
                    lake = Catalog(root)  # every other time as a new program would
                found = db.execute(f"SELECT count(*), sum(k) FROM '{lake.path('big', when)}'").fetchall()[0]
                assert found == expected, f"{found} at {when}, not {expected}"
                newest = lake.snapshot("big")
                data = root / "big/snapshots" / newest["snapshot_id"] / "data.parquet"
                assert db.execute(f"SELECT count(*), sum(k) FROM '{data}'").fetchall()[0] == whole(newest["rows"])
                file = json.loads((root / "big" / MANIFEST).read_text())
                assert db.execute(f"SELECT count(*) FROM '{root / 'big' / file['data']}'").fetchall()[0][0] == \
                    file["history"][-1]["rows"]
                reads.append((start, time.time()))
        queue.put(("reader", reads))
    except Exception as error:  # noqa: BLE001 - the test reports it
        queue.put(("reader failed", repr(error)))


def whole(size):
    return size, size * (size - 1) // 2


def big(home, size):
    home.mkdir(exist_ok=True)
    with open(home / "rows.csv", "w") as stream:
        stream.write("k\n" + "\n".join(map(str, range(size))))
    (home / "asset.toml").write_text('id = "big"\ntitle = "Big"\nversion = 1\nkey = ["k"]\n[source]\npath = "rows.csv"\n'
                                     'format = "csv"\n[[columns]]\nname = "k"\ntype = "integer"\n')
    return load(home)


def test_readers_of_the_past_never_meet_the_writer(lake, tmp_path):
    """METRON-002: main as of T1 reads the same, without an error, while T2 and more are staged and committed."""
    build(big(tmp_path / "big", 50_000), lake, memory="200MB", threads=1)
    when = lake.snapshot("big")["recorded_at"]
    while module.utc() <= when:
        time.sleep(0.05)
    done, queue = SPAWN.Event(), SPAWN.Queue()
    readers = [SPAWN.Process(target=_read, args=(lake.root, when, whole(50_000), done, queue)) for _ in range(3)]
    writer = SPAWN.Process(target=_write, args=(lake.root, tmp_path / "big", 6, done, queue))
    for process in (*readers, writer):
        process.start()
    try:
        results = [queue.get(timeout=60) for _ in range(4)]
    finally:
        done.set()
        for process in (*readers, writer):
            process.join(10)
            process.kill()
    assert sorted(kind for kind, _ in results) == ["reader"] * 3 + ["writer"], results
    runs = next(value for kind, value in results if kind == "writer")
    reads = [read for kind, value in results if kind == "reader" for read in value]
    assert len(runs) >= 3
    # Not one after the other: there were reads inside the runs, and reads while a run committed.
    inside = [sum(start < a and b < end for a, b in reads) for start, end, _ in runs]
    assert sum(1 for n in inside if n) >= len(runs) / 2 and sum(inside) >= 10, inside
    assert [h["rows"] for h in lake.manifest("big")["history"]] == [50_000, *(size for _, _, size in runs)]
    assert rows(lake, "big", when) == 50_000


def _publish_own(root, asset, queue):
    lake = Catalog(root)
    try:
        for number in range(1, 16):
            put(lake, number, asset=asset)
        queue.put(None)
    except Exception as error:  # noqa: BLE001 - the test reports it
        queue.put(repr(error))


def test_writers_of_different_assets_share_the_database_even_when_it_is_new(lake):
    queue = SPAWN.Queue()
    writers = [SPAWN.Process(target=_publish_own, args=(lake.root, f"asset{n}", queue)) for n in range(4)]
    for writer in writers:
        writer.start()
    assert [queue.get(timeout=60) for _ in writers] == [None] * 4
    for writer in writers:
        writer.join()
    assert all(len(exported(lake, f"asset{n}")["history"]) == 15 for n in range(4)) and not lake.problems()


# Expiry

def test_expire_deletes_by_its_rule_and_says_so_later(lake, capsys):
    names = [put(lake, n, at=f"2026-0{n}-01T00:00:00") for n in range(1, 7)]
    lake.pin("demo", names[0], "cited in a paper")
    lake.create("trial")
    lost = put(lake, 9, branch="trial")
    now = datetime(2026, 6, 2, tzinfo=UTC)
    # 1 is pinned, 5 and 6 are the newest two, 4 was replaced a month ago; 2 and 3 can go.
    rule = {"keep": 2, "days": 45, "now": now}
    before = exported(lake)
    found, busy = lake.expire(**rule)
    assert [path.name for path, _ in found] == names[1:3] and not busy
    assert exported(lake) == before and all(path.exists() for path, _ in found)
    assert [path.name for path, _ in lake.expire(**rule, apply=True)[0]] == names[1:3]
    assert not any(path.exists() for path, _ in found) and not lake.problems()
    assert rows(lake, as_of="2026-01-15") == 1 and rows(lake) == 6
    with pytest.raises(CatalogError, match="deleted by metron expire"):
        lake.path("demo", "2026-02-15")  # not silently another snapshot
    assert exported(lake) == lake.manifest("demo") and len(exported(lake)["history"]) == 6
    assert lake.expire(**rule, apply=True) == ([], [])
    # What a dropped branch leaves goes a day later.
    lake.drop("trial")
    assert lake.expire(keep=9, now=datetime.now(UTC), apply=True)[0] == []
    [(path, why)] = lake.expire(keep=9, now=datetime.now(UTC) + timedelta(days=2), apply=True)[0]
    assert (path.name, why, path.exists()) == (lost, "nothing refers to it", False)
    lake.unpin("demo", names[0])
    assert main(["--root", str(lake.root), "expire", "--keep", "2", "--days", "0"]) == 0
    assert "2 would be deleted" in capsys.readouterr().out


def test_expire_passes_over_a_table_that_is_being_built(lake):
    put(lake, 1)
    put(lake, 2)
    with Catalog(lake.root).writing("demo"):
        found, busy = lake.expire(keep=1, days=0, apply=True)
    assert not found and "demo is being built" in busy[0]


def test_expired_snapshots_do_not_stop_the_delivery(lake):
    class S3:
        def upload_file(self, path, *_, **__):
            assert os.path.exists(path)

    put(lake, 1)
    put(lake, 2)
    lake.expire(keep=1, days=0, apply=True)
    assert Delivery(lake, Bucket("b", None, "", S3())).deliver("demo") == 1


def test_a_snapshot_without_a_file_is_not_published(lake):
    with pytest.raises(CatalogError, match=r"no data\.parquet"):
        lake.publish("demo", {"snapshot_id": "x", "recorded_at": "2026-01-01T00:00:00", "rows": 1, "data_sha256": "",
                              "schema": SCHEMA})


def test_expire_spares_what_a_current_table_was_made_from(tmp_path):
    from test_inputs import FILE, READS, define

    lake = Catalog(tmp_path / "lake")
    january = datetime(2026, 1, 1, tzinfo=UTC)
    first = build(define(tmp_path, "bronze", FILE, rows="1,1\n"), lake, now=january)["snapshot_id"]
    gold = define(tmp_path, "gold", READS, "FROM ups")
    build(gold, lake, now=january)
    for day in range(2, 6):
        last = build(define(tmp_path, "bronze", FILE, rows=f"1,{day}\n"), lake, now=january.replace(day=day))
    june = datetime(2026, 6, 1, tzinfo=UTC)
    gone, _ = lake.expire(keep=1, days=30, apply=True, now=june)
    assert len(gone) == 3 and lake.path("bronze", "2026-01-01").parent.name == first
    build(gold, lake, now=june)  # reads the newest now, so nothing needs the first
    gone, _ = lake.expire(keep=1, days=30, apply=True, now=june)
    assert [p.name for p, _ in gone] == [first] and last["snapshot_id"] not in str(gone)


def test_expire_deletes_old_rejected_rows_but_not_those_a_snapshot_names(tmp_path):
    from test_inputs import FILE, define

    lake, runs = Catalog(tmp_path / "lake"), []
    for day, rows in enumerate(["1,1\n2,x\n", "1,1\n2,y\n", "1,1\n2,z\n", "1,2\n2,x\n", "1,2\n2,y\n"], 1):
        asset = define(tmp_path, "bronze", FILE + "\n[checks]\nmax_quarantine_ratio = 1", rows=rows)
        runs.append(build(asset, lake, now=datetime(2026, 1, day, tzinfo=UTC))["run_id"])
    names = lambda: {p.stem for p in (lake.root / "_quarantine/bronze").iterdir()}
    lake.expire(keep=1, days=365, apply=True, now=datetime(2026, 6, 1, tzinfo=UTC))
    assert names() == set(runs)
    lake.expire(keep=5, days=30, apply=True, now=datetime(2026, 6, 1, tzinfo=UTC))
    assert names() == {runs[0], runs[3], runs[4]}  # two snapshots, and the last run
    lake.expire(keep=1, days=30, apply=True, now=datetime(2026, 6, 1, tzinfo=UTC))
    assert names() == {runs[3], runs[4]}
