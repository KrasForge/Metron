"""DuckLake says what main says: after each publication, a crash, an expiry and a move."""

from __future__ import annotations

import json
import multiprocessing
import os
import random
import shutil
import sqlite3
import time
from contextlib import closing
from datetime import UTC, datetime

import duckdb
import pytest
from test_catalog import SCHEMA, put

from metron import ducklake
from metron.catalog import Catalog
from metron.cli import main

SPAWN = multiprocessing.get_context("spawn")
try:
    ducklake.connect().close()
except duckdb.Error as error:
    pytest.skip(f"no DuckLake here: {error}", allow_module_level=True)


@pytest.fixture
def lake(tmp_path, monkeypatch):
    monkeypatch.setenv("METRON_DUCKLAKE", "on")
    return Catalog(tmp_path / "lake")


def ask(root, *queries):
    with closing(ducklake.connect()) as db:
        db.execute(ducklake.attach(root))
        found = [db.execute(query).fetchall() for query in queries]
    return found[0] if len(found) == 1 else found


def files(root):
    return {str(p.relative_to(root)) for p in root.rglob("*.parquet")}


def test_each_publication_is_a_version(lake):
    for number in (3, 0, 5):  # also a table without rows
        put(lake, number)
    put(lake, 7, "other")
    assert ask(lake.root, "SELECT count(*) FROM lake.demo", "SELECT count(*) FROM lake.demo AT (VERSION => 1)",
               "SELECT count(*) FROM lake.demo AT (VERSION => 2)", "SELECT count(*) FROM lake.other") == [
        [(5,)], [(3,)], [(0,)], [(7,)]]
    assert [m for (m,) in ask(lake.root, "SELECT commit_message FROM ducklake_snapshots('lake')")] == [
        None, "demo s000003", "demo s000000", "demo s000005", "other s000007"]
    assert len(files(lake.root)) == 4  # DuckLake wrote no file of its own
    assert not lake.problems() and not ducklake.problems(lake)


def test_a_promotion_is_one_version_and_a_branch_is_none(lake):
    put(lake, 1), put(lake, 1, "other")
    lake.create("trial")
    put(lake, 2, branch="trial"), put(lake, 2, "other", branch="trial")
    both = "SELECT (SELECT count(*) FROM lake.demo), (SELECT count(*) FROM lake.other)"
    assert ask(lake.root, both) == [(1, 1)]
    lake.promote("trial")
    assert ask(lake.root, both) == [(2, 2)]
    assert len(ask(lake.root, "FROM ducklake_snapshots('lake')")) == 4  # the empty one, two tables, the promotion


def test_other_columns(lake):
    put(lake, 2)
    home = lake.directory("demo") / "snapshots/new"
    home.mkdir()
    duckdb.execute(f"COPY (SELECT 1::BIGINT AS k, 'x' AS note) TO '{home / 'data.parquet'}'")
    schema = SCHEMA | {"columns": [*SCHEMA["columns"], {"name": "note", "type": "text", "required": False, "unit": None}]}
    lake.publish("demo", {"snapshot_id": "new", "recorded_at": "2026-01-02T00:00:00", "rows": 1, "data_sha256": "x",
                          "schema": schema})
    assert ask(lake.root, "FROM lake.demo", "FROM lake.demo AT (VERSION => 1) ORDER BY k") == [[(1, "x")], [(0,), (1,)]]


def test_the_lakehouse_can_be_moved_and_read_only(lake, tmp_path):
    put(lake, 2), put(lake, 3)
    moved = tmp_path / "some where else"
    shutil.move(lake.root, moved)
    everything = [moved, *moved.rglob("*")]
    for path in everything:
        path.chmod(0o555 if path.is_dir() else 0o444)
    try:
        assert ask(moved, "SELECT count(*) FROM lake.demo", "SELECT count(*) FROM lake.demo AT (VERSION => 1)") == [
            [(3,)], [(2,)]]
        assert not ducklake.problems(Catalog(moved))
    finally:
        for path in everything:
            path.chmod(0o755)
    put(Catalog(moved), 4)
    assert ask(moved, "SELECT count(*) FROM lake.demo") == [(4,)]


def test_expire_forgets_the_versions_and_deletes_no_other_file(lake):
    put(lake, 1), put(lake, 1, "other"), put(lake, 2), put(lake, 2, "other"), put(lake, 3), put(lake, 3, "other")
    lake.pin("other", "s000001", "kept")  # its only version of DuckLake goes with s000001 and s000002 of demo
    lake.expire(keep=1, days=0, apply=True, now=datetime(2027, 1, 1, tzinfo=UTC))
    left = {"demo/snapshots/s000003/data.parquet", "other/snapshots/s000003/data.parquet",
            "other/snapshots/s000001/data.parquet"}
    assert files(lake.root) == left
    versions = [v for (v,) in ask(lake.root, "SELECT snapshot_id FROM ducklake_snapshots('lake')")]
    for version in versions:  # each version that is left can be read
        for (name,) in ask(lake.root, "SELECT table_name FROM duckdb_tables() WHERE database_name = 'lake'"):
            try:
                ask(lake.root, f"SELECT count(*) FROM lake.{name} AT (VERSION => {version})")
            except duckdb.Error as error:
                assert "does not exist" in str(error)
    with closing(ducklake.connect()) as db:  # somebody who may write cleans up by hand
        db.execute(ducklake.attach(lake.root).replace("READ_ONLY, ", ""))
        db.execute("CALL ducklake_cleanup_old_files('lake', cleanup_all => true)")
    assert files(lake.root) == left
    put(lake, 4)
    assert ask(lake.root, "SELECT count(*) FROM lake.demo") == [(4,)]


def test_a_failure_does_not_stop_a_publication(lake, monkeypatch, capsys):
    put(lake, 1)
    with monkeypatch.context() as broken:
        broken.setattr(ducklake, "connect", lambda: duckdb.execute("SELECT error('no network')"))
        put(lake, 2)
    assert "DuckLake is behind" in capsys.readouterr().err
    assert lake.snapshot("demo")["rows"] == 2 and ducklake.behind(lake) == ["demo"]
    assert not ducklake.problems(lake)  # it says what main said before
    put(lake, 1, "other")  # the next publication makes up for it
    assert not ducklake.behind(lake) and not ducklake.problems(lake)


def test_a_backup_between_the_two_databases(lake, monkeypatch, capsys):
    doctor = ["--root", str(lake.root), "doctor"]
    put(lake, 2), put(lake, 2, "other")
    monkeypatch.delenv("METRON_DUCKLAKE")
    put(lake, 3), put(lake, 1, "new")  # catalog.db has these, ducklake.db does not
    assert main(doctor) == 0
    said = capsys.readouterr().out
    assert "note: demo: ducklake.db does not have" in said and "note: new:" in said and "note: other" not in said
    assert ask(lake.root, "SELECT count(*) FROM lake.demo") == [(2,)]
    monkeypatch.setenv("METRON_DUCKLAKE", "on")
    assert main(doctor) == 0 and "ducklake.db" not in capsys.readouterr().out
    assert ask(lake.root, "SELECT count(*) FROM lake.demo") == [(3,)]


def test_behind_and_wrong_is_a_problem(lake, monkeypatch, capsys):
    doctor = ["--root", str(lake.root), "doctor"]
    put(lake, 2), put(lake, 2, "other")
    monkeypatch.delenv("METRON_DUCKLAKE")
    put(lake, 3)
    old = lake.directory("demo") / "snapshots/s000002/data.parquet"
    kept = old.read_bytes()
    old.unlink()
    assert any(problem.startswith("demo: ducklake.db") for problem in ducklake.problems(lake))
    old.write_bytes(kept)
    assert not ducklake.problems(lake)
    with closing(sqlite3.connect(lake.root / ducklake.FILE)) as db, db:
        db.execute("UPDATE ducklake_tag SET value = 's000099' WHERE value = 's000002' AND object_id = "
                   "(SELECT table_id FROM ducklake_table WHERE table_name = 'other')")
    assert ["which main never had" in problem for problem in ducklake.problems(lake)] == [True]
    assert main(doctor) == 1
    monkeypatch.setenv("METRON_DUCKLAKE", "on")
    monkeypatch.setattr(ducklake, "sync", lambda catalog: duckdb.execute("SELECT error('disk full')"))
    assert main(doctor) == 1 and "cannot be brought up to date" in capsys.readouterr().err


def test_commands(lake, monkeypatch, capsys):
    monkeypatch.delenv("METRON_DUCKLAKE")
    at = ["--root", str(lake.root)]
    assert main([*at, "ducklake"]) == 1
    put(lake, 2)
    assert not (lake.root / ducklake.FILE).exists() and not ducklake.problems(lake)
    assert main([*at, "ducklake"]) == 0
    with closing(duckdb.connect()) as db:
        db.execute(capsys.readouterr().out)  # what it prints works as it is
        assert db.execute("SELECT count(*) FROM lake.demo").fetchall() == [(2,)]
    put(lake, 3)  # DuckLake is off, so it is behind now
    assert ducklake.behind(lake) == ["demo"]
    monkeypatch.setenv("METRON_DUCKLAKE", "on")
    main([*at, "doctor"])  # puts it right, as it does with a manifest
    assert not ducklake.behind(lake) and not ducklake.problems(lake)


def test_a_lost_database_is_made_again(lake):
    put(lake, 2)
    (lake.root / ducklake.FILE).unlink()
    assert ducklake.sync(lake) == ["demo"] and not ducklake.behind(lake) and not ducklake.problems(lake)


def _publish_for_ever(root):
    os.environ["METRON_DUCKLAKE"] = "on"
    lake = Catalog(root)
    number = max([int(p.name[1:]) for p in root.glob("demo/snapshots/s*")], default=0)  # also what a killed one left
    while True:
        number += 1
        put(lake, number, at=f"2026-01-01T00:00:{number / 100:09.6f}")
        if number % 3 == 0:
            lake.expire(keep=2, days=0, apply=True, now=datetime(2027, 1, 1, tzinfo=UTC))


def test_a_publisher_killed_at_any_moment(lake):
    chance = random.Random(5)
    for _ in range(8):
        have = len((lake.manifest("demo") or {"history": []})["history"])
        child = SPAWN.Process(target=_publish_for_ever, args=(lake.root,))
        child.start()
        while len((Catalog(lake.root).manifest("demo") or {"history": []})["history"]) < have + 2:
            assert child.is_alive()
            time.sleep(0.01)
        time.sleep(chance.random() / 4)
        child.kill()
        child.join()
        lake = Catalog(lake.root)
        ducklake.sync(lake)
        assert not lake.problems() and not ducklake.behind(lake) and not ducklake.problems(lake)
        assert json.loads((lake.directory("demo") / "current_manifest.json").read_text())["current"] == lake.snapshot(
            "demo")["snapshot_id"]


def test_a_damaged_database_is_named(lake, capsys):
    put(lake, 1)
    (lake.root / ducklake.FILE).write_bytes(b"not a database" * 100)
    put(lake, 2)
    assert lake.snapshot("demo")["rows"] == 2 and "DuckLake is behind" in capsys.readouterr().err
    assert "not a database" in ducklake.problems(lake)[0]
    assert main(["--root", str(lake.root), "ducklake"]) == 1
