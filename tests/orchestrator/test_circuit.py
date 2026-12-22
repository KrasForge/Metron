"""A change of shape stops what is below, hurts no reader, and goes on only after a person said so."""

from __future__ import annotations

import pytest
from conftest import FILE, KEYS, MONTHS

from metron.catalog import CatalogError
from metron.cli import main
from metron.orchestrator import Ledger, backfill, circuit, explain, matrix

TRIPPED = dict.fromkeys(KEYS, "CIRCUIT_TRIPPED")


def rename(lake, old="v", new="w"):
    path = lake.home / "assets/bronze/rows.csv"
    path.write_text(path.read_text().replace(f"day,{old}", f"day,{new}"))


def test_a_lost_column_stops_everything_below_until_a_reset(lake):
    lake.tick()
    before = {name: lake.table(name) for name in lake.ids}
    lake.events.clear()
    rename(lake)
    lake.now += 3600
    happened, built = lake.tick()
    assert "circuit tripped" in happened["bronze"] and [a for a, _ in built] == ["bronze"]
    assert lake.states("bronze") == lake.states("silver") == TRIPPED and lake.states("total") == {"*": "CIRCUIT_TRIPPED"}
    [event] = lake.events
    assert (event["contract"], event["asset"]) == ("metron-circuit-tripped-v1", "bronze")
    assert event["changes"] == ["the source has no column v"] and event["stopped"] == ["silver", "monthly", "total"]
    lake.define("total", '[inputs]\nups = "silver"', "SELECT min(day) AS day, 1 AS v FROM ups")  # rewrites rows.csv
    lake.now += 100_000
    assert lake.tick() == ({}, [])  # a good source and a new query change nothing, and it is announced once
    assert {name: lake.table(name) for name in lake.ids} == before
    ledger = Ledger(lake.catalog.root)
    [cell] = explain(lake.assets, lake.catalog, ledger, "monthly")["cells"]
    assert cell["reasons"][0]["asset"] == "bronze" and "the source has no column v" in cell["reasons"][0]["text"]
    with pytest.raises(CatalogError, match="bronze is open"):
        backfill.start(lake.assets, lake.catalog, ledger, "monthly")
    assert circuit.reset(lake.assets, ledger, "bronze", "the publisher took it back")["released"] == \
        ["bronze", "silver", "monthly", "total"]
    assert [a for a, _ in lake.tick()[1]] == ["bronze", "total"]
    assert not any(r["state"] == "CIRCUIT_TRIPPED" for row in matrix(lake.assets, lake.catalog, ledger)["assets"]
                   for r in row["runs"])


def test_a_column_of_another_type_trips_and_a_few_bad_values_do_not(lake):
    lake.rows = {f"2026-01-{d:02}": d for d in range(1, 21)}
    lake.rows["2026-01-05"] = "n/a"
    lake.source()
    assert "circuit" not in lake.tick()[0]["bronze"]
    lake.rows = dict.fromkeys(lake.rows, "n/a")
    lake.source()
    lake.now += 3600
    assert "circuit tripped" in lake.tick()[0]["bronze"]


def test_a_breaking_version_above_stops_a_query_written_for_the_old_one(lake):
    lake.tick()
    before = lake.table("total")
    silver = lake.home / "assets/silver"
    text = (silver / "asset.toml").read_text()
    (silver / "asset.toml").write_text(text.replace("version = 1", "version = 2").replace(
        'name = "v"\ntype = "integer"', 'name = "v"\ntype = "integer"\nunit = "thousand"'))
    (silver / "crosswalks").mkdir()
    (silver / "crosswalks/1-2.toml").write_text('reason = "thousands"\nlossy = ["v"]\n[forward]\nv = "v // 1000"\n'
                                                '[reverse]\nv = "v * 1000"\n')
    happened, built = lake.tick()
    assert [a for a, _ in built] == ["silver"] and "published" in happened["silver"]
    assert "circuit tripped: silver: column v changes its unit" in happened["total"] and "circuit" in happened["monthly"]
    assert lake.table("total") == before
    ledger = Ledger(lake.catalog.root)
    lake.define("total", '[inputs]\nups = "silver"', "SELECT min(day) AS day, sum(v) * 1000 AS v FROM ups")
    assert lake.tick()[1] == []  # also a new query waits for the reset
    circuit.reset(lake.assets, ledger, "total", "the query multiplies now")
    assert lake.tick()[1] == [("total", ["*"])]
    circuit.reset(lake.assets, ledger, "monthly", "it only counts")  # the old query is right: accepted, not tripped again
    assert lake.tick()[1] == [("monthly", KEYS)] and lake.tick() == ({}, [])


def test_a_reset_needs_a_reason_and_an_open_circuit(lake, capsys):
    lake.define("bronze", FILE, "SELECT day, v FROM raw", more=MONTHS)
    common = ["--root", str(lake.catalog.root), "--assets", str(lake.home / "assets"), "circuit"]
    assert main([*common, "reset", "bronze", "--reason", "x"]) == 2
    Ledger(lake.catalog.root).trip("bronze", "run", "why", ["why"])
    assert main([*common, "reset", "bronze"]) == 2 and "--reason" in capsys.readouterr().err
    assert main(common) == 0 and "OPEN" in capsys.readouterr().out
    assert main([*common, "reset", "bronze", "--reason", "looked at it"]) == 0
    assert main(common) == 0 and "looked at it" in capsys.readouterr().out


def test_an_event_that_was_not_sent_is_sent_later(lake):
    Ledger(lake.catalog.root).trip("bronze", "run", "why", ["why"])
    loop, up = lake.orchestrator(), lake.events.append

    def down(event):
        raise ConnectionError("no broker")
    loop.delivery.send = down
    assert "not announced: no broker" in loop.tick()["bronze"]
    loop.delivery.send = up
    loop.tick()
    loop.tick()
    assert [e["tripped_by"] for e in lake.events] == ["run"]


def test_a_backfill_does_not_go_around_the_circuit(lake):
    lake.tick()
    path = lake.home / "assets/silver/asset.toml"
    path.write_text(path.read_text().replace('type = "integer"', 'type = "integer"\nunit = "thousand"'))
    ledger = Ledger(lake.catalog.root)
    before = lake.catalog.manifest("silver")
    key = backfill.start(lake.assets, lake.catalog, ledger, "silver+")["backfill"]
    found = lake.orchestrator().work(key)
    assert found["state"] == "FAILED" and "circuit of monthly tripped" in found["waves"][0]["problem"]
    assert lake.catalog.manifest("silver") == before
