"""Sabotage: bad data must not be published, and must not vanish."""

from __future__ import annotations

import multiprocessing
from datetime import UTC, datetime

import duckdb
import pytest

from metron.catalog import Catalog, CatalogError
from metron.contract import ContractError, breaking_changes, load
from metron.refinery import Refused, build

NOW = datetime(2026, 12, 20, 12, tzinfo=UTC)
ASSET = """
id = "demo"
title = "Demo"
version = {version}
key = ["id"]
[source]
path = "data.csv"
format = "csv"
[[columns]]
name = "id"
type = "integer"
[[columns]]
name = "day"
type = "date"
required = true
[[columns]]
name = "{amount}"
type = "{type}"
unit = "{unit}"
[checks]
event_time = "day"
max_quarantine_ratio = {ratio}
"""
GOOD = "id,day,amount\n1,2026-01-01,5\n2,2026-01-02,6\n3,2026-01-03,\n"


@pytest.fixture
def lab(tmp_path):
    class Lab:
        catalog = Catalog(tmp_path / "lakehouse")

        def asset(self, rows=GOOD, **over):
            home = tmp_path / "asset"
            home.mkdir(exist_ok=True)
            (home / "data.csv").write_text(rows)
            values = {"version": 1, "type": "number", "unit": "EUR", "ratio": 0, "amount": "amount"} | over
            (home / "asset.toml").write_text(ASSET.format(**values))
            return load(home)

        def run(self, rows=GOOD, now=NOW, **over):
            return build(self.asset(rows, **over), self.catalog, now=now)

        def rows(self, as_of=None):
            return duckdb.sql(f"SELECT * FROM read_parquet('{self.catalog.path('demo', as_of)}')").fetchall()

    return Lab()


def test_a_good_table_is_published(lab) -> None:
    receipt = lab.run()
    assert (receipt["status"], receipt["rows"], receipt["quarantined"]) == ("published", 3, 0)
    assert [row[0] for row in lab.rows()] == [1, 2, 3]
    assert lab.rows()[2][2] is None  # an optional value may be missing


@pytest.mark.parametrize(
    ("rows", "rule"),
    [
        (GOOD + "1,2026-01-04,7\n", "key:repeated"),
        (GOOD + "4,,7\n", "day:missing"),
        (GOOD + ",2026-01-04,7\n", "id:missing"),
        (GOOD + "4,2026-01-04,seven\n", "amount:not_number"),
        (GOOD + "4,2027-01-04,7\n", "day:in_the_future"),
    ],
)
def test_a_broken_row_stops_the_run_and_the_last_table_stays(lab, rows, rule) -> None:
    lab.run()
    before = lab.catalog.manifest("demo")
    with pytest.raises(Refused, match=rule):
        lab.run(rows)
    assert lab.catalog.manifest("demo") == before


def test_no_row_disappears(lab) -> None:
    receipt = lab.run(GOOD + "1,2026-01-04,7\n4,2027-01-04,7\n5,2026-01-05,8\n", ratio=0.9)
    assert receipt["rows_in"] == 6 == receipt["rows"] + receipt["quarantined"]
    assert receipt["rules"] == {"day:in_the_future": 1, "key:repeated": 2}
    kept = lab.catalog.root / "_quarantine/demo" / f"{receipt['run_id']}.parquet"
    rows = duckdb.sql(f"SELECT id, violated_rule_id, source_locator FROM read_parquet('{kept}')").fetchall()
    assert rows == [("1", "key:repeated", "line 2"), ("1", "key:repeated", "line 5"),
                    ("4", "day:in_the_future", "line 6")]


def test_the_same_data_makes_no_second_snapshot(lab) -> None:
    first = lab.run()
    again = lab.run(now=datetime(2026, 12, 21, tzinfo=UTC))
    assert (again["status"], again["snapshot_id"]) == ("unchanged", first["snapshot_id"])


def test_a_table_can_be_read_as_it_was(lab) -> None:
    lab.run()
    lab.run(GOOD + "4,2026-01-04,7\n", now=datetime(2026, 12, 21, tzinfo=UTC))
    assert len(lab.rows()) == 4
    assert len(lab.rows("2026-12-20T18:00:00")) == 3
    with pytest.raises(CatalogError, match="no published snapshot at"):
        lab.rows("2026-01-01T00:00:00")


def test_a_table_that_lost_most_of_its_rows_is_refused(lab) -> None:
    lab.run()
    with pytest.raises(Refused, match="shrinks from 3 to 1"):
        lab.run("id,day,amount\n1,2026-01-01,5\n")


@pytest.mark.parametrize(
    ("change", "words"),
    [({"type": "text"}, "from number to text"), ({"unit": "USD"}, "unit from EUR to USD")],
)
def test_a_breaking_change_needs_a_new_version_and_a_crosswalk(lab, tmp_path, change, words) -> None:
    lab.run()
    with pytest.raises(Refused, match=words + ".*raise the version"):
        lab.run(**change)
    with pytest.raises(Refused, match=words + ".*crosswalks/1-2.toml is missing"):
        lab.run(version=2, **change)
    (tmp_path / "asset/crosswalks").mkdir()
    (tmp_path / "asset/crosswalks/1-2.toml").write_text(
        'reason = "a test"\nforward.amount = "amount"\nreverse.amount = "amount"\n')
    assert lab.run(version=2, **change)["status"] == "published"


def test_a_column_the_source_no_longer_has(lab) -> None:
    with pytest.raises(Refused, match="no column amount"):
        lab.run("id,day,total\n1,2026-01-01,5\n")


def test_a_wider_number_breaks_nobody() -> None:
    def schema(kind):
        return {"key": ["id"], "columns": [{"name": "id", "type": kind, "unit": None}]}

    assert breaking_changes(schema("integer"), schema("number")) == []
    assert breaking_changes(schema("number"), schema("integer")) == ["column id changes from number to integer"]


def _hold(root, ready, done) -> None:
    with Catalog(root).writing("demo"):
        ready.set()
        done.wait(10)


def test_two_builds_of_one_table_do_not_mix_and_readers_do_not_wait(lab) -> None:
    lab.run()
    context = multiprocessing.get_context("spawn")
    ready, done = context.Event(), context.Event()
    other = context.Process(target=_hold, args=(lab.catalog.root, ready, done))
    other.start()
    try:
        assert ready.wait(20)
        assert len(lab.rows()) == 3
        with pytest.raises(CatalogError, match="another process"):
            lab.run(GOOD + "4,2026-01-04,7\n")
    finally:
        done.set()
        other.join()


@pytest.mark.parametrize(("old", "new"), [('key = ["id"]', 'key = ["nope"]'), ('"integer"', '"whole"'),
                                          ('id = "demo"', 'id = "../demo"')])
def test_a_wrong_definition_is_refused(lab, tmp_path, old, new) -> None:
    lab.asset()
    path = tmp_path / "asset/asset.toml"
    path.write_text(path.read_text().replace(old, new))
    with pytest.raises(ContractError):
        load(path.parent)


def test_back_to_the_rows_of_before_within_one_second(lab) -> None:
    fewer = GOOD.rsplit("\n", 2)[0] + "\n"
    made = [lab.run(rows)["snapshot_id"] for rows in (GOOD, fewer, GOOD)]
    assert len(set(made)) == 3 and lab.catalog.snapshot("demo")["snapshot_id"] == made[-1]
    assert len(lab.rows()) == 3 and not lab.catalog.problems()
