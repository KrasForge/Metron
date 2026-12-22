"""Only what is affected is built again, and a table in parts still is one readable file."""

from __future__ import annotations

import json

import duckdb
import pytest
from conftest import FILE, KEYS, MONTHS

from metron import refinery
from metron.cli import main
from metron.contract import ContractError
from metron.orchestrator import Ledger, explain, matrix
from metron.partitions import PartitionError, Partitions, within

VERIFIED = dict.fromkeys(KEYS, "VERIFIED")


def test_a_new_gold_query_builds_no_bronze_or_silver_again(lake):
    _, built = lake.tick()
    assert sorted(a for a, _ in built) == ["bronze", "monthly", "silver", "total"] and lake.fetched == 1
    before = {name: lake.catalog.manifest(name) for name in ("bronze", "silver", "total")}
    lake.define("monthly", '[inputs]\nups = "silver"', "SELECT min(day) AS day, sum(v) + 1 AS v FROM ups "
                "GROUP BY date_trunc('month', day)", more=MONTHS + 'same = ["ups"]\n')
    assert lake.states("monthly") == dict.fromkeys(KEYS, "STALE")
    assert [lake.states(name) for name in ("bronze", "silver", "total")] == [VERIFIED, VERIFIED, {"*": "VERIFIED"}]
    [cell] = explain(lake.assets, lake.catalog, Ledger(lake.catalog.root), "monthly")["cells"]
    assert [r["kind"] for r in cell["reasons"]] == ["code"] and cell["partitions"] == KEYS
    _, built = lake.tick()
    assert built == [("monthly", KEYS)] and lake.fetched == 0
    assert before == {name: lake.catalog.manifest(name) for name in ("bronze", "silver", "total")}
    assert lake.states("monthly") == VERIFIED and lake.tick()[1] == []


def test_a_comment_in_the_query_changes_nothing(lake):
    lake.tick()
    path = lake.home / "assets/monthly/transform.sql"
    path.write_text("-- by month\n" + path.read_text().replace("SELECT", "select"))
    assert lake.states("monthly") == VERIFIED and lake.tick()[1] == []


def test_changed_rows_of_one_month_go_down_as_one_month(lake):
    lake.tick()
    lake.rows["2026-02-01"] = 99
    lake.source()
    lake.now += 3600
    _, built = lake.tick()
    assert built == [("bronze", KEYS), ("silver", ["2026-02"]), ("monthly", ["2026-02"]), ("total", ["*"])]
    assert lake.table("monthly") == {"2026-01-01": 46, "2026-02-01": 242, "2026-03-01": 126, "2026-04-01": 166}
    assert lake.table("total") == {"2026-01-01": 46 + 242 + 126 + 166}
    receipt = lake.receipt("silver")
    assert (receipt["rows_in"], receipt["carried"], receipt["rows"], receipt["built"]) == (2, 6, 8, ["2026-02"])


def test_a_stale_table_whose_rows_stay_the_same_stops_the_wave(lake):
    lake.tick()
    lake.define("silver", '[inputs]\nups = "bronze"', "SELECT day, v + v AS v FROM ups", more=MONTHS + 'same = ["ups"]\n')
    assert set(lake.states("total").values()) == set(lake.states("monthly").values()) == {"STALE"}
    happened, built = lake.tick()
    assert built == [("silver", KEYS)] and happened["silver"].startswith("unchanged")
    assert lake.states("silver") == lake.states("monthly") == VERIFIED  # and it is remembered
    assert lake.tick()[1] == []


def test_a_partial_run_equals_a_whole_one(lake, tmp_path):
    assets, catalog = lake.assets, lake.catalog
    refinery.build(assets["bronze"], catalog, partitions=["2026-03"])
    assert lake.table("bronze") == {"2026-03-01": 31, "2026-03-02": 32}
    assert lake.states("bronze") == dict.fromkeys(KEYS, "MISSING") | {"2026-03": "VERIFIED"}
    assert lake.receipt("bronze")["source"]["of_other_partitions"] == 6
    refinery.build(assets["bronze"], catalog, partitions=["2026-01", "2026-02", "2026-04"])
    whole = refinery.build(assets["bronze"], type(catalog)(tmp_path / "other"))
    part = lake.receipt("bronze")
    assert part["data_sha256"] == whole["data_sha256"] and part["watermark"] == whole["watermark"] == "2026-04-02"
    assert part["partitions"] == whole["partitions"]
    assert catalog.path("bronze").read_bytes() == type(catalog)(tmp_path / "other").path("bronze").read_bytes()
    assert main(["--root", str(catalog.root), "--assets", str(tmp_path / "assets"), "audit",
                 part["snapshot_id"]]) == 0  # the audit of a snapshot that carries rows


def test_the_matrix_is_run_length_encoded(lake, capsys):
    refinery.build(lake.assets["bronze"], lake.catalog, partitions=["2026-02", "2026-03"])
    ledger = Ledger(lake.catalog.root)
    rows = {row["asset"]: row for row in matrix(lake.assets, lake.catalog, ledger)["assets"]}
    assert rows["bronze"]["runs"] == [
        {"state": "MISSING", "from": "2026-01", "to": "2026-01", "count": 1},
        {"state": "VERIFIED", "from": "2026-02", "to": "2026-03", "count": 2},
        {"state": "MISSING", "from": "2026-04", "to": "2026-04", "count": 1}]
    assert rows["total"]["runs"] == [{"state": "MISSING", "from": "*", "to": "*", "count": 1}]
    assert not ledger.path.exists()  # looking makes no database
    common = ["--root", str(lake.catalog.root), "--assets", str(lake.home / "assets"), "partitions"]
    assert main(common) == 0 and "2026-02..2026-03 VERIFIED" in capsys.readouterr().out
    assert main([*common, "silver", "2026-01", "--json"]) == 0
    [cell] = json.loads(capsys.readouterr().out)["cells"]
    assert cell["state"] == "MISSING" and {r.get("asset") for r in cell["reasons"]} == {None, "bronze"}
    assert main([*common, "silver", "2031-01"]) == 2


def test_a_refused_partition_waits_until_something_changes(lake):
    lake.rows["2026-02-01"] = "x"
    lake.source()
    happened, _ = lake.tick()
    assert "was not published" in happened["bronze"] and set(lake.states("bronze").values()) == {"QUARANTINED"}
    assert lake.tick()[1] == [] and set(lake.states("silver").values()) == {"MISSING"}
    lake.rows["2026-02-01"] = 21
    lake.source()
    lake.now += 3600
    lake.tick()
    assert lake.states("bronze") == lake.states("silver") == VERIFIED


def test_a_query_that_fails_is_not_run_in_every_round(lake):
    lake.define("total", '[inputs]\nups = "silver"', "SELECT error('no') AS day, 1 AS v FROM ups")
    happened, _ = lake.tick()
    assert "failed" in happened["total"] and lake.states("total") == {"*": "QUARANTINED"}
    assert lake.tick()[1] == []
    lake.now += 3600
    assert ("total", ["*"]) in lake.tick()[1]
    lake.define("total", '[inputs]\nups = "silver"', "SELECT min(day) AS day, 1 AS v FROM ups")
    assert lake.tick()[1] == [("total", ["*"])] and lake.states("total") == {"*": "VERIFIED"}


def test_a_definition_nobody_can_build_does_not_stop_the_others(lake):
    lake.define("lost", '[inputs]\nups = "nowhere"', "FROM ups")
    lake.define("one", '[inputs]\nups = "two"', "FROM ups")
    lake.define("two", '[inputs]\nups = "one"', "FROM ups")
    happened, _ = lake.tick()
    assert "nowhere" in happened["lost"] and "circle" in happened["one"] and "published" in happened["bronze"]
    assert set(matrix(lake.assets, lake.catalog, Ledger(lake.catalog.root))["problems"]) == {"lost", "one", "two"}


def test_a_promise_below_makes_the_source_be_asked_more_often(lake):
    lake.define("total", '[inputs]\nups = "silver"', "SELECT min(day) AS day, sum(v) AS v FROM ups",
                more="[freshness]\nmax_lag_minutes = 20\n")
    lake.tick()
    lake.now += 14 * 60
    assert lake.tick() == ({}, [])
    lake.now += 60  # 15 minutes: three quarters of the lag
    assert lake.tick()[1] == [("bronze", KEYS)]
    lake.define("total", '[inputs]\nups = "silver"', "SELECT min(day) AS day, sum(v) AS v FROM ups")
    lake.now += 59 * 60
    assert lake.tick()[1] == []


def test_the_matrix_says_when_a_promise_is_broken(lake):
    lake.define("total", '[inputs]\nups = "silver"', "SELECT min(day) AS day, sum(v) AS v FROM ups",
                more="[freshness]\nmax_lag_minutes = 20\n")
    lake.now = 1776254400.0  # NOW
    lake.tick()

    def fresh(minutes):
        from datetime import timedelta

        from conftest import NOW
        found = matrix(lake.assets, lake.catalog, Ledger(lake.catalog.root), NOW + timedelta(minutes=minutes))
        return {row["asset"]: row["freshness"]["fresh"] for row in found["assets"] if "freshness" in row}
    assert fresh(19) == {"bronze": True, "silver": True, "total": True}
    assert not any(fresh(21).values())


@pytest.mark.parametrize(("ratio", "outcome"), [(0, "refused"), (1, "published")])
def test_a_row_outside_all_partitions_breaks_a_rule(lake, ratio, outcome):
    lake.rows |= {"2025-12-31": 1, "2026-05-01": 2}
    lake.define("bronze", FILE, more=MONTHS, ratio=ratio)
    receipt = refinery.stage(lake.assets["bronze"], lake.catalog, "trial", partitions=["2026-01"])
    assert receipt["rules"] == {"day:outside_partitions": 2} and receipt["status"] == outcome


def test_a_key_in_two_partitions_is_refused(lake):
    toml = '[partitions]\ncolumn = "v"\nvalues = ["1", "2"]\n'
    lake.rows = {"2026-01-01": 1, "2026-01-02": 2}
    path = lake.home / "assets/bronze/asset.toml"
    lake.define("bronze", FILE, more=toml)
    path.write_text(path.read_text().replace('type = "integer"', 'type = "integer"\nrequired = true'))
    refinery.build(lake.assets["bronze"], lake.catalog)
    lake.rows["2026-01-01"] = 2
    lake.source()
    with pytest.raises(refinery.Refused, match="build both"):
        refinery.build(lake.assets["bronze"], lake.catalog, partitions=["2"])
    refinery.build(lake.assets["bronze"], lake.catalog)
    assert lake.table("bronze") == {"2026-01-01": 2, "2026-01-02": 2}


def test_a_new_column_needs_all_partitions_only_if_old_rows_would_break_it(lake):
    refinery.build(lake.assets["bronze"], lake.catalog)
    path = lake.home / "assets/bronze/asset.toml"
    good = path.read_text()
    path.write_text(good.replace("[checks]", '[[columns]]\nname = "w"\ntype = "integer"\n[checks]'))
    (path.parent / "transform.sql").write_text("SELECT *, 1 AS w FROM raw")
    refinery.build(lake.assets["bronze"], lake.catalog, partitions=["2026-04"])
    assert duckdb.connect().execute(f"SELECT count(w), count(*) FROM '{lake.catalog.path('bronze')}'").fetchall() == [(2, 8)]
    path.write_text(good.replace("[checks]", '[[columns]]\nname = "x"\ntype = "integer"\nrequired = true\n[checks]'))
    with pytest.raises(ContractError, match="all partitions"):
        refinery.build(lake.assets["bronze"], lake.catalog, partitions=["2026-04"])


def test_an_input_read_in_parts_has_the_same_parts(lake):
    lake.define("silver", '[inputs]\nups = "bronze"', "FROM ups", more='[partitions]\ncolumn = "day"\nby = "year"\n'
                'start = "2026"\nsame = ["ups"]\n')
    refinery.build(lake.assets["bronze"], lake.catalog)
    with pytest.raises(ContractError, match="same partitions"):
        refinery.build(lake.assets["silver"], lake.catalog)


@pytest.mark.parametrize("more", [
    '[partitions]\ncolumn = "nope"\nby = "month"\nstart = "2026-01"\n', '[partitions]\ncolumn = "day"\n',
    '[partitions]\ncolumn = "day"\nby = "month"\nstart = "2026"\n', '[partitions]\ncolumn = "v"\nvalues = ["1"]\n',
    MONTHS + 'values = ["a"]\n', MONTHS + 'same = ["ups"]\n', MONTHS + "lookback = 1\n", MONTHS + "size = 1\n",
    '[partitions]\ncolumn = "day"\nvalues = ["2026-01-01"]\n', "[freshness]\nmax_lag_minutes = 0\n",
    "[freshness]\nlag = 3\n", "[freshness]\n"])
def test_wrong_definitions(lake, more):
    lake.define("bronze", FILE, more=more)
    with pytest.raises(ContractError):
        lake.assets  # noqa: B018


@pytest.mark.parametrize(("text", "found"), [
    ("2026-02..2026-03", KEYS[1:3]), ("2026-02..", KEYS[1:]), ("..2026-02", KEYS[:2]), ("..", KEYS), ("2026", KEYS),
    ("2026-03", KEYS[2:3]), ("2026-01, 2026-04", [KEYS[0], KEYS[3]]), ("2026-02-28..2026-03-01", KEYS[1:3])])
def test_ranges(text, found):
    assert within(Partitions("day", by="month", start="2026-01"), KEYS, text) == found


def test_ranges_of_a_list_and_wrong_ones():
    spec = Partitions("land", values=("DE", "FR", "IT"))
    assert within(spec, list(spec.values), "FR..") == ["FR", "IT"] and within(spec, list(spec.values), "IT,DE") == ["DE", "IT"]
    for wrong in ("XX", "XX.."):
        with pytest.raises(PartitionError):
            within(spec, list(spec.values), wrong)
    with pytest.raises(PartitionError):
        within(Partitions("day", by="month", start="2026-01"), KEYS, "last month")


def test_a_run_sees_only_its_partitions_of_an_input_named_in_same(lake):
    lake.define("silver", '[inputs]\nups = "bronze"', "SELECT day, (SELECT count(*) FROM ups) AS v FROM ups",
                more=MONTHS + 'same = ["ups"]\n')
    refinery.build(lake.assets["bronze"], lake.catalog)
    refinery.build(lake.assets["silver"], lake.catalog, partitions=["2026-01"])
    assert lake.table("silver") == {"2026-01-01": 2, "2026-01-02": 2}


def test_new_partitions_are_no_growth_and_no_drift(lake):
    path = lake.home / "assets/bronze/asset.toml"
    path.write_text(path.read_text().replace("max_drift = 1", "max_growth_ratio = 0.1\nmax_drift = 0.1"))
    lake.rows = {f"2026-0{m}-{d:02}": m * 100 for m in (1, 2) for d in range(1, 28)}
    lake.source()
    refinery.build(lake.assets["bronze"], lake.catalog, partitions=["2026-01"])
    refinery.build(lake.assets["bronze"], lake.catalog, partitions=["2026-02"])
    lake.rows = dict.fromkeys(lake.rows, 900)
    lake.source()
    with pytest.raises(refinery.Refused, match="moved by"):  # in partitions both have it still is
        refinery.build(lake.assets["bronze"], lake.catalog, partitions=["2026-01", "2026-02"])


def test_a_snapshot_from_before_partitions_is_looked_at_once(lake):
    lake.tick()
    path = lake.catalog.path("total").with_name("receipt.json")
    old = json.loads(path.read_text())
    for name in ("partitions", "partitioned_by", "built", "carried"):
        del old[name]
    path.write_text(json.dumps(old))
    assert lake.states("total") == {"*": "STALE"}
    assert lake.tick()[1] == [("total", ["*"])] and lake.tick()[1] == []  # unchanged, and that is remembered


def test_other_partitions_of_the_same_rows_are_a_new_snapshot(lake):
    lake.tick()
    lake.define("monthly", '[inputs]\nups = "silver"', "SELECT min(day) AS day, sum(v) AS v FROM ups "
                "GROUP BY date_trunc('month', day)", more='[partitions]\ncolumn = "day"\nby = "year"\nstart = "2026"\n')
    assert lake.states("monthly") == {"2026": "MISSING"}
    assert lake.tick()[1] == [("monthly", ["2026"])] and lake.tick()[1] == []
    assert lake.states("monthly") == {"2026": "VERIFIED"}


def test_what_is_being_built_is_in_flight(lake):
    lake.tick()
    ledger = Ledger(lake.catalog.root)
    ledger.begin("one", {"silver": ["2026-02"]})
    ledger.begin("two", {"bronze": []})  # it finds out by itself
    assert lake.states("silver")["2026-02"] == "IN_FLIGHT" and set(lake.states("bronze").values()) == {"IN_FLIGHT"}
