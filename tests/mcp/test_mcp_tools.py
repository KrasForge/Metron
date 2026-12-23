"""Each tool, called as the server calls it: ``server.call`` checks them and keeps the audit log."""

from __future__ import annotations

import json
import tempfile
import time

import duckdb
import pytest
from mcp_lake import PLACES, SECRET, audit, define, files, lake_at, make, write_rows

from metron import refinery
from metron.cli import main
from metron.mcp import orchestration, server
from metron.mcp.access import Caller, known_scopes
from metron.orchestrator import Ledger, backfill, circuit

ALL = Caller(
    "agent", frozenset({"metron:read", "metron:materialize:*", "metron:promote", "metron:circuit:reset"})
)
READER = Caller("reader", frozenset({"metron:read"}))
TOOLS = {tool.name: tool for tools in server.SURFACES.values() for tool in tools}


@pytest.fixture
def home(tmp_path):
    make(tmp_path)
    assert run(tmp_path, "build", "bronze", "silver", "total") == 0
    return tmp_path


def run(home, *arguments):
    return main(["--assets", str(home / "assets"), "--root", str(home / "lake"), *arguments])


def use(home, tool, caller=ALL, limit=24, **arguments):
    return server.call(lake_at(home, limit), caller, TOOLS[tool], tool, arguments)


def refused(home, tool, caller=ALL, limit=24, **arguments):
    with pytest.raises(server.ToolError) as error:
        use(home, tool, caller, limit, **arguments)
    return str(error.value)


def test_there_are_seven_tools_each_and_only_five_change_something():
    assert [len(tools) for tools in server.SURFACES.values()] == [7, 7]
    assert [t for t in TOOLS if TOOLS[t].changes] == [
        "promote_staged_snapshot",
        "execute_backfill",
        "decide_backfill",
        "resume_failed_wave",
        "reset_circuit_breaker",
    ]
    assert [t for t in TOOLS if not TOOLS[t].usable_by(READER)] == [t for t in TOOLS if TOOLS[t].changes]


def test_reading_changes_no_file(home):
    before = files(home)
    current = use(home, "list_assets_and_lineage")["assets"][0]["current"]["snapshot_id"]
    for tool, arguments in {
        "list_assets_and_lineage": {"asset": "silver"},
        "get_contract_and_schema": {"asset": "bronze"},
        "validate_schema_evolution": {
            "asset": "bronze",
            "schema": use(home, "get_contract_and_schema", asset="bronze")["schema"],
        },
        "preview_transform_branch": {
            "asset": "silver",
            "transform": "SELECT place, 1 AS amount, note FROM ups",
        },
        "query_published_vintage": {"asset": "bronze", "sql": "FROM bronze", "snapshot_id": current},
        "inspect_partition_matrix": {},
        "explain_staleness": {"asset": "silver"},
        "plan_backfill": {"assets": "bronze+"},
    }.items():
        assert use(home, tool, READER, **arguments)
    refused(home, "inspect_quarantine", READER, asset="bronze")
    assert files(home) == before


def test_assets_with_their_lineage(home):
    found = use(home, "list_assets_and_lineage")
    rows = {row["asset"]: row for row in found["assets"]}
    assert {k: (r["namespace"], r["reads"], r["read_by"]) for k, r in rows.items()} == {
        "bronze": ("shop", [], ["total", "silver"])
        if list(rows)[1] == "total"
        else ("shop", [], ["silver", "total"]),
        "silver": ("shop", ["bronze"], []),
        "total": ("bank", ["bronze"], []),
    }
    assert rows["bronze"]["current"]["rows"] == 30 and found["branches"] == {}
    one = use(home, "list_assets_and_lineage", asset="silver")
    assert one["columns"]["amount"]["made_of"] == ["bronze.amount"]


def test_contract(home):
    found = use(home, "get_contract_and_schema", asset="bronze")
    assert found["schema"]["columns"][1] == {
        "name": "amount",
        "type": "integer",
        "required": False,
        "unit": "EUR",
    }
    assert found["definition_is_published"] and found["published"][0]["id"] == "bronze@1.0"
    assert found["checks"]["max_quarantine_ratio"] == 0.2
    assert "no such asset" in refused(home, "get_contract_and_schema", asset="nothing")


def test_a_proposed_schema_is_judged_and_not_kept(home):
    schema = use(home, "get_contract_and_schema", asset="bronze")["schema"]
    assert use(home, "validate_schema_evolution", asset="bronze", schema=schema)["publishable"]
    schema["columns"][1]["unit"] = "USD"
    found = use(home, "validate_schema_evolution", asset="bronze", schema=schema)
    assert not found["publishable"] and "from EUR to USD" in found["problems"][0] and found["breaks_readers"]
    assert {(i["asset"], i["column"]) for i in found["affected"]} >= {
        ("silver", "amount"),
        ("total", "amount"),
    }
    schema["version"] = 2
    found = use(home, "validate_schema_evolution", asset="bronze", schema=schema)
    assert "crosswalks/1-2.toml is missing" in found["problems"][0]
    assert use(home, "get_contract_and_schema", asset="bronze")["schema"]["columns"][1]["unit"] == "EUR"


@pytest.mark.parametrize("name", ["x\" FROM read_text('/etc/passwd') --", "x y", "", "X"])
def test_a_proposed_column_name_cannot_be_sql(home, name):
    schema = use(home, "get_contract_and_schema", asset="bronze")["schema"]
    schema["columns"].append({"name": name, "type": "text"})
    assert "lower-case words" in refused(home, "validate_schema_evolution", asset="bronze", schema=schema)


def test_a_query_is_of_one_vintage(home):
    old = use(home, "list_assets_and_lineage")["assets"][0]["current"]
    write_rows(home, dict.fromkeys(PLACES, 7))
    time.sleep(1.1)  # as_of counts seconds
    assert run(home, "build", "bronze") == 0
    now = use(home, "list_assets_and_lineage")["assets"][0]["current"]
    sql = "SELECT sum(amount) AS s FROM bronze"
    assert use(home, "query_published_vintage", asset="bronze", sql=sql, snapshot_id=now["snapshot_id"])[
        "rows"
    ] == [[210]]
    for vintage in ({"as_of": old["recorded_at"]}, {"snapshot_id": old["snapshot_id"]}):
        found = use(home, "query_published_vintage", asset="bronze", sql=sql, **vintage)
        assert (found["rows"], found["snapshot_id"]) == ([[435]], old["snapshot_id"])
    few = use(
        home,
        "query_published_vintage",
        asset="bronze",
        sql="FROM bronze",
        as_of=now["recorded_at"],
        max_rows=2,
    )
    assert few["note"].startswith("CUT OFF after 2 rows") and len(few["rows"]) == 2
    assert "either as_of or snapshot_id" in refused(home, "query_published_vintage", asset="bronze", sql=sql)
    for wrong in (
        {"asset": "bronze", "snapshot_id": "../../silver"},
        {"asset": "../lake/bronze", "as_of": "2030-01-01"},
        {"asset": "silver", "snapshot_id": old["snapshot_id"]},
    ):
        assert "no published snapshot" in refused(home, "query_published_vintage", sql="SELECT 1", **wrong)


def test_what_a_branch_holds_is_not_published(home):
    write_rows(home, dict.fromkeys(PLACES, 7))
    run(home, "branch", "create", "trial")
    run(home, "build", "--branch", "trial", "bronze")
    staged = use(home, "list_assets_and_lineage")["branches"]["trial"]["bronze"]
    assert "no published snapshot" in refused(
        home, "query_published_vintage", asset="bronze", sql="FROM bronze", snapshot_id=staged
    )


def test_quarantine_shows_no_secret(home):
    define(
        home,
        "shop/bronze",
        '[source]\npath = "rows.csv"\nformat = "csv"\n',
        more='may_contain = ["secrets", "personal_data"]',
    )
    write_rows(
        home, extra=[f"X1,many,{SECRET}", "X2,few,write to someone@example.org", "X3,none," + "long " * 200]
    )
    assert run(home, "build", "bronze") == 0
    file = next((home / "lake/_quarantine/bronze").glob("*.parquet"))
    assert SECRET in str(duckdb.connect().execute(f"FROM '{file}'").fetchall())  # it was allowed to be there
    found = use(home, "inspect_quarantine", READER, asset="bronze")
    assert (
        found["rules"] == {"amount:not_integer": 3} and found["quarantined"] == 3 and found["cut_off"] is None
    )
    assert found["sample"][0] == {
        "rule": "amount:not_integer",
        "where": "line 32",
        "values": {"place": "X1", "amount": "many", "note": "[removed]"},
    }
    assert SECRET not in json.dumps(found) and "example.org" not in json.dumps(found)
    assert found["sample"][2]["values"]["note"].endswith("[cut off]")
    assert (
        use(home, "inspect_quarantine", asset="bronze", run_id=found["run_id"], max_rows=1)["cut_off"]
        == "rows"
    )
    for wrong in ({"asset": "../bronze"}, {"asset": "bronze", "run_id": "../../x"}):
        assert "no asset id or no run id" in refused(home, "inspect_quarantine", **wrong)


def test_a_preview_compares_and_leaves_nothing(home, tmp_path, monkeypatch):
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path / "scratch"))
    (tmp_path / "scratch").mkdir()
    before = files(home / "lake")
    found = use(
        home,
        "preview_transform_branch",
        READER,
        asset="silver",
        sample_rows=10,
        transform="SELECT place, CASE WHEN amount < 3 THEN 0 ELSE amount * 2 END AS amount, note FROM ups",
    )
    assert found["now"]["rows"] == 10 and found["proposed"]["approved"]
    assert found["diff"]["keys"] == {
        "removed": 0,
        "added": 0,
        "changed": 2,
        "unchanged": 8,
        "changed_values": {"amount": 2, "note": 0},
    }
    bad = use(
        home,
        "preview_transform_branch",
        asset="silver",
        transform="SELECT 'one' AS place, amount, note FROM ups",
    )
    assert (
        not bad["proposed"]["approved"]
        and bad["proposed"]["rules"] == {"key:repeated": 30}
        and bad["diff"] is None
    )
    for attack in (
        "SELECT content AS place, 1 AS amount, '' AS note FROM read_text('/etc/passwd')",
        "COPY ups TO '/tmp/metron-attack.csv'",
        "SELECT * FROM bronze",
    ):
        refused(home, "preview_transform_branch", asset="silver", transform=attack)
    assert files(home / "lake") == before and list((tmp_path / "scratch").iterdir()) == []


def test_a_preview_of_a_source_needs_the_scope_to_build(home):
    ask = {"asset": "bronze", "transform": "SELECT place, 1 AS amount, note FROM raw"}
    assert "metron:materialize:shop" in refused(home, "preview_transform_branch", READER, **ask)
    before = files(home / "lake")
    found = use(home, "preview_transform_branch", **ask)
    assert found["diff"]["keys"]["changed"] == 29
    assert files(home / "lake") == before


def test_promotion_needs_the_scope_the_snapshots_and_an_audited_file(home):
    write_rows(home, dict.fromkeys(PLACES, 7))
    run(home, "branch", "create", "trial")
    run(home, "build", "--branch", "trial", "bronze")
    ours = use(home, "list_assets_and_lineage")["branches"]["trial"]
    main_ = lake_at(home).catalog.manifest("bronze")["current"]
    assert "metron:promote" in refused(
        home, "promote_staged_snapshot", READER, branch="trial", snapshots=ours
    )
    assert "other snapshots" in refused(
        home, "promote_staged_snapshot", branch="trial", snapshots={"bronze": main_}
    )
    file = home / "lake/bronze/snapshots" / ours["bronze"] / "data.parquet"
    good = file.read_bytes()
    file.write_bytes(good[:-1] + b"x")
    assert "not the one that was audited" in refused(
        home, "promote_staged_snapshot", branch="trial", snapshots=ours
    )
    assert lake_at(home).catalog.manifest("bronze")["current"] == main_
    file.write_bytes(good)
    assert use(home, "promote_staged_snapshot", branch="trial", snapshots=ours)["promoted"] == ours
    assert lake_at(home).catalog.manifest("bronze")["current"] == ours["bronze"]
    assert [(line["caller"], line["outcome"]) for line in audit(home)] == [
        ("reader", "refused"),
        ("agent", "started"),
        ("agent", "failed"),
        ("agent", "started"),
        ("agent", "failed"),
        ("agent", "started"),
        ("agent", "done"),
    ]


def test_the_branch_of_a_wave_is_the_orchestrators(home):
    name = "wave-" + "0" * 20
    write_rows(home, dict.fromkeys(PLACES, 7))
    lake = lake_at(home)
    refinery.stage(lake.assets["bronze"], lake.catalog, name)
    assert use(home, "list_assets_and_lineage")["branches"] == {}
    assert "orchestrator" in refused(
        home, "promote_staged_snapshot", branch=name, snapshots=lake.catalog.branches()[name]
    )


# Orchestration


def plan(home, caller=ALL, limit=24, **arguments):
    return use(home, "plan_backfill", caller, limit, **{"assets": "bronze", "range": "P00..P09"} | arguments)


def queued(home):
    return Ledger(home / "lake").backfills()


def test_a_plan_says_what_it_would_do_and_does_nothing(home):
    found = plan(home, assets="bronze,silver", chunk_size=4)
    assert (found["partitions"], found["waves"], found["stale_afterwards"]) == (20, 3, ["total"])
    assert found["first_waves"][2] == {
        "bronze": {"partitions": ["P08", "P09"]},
        "silver": {"partitions": ["P08", "P09"]},
    }
    assert found["would_be_refused"] == [] and queued(home) == []


def held(home):
    return use(home, "execute_backfill", limit=9, plan_token=plan(home, limit=9)["plan_token"])


def test_a_backfill_above_the_limit_waits_for_somebody_else(home):
    found = plan(home, limit=9)
    assert found["needs_approval"] and found["would_be_refused"] == []
    assert not plan(home, limit=10)["needs_approval"]
    asked = held(home)
    key = asked["backfill"]
    assert asked["state"] == "HELD" and f"metron backfill --approve {key}" in asked["waits_for"]
    ledger = Ledger(home / "lake")
    assert ledger.next_wave() is None
    boss = Caller("boss", frozenset({"metron:approve"}))
    both = Caller("agent", frozenset({"metron:read", "metron:approve"}))
    decision = {"backfill_id": key, "approve": True, "reason": "looked at it"}
    assert "it needs the scope metron:approve" in refused(home, "decide_backfill", **decision)
    assert "somebody else has to decide" in refused(home, "decide_backfill", both, **decision)
    assert "say why" in refused(home, "decide_backfill", boss, **decision | {"reason": " "})
    assert ledger.next_wave() is None
    done = use(home, "decide_backfill", boss, **decision)
    assert done["state"] == "QUEUED" and done["approval"]["decided_by"] == "boss"
    assert "does not wait" in refused(home, "decide_backfill", boss, **decision)
    assert run(home, "orchestrate", "--once") == 0
    assert backfill.status(ledger, key)["state"] == "DONE"


def test_a_rejected_backfill_stays_rejected(home, capsys):
    key = held(home)["backfill"]
    assert run(home, "backfill", "--reject", key, "--reason", "too much") == 0
    found = backfill.status(Ledger(home / "lake"), key)
    assert found["state"] == "FAILED" and "rejected by operator: too much" in found["waves"][0]["problem"]
    assert "was not approved" in refused(home, "resume_failed_wave", backfill_id=key)
    assert run(home, "backfill", "--resume", key) == 2 and run(home, "backfill", "--approve", key) == 2
    assert Ledger(home / "lake").next_wave() is None


def test_an_operator_approves_and_builds(home):
    key = held(home)["backfill"]
    assert run(home, "backfill", "--approve", key) == 0
    assert backfill.status(Ledger(home / "lake"), key)["state"] == "DONE"


def test_a_token_is_for_one_use_one_caller_and_a_short_time(home, monkeypatch):
    token = plan(home)["plan_token"]
    other = Caller("other", ALL.scopes)
    assert "not known" in refused(home, "execute_backfill", other, plan_token=token)
    assert use(home, "execute_backfill", plan_token=token)["waves"] == {"QUEUED": 1}
    assert "not known" in refused(home, "execute_backfill", plan_token=token)
    late, clock = plan(home)["plan_token"], time.monotonic
    monkeypatch.setattr(orchestration.time, "monotonic", lambda: clock() + orchestration.VALID_SECONDS + 1)
    assert "too old" in refused(home, "execute_backfill", plan_token=late)
    assert len(queued(home)) == 1
    log = (home / "lake/mcp-audit.jsonl").read_text()
    assert token not in log and late not in log


def test_a_token_is_for_the_lakehouse_as_it_was(home):
    def void(token):
        return "has changed" in refused(home, "execute_backfill", plan_token=token)

    first, second = plan(home)["plan_token"], plan(home)["plan_token"]
    use(home, "execute_backfill", plan_token=first)
    assert void(second)  # the same is queued already
    token = plan(home)["plan_token"]
    write_rows(home, dict.fromkeys(PLACES, 7))
    run(home, "build", "bronze")
    assert void(token)
    token = plan(home)["plan_token"]
    define(
        home,
        "shop/bronze",
        '[source]\npath = "rows.csv"\nformat = "csv"',
        "SELECT place, amount, 'new' AS note FROM raw",
        '[partitions]\ncolumn = "place"\nvalues = ' + json.dumps(PLACES) + "\n",
    )
    assert void(token)
    assert len(queued(home)) == 1


def test_a_namespace_is_a_directory_and_covers_every_table_of_the_backfill(home):
    shop = Caller("shop", frozenset({"metron:read", "metron:materialize:shop"}))
    found = plan(home, shop, assets="bronze+")
    assert found["would_be_refused"] == ["needs the scope metron:materialize:bank"]
    assert "metron:materialize:bank" in refused(
        home, "execute_backfill", shop, plan_token=found["plan_token"]
    )
    assert queued(home) == []
    assert use(home, "execute_backfill", shop, plan_token=plan(home, shop)["plan_token"])["state"] == "QUEUED"


def test_only_failed_waves_are_resumed_and_the_limit_holds(home):
    lake = lake_at(home)
    key = backfill.start(lake.assets, lake.catalog, lake.ledger, "bronze", "P00..P19", 10)["backfill"]
    assert "only one that has ended" in refused(home, "resume_failed_wave", backfill_id=key)
    lake.ledger.end(f"metron:{key}:1")
    lake.ledger.end(f"metron:{key}:2", "FAILED", "the source was gone")
    assert (
        use(home, "inspect_partition_matrix")["backfills"][0]["failed_waves"][0]["problem"]
        == "the source was gone"
    )
    assert f"metron backfill --resume {key}" in refused(home, "resume_failed_wave", limit=9, backfill_id=key)
    bank = Caller("bank", frozenset({"metron:materialize:bank"}))
    assert "metron:materialize:shop" in refused(home, "resume_failed_wave", bank, backfill_id=key)
    assert backfill.status(lake.ledger, key)["state"] == "FAILED"
    assert use(home, "resume_failed_wave", limit=10, backfill_id=key)["waves"] == {"DONE": 1, "QUEUED": 1}


def test_a_circuit_is_reset_with_a_reason(home):
    lake = lake_at(home)
    circuit.trip(lake.ledger, "bronze", "run", ["the source has no column amount"])
    assert "open" in plan(home)["would_be_refused"][0]
    assert (
        "circuit of bronze is open"
        in use(home, "explain_staleness", asset="silver")["cells"][0]["reasons"][0]["text"]
    )
    assert "metron:circuit:reset" in refused(
        home, "reset_circuit_breaker", READER, asset="bronze", reason="x"
    )
    assert "say why" in refused(home, "reset_circuit_breaker", asset="bronze", reason=" ")
    found = use(home, "reset_circuit_breaker", asset="bronze", reason=f"looked at it, {SECRET}")
    assert found["reset_reason"] == "looked at it,[removed] (agent, MCP)" and set(found["released"]) == {
        "bronze",
        "silver",
        "total",
    }
    assert SECRET not in (home / "lake/mcp-audit.jsonl").read_text()


def test_the_matrix_is_short(home):
    found = {row["asset"]: row for row in use(home, "inspect_partition_matrix")["assets"]}
    assert found["bronze"]["runs"] == [{"state": "VERIFIED", "from": "P00", "to": "P29", "count": 30}]
    assert [row["asset"] for row in use(home, "inspect_partition_matrix", asset="total")["assets"]] == [
        "total"
    ]


# What holds for every tool


def test_nothing_changes_without_the_audit_log(home):
    (home / "lake/mcp-audit.jsonl").mkdir()
    assert "audit log" in refused(home, "execute_backfill", plan_token=plan(home)["plan_token"])
    assert queued(home) == []


def test_an_error_of_ours_is_not_told(home, monkeypatch, caplog):
    monkeypatch.setattr(orchestration, "matrix", lambda *_: 1 / 0)
    said = refused(home, "inspect_partition_matrix")
    assert said.startswith("internal error") and "division" not in said and "ZeroDivisionError" in caplog.text


@pytest.mark.parametrize(
    "arguments", [{}, {"assets": 1}, {"assets": "a", "more": 1}, {"assets": "a", "chunk_size": 0}]
)
def test_arguments_are_checked(home, arguments):
    assert "the arguments are wrong" in refused(home, "plan_backfill", **arguments)


@pytest.mark.parametrize("wrong", ["metron:raed", "metron:materialize:", "metron:materialize", "metron:*"])
def test_a_misspelt_scope_is_an_error(wrong):
    with pytest.raises(ValueError, match="there is no scope"):
        known_scopes(["knowledge:read", wrong])
    assert known_scopes(["knowledge:read", "metron:read"]) == {"metron:read"}
