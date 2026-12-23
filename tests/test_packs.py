"""Packs: tables from staged SQL, isolation of broken packs, connectors, and what a manifest says."""

import json
import os
import shutil
import subprocess
from dataclasses import replace
from datetime import datetime
from pathlib import Path

import duckdb
import pytest

from metron import cli, packs
from metron.catalog import Catalog
from metron.contract import ContractError, load, save
from metron.orchestrator import wave
from metron.refinery import Refused, build

DEMO = Path(__file__).parent / "fixtures/demo_pack"


@pytest.fixture
def home(tmp_path):
    shutil.copytree(DEMO / "areas", tmp_path / "packs/areas")
    return tmp_path


def area(home, name="demo"):
    return home / "packs/areas" / name


def edit(path, *pairs):
    text = path.read_text()
    for old, new in pairs:
        assert old in text
        text = text.replace(old, new)
    path.write_text(text)


def run(home, *arguments):
    return cli.main(["--assets", str(home / "none"), "--packs", str(home / "packs"), "--root", str(home / "lake"), *arguments])


def table(home, name="demo_firms"):
    return next(a for a in packs.read(area(home)).assets if a.id == name)


def test_the_demo_pack_from_the_file_to_the_table(home, capsys):
    assert run(home, "validate-packs") == 0
    assert "demo: 2 tables, 1 matchers, 1 monitors" in capsys.readouterr().out
    assert run(home, "build") == 0
    lake = Catalog(home / "lake")
    rows = duckdb.execute(f"SELECT firm_id, country FROM '{lake.path('demo_firms')}' ORDER BY 1").fetchall()
    assert rows == [("F1", "AT"), ("F2", "AT"), ("F3", "DE"), ("F4", "DE"), ("F5", "DE"), ("F6", "DE")]
    assert duckdb.execute(f"SELECT * FROM '{lake.path('demo_rates')}' ORDER BY 1").fetchall() == [("AT", 10), ("DE", 20)]
    receipt = json.loads((lake.path("demo_firms").parent / "receipt.json").read_text())
    # Followed through three stages: one row left out for a reason, one set aside with its line.
    assert receipt["source"]["left_out_by_transform"] == 1 and receipt["quarantined"] == 1
    bad = lake.root / receipt["quarantine"]["file"]
    assert duckdb.execute(f"SELECT violated_rule_id, source_locator FROM '{bad}'").fetchall() == [
        ("listed_on:not_date", "line 8")]
    assert receipt["checks"]["audit:2"] ["passed"]
    assert run(home, "doctor") == 0


def test_a_manifest_says_when_from_where_and_which_files(home, monkeypatch):
    monkeypatch.setenv("METRON_PACK_COMMIT", "abc123")
    run(home, "build", "demo_firms", "demo_rates")
    for name in ("demo_firms", "demo_rates"):
        found = json.loads((home / "lake" / name / "current_manifest.json").read_text())
        packs.validator("metron.manifest-v1").validate(found)
        assert found["pack_commit_sha"] == "abc123" and set(found["files"]) == {"data.parquet"}
        assert found["published_at"] == found["history"][-1]["recorded_at"]
        if name == "demo_firms":
            assert found["valid_as_of"] == "2021-07-07"  # the row of F7 was set aside


def test_a_lakehouse_from_before_keeps_its_manifest(home):
    run(home, "build", "demo_firms")
    lake = Catalog(home / "lake")
    path = lake.path("demo_firms").parent / "receipt.json"
    old = {k: v for k, v in json.loads(path.read_text()).items() if k not in ("valid_as_of", "pack_commit_sha")}
    path.write_text(json.dumps(old))
    found = lake.manifest("demo_firms")
    assert set(found) == {"contract", "asset", "current", "data", "history"}
    packs.validator("metron.manifest-v1").validate(found)


def test_the_commit_is_the_one_of_the_pack(home):
    def git(*command):
        subprocess.run(["git", "-C", str(home / "packs"), "-c", "user.name=t", "-c", "user.email=t@example.org", *command],
                       check=True, capture_output=True)

    assert packs.commit_of(area(home)) is None
    git("init", "-q")
    git("add", ".")
    git("commit", "-qm", "x")
    commit = packs.commit_of(area(home))
    assert len(commit) == 40
    (area(home) / "match.toml").unlink()
    assert packs.commit_of(area(home)) == commit + "-dirty"


@pytest.mark.parametrize(("file", "old", "new", "problem"), [
    ("sources.toml", 'pack_api = "v1"', 'pack_api = "v2"', "pack_api"),
    ("sources.toml", 'area = "demo"', 'area = "other"', "is called other"),
    ("sources.toml", 'event_time = "listed_on"', 'event_tme = "listed_on"', "event_tme"),
    ("sources.toml", 'path = "data/firms.csv"', 'path = "../../../secret.csv"', "outside the pack"),
    ("sql/demo_firms/20_silver.sql", "SELECT", "SELEKT", "syntax error"),
    ("sql/demo_firms/20_silver.sql", "SELECT * REPLACE", "DROP TABLE x; SELECT * REPLACE", "only SELECT"),
    ("sql/demo_firms/40_audits.sql", "SELECT * FROM gold WHERE revenue < 0", "DELETE FROM gold", "only SELECT"),
    ("match.toml", "review_band_min = 0.6", "review_band_min = 0.95", "review_band_min"),
    ("match.toml", 'function = "initials"', "", "function"),
    ("match.toml", 'asset = "demo_firms"', 'asset = "nowhere"', "no table nowhere"),
    ("monitors.toml", "max_drift = 0.15", "max_drift = 15", "max_drift"),
])
def test_a_broken_pack_is_set_aside_and_the_others_are_built(home, capsys, file, old, new, problem):
    good = area(home, "good")
    (good / "sql").mkdir(parents=True)
    (good / "rows.csv").write_text("id\n1\n")
    (good / "sql/10_bronze.sql").write_text("FROM raw")
    (good / "sources.toml").write_text(
        'pack_api = "v1"\narea = "good"\n[[tables]]\nid = "good"\ntitle = "x"\nversion = 1\nkey = ["id"]\n'
        'source = {path = "rows.csv", format = "csv"}\ncolumns = [{name = "id", type = "integer"}]\n')
    edit(area(home) / file, (old, new))
    assert run(home, "validate-packs") == 1
    said = capsys.readouterr()
    assert problem in said.err and "pack demo is set aside" in said.err and "1 packs, 1 set aside" in said.out
    assert run(home, "build") == 0
    assert Catalog(home / "lake").assets() == ["good"]


def test_two_packs_cannot_define_one_table(home, capsys):
    shutil.copytree(area(home), area(home, "zebra"))
    edit(area(home, "zebra") / "sources.toml", ('area = "demo"', 'area = "zebra"'))
    assert run(home, "validate-packs") == 1
    assert "pack zebra is set aside" in capsys.readouterr().err


def test_an_audit_that_finds_a_row_stops_the_table(home):
    edit(area(home) / "data/firms.csv", ("F6,Waldkauz Verlag KG,DE,,70000", "F6,Waldkauz Verlag KG,DE,,-1"))
    with pytest.raises(Refused, match="audit 1 finds 1 wrong rows"):
        build(table(home), Catalog(home / "lake"))
    assert Catalog(home / "lake").manifest("demo_firms") is None


def test_a_filter_in_any_stage_needs_a_reason(home):
    edit(area(home) / "sources.toml", ('may_leave_out = "firms that were struck off the register"\n', ""))
    with pytest.raises(Refused, match="leaves out 1 rows"):
        build(table(home), Catalog(home / "lake"))


def test_a_saved_definition_is_the_same_one(home, tmp_path):
    asset = table(home)
    (tmp_path / "saved").mkdir()
    save(asset, tmp_path / "saved")
    again = load(tmp_path / "saved")
    assert (again.digest(), again.audits, again.may_leave_out) == (asset.digest(), asset.audits, asset.may_leave_out)


def connector(home, body, more=""):
    (area(home) / "connector.py").write_text(body)
    if more:
        edit(area(home) / "sources.toml", ('countries = ["AT", "DE"]', more))
    return table(home, "demo_rates")


@pytest.mark.parametrize("sandbox", ["full", "no-proc"])
def test_a_connector_sees_nothing_it_does_not_need(home, monkeypatch, sandbox):
    monkeypatch.setenv("METRON_PACK_SANDBOX", sandbox)
    secret = home / "secret"
    secret.write_text("x")
    monkeypatch.setenv("METRON_RECEIPT_KEY", "k" * 40)
    monkeypatch.setenv("GIVEN", "yes")
    body = f'''
import json, os
def fetch(settings, target):
    seen = [os.path.exists({str(secret)!r}), os.path.exists({str(Path.home() / ".ssh")!r}), "METRON_RECEIPT_KEY" in os.environ]
    try:
        open(__file__, "a")
        seen.append(True)
    except OSError:
        seen.append(False)
    assert os.environ["GIVEN"] == "yes" and "env" not in settings
    open(target, "w").write(json.dumps({{"country": str(seen), "fee": 1}}))
'''
    build(connector(home, body, 'env = ["GIVEN"]'), lake := Catalog(home / "lake"))
    found = duckdb.execute(f"SELECT country FROM '{lake.path('demo_rates')}'").fetchall()
    assert found == [("[False, False, False, False]",)]


@pytest.mark.parametrize(("body", "more", "problem"), [
    ("def fetch(s, t): raise ValueError('no such page')", "", "ValueError: no such page"),
    ("def fetch(s, t): pass", "", "wrote nothing"),
    ("import time\ndef fetch(s, t): time.sleep(60)", "timeout_s = 1", "longer than 1 s"),
    ("def fetch(s, t): bytearray(3 * 1024**3)", "", "MemoryError"),
    ("def fetch(s, t): pass", 'env = ["METRON_RECEIPT_KEY"]', "does not get METRON_RECEIPT_KEY"),
    ("def fetch(s, t): pass", 'env = ["NOT_THERE"]', "NOT_THERE is not set"),
])
def test_a_connector_that_fails_publishes_nothing(home, body, more, problem):
    with pytest.raises(ContractError, match=problem):
        build(connector(home, body, more), Catalog(home / "lake"))
    assert Catalog(home / "lake").manifest("demo_rates") is None


def test_without_bubblewrap_no_code_of_a_pack_runs(home, monkeypatch):
    asset = table(home, "demo_rates")
    monkeypatch.setattr(shutil, "which", lambda name: None)
    with pytest.raises(ContractError, match="needs Bubblewrap"):
        build(asset, Catalog(home / "lake"))
    monkeypatch.setenv("METRON_PACK_SANDBOX", "off")
    with pytest.raises(ContractError, match="is full, no-proc or none"):
        build(asset, Catalog(home / "lake"))
    monkeypatch.setenv("METRON_PACK_SANDBOX", "none")
    assert build(asset, Catalog(home / "lake"))["rows"] == 2


def test_new_code_of_a_connector_is_a_new_definition(home):
    before = table(home, "demo_rates").digest()
    with open(area(home) / "connector.py", "a") as stream:
        stream.write("# more\n")
    assert table(home, "demo_rates").digest() != before


def test_a_wave_for_praxis_takes_tables_of_packs(home):
    lake, assets = Catalog(home / "lake"), {a.id: a for a in packs.read(area(home)).assets}
    lake.init()
    assets = {k: replace(a, commit="abc") for k, a in assets.items()}
    wave.prepare(assets, lake, "k", {"demo_firms": [], "demo_rates": []}, datetime(2026, 1, 1))
    approved = {name: wave.step(lake, "k", name, home)["receipt_sha256"] for name in assets}
    found = wave.adopt(lake, "k", approved)
    assert {k: r["rows"] for k, r in found.items()} == {"demo_firms": 6, "demo_rates": 2}
    assert lake.manifest("demo_firms")["pack_commit_sha"] == "abc"


def test_the_loop_builds_matches_and_watches(home, capsys):
    assert run(home, "orchestrate", "--once", "--workers", "2") == 0
    said = capsys.readouterr().out
    assert "demo_same_firms: 6 rows" in said and "alert" not in said
    assert {"demo_same_firms_clusters", "demo_same_firms_review"} <= set(Catalog(home / "lake").assets())
    assert run(home, "orchestrate", "--once") == 0
    assert "demo_same_firms" not in capsys.readouterr().out  # nothing changed
    assert run(home, "monitor") == 0 and os.listdir(home / "lake/_matches") == ["demo_same_firms.json"]
