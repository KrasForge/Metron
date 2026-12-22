"""Foreign keys, limits, signed receipts, ``metron audit``, ``metron diff`` and ``metron quarantine inspect``."""

from __future__ import annotations

import json
from datetime import timedelta

import duckdb
import pytest
from test_refinery import ASSET, GOOD, NOW

from metron.catalog import Catalog, CatalogError
from metron.cli import main
from metron.contract import ContractError, load
from metron.refinery import Refused, build, promote, stage
from metron.wap import receipts

KEY = "k" * 40
AMOUNT = {"version": 1, "type": "number", "unit": "EUR", "ratio": 0, "amount": "amount"}
REFERS = '[[foreign_keys]]\ncolumns = ["id"]\nasset = "ids"\nreferences = ["id"]\n'


@pytest.fixture
def lab(tmp_path, monkeypatch):
    monkeypatch.delenv(receipts.KEY, raising=False)

    class Lab:
        catalog, day = Catalog(tmp_path / "lake"), 0

        def define(self, rows=GOOD, name="demo", checks="", more="", **over):
            home = tmp_path / "assets" / name
            home.mkdir(parents=True, exist_ok=True)
            (home / "data.csv").write_text(rows)
            text = ASSET.format(**AMOUNT | over).replace('id = "demo"', f'id = "{name}"')
            (home / "asset.toml").write_text(text + checks + "\n" + more)
            return load(home)

        def run(self, *arguments, **options):
            self.day += 1
            return build(self.define(*arguments, **options), self.catalog, now=NOW + timedelta(days=self.day))

        def call(self, *arguments):
            return main(["--root", str(self.catalog.root), "--assets", str(tmp_path / "assets"), *arguments])

        def file(self, receipt, name="data.parquet"):
            return self.catalog.directory(receipt["asset"]) / "snapshots" / receipt["snapshot_id"] / name
    return Lab()


def rewrite(path, change):
    value = json.loads(path.read_text())
    change(value)
    path.write_text(json.dumps(value))


# Foreign keys

def test_a_foreign_key_is_checked_against_a_pinned_snapshot(lab, capsys) -> None:
    ids = lab.run("id,day,amount\n1,2026-01-01,1\n2,2026-01-01,1\n", name="ids")
    with pytest.raises(Refused, match=r"id:not_in_ids \(1\)") as refused:
        lab.run(more=REFERS)
    assert refused.value.receipt["foreign_keys"][0]["snapshot_id"] == ids["snapshot_id"]
    lab.run("id,day,amount\n1,2026-01-01,1\n2,2026-01-01,1\n3,2026-01-01,1\n", name="ids")
    receipt = lab.run(more=REFERS)
    lab.run("id,day,amount\n1,2026-01-01,1\n2,2026-01-01,1\n", name="ids")  # later changes there do not matter
    assert lab.call("audit", receipt["snapshot_id"]) == 0
    path = lab.file(receipt, "receipt.json")
    rewrite(path, lambda r: r["foreign_keys"][0].update(snapshot_id=ids["snapshot_id"]))
    assert lab.call("audit", receipt["snapshot_id"]) == 1 and "id:not_in_ids (1)" in capsys.readouterr().out


def test_an_empty_reference_is_allowed_and_a_wrong_definition_is_not(lab) -> None:
    lab.run("id,day,amount\n5,2026-01-01,1\n6,2026-01-01,1\n", name="ids")
    refers = '[[foreign_keys]]\ncolumns = ["amount"]\nasset = "ids"\nreferences = ["{}"]\n'
    assert lab.run(more=refers.format("id"))["approved"]  # 5, 6 and none
    with pytest.raises(ContractError, match="no such column"):
        lab.run(more=refers.format("nothing"))
    with pytest.raises(ContractError, match="cannot refer to"):
        lab.run(more=refers.format("day"))
    with pytest.raises(CatalogError, match="nobody has no published snapshot"):
        lab.run(more=refers.format("id").replace('"ids"', '"nobody"'))


# Limits

@pytest.mark.parametrize(("checks", "words"), [
    ("on_row_violaton = 'fail_closed'", "unknown checks"), ("on_row_violation = 'drop'", "quarantine or fail_closed"),
    ("max_drift = 7", "between 0 and 1"), ("may_contain = ['anything']", "may_contain is a list"),
    ("on_row_violation = 'fail_closed'", "has no max_quarantine_ratio"),
])
def test_a_check_that_would_check_nothing_is_an_error(lab, checks, words) -> None:
    with pytest.raises(ContractError, match=words):
        lab.define(checks=checks, ratio=0.5)


def test_fail_closed_stops_at_one_row_and_still_keeps_it(lab) -> None:
    with pytest.raises(Refused, match="fails closed: id:missing") as refused:
        lab.run(GOOD + ",2026-01-04,7\n", checks="on_row_violation = 'fail_closed'")
    assert (lab.catalog.root / refused.value.receipt["quarantine"]["file"]).is_file()


def test_growth_is_limited_in_both_directions(lab) -> None:
    lab.run()
    many = "id,day,amount\n" + "".join(f"{n},2026-01-01,5\n" for n in range(1000))
    with pytest.raises(Refused, match="grows from 3 to 1000"):
        lab.run(many)
    with pytest.raises(Refused, match="grows from 3 to 4"):
        lab.run(GOOD + "4,2026-01-01,5\n", checks="max_growth_ratio = 0.1")
    assert lab.run(many, checks="max_growth_ratio = 1000")["approved"]


def test_an_offset_is_part_of_a_time(lab, tmp_path) -> None:
    """13:00 at -05:00 is 18:00 UTC, six hours after the run; without the offset it would lie before 14:00."""
    home = tmp_path / "times"
    home.mkdir()
    (home / "data.csv").write_text("at\n2026-12-20T11:00:00-05:00\n2026-12-20T13:00:00+02:00\n")
    (home / "asset.toml").write_text(
        'id = "times"\ntitle = "T"\nversion = 1\nkey = ["at"]\n[source]\npath = "data.csv"\nformat = "csv"\n'
        '[[columns]]\nname = "at"\ntype = "timestamp"\n[checks]\nevent_time = "at"\nmax_quarantine_ratio = 0.5\n')
    receipt = build(load(home), lab.catalog, now=NOW)
    assert receipt["rules"] == {"at:in_the_future": 1}
    assert str(duckdb.execute(f"FROM '{lab.catalog.path('times')}'").fetchall()[0][0]) == "2026-12-20 11:00:00"


# Receipts

def test_a_receipt_says_whether_it_is_signed(lab, monkeypatch, tmp_path, capsys) -> None:
    unsigned = lab.run()
    assert unsigned["contract"] == "metron.wap-receipt-v1" and unsigned["signature"] is None
    assert lab.call("audit", unsigned["snapshot_id"]) == 0 and "signature: unsigned" in capsys.readouterr().out
    (tmp_path / "key").write_text(KEY + "\n")
    monkeypatch.setenv(receipts.KEY_FILE, str(tmp_path / "key"))
    assert lab.call("audit", unsigned["snapshot_id"]) == 1  # else a forger would only have to remove the signature
    signed = lab.run(GOOD + "4,2026-01-04,7\n")
    stored = json.loads(lab.file(signed, "receipt.json").read_text())
    assert stored == signed and receipts.verdict(stored, KEY.encode()) == "valid"
    assert receipts.verdict(stored, b"x" * 40) == "wrong" and receipts.verdict(stored, None) == "unchecked"
    capsys.readouterr()
    assert lab.call("audit", signed["snapshot_id"]) == 0 and "signature: valid" in capsys.readouterr().out
    monkeypatch.setenv(receipts.KEY, "short")
    with pytest.raises(CatalogError, match="32 characters"):
        lab.run()


def test_audit_finds_what_was_changed_afterwards(lab, monkeypatch, capsys) -> None:
    monkeypatch.setenv(receipts.KEY, KEY)
    receipt = lab.run(GOOD + "1,2026-01-04,7\n4,2026-01-04,7\n5,2026-01-04,7\n", ratio=0.5)
    path, data = lab.file(receipt, "receipt.json"), lab.file(receipt)
    good_receipt, good_data = path.read_text(), data.read_bytes()
    aside = lab.catalog.root / receipt["quarantine"]["file"]
    rewrite(path, lambda r: r.update(rows_in=r["rows_in"] - 1, quarantined=r["quarantined"] - 1))
    assert lab.call("audit", receipt["snapshot_id"]) == 1
    assert "signature of the receipt is wrong" in capsys.readouterr().out
    path.write_text(good_receipt)
    duckdb.execute(f"COPY (SELECT * REPLACE (6.5 AS amount) FROM '{data}') TO '{data}.new' (FORMAT parquet)")
    data.write_bytes(data.with_name("data.parquet.new").read_bytes())
    assert lab.call("audit", receipt["snapshot_id"]) == 1
    out = capsys.readouterr().out
    assert "is not the file of the receipt" in out and "the rows are not those of the receipt" in out
    data.write_bytes(good_data)
    assert lab.call("audit", receipt["snapshot_id"]) == 0
    aside.unlink()
    assert lab.call("audit", receipt["snapshot_id"]) == 1
    assert lab.call("audit", "20260101T000000-000000000000") == lab.call("audit", "../demo") == 2


def test_audit_applies_the_rules_of_today(lab, capsys) -> None:
    lab.run()
    receipt = lab.run(GOOD + "4,2026-01-04,7\n")
    assert lab.call("audit", receipt["snapshot_id"]) == 0
    lab.define(checks="min_rows = 9")
    assert lab.call("audit", receipt["snapshot_id"]) == 1 and "4 rows, fewer than 9" in capsys.readouterr().out
    lab.define(version=2, unit="USD")  # the definition went on: judged by what the receipt says
    assert lab.call("audit", receipt["snapshot_id"]) == 0 and "has another schema" in capsys.readouterr().out


# Staging

def test_a_staged_table_is_audited_first_and_promoted_later(lab, monkeypatch) -> None:
    monkeypatch.setenv(receipts.KEY, KEY)
    first = lab.run()
    assert not stage(lab.define(GOOD + ",,\n"), lab.catalog, "next", now=NOW)["approved"]
    with pytest.raises(CatalogError, match="nothing"):
        promote(lab.catalog, "next")
    staged = stage(lab.define(GOOD + "4,2026-01-04,7\n"), lab.catalog, "next", now=NOW + timedelta(days=3))
    assert staged["approved"] and staged["branch"] == "next"
    assert lab.catalog.manifest("demo")["current"] == first["snapshot_id"]
    data, good = lab.file(staged), lab.file(staged).read_bytes()
    data.write_bytes(good + b"x")
    with pytest.raises(CatalogError, match="not the one that was audited"):
        promote(lab.catalog, "next")
    data.write_bytes(good)
    receipt = lab.file(staged, "receipt.json")
    text = receipt.read_text()
    rewrite(receipt, lambda r: r.update(rows=5))
    with pytest.raises(CatalogError, match="signature"):
        promote(lab.catalog, "next")
    receipt.write_text(text)
    monkeypatch.delenv(receipts.KEY)
    with pytest.raises(CatalogError, match="no key here"):
        promote(lab.catalog, "next")
    monkeypatch.setenv(receipts.KEY, KEY)
    assert promote(lab.catalog, "next") == {"demo": staged["snapshot_id"]}
    assert lab.catalog.manifest("demo")["current"] == staged["snapshot_id"]


# Quarantine

def test_the_rows_of_a_run_can_be_inspected(lab, capsys) -> None:
    secret = "gh" + "p_" + "a1B2" * 9
    with pytest.raises(Refused) as refused:
        lab.run(GOOD + f"4,2026-01-04,{secret}\n5,2026-01-05\n")
    run_id = refused.value.receipt["run_id"]
    assert lab.call("quarantine", "demo") == 0 and f"inspect {run_id}" in capsys.readouterr().out
    assert lab.call("quarantine", "inspect", run_id) == 0
    out = capsys.readouterr().out
    assert 'line 5: amount:secret_github_token  {"id": "4", "day": "2026-01-04", "amount": "[removed]"}' in out
    assert 'line 6: row:too_few_fields  {"source_text": "5,2026-01-05"}' in out and secret not in out
    assert lab.call("quarantine", "inspect", "../../x") == lab.call("quarantine", "inspect", "20260101T000000-00000000") == 2


def test_a_secret_in_a_line_that_is_no_row_or_in_an_error_stays_hidden(lab, tmp_path) -> None:
    secret = "gh" + "p_" + "a1B2" * 9
    with pytest.raises(Refused, match="row holds what looks like a secret") as refused:
        lab.run(GOOD + f"4,{secret}\n", ratio=0.9)
    file = lab.catalog.root / refused.value.receipt["quarantine"]["file"]
    assert duckdb.execute(f"SELECT violated_rule_id, source_locator, source_text FROM '{file}'").fetchall() == [
        ("row:secret_github_token", "line 5", "[removed]")]
    asset = lab.define(GOOD + f"4,2026-01-01,{secret}\n")
    (tmp_path / "assets/demo/transform.sql").write_text("SELECT * REPLACE (CAST(amount AS DOUBLE) AS amount) FROM raw")
    with pytest.raises(duckdb.ConversionException) as error:
        build(load(asset.directory), lab.catalog)
    assert secret not in str(error.value) and "[removed]" in str(error.value)


# Diff

def test_diff_names_every_difference_and_repeats_itself(lab, capsys) -> None:
    a = lab.run("id,day,amount\n1,2026-01-01,1\n2,2026-01-01,2\n3,2026-01-01,\n4,2026-01-01,4\n")
    b = lab.run("id,day,amount\n2,2026-01-01,2\n3,2026-01-01,3\n4,2026-01-02,5\n5,2026-01-01,6\n6,2026-01-01,7\n")
    outputs = []
    for _ in range(2):
        assert lab.call("diff", a["snapshot_id"], b["snapshot_id"], "--json") == 0
        outputs.append(capsys.readouterr().out)
    found = json.loads(outputs[0])
    assert outputs[0] == outputs[1] and found["rows"] == {"from": 4, "to": 5}
    assert found["keys"] == {"added": 2, "removed": 1, "changed": 2, "unchanged": 1,
                             "changed_values": {"amount": 2, "day": 1}}
    assert found["columns"]["amount"] == {"from": {"missing": 1, "quantiles": [1.0, 1.0, 2.0, 4.0, 4.0]},
                                          "to": {"missing": 0, "quantiles": [2.0, 3.0, 5.0, 6.0, 7.0]}}
    assert lab.call("diff", a["snapshot_id"], b["snapshot_id"]) == 0
    assert "2 added, 1 removed, 2 changed, 1 unchanged" in capsys.readouterr().out


def test_diff_shows_a_changed_schema(lab, tmp_path, capsys) -> None:
    a = lab.run(type="integer")
    b = lab.run("id,day,amount,more\n1,2026-01-01,5\n".replace(",5", ",5,x"), type="number", checks="max_shrink_ratio = 1",
                more='[[columns]]\nname = "more"\ntype = "text"\n')
    assert lab.call("diff", a["snapshot_id"], b["snapshot_id"], "--json") == 0
    found = json.loads(capsys.readouterr().out)
    assert found["schema"]["added"] == ["more"] and found["schema"]["changed"] == {"amount": {"type": ["integer", "number"]}}
    assert found["keys"]["unchanged"] == 1 and lab.call("diff", a["snapshot_id"], b["snapshot_id"]) == 0
    other = lab.run(name="other")
    assert lab.call("diff", a["snapshot_id"], other["snapshot_id"]) == 2


def test_a_required_column_that_may_be_empty_is_a_breaking_change(lab) -> None:
    asset = lab.define()
    lab.run()
    text = (asset.directory / "asset.toml").read_text().replace("required = true\n", "")
    (asset.directory / "asset.toml").write_text(text)
    with pytest.raises(Refused, match="column day may now be empty; raise the version"):
        build(load(asset.directory), lab.catalog)


def test_a_definition_with_a_secret_is_refused_because_receipts_repeat_it(lab) -> None:
    asset = lab.define()
    assert lab.run()["definition"] == {"transform": asset.transform, "inputs": {}, "source": asset.source}
    path = asset.directory / "asset.toml"
    path.write_text(path.read_text().replace('"data.csv"', '"data.csv?api_' + 'key=' + "a1b2" * 6 + '"'))
    with pytest.raises(ContractError, match="holds what looks like a secret") as error:
        load(asset.directory)
    assert "a1b2" not in str(error.value)
