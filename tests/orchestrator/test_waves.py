"""Only new windows are read, a backfill is a branch, and nothing new writes nothing."""

from __future__ import annotations

import csv
import io
import json

import pytest
from conftest import FILE, KEYS, MONTHS

from metron import refinery, sources
from metron.cli import main
from metron.contract import ContractError
from metron.orchestrator import Ledger, backfill, wave

VERIFIED = dict.fromkeys(KEYS, "VERIFIED")
URL = '[source]\nurl = "https://example.org/rows?from={from}&to={to}"\nformat = "csv"'


def files(root, *left_out):
    return {str(p.relative_to(root)): p.read_bytes() for p in root.rglob("*")
            if p.is_file() and not p.name.startswith(left_out or "\0")}


@pytest.fixture
def web(lake, monkeypatch):
    """A server that gives the rows of the window it is asked for."""
    lake.windows = []

    def fetch(asset, target):
        window = asset.source["url"].partition("?from=")[2].split("&to=")
        lake.windows.append(tuple(window))
        out = io.StringIO()
        csv.writer(out).writerows([("day", "v"), *((d, v) for d, v in lake.rows.items() if window[0] <= d <= window[1])])
        target.write_text(out.getvalue())
        return {"url": asset.source["url"]}

    monkeypatch.setattr(sources, "fetch", fetch)
    lake.define("bronze", URL, more=MONTHS)
    return lake


def test_an_incremental_run_reads_only_what_lies_above_the_mark(web):
    del web.rows["2026-04-01"], web.rows["2026-04-02"]
    web.tick()
    assert web.windows == [("2026-01-01", "2026-04-30")] and web.receipt("bronze")["watermark"] == "2026-03-02"
    web.rows["2026-04-01"] = 41
    web.rows["2026-01-01"] = 99  # below the mark: not seen
    web.now += 3600
    _, built = web.tick()
    assert web.windows[1:] == [("2026-03-01", "2026-04-30")]
    assert built[:2] == [("bronze", KEYS[2:]), ("silver", ["2026-04"])]
    assert web.table("bronze") == {"2026-01-01": 11, "2026-01-02": 12, "2026-02-01": 21, "2026-02-02": 22,
                                   "2026-03-01": 31, "2026-03-02": 32, "2026-04-01": 41}
    web.now += 3600
    web.tick()
    assert web.windows[2:] == [("2026-04-01", "2026-04-30")]


def test_lookback_and_a_new_definition(web):
    web.define("bronze", URL, more=MONTHS + "lookback = 1\n")
    web.tick()
    web.now += 3600
    web.tick()
    assert web.windows == [("2026-01-01", "2026-04-30"), ("2026-03-01", "2026-04-30")]
    web.define("bronze", URL, "SELECT day, v::INTEGER + 1 AS v FROM raw", more=MONTHS + "lookback = 1\n")
    web.tick()  # at once, and all of it
    assert web.windows[2:] == [("2026-01-01", "2026-04-30")] and web.table("bronze")["2026-01-01"] == 12


def test_a_window_needs_partitions_over_time(lake):
    lake.define("bronze", URL)
    with pytest.raises(ContractError, match="over time"):
        lake.assets  # noqa: B018


@pytest.mark.parametrize("bad", [False, True])
def test_nothing_new_writes_nothing(lake, bad):
    if bad:  # also if some rows are rejected each time
        lake.rows["2026-01-03"] = "x"
        lake.define("bronze", FILE, more=MONTHS, ratio=1)
    lake.tick()
    before = files(lake.catalog.root)
    for asset in lake.assets.values():
        assert refinery.build(asset, lake.catalog)["status"] == "unchanged"
    assert files(lake.catalog.root) == before
    lake.now += 3600
    _, built = lake.tick()
    assert built == [("bronze", KEYS)]
    ledger = ("orchestrator.db",)  # when the source was asked
    assert files(lake.catalog.root, *ledger) == {k: v for k, v in before.items() if not k.startswith(ledger)}


def test_other_rejected_rows_are_written_even_if_the_good_ones_are_the_same(lake):
    lake.define("bronze", FILE, more=MONTHS, ratio=1)
    for value in ("x", "x", "y", "y"):
        lake.rows["2026-01-03"] = value
        lake.source()
        receipt = refinery.build(lake.assets["bronze"], lake.catalog)
        assert (lake.catalog.root / receipt["quarantine"]["file"]).is_file()
    assert len(list((lake.catalog.root / "_quarantine/bronze").glob("*.parquet"))) == 2


def run(lake, *arguments):
    return main(["--root", str(lake.catalog.root), "--assets", str(lake.home / "assets"), *arguments])


def test_a_backfill_reads_and_publishes_wave_by_wave(web):
    ledger = Ledger(web.catalog.root)
    found = backfill.plan(web.assets, web.catalog, ledger, "bronze,silver", "2026-01..2026-03", 2)
    assert found["waves"] == [{"bronze": KEYS[:2], "silver": KEYS[:2]}, {"bronze": KEYS[2:3], "silver": KEYS[2:3]}]
    assert found["partitions"] == 6 and found["stale_afterwards"] == ["monthly", "total"]
    assert not ledger.path.exists() and not web.windows
    assert run(web, "backfill", "--assets", "bronze,silver", "--range", "2026-01..2026-03", "--chunk-size", "2") == 0
    assert web.windows == [("2026-01-01", "2026-02-28"), ("2026-03-01", "2026-03-31")]
    assert web.states("silver") == VERIFIED | {"2026-04": "MISSING"} and web.catalog.branches() == {}
    assert [e["rows"] for e in web.catalog.manifest("silver")["history"]] == [4, 6]


def test_a_wave_is_all_or_nothing_and_only_the_failed_one_is_repeated(web, capsys):
    web.rows["2026-03-01"] = "x"
    assert run(web, "backfill", "--assets", "bronze+", "--range", "2026", "--chunk-size", "1") == 2
    assert "2026-03" not in web.receipt("bronze")["partitions"] and "2026-03" not in web.receipt("silver")["partitions"]
    assert set(web.receipt("silver")["partitions"]) == {"2026-01", "2026-02", "2026-04"}
    [key] = Ledger(web.catalog.root).backfills()
    states = backfill.status(Ledger(web.catalog.root), key)
    assert [w["state"] for w in states["waves"]] == ["DONE", "DONE", "FAILED", "DONE", "DONE"]
    web.rows["2026-03-01"] = 31
    web.windows.clear()
    assert run(web, "backfill", "--resume", key) == 0
    assert web.windows == [("2026-03-01", "2026-03-31")] and set(web.states("silver").values()) == {"VERIFIED"}
    capsys.readouterr()
    assert run(web, "backfill") == 0 and f"{key} DONE" in capsys.readouterr().out


def test_a_backfill_waits_for_the_orchestrator_that_runs(lake, capsys):
    loop = lake.orchestrator()
    with loop.alone():
        assert run(lake, "backfill", "--assets", "bronze") == 0
        assert "is queued" in capsys.readouterr().out and lake.catalog.manifest("bronze") is None
        assert "done" in next(iter(loop.backfill().values())) and loop.backfill() == {}
    assert lake.states("bronze") == VERIFIED


def test_what_a_backfill_cannot_do(lake):
    ledger = Ledger(lake.catalog.root)
    for ids, text, size in [("nope", "..", 1), ("", "..", 1), ("bronze", "2031", 1), ("bronze", "..", 0)]:
        with pytest.raises(ContractError):
            backfill.start(lake.assets, lake.catalog, ledger, ids, text, size)
    lake.define("yearly", FILE, more='[partitions]\ncolumn = "day"\nby = "year"\nstart = "2026"\n')
    with pytest.raises(ContractError, match="different ways"):
        backfill.plan(lake.assets, lake.catalog, ledger, "bronze,yearly")
    assert not ledger.path.exists()


def test_a_prepared_wave_is_adopted_only_as_it_was_verified(lake, tmp_path):
    from conftest import NOW

    chosen = {"bronze": KEYS[:2], "silver": KEYS[:2]}
    wave.prepare(lake.assets, lake.catalog, "w", chosen, NOW)
    lake.rows["2026-01-01"] = 5
    lake.source()  # too late: the raw file is pinned
    done = {name: wave.step(lake.catalog, "w", name, tmp_path)["receipt_sha256"] for name in chosen}
    before = files(lake.catalog.root, "wave.json")
    out = lake.catalog.root / wave.HOME / wave.short("w") / "out"
    for wrong in ({"bronze": done["bronze"]}, done | {"silver": "0" * 64}):
        with pytest.raises(wave.WaveError, match="nobody has verified"):
            wave.adopt(lake.catalog, "w", wrong)
    good = (out / "silver/data.parquet").read_bytes()
    (out / "silver/data.parquet").write_bytes(good + b"x")
    with pytest.raises(wave.WaveError, match="not the one that was audited"):
        wave.adopt(lake.catalog, "w", done)
    (out / "silver/data.parquet").write_bytes(good)
    assert files(lake.catalog.root, "wave.json") == before and lake.catalog.manifest("bronze") is None
    wave.adopt(lake.catalog, "w", done)
    assert lake.table("silver") == {"2026-01-01": 22, "2026-01-02": 24, "2026-02-01": 42, "2026-02-02": 44}
    history = lake.catalog.manifest("silver")["history"]
    wave.adopt(lake.catalog, "w", done)  # a crash before anybody could note that it was done
    assert lake.catalog.manifest("silver")["history"] == history


def test_a_wave_is_not_adopted_if_main_has_moved(lake, tmp_path):
    from conftest import NOW

    wave.prepare(lake.assets, lake.catalog, "w", {"bronze": KEYS}, NOW)
    done = wave.step(lake.catalog, "w", "bronze", tmp_path)
    lake.rows["2026-01-01"] = 5
    lake.source()
    refinery.build(lake.assets["bronze"], lake.catalog)
    with pytest.raises(wave.WaveError, match="main has moved"):
        wave.adopt(lake.catalog, "w", {"bronze": done["receipt_sha256"]})
    assert lake.table("bronze")["2026-01-01"] == 5 and lake.catalog.branches() == {}


def test_a_carried_receipt_says_what_was_built(lake):
    refinery.build(lake.assets["bronze"], lake.catalog)
    lake.rows["2026-01-01"] = 5
    lake.source()
    refinery.build(lake.assets["bronze"], lake.catalog, partitions=["2026-01"])
    assert json.dumps(lake.receipt("bronze")["built"]) == '["2026-01"]'
