"""The shared monitors: an alert opens once, is sent until it arrived, and closes."""

import json
from datetime import UTC, datetime, timedelta

import pytest

from metron import monitors
from metron.catalog import Catalog
from metron.contract import load
from metron.orchestrator import Ledger
from metron.refinery import build

TOML = """id = "demo"\ntitle = "x"\nversion = 1\nkey = ["id"]\n[source]\npath = "rows.csv"\nformat = "csv"
[[columns]]\nname = "id"\ntype = "integer"\n[[columns]]\nname = "amount"\ntype = "number"\n[checks]\nmax_drift = 1\n"""
START = datetime(2026, 1, 1, tzinfo=UTC)
ALL = {"asset": "demo", "max_age_hours": 24, "max_row_delta": 0.1, "max_drift": 0.2}


class Table:
    def __init__(self, home):
        self.home, self.lake, self.sent, self.down = home, Catalog(home / "lake"), [], False
        (home / "asset.toml").write_text(TOML)

    def publish(self, count, shift=0, hours=0):
        (self.home / "rows.csv").write_text("id,amount\n" + "".join(f"{n},{n % 50 + shift}\n" for n in range(count)))
        self.asset = load(self.home)
        build(self.asset, self.lake, now=START + timedelta(hours=hours))

    def send(self, event):
        if self.down:
            raise OSError("no network")
        self.sent.append((event["watched"], event["state"]))

    def watch(self, hours=0, monitor=ALL):
        return monitors.watch([monitor], {"demo": self.asset}, self.lake, Ledger(self.lake.root), self.send,
                              START + timedelta(hours=hours))


@pytest.fixture
def table(tmp_path):
    return Table(tmp_path)


def test_an_old_table_opens_one_alert_and_a_new_run_closes_it(table):
    table.publish(100)
    assert table.watch(23) == {}
    assert table.watch(25) == {"demo": "alert: its last good run is more than 24 hours old"}
    assert table.watch(26) == table.watch(30) == {} and table.sent == [("freshness", "OPEN")]
    table.publish(101, hours=31)
    assert "alert over" in table.watch(31)["demo"]
    assert table.sent == [("freshness", "OPEN"), ("freshness", "CLOSED")]
    assert json.loads((table.lake.root / monitors.STATE).read_text()) == {}


def test_a_run_that_found_nothing_new_keeps_a_table_fresh(table):
    table.publish(100)
    ledger = Ledger(table.lake.root)
    ledger.attempted("demo", (START + timedelta(hours=20)).timestamp(), "", None)
    ledger.checked("demo", (START + timedelta(hours=20)).timestamp())
    assert table.watch(40) == {} and table.watch(45) != {}


@pytest.mark.parametrize(("count", "shift", "watched"), [(1000, 0, []), (1090, 0, []), (1200, 0, ["rows"]), (850, 0, ["rows"]),
                                                         (1000, 5, []), (1000, 20, ["drift:amount"])])
def test_size_and_distribution(table, count, shift, watched):
    table.publish(1000)
    assert table.watch() == {}
    table.publish(count, shift, hours=1)
    table.watch(1)
    assert table.sent == [(what, "OPEN") for what in watched]


def test_an_alert_that_could_not_be_sent_is_sent_later(table):
    table.publish(100)
    table.down = True
    assert "alert not delivered" in table.watch(25)["demo"]
    table.down = False
    assert table.watch(26) == {} and table.sent == [("freshness", "OPEN")]


def test_an_alert_ends_with_its_monitor(table):
    table.publish(100)
    table.watch(25)
    assert "alert over" in monitors.watch([], {}, table.lake, Ledger(table.lake.root), table.send, START)["demo"]


def test_a_table_that_was_never_published(table):
    table.publish(100)
    other = Catalog(table.home / "other")
    assert monitors.look(ALL, table.asset, other, Ledger(other.root), START) == {"freshness": "it was never published"}
