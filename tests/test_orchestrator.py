"""The loop builds what is due, and nothing published is forgotten when storage or messaging is down."""

from __future__ import annotations

import json
import signal
import subprocess
import sys
import time

import pytest
from test_refinery import ASSET, GOOD

from metron.catalog import Catalog, CatalogError
from metron.cli import main
from metron.contract import ContractError, load
from metron.delivery import Bucket, Delivery
from metron.orchestrator import Orchestrator


class FakeS3:
    def __init__(self):
        self.objects, self.order, self.down = {}, [], False

    def upload_file(self, path, bucket, key, ExtraArgs):
        if self.down:
            raise ConnectionError("no storage")
        with open(path, "rb") as stream:
            self.objects[key] = stream.read()
        self.order.append(key)


@pytest.fixture
def lab(tmp_path):
    class Lab:
        catalog, s3, events, now = Catalog(tmp_path / "out"), FakeS3(), [], 1e9
        broker_down = False

        def write(self, rows=GOOD, extra=""):
            home = tmp_path / "assets"
            home.mkdir(exist_ok=True)
            (home / "data.csv").write_text(rows)
            (home / "asset.toml").write_text(
                ASSET.format(version=1, type="number", unit="EUR", ratio=0, amount="amount") + extra)
            return load(home)

        def send(self, event):
            if self.broker_down:
                raise ConnectionError("no broker")
            self.events.append(event)

        def orchestrator(self, **options):
            return Orchestrator(self.catalog, lambda: {"demo": load(tmp_path / "assets")},
                                Delivery(self.catalog, Bucket("lake", None, "", self.s3), self.send),
                                clock=lambda: self.now, **options)
    found = Lab()
    found.write()
    return found


def test_a_table_is_built_when_due_copied_and_announced(lab):
    assert "published, 3 rows" in lab.orchestrator().tick()["demo"]
    [event] = lab.events
    assert event["data"] == f"s3://lake/demo/snapshots/{event['snapshot_id']}/data.parquet" and event["rows"] == 3
    assert lab.s3.order[-1] == "demo/current_manifest.json"          # after everything it names
    assert json.loads(lab.s3.objects["demo/current_manifest.json"])["current"] == event["snapshot_id"]
    lab.now += 59 * 60
    assert lab.orchestrator().tick() == {}                            # also after a restart
    lab.now += 60
    assert lab.orchestrator().tick()["demo"].startswith("unchanged")
    assert len(lab.events) == 1                                       # nothing new, nothing to announce


def test_an_outage_delays_the_delivery_and_loses_nothing(lab):
    lab.s3.down = True
    assert "not delivered: no storage" in lab.orchestrator().tick()["demo"]
    assert not lab.events                                             # never announce what is not there
    lab.s3.down, lab.broker_down = False, True
    assert "not delivered: no broker" in lab.orchestrator().tick()["demo"]
    time.sleep(1.1)                                                   # snapshot names have seconds
    lab.write(GOOD + "4,2026-01-04,7\n")
    lab.now += 3600
    lab.orchestrator().tick()
    lab.broker_down = False
    assert lab.orchestrator().tick()["demo"] == "2 delivered"
    assert [event["rows"] for event in lab.events] == [3, 4]


def test_the_manifest_in_the_bucket_never_names_a_missing_snapshot(lab):
    lab.s3.down = True
    lab.orchestrator().tick()
    time.sleep(1.1)
    lab.write(GOOD + "4,2026-01-04,7\n")
    lab.now += 3600
    lab.s3.down = False
    lab.orchestrator().tick()
    assert lab.s3.order.count("demo/current_manifest.json") == 1 and lab.s3.order[-1] == "demo/current_manifest.json"
    manifest = json.loads(lab.s3.objects["demo/current_manifest.json"])
    assert all(f"demo/snapshots/{entry['snapshot_id']}/data.parquet" in lab.s3.objects for entry in manifest["history"])


def test_a_refused_table_is_not_announced(lab):
    lab.write("id,day,amount\n1,2026-01-01,no number\n")
    assert "was not published" in lab.orchestrator().tick()["demo"]
    assert not lab.events and not lab.s3.objects


def test_the_schedule_of_an_asset(lab):
    lab.write(extra="[schedule]\nevery_minutes = 10\n")
    lab.orchestrator().tick()
    lab.now += 601
    assert "demo" in lab.orchestrator().tick()
    with pytest.raises(ContractError):
        lab.write(extra="[schedule]\nevery_minutes = 0\n")


def test_one_orchestrator_per_lakehouse_and_it_stops_on_sigterm(lab, tmp_path):
    common = ["--assets", str(tmp_path / "assets"), "--root", str(lab.catalog.root)]
    process = subprocess.Popen([sys.executable, "-m", "metron.cli", *common, "orchestrate"], stdout=subprocess.PIPE, text=True)
    try:
        assert "published, 3 rows" in process.stdout.readline()
        with pytest.raises(CatalogError):
            lab.orchestrator().run(once=True)
        while main([*common, "alive"]):
            time.sleep(0.05)
        process.send_signal(signal.SIGTERM)
        assert process.wait(10) == 0
    finally:
        process.kill()
    assert main([*common, "alive", "--within", "0"]) == 1
    assert main([*common, "orchestrate", "--once"]) == 0
