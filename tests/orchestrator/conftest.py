"""A lakehouse of four tables: bronze reads files, silver and monthly read month by month, total reads everything."""

from __future__ import annotations

import json
import shutil
from datetime import UTC, datetime

import duckdb
import pytest

from metron import refinery, sources
from metron.catalog import Catalog
from metron.contract import load
from metron.delivery import Delivery
from metron.orchestrator import Orchestrator, survey

NOW = datetime(2026, 4, 15, 12)
TOML = '''id = "{id}"
title = "{id}"
version = 1
key = ["day"]
{origin}
[[columns]]
name = "day"
type = "date"
[[columns]]
name = "v"
type = "integer"
[checks]
max_drift = 1
max_quarantine_ratio = {ratio}
min_rows = 0
{more}
'''
MONTHS = '[partitions]\ncolumn = "day"\nby = "month"\nstart = "2026-01"\n'
FILE = '[source]\npath = "rows.csv"\nformat = "csv"'
KEYS = ["2026-01", "2026-02", "2026-03", "2026-04"]


class Lake:
    def __init__(self, home):
        self.home, self.catalog = home, Catalog(home / "lake")
        self.now, self.built, self.fetched, self.events, self.ids = 1e9, [], 0, [], []
        self.rows = {f"2026-0{m}-0{d}": m * 10 + d for m in (1, 2, 3, 4) for d in (1, 2)}

    def define(self, name, origin, sql=None, more="", ratio=0):
        path = self.home / "assets" / name
        path.mkdir(parents=True, exist_ok=True)
        (path / "asset.toml").write_text(TOML.format(id=name, origin=origin, more=more, ratio=ratio))
        if sql:
            (path / "transform.sql").write_text(sql)
        self.ids = sorted({*self.ids, name})
        self.source()

    def source(self):
        for name in self.ids:
            path = self.home / "assets" / name
            if "rows.csv" in (path / "asset.toml").read_text():
                (path / "rows.csv").write_text("day,v\n" + "".join(f"{d},{v}\n" for d, v in self.rows.items()))

    def remove(self, name):
        shutil.rmtree(self.home / "assets" / name)
        self.ids.remove(name)

    @property
    def assets(self):
        return {name: load(self.home / "assets" / name) for name in self.ids}

    def orchestrator(self, **options):
        return Orchestrator(self.catalog, lambda: self.assets, Delivery(self.catalog, send=self.events.append),
                            clock=lambda: self.now, **options)

    def tick(self, **options):
        """What happened, and which (asset, partitions) were really built."""
        self.built, self.fetched = [], 0
        happened = self.orchestrator(**options).tick()
        return happened, self.built

    def states(self, name):
        loop = self.orchestrator()
        return {k: c.state for k, c in survey(self.assets, self.catalog, loop.ledger)[name].items()}

    def table(self, name):
        return dict(duckdb.connect().execute(f"SELECT day::VARCHAR, v FROM '{self.catalog.path(name)}'").fetchall())

    def receipt(self, name):
        return json.loads(self.catalog.path(name).with_name("receipt.json").read_text())


@pytest.fixture
def frozen(monkeypatch):
    """Every ``datetime.now`` in the code under test is the middle of April 2026."""
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(*NOW.timetuple()[:6], tzinfo=UTC) if tz else cls(*NOW.timetuple()[:6])
    from metron import cli
    from metron.orchestrator import backfill, loop, planner, remote
    for module in (refinery, planner, loop, backfill, remote, cli):
        monkeypatch.setattr(module, "datetime", Clock)


@pytest.fixture
def lake(tmp_path, monkeypatch, frozen):
    found = Lake(tmp_path)
    produce, fetch = refinery.produce, sources.fetch

    def counted(asset, catalog, plan, *rest):
        found.built.append((asset.id, list(plan.partitions)))
        return produce(asset, catalog, plan, *rest)

    def fetched(*arguments):
        found.fetched += 1
        return fetch(*arguments)

    monkeypatch.setattr(refinery, "produce", counted)
    monkeypatch.setattr(sources, "fetch", fetched)
    same = MONTHS + 'same = ["ups"]\n'
    found.define("bronze", FILE, more=MONTHS)
    found.define("silver", '[inputs]\nups = "bronze"', "SELECT day, v * 2 AS v FROM ups", more=same)
    found.define("monthly", '[inputs]\nups = "silver"', "SELECT min(day) AS day, sum(v) AS v FROM ups "
                 "GROUP BY date_trunc('month', day)", more=same)
    found.define("total", '[inputs]\nups = "silver"', "SELECT min(day) AS day, sum(v) AS v FROM ups")
    return found
