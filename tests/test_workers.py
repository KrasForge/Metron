"""Tables that do not read each other are built at the same time."""

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from metron.catalog import Catalog, CatalogError
from metron.cli import find
from metron.delivery import Delivery
from metron.orchestrator import Ledger, Orchestrator, loop

TOML = 'id = "{0}"\ntitle = "x"\nversion = 1\nkey = ["id"]\n{1}\n[[columns]]\nname = "id"\ntype = "integer"\n'


@pytest.fixture
def work(tmp_path):
    for name in ("a", "b", "c"):
        home = tmp_path / "assets" / name
        home.mkdir(parents=True)
        (home / "rows.csv").write_text("id\n1\n2\n")
        (home / "asset.toml").write_text(TOML.format(
            name, '[inputs]\na = "a"\nb = "b"' if name == "c" else '[source]\npath = "rows.csv"\nformat = "csv"'))
    (tmp_path / "assets/c/transform.sql").write_text("SELECT a.id FROM a JOIN b USING (id)")
    lake = Catalog(tmp_path / "lake")
    lake.init()
    return lambda workers: Orchestrator(lake, lambda: find([tmp_path / "assets"])[0], Delivery(lake), workers=workers)


def test_two_at_once_and_the_one_below_after_both(work, monkeypatch):
    together, order, real = threading.Barrier(2, timeout=20), [], loop.build

    def build(asset, *rest, **options):
        if asset.id != "c":
            together.wait()  # raises if the other one does not come
        found = real(asset, *rest, **options)
        order.append(asset.id)
        return found

    monkeypatch.setattr(loop, "build", build)
    assert all("published" in what for what in work(2).tick().values())
    assert order[-1] == "c" and len(order) == 3
    assert work(2).tick() == {}


def test_a_failure_stays_with_its_table(work, monkeypatch):
    real = loop.build

    def build(asset, *rest, **options):
        if asset.id == "a":
            raise OSError("no disk")
        return real(asset, *rest, **options)

    monkeypatch.setattr(loop, "build", build)
    found = work(3).tick()
    assert "failed: no disk" in found["a"] and "published" in found["b"] and "c" not in found


def test_at_least_one(work):
    with pytest.raises(CatalogError):
        work(0)


def test_a_ledger_made_by_many_at_once(tmp_path):
    for number in range(20):
        ledger, start = Ledger(tmp_path / str(number)), threading.Barrier(6, timeout=20)

        def use(name, ledger=ledger, start=start):
            start.wait()
            ledger.facts(name)
            ledger.begin(name, {name: []})
            return ledger.running()

        with ThreadPoolExecutor(6) as pool:
            assert all(pool.map(use, "abcdef"))
        assert len(ledger.running()) == 6
