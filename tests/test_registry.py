"""METRON-INV-04: a breaking change needs a version bump and a crosswalk that works in both directions.

The tests named ``ported`` carry over what tests/unit/kb/test_schema_registry.py in Noesis asks of its registry, where
it applies to tables.
"""

from __future__ import annotations

import json

import duckdb
import pytest
from test_refinery import NOW

from metron.catalog import Catalog, CatalogError
from metron.cli import main
from metron.contract import load
from metron.refinery import Refused, build
from metron.registry import Registry, RegistryError

ROWS = "id,amount,origin\n1,1234.5,a\n2,,b\n3,0.1,\n"
OLD = {"id": "integer", "amount": ("number", "EUR"), "origin": "text"}
KILO = {"id": "integer", "amount": ("number", "1000 EUR"), "origin": "text"}
KILO_WALK = """reason = "in thousands now"
forward.amount = "amount / 1000"
reverse.amount = "amount * 1000"
"""


@pytest.fixture
def lab(tmp_path):
    class Lab:
        catalog = Catalog(tmp_path / "lake")
        registry = Registry(catalog)
        home = tmp_path / "assets/demo"
        hour = 0

        def define(self, version, columns, key=("id",), sql="SELECT * FROM raw", **walks):
            (self.home / "crosswalks").mkdir(parents=True, exist_ok=True)
            (self.home / "rows.csv").write_text(ROWS)
            (self.home / "transform.sql").write_text(sql)
            text = f'id = "demo"\ntitle = "Demo"\nversion = {version}\nkey = {json.dumps(list(key))}\n' \
                   '[source]\npath = "rows.csv"\nformat = "csv"\n'
            text += '[checks]\nmay_leave_out = "these tests are about versions"\n'
            for name, kind in columns.items():
                kind, unit = kind if isinstance(kind, tuple) else (kind, None)
                text += f'[[columns]]\nname = "{name}"\ntype = "{kind}"\n' + (f'unit = "{unit}"\n' if unit else "")
            (self.home / "asset.toml").write_text(text)
            for name, body in walks.items():
                (self.home / "crosswalks" / (name.strip("_").replace("_", "-") + ".toml")).write_text(body)
            return load(self.home)

        def run(self, *arguments, **options):
            self.hour += 1
            return build(self.define(*arguments, **options), self.catalog, now=NOW.replace(hour=self.hour))

        def converted(self, **options):
            target = tmp_path / "converted.parquet"
            self.registry.convert("demo", target, **options)
            return duckdb.execute(f"FROM '{target}'").fetchall()

    return Lab()


def test_ported_a_registered_schema_never_changes_and_is_registered_once(lab):
    lab.run(1, OLD)
    lab.run(1, OLD, sql="SELECT * FROM raw WHERE id::INTEGER < 3")
    assert [s["id"] for s in lab.registry.schemas("demo")] == ["demo@1.0"]
    for statement in ("UPDATE schemas SET schema = '{}'", "DELETE FROM schemas"):
        with pytest.raises(CatalogError, match="never changes"), lab.catalog.database(write=True) as db:
            db.execute(statement)


def test_ported_a_compatible_change_is_a_revision_and_the_newest_is_found(lab):
    lab.run(1, OLD)
    more = OLD | {"note": "text"}
    lab.run(1, more, sql="SELECT *, 'x' AS note FROM raw")
    assert [s["id"] for s in lab.registry.schemas("demo")] == ["demo@1.0", "demo@1.1"]
    assert [c["name"] for c in lab.registry.schema("demo", 1)["columns"]] == list(more)
    with pytest.raises(RegistryError, match="no published schema of version 7"):
        lab.registry.schema("demo", 7)
    # An old snapshot in the shape of the newest revision.
    assert lab.converted(as_of="2026-12-20T01:30:00")[0] == (1, 1234.5, "a", None)


@pytest.mark.parametrize(("columns", "key", "words"), [
    ({"id": "integer", "amount": ("number", "EUR")}, ("id",), "column origin is gone"),
    (OLD | {"amount": ("integer", "EUR")}, ("id",), "from number to integer"),
    (OLD | {"amount": ("number", "USD")}, ("id",), "from EUR to USD"),
    (OLD, ("id", "origin"), "the key changes"),
])
def test_ported_a_breaking_change_is_refused_without_a_version_and_without_a_crosswalk(lab, columns, key, words):
    lab.run(1, OLD, sql="SELECT * FROM raw WHERE id::INTEGER < 3")
    before = lab.catalog.manifest("demo")
    for version, needs in ((1, "raise the version"), (2, "crosswalks/1-2.toml is missing")):
        with pytest.raises(Refused, match=f"{words}.*{needs}"):
            lab.run(version, columns, key, "SELECT * FROM raw WHERE id::INTEGER < 3")
    assert lab.catalog.manifest("demo") == before and len(lab.registry.schemas("demo")) == 1


def test_the_catalog_itself_refuses_a_break_that_nobody_checked(lab):
    lab.run(1, OLD)
    entry = lab.catalog.snapshot("demo")
    for version, words in ((2, "no crosswalk is registered"), (0, "goes back")):
        with pytest.raises(CatalogError, match=words):
            lab.catalog.publish("demo", entry | {"schema": lab.define(version, KILO).schema()})


def test_a_version_does_not_go_back(lab):
    lab.run(2, OLD)
    with pytest.raises(Refused, match="goes back from 2 to 1"):
        lab.run(1, OLD)


@pytest.mark.parametrize(("walk", "words"), [
    ("", "a reason is needed"),
    ("reason = 1", "a reason is needed"),
    ("reason = 'x'\nfactor = 3", "unknown entry factor"),
    ("reason = 'x'\nforward = 3", "forward and reverse are"),
    ("reason = 'x'", "forward does not say how to get amount"),
    ("reason = 'x'\nforward.amount = 'amount / 1000'", "reverse does not say how to get amount back"),
    (KILO_WALK + "forward.total = '1'", "version 2 has no column total"),
    (KILO_WALK + "reverse.total = '1'", "version 1 has no column total"),
    (KILO_WALK.replace("amount /", "price /"), "forward: .*price"),
    (KILO_WALK.replace("* 1000", "* 100"), "2 rows do not get their amount back"),
    (KILO_WALK + "forward.id = 'nullif(id, 2)'", "1 rows get no id"),
    (KILO_WALK + "forward.origin = \"CASE id WHEN 2 THEN error('no') ELSE origin END\"", "fails on the current table"),
    ("reason = ", "1-2.toml: "),
])
def test_ported_a_wrong_crosswalk_is_refused(lab, walk, words):
    lab.run(1, OLD)
    with pytest.raises(Refused, match=words):
        lab.run(2, KILO, _1_2=walk)
    assert lab.registry.crosswalks("demo") == {}


def test_ported_a_migration_goes_there_and_back_and_the_original_stays(lab):
    lab.run(1, OLD)
    path = lab.catalog.path("demo")
    original = path.read_bytes()
    lab.run(2, KILO, sql="SELECT id, amount::DOUBLE / 1000 AS amount, origin FROM raw", _1_2=KILO_WALK)
    renamed = {"id": "integer", "total": ("number", "1000 EUR")}
    lab.run(3, renamed, sql="SELECT id, amount::DOUBLE / 1000 AS total FROM raw",
            _2_3="reason = 'a better name'\nlossy = ['origin']\nforward.total = 'amount'\nreverse.amount = 'total'\n")
    # The oldest snapshot in the newest form, and the newest for a reader who still wants the oldest.
    assert lab.converted(as_of="2026-12-20T01:30:00") == [(1, 1.2345), (2, None), (3, pytest.approx(0.0001))]
    assert lab.converted(version=1) == [(1, pytest.approx(1234.5), None), (2, None, None), (3, pytest.approx(0.1), None)]
    assert path.read_bytes() == original and set(lab.registry.crosswalks("demo")) == {(1, 2), (2, 3)}


def test_two_columns_may_change_places(lab):
    lab.run(1, {"id": "integer", "a": ("integer", "m"), "b": ("integer", "km")}, sql="SELECT id, id AS a, 9 AS b FROM raw")
    swap = "forward.a = 'b'\nforward.b = 'a'\nreverse.a = 'b'\nreverse.b = 'a'\n"
    lab.run(2, {"id": "integer", "a": ("integer", "km"), "b": ("integer", "m")}, sql="SELECT id, 9 AS a, id AS b FROM raw",
            _1_2="reason = 'they were mixed up'\n" + swap)
    assert lab.converted(version=1) == [(1, 1, 9), (2, 2, 9), (3, 3, 9)]


def test_ported_a_failed_conversion_leaves_nothing(lab, tmp_path):
    lab.run(1, OLD | {"part": "integer"}, ("id", "part"), "SELECT * FROM raw, (VALUES (1), (2)) AS parts(part)")
    lab.run(2, OLD, ("id",), _1_2="reason = 'no parts'\nlossy = ['part']\n")
    with pytest.raises(RegistryError, match="3 keys appear more than once"):
        lab.converted(as_of="2026-12-20T01:30:00")
    assert not list(tmp_path.glob("*converted*"))


def test_a_crosswalk_can_be_corrected_until_its_version_is_published(lab):
    lab.run(1, OLD)
    asset = lab.define(2, KILO, _1_2=KILO_WALK.replace("in thousands", "in thousand"))
    before = lab.catalog.manifest("demo")
    assert lab.registry.problems(asset, before, register=False) == [] and not lab.registry.crosswalks("demo")
    assert lab.registry.problems(asset, before) == []
    lab.run(2, KILO, sql="SELECT id, amount::DOUBLE / 1000 AS amount, origin FROM raw", _1_2=KILO_WALK)
    assert lab.registry.crosswalks("demo")[1, 2]["reason"] == "in thousands now"
    with pytest.raises(CatalogError, match="never changes"), lab.catalog.database(write=True) as db:
        db.execute("UPDATE crosswalks SET body = '{}'")


def test_a_breaking_change_on_a_branch_is_checked_against_main(lab):
    lab.run(1, OLD)
    lab.catalog.create("trial")
    trial = lab.catalog.on("trial")
    with pytest.raises(Refused, match="missing"):
        build(lab.define(2, KILO), trial)
    asset = lab.define(2, KILO, sql="SELECT id, amount::DOUBLE / 1000 AS amount, origin FROM raw", _1_2=KILO_WALK)
    build(asset, trial)
    assert [s["id"] for s in lab.registry.schemas("demo")] == ["demo@1.0"]
    lab.catalog.promote("trial")
    assert [s["id"] for s in lab.registry.schemas("demo")] == ["demo@1.0", "demo@2.0"]


def test_the_registry_commands(lab, tmp_path, capsys):
    lab.run(1, OLD)
    common = ["--root", str(lab.catalog.root), "--assets", str(tmp_path / "assets"), "registry"]
    assert main([*common, "check"]) == 0
    lab.define(2, KILO)
    assert main([*common, "check"]) == 1 and "demo: column amount changes its unit" in capsys.readouterr().out
    lab.run(2, KILO, sql="SELECT id, amount::DOUBLE / 1000 AS amount, origin FROM raw", _1_2=KILO_WALK)
    capsys.readouterr()
    assert main([*common, "list"]) == 0
    listed = capsys.readouterr().out
    assert "demo@2.0" in listed and "crosswalk 1 to 2: in thousands now" in listed
    assert main([*common, "show", "demo", "--version", "1"]) == 0
    assert json.loads(capsys.readouterr().out)["version"] == 1
    assert main([*common, "convert", "demo", "--version", "1", "--output", str(tmp_path / "old.parquet")]) == 0
    assert "3 rows" in capsys.readouterr().out
