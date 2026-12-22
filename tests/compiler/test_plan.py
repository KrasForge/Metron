"""``metron plan``: a change of one definition, and everything it reaches and does not reach."""

import json
import re

import pytest

from metron.catalog import Catalog
from metron.cli import main
from metron.compiler import code_sha256, downstream, order
from metron.contract import ContractError, load
from metron.refinery import build

# bronze -> prices, names -> gold -> report: a diamond. "other" reads bronze too, but none of its price.
ASSETS = {
    "bronze": (
        '[source]\npath = "rows.csv"\nformat = "csv"',
        "id integer key, price integer EUR, label text, city text",
        None,
    ),
    "prices": (
        '[inputs]\nups = "bronze"',
        "id integer key, net number EUR, city text",
        "SELECT id, price * 0.8 AS net, city FROM ups",
    ),
    "names": (
        '[inputs]\nups = "bronze"',
        "id integer key, title text",
        "SELECT id, upper(label) AS title FROM ups",
    ),
    "gold": (
        '[inputs]\nprices = "prices"\nnames = "names"',
        "id integer key, title text, total number EUR, city text",
        "WITH p AS (SELECT * FROM prices) SELECT p.id, n.title, sum(net) AS total, max(city) AS city "
        + "FROM p JOIN names n USING (id) GROUP BY p.id, n.title",
    ),
    "report": (
        '[inputs]\ngold = "gold"',
        "title text key, revenue number EUR, cities integer",
        "SELECT title, sum(total) AS revenue, count(DISTINCT city) AS cities FROM gold GROUP BY title",
    ),
    "other": (
        '[inputs]\nups = "bronze"',
        "city text key, n integer",
        "SELECT city, count(*) AS n FROM ups GROUP BY city",
    ),
}
CONSUMERS = {
    "statistics": ("report", 'name = "revenue"\ntype = "number"\nunit = "EUR"'),
    "map": ("other", 'name = "n"\ntype = "integer"'),
    "labels": ("report", 'name = "title"'),
}


def write(root, name, origin=None, columns=None, sql=None, version=1):
    was = ASSETS[name]
    origin, columns, sql = origin or was[0], columns or was[1], sql or was[2]
    text = [f'id = "{name}"\ntitle = "{name}"\nversion = {version}']
    items = [c.split() for c in columns.split(", ")]
    text.append(f"key = {json.dumps([c[0] for c in items if 'key' in c])}\n{origin}")
    for column, kind, *rest in items:
        unit = "".join(f'\nunit = "{word}"' for word in rest if word != "key")
        text.append(f'[[columns]]\nname = "{column}"\ntype = "{kind}"{unit}')
    home = root / "assets" / name
    home.mkdir(parents=True, exist_ok=True)
    (home / "asset.toml").write_text("\n".join(text) + "\n")
    if sql:
        (home / "transform.sql").write_text(sql)


def bronze(root, old, new, version=2, forward="NULL", reverse=None):
    """Another bronze, with the crosswalk that lets it follow the first one."""
    write(root, "bronze", columns=ASSETS["bronze"][1].replace(old, new), version=version)
    was, now = old.split()[0], new.split()[0]
    back = f'[reverse]\n{was} = "{reverse}"' if reverse else f'lossy = ["{was}"]'
    (root / "assets/bronze/crosswalks").mkdir(exist_ok=True)
    (root / "assets/bronze/crosswalks/1-2.toml").write_text(
        f'reason = "a test"\n{"" if reverse else back}\n'
        f'[forward]\n{now} = "{forward}"\n{back if reverse else ""}\n'
    )


def assets(root):
    return {p.parent.name: load(p.parent) for p in sorted((root / "assets").glob("*/asset.toml"))}


@pytest.fixture
def here(tmp_path, monkeypatch):
    """The six assets, published, and three programs that read them."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("METRON_ASSETS", raising=False)
    monkeypatch.delenv("METRON_ROOT", raising=False)
    for name in ASSETS:
        write(tmp_path, name)
    (tmp_path / "assets/bronze/rows.csv").write_text("id,price,label,city\n1,10,a,X\n2,20,b,Y\n3,5,a,Y\n")
    (tmp_path / "consumers").mkdir()
    for name, (asset, column) in CONSUMERS.items():
        (tmp_path / f"consumers/{name}.toml").write_text(
            f'title = "{name}"\n[[reads]]\nasset = "{asset}"\n[[reads.columns]]\n{column}\n'
        )
    known = assets(tmp_path)
    for name in order(known):
        build(known[name], Catalog(tmp_path / "lakehouse"))
    return tmp_path


def planned(capsys, *arguments):
    capsys.readouterr()
    code = main(["plan", "--json", *arguments])
    return code, json.loads(capsys.readouterr().out)


def effects(found, part="affected"):
    return {
        (i["name"] if part == "consumers" else f"{i['asset']}.{i['column']}"): i["effect"]
        for i in found[part]
    }


PRICED = ("prices.net", "gold.total", "report.revenue")
PRICE = "price integer EUR"


def test_nothing_changed(here, capsys):
    code, found = planned(capsys)
    assert code == 0
    assert (found["changed"], found["affected"], found["consumers"], found["stale"]) == ([], [], [], [])
    assert found["assets"][-1]["asset"] == "report"


@pytest.mark.parametrize(
    ("column", "what"),
    [
        ("amount integer EUR", "is gone (renamed to amount?)"),
        ("price text EUR", "changes from integer to text"),
        ("price integer USD", "changes its unit from EUR to USD"),
    ],
)
def test_a_renamed_or_retyped_bronze_column_names_every_column_and_consumer_below_it_and_no_other(
    here, capsys, column, what
):
    if "USD" in column:
        bronze(here, PRICE, column)
    else:
        bronze(here, PRICE, column, forward="price", reverse=column.split()[0])
    code, found = planned(capsys)
    assert code == 1
    assert effects(found) == dict.fromkeys(PRICED, "breaks")
    assert effects(found, "consumers") == {"statistics": "breaks"}
    assert found["stale"] == ["bronze", "prices", "gold", "report"]
    assert all(i["how"] == "direct" for i in found["affected"])
    assert {(c["asset"], c["column"], c["what"]) for i in found["affected"] for c in i["because"]} == {
        ("bronze", "price", what)
    }
    # The build agrees where it can: a column that is gone, and text that is multiplied, stop "prices" only.
    fails = [p["asset"] for p in found["problems"]]
    assert fails == ([] if "USD" in column else ["prices"])


def test_a_rename_that_the_sql_below_follows_breaks_nothing(here, capsys):
    bronze(here, PRICE, "amount integer EUR", forward="price", reverse="amount")
    write(here, "prices", sql="SELECT id, amount * 0.8 AS net, city FROM ups")
    code, found = planned(capsys)
    assert code == 0
    assert set(effects(found).values()) == {"recompute"}
    assert "names.title" not in effects(found)
    assert "other" not in found["stale"]


def test_a_wider_type_is_widened_not_broken(here, capsys):
    write(here, "bronze", columns=ASSETS["bronze"][1].replace(PRICE, "price number EUR"))
    code, found = planned(capsys)
    assert code == 0
    assert effects(found) == dict.fromkeys(PRICED, "widened")


def test_a_column_used_only_in_a_filter_reaches_every_column(here, capsys):
    write(here, "names", sql="SELECT id, upper(label) AS title FROM ups WHERE city <> 'Z'")
    catalog = Catalog(here / "lakehouse")
    # Published again, with rows that differ, so the filter is part of the published definition.
    (here / "assets/bronze/rows.csv").write_text(
        "id,price,label,city\n1,10,a,X\n2,20,b,Y\n3,5,c,Z\n4,1,d,X\n"
    )
    for name in order(assets(here)):
        build(assets(here)[name], catalog)
    bronze(here, "city text", "town text", forward="city", reverse="town")
    _, found = planned(capsys)
    named = {i["column"]: i["how"] for i in found["affected"] if i["asset"] == "names"}
    assert named == {"id": "influence", "title": "influence"}
    # "other" groups by it: its count reads no column, but its rows change.
    assert effects(found)["other.n"] == "breaks"
    assert effects(found, "consumers")["map"] == "breaks"


def test_changed_sql_is_recomputed_below_and_changed_layout_is_not_a_change(here, capsys):
    write(here, "names", sql="-- the title\nselect id,\n  upper(label) as title\nfrom ups")
    assert planned(capsys)[1]["stale"] == []
    write(here, "names", sql="SELECT id, lower(label) AS title FROM ups")
    code, found = planned(capsys)
    assert code == 0
    assert [c["what"] for c in found["changed"]] == ["the SQL changes"]
    assert found["stale"] == ["names", "gold", "report"]
    assert effects(found, "consumers") == {"statistics": "recompute", "labels": "recompute"}


def test_a_changed_source_and_a_receipt_without_a_definition(here, capsys):
    for path in (here / "lakehouse").glob("*/snapshots/*/receipt.json"):
        receipt = json.loads(path.read_text())
        del receipt["definition"]
        path.write_text(json.dumps(receipt))
    assert planned(capsys)[1]["stale"] == []
    write(here, "names", columns="id integer key, title text shout")
    assert [c["column"] for c in planned(capsys)[1]["changed"]] == ["title"]
    write(here, "names", sql="SELECT id, lower(label) AS title FROM ups")
    assert [c["what"] for c in planned(capsys)[1]["changed"]] == ["the SQL or the source changes"]


def test_a_changed_source_reaches_everything(here, capsys):
    write(here, "bronze", origin='[source]\npath = "new.csv"\nformat = "csv"')
    _, found = planned(capsys)
    assert [c["what"] for c in found["changed"]] == ["the source changes"]
    assert len(found["stale"]) == len(ASSETS)


def test_sql_that_no_longer_returns_a_column_or_no_longer_runs(here, capsys):
    write(here, "names", sql="SELECT id, label FROM ups")
    code, found = planned(capsys, "--select", "names")
    assert code == 1
    assert effects(found) == {"names.title": "breaks"}
    write(here, "names", sql="SELECT id, title FROM ups")
    code, found = planned(capsys)
    assert code == 1
    assert effects(found)["names.id"] == "breaks"
    assert "prices.net" not in effects(found)
    assert [p["asset"] for p in found["problems"]] == ["names"]


def test_lineage_that_is_unknown_is_affected_and_says_so(here, capsys):
    write(here, "prices", sql="SELECT id, COLUMNS('^price$') * 0.8 AS net, city FROM ups")
    build(load(here / "assets/prices"), Catalog(here / "lakehouse"))
    bronze(here, "label text", "label text shout")
    _, found = planned(capsys)
    reach = {i["column"]: i["how"] for i in found["affected"] if i["asset"] == "prices"}
    assert reach == {"id": "unknown", "net": "unknown", "city": "unknown"}
    main(["plan"])
    assert "origins unknown, treat every column as affected" in capsys.readouterr().out


def test_a_renamed_key_column_does_not_name_columns_that_do_not_use_it(here, capsys):
    bronze(here, "id integer key", "number integer key", forward="id", reverse="number")
    code, found = planned(capsys)
    assert code == 1
    assert "gold.id" in effects(found)
    assert not {"prices.net", "names.title", "other.city", "other.n"} & set(effects(found))


def test_another_key_reaches_every_reader(here, capsys):
    columns = ASSETS["bronze"][1].replace("label text", "label text key")
    write(here, "bronze", columns=columns, version=2)
    _, found = planned(capsys)
    assert {"asset": "bronze", "column": "*", "what": "the key changes", "effect": "breaks"} in found[
        "changed"
    ]
    assert effects(found)["other.n"] == "breaks"


def test_a_breaking_change_needs_the_consent_of_the_registry(here, capsys):
    write(here, "report", columns="title text key, revenue number EUR, cities number")
    assert planned(capsys)[0] == 0
    write(here, "report", columns="title text key, revenue text EUR, cities integer")
    code, found = planned(capsys)
    assert code == 1
    assert "raise the version" in found["problems"][0]["what"]
    write(here, "report", columns="title text key, revenue text EUR, cities integer", version=2)
    assert "crosswalks/1-2.toml is missing" in planned(capsys, "--select", "report")[1]["problems"][0]["what"]
    # With one it may be published. Nothing below or outside reads the column then, so nothing breaks.
    (here / "consumers/statistics.toml").unlink()
    (here / "assets/report/crosswalks").mkdir()
    (here / "assets/report/crosswalks/1-2.toml").write_text(
        'reason = "a test"\n[forward]\nrevenue = "revenue"\n[reverse]\nrevenue = "revenue"\n'
    )
    assert planned(capsys)[0] == 0


def test_select_shows_a_part_and_keeps_the_causes(here, capsys):
    bronze(here, PRICE, "amount integer EUR", forward="price", reverse="amount")
    code, found = planned(capsys, "--select", "gold+")
    assert (code, [a["asset"] for a in found["assets"]]) == (1, ["gold", "report"])
    assert effects(found) == {"gold.total": "breaks", "report.revenue": "breaks"}
    assert planned(capsys, "--select", "other")[0] == 0
    assert main(["plan", "--select", "nothing"]) == 2


def test_consumers_are_checked_against_the_tables(here, capsys):
    path = here / "consumers/statistics.toml"
    text = path.read_text()
    for old, new, effect in (
        ('"number"', '"integer"', "widened"),
        ('"number"', '"date"', "breaks"),
        ('"EUR"', '"USD"', "breaks"),
        ('"revenue"', '"gone"', "breaks"),
        ('"report"', '"no_table"', "breaks"),
    ):
        path.write_text(text.replace(old, new))
        code, found = planned(capsys)
        assert effects(found, "consumers") == {"statistics": effect}
        assert code == (effect == "breaks")
    path.write_text(text.replace("type", "typ"))
    assert main(["plan"]) == 2


def test_without_published_tables_it_prints_the_graph(here, capsys):
    capsys.readouterr()
    assert main(["--root", "empty", "plan"]) == 0
    out = capsys.readouterr().out
    assert re.search(r"net +<- bronze\.price\n", out)
    assert re.search(r"every column +is influenced by names\.id, names\.title, prices\.id\n", out)
    assert "Nothing breaks" in out


def test_the_text_names_the_break(here, capsys):
    bronze(here, PRICE, "amount integer EUR", forward="price", reverse="amount")
    capsys.readouterr()
    assert main(["plan"]) == 1
    out = capsys.readouterr().out
    assert re.search(r"statistics reads report\.revenue +breaks +direct +bronze\.price is gone", out)
    assert "prices cannot be built" in out


def test_circles_unknown_inputs_and_unreadable_definitions_are_errors(here, capsys):
    write(here, "names", origin='[inputs]\nups = "report"', sql="SELECT 1 AS id, title FROM ups")
    assert main(["plan"]) == 2
    assert re.search(r"circle: .*report -> names|circle: .*names -> gold", capsys.readouterr().err)
    write(here, "names", origin='[inputs]\nups = "nowhere"')
    assert main(["plan"]) == 2
    assert "names reads nowhere, which no definition describes" in capsys.readouterr().err
    write(here, "names")
    (here / "assets/other/asset.toml").write_text("id = 3")
    assert main(["plan"]) == 2


def test_order_and_downstream(here):
    known = assets(here)
    ordered = order(known)
    assert all(ordered.index(i) < ordered.index(key) for key in known for i in known[key].inputs.values())
    assert ordered == order(dict(reversed(known.items())))
    assert downstream(known, ["names"]) == ["names", "gold", "report"]
    with pytest.raises(ContractError, match="unknown"):
        downstream(known, ["nothing"])


def test_the_code_digest_follows_the_meaning(here):
    def digest(sql, origin=None):
        write(here, "names", sql=sql, origin=origin)
        return code_sha256(load(here / "assets/names"))

    first = digest("SELECT id, upper(label) AS title FROM ups")
    assert digest("select id , upper( label ) title -- x\n/* y */ from ups;") == first
    assert digest("SELECT id, upper(label) AS title FROM ups WHERE id > 1") != first
    assert digest("SELECT id, upper(label) AS title FROM ups", '[inputs]\nups = "prices"') != first
    # DuckDB cannot serialize this one: the text counts, so a real change is never missed.
    pivot = "(PIVOT ups ON label USING sum(id))"
    assert digest(pivot) != digest(pivot.replace("sum", "max"))
