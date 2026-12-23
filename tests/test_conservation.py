"""METRON-INV-02: each row that comes in is published or set aside, and a line that is no row counts too."""

from __future__ import annotations

import random

import duckdb
import pytest

from metron import refinery, sources
from metron.catalog import Catalog
from metron.cli import main
from metron.contract import ContractError, load
from metron.refinery import Refused, build

COLUMNS = '[[columns]]\nname = "id"\ntype = "integer"\n[[columns]]\nname = "day"\ntype = "date"\n' \
          '[[columns]]\nname = "note"\ntype = "text"\n'
ASSET = 'id = "demo"\ntitle = "Demo"\nversion = 1\nkey = ["id"]\n[source]\npath = "data"\nformat = "{form}"\n' \
        + COLUMNS + '[checks]\nmin_rows = 0\nmax_quarantine_ratio = {ratio}\n'


def define(home, data: bytes, sql=None, ratio=1.0, form="csv", more=""):
    home.mkdir(exist_ok=True)
    (home / "data").write_bytes(data)
    (home / "asset.toml").write_text(ASSET.format(ratio=ratio, form=form) + more)
    (home / "transform.sql").write_text(sql or "SELECT * FROM raw")
    return load(home)


def run(asset, catalog):
    """The receipt, the published rows and those set aside, also of a refused run."""
    try:
        receipt = build(asset, catalog)
        good = duckdb.execute(f"SELECT * FROM '{catalog.path('demo')}'").fetchall()
    except Refused as refused:
        receipt, good = refused.receipt, None
    bad = duckdb.execute("SELECT * FROM read_parquet(?)", [str(catalog.root / receipt["quarantine"]["file"])]
                         ).fetchall() if receipt["quarantine"] else []
    assert receipt["rows_in"] == receipt["rows"] + receipt["quarantined"]
    assert receipt["quarantined"] == len(bad) == sum(receipt["rules"].values())
    assert receipt["checks"]["conservation"]["passed"]
    return receipt, good, bad


@pytest.mark.parametrize(("line", "rule"), [
    (b"2,2026-01-02,x,y", "row:too_many_fields"), (b"2,2026-01-02", "row:too_few_fields"),
    (b"2,2026-01-02,caf\xe9", "row:not_utf8"), (b'2,2026-01-02,"x"y', "row:broken_quotes"),
    (b"# a remark", "row:too_few_fields"), (b"#2,2026-01-02,x", "id:not_integer"), (b"   ", "row:too_few_fields"),
    (b"2.5,2026-01-02,x", "id:not_integer"),
])
@pytest.mark.parametrize("place", [0, 1, 2])
def test_a_bad_line_is_set_aside_with_its_number(tmp_path, line, rule, place) -> None:
    lines = [b"1,2026-01-01,a", b"3,2026-01-03,c"]
    lines.insert(place, line)
    receipt, good, bad = run(define(tmp_path / "a", b"id,day,note\n" + b"\n".join(lines) + b"\n"), Catalog(tmp_path / "l"))
    assert [row[0] for row in good] == [1, 3] and receipt["rows_in"] == 3
    assert [row[:2] for row in bad] == [(rule, f"line {place + 2}")]
    if rule.startswith("row:"):
        assert bad[0][2] == line.decode("utf-8", "backslashreplace")


def test_an_open_quote_takes_all_lines_after_it_and_each_counts(tmp_path) -> None:
    data = b'id,day,note\n1,2026-01-01,a\n2,2026-01-02,"x\n3,2026-01-03,c\n\n4,2026-01-04,d\n'
    receipt, _, bad = run(define(tmp_path / "a", data), Catalog(tmp_path / "l"))
    assert receipt["rows"] == 1 and [row[:2] for row in bad] == [
        ("row:broken_quotes", f"line {n}") for n in (3, 4, 5, 6)]


def _generate(rng: random.Random) -> tuple[bytes, int]:
    """A CSV file, and the rows in it as counted while they are written."""
    newline = rng.choice(["\n", "\r\n"]).encode()
    lines, count = [b"id,day,note"], rng.randrange(0, 60)
    for n in range(count):
        note = rng.choice(["", "x", "#", '"a, ""b"""', '"two\nlines"', "'", " y ", "NULL", "é", "\\", "tab\t", "a\x00b"])
        row = [rng.choice([str(n), str(n), str(n), "1", "", "z", "1e3", "#5"]),
               rng.choice(["2026-01-01", "2026-01-01", "", "31.12.2025"]), note]
        spoil = rng.random()
        if spoil < 0.08:
            row += ["more"] * rng.randrange(1, 4)
        elif spoil < 0.16:
            row = row[:rng.randrange(1, 3)] if row[0] else row[:2]
        text = ",".join(row).encode()
        lines.append((b"\xff\xfe" if 0.16 < spoil < 0.2 else b"") + text)
        if rng.random() < 0.05:
            lines.append(b"")  # an empty line is no row
    return newline.join(lines) + rng.choice([b"", newline]), count


def test_nothing_vanishes_from_generated_files(tmp_path) -> None:
    for case in range(120):
        rng = random.Random(case)
        data, count = _generate(rng)
        asset = define(tmp_path / "a", data, ratio=rng.choice([0, 0.3, 1]))
        receipt, good, bad = run(asset, Catalog(tmp_path / f"l{case}"))
        assert receipt["rows_in"] == receipt["source"]["read"] == count, case
        assert good is None or len(good) + len(bad) == count
        where = [int(row[1].removeprefix("line ")) for row in bad]
        assert len(set(where)) == len(where)
        # Each locator leads to a line that begins like the row set aside.
        lines = data.decode("utf-8", "surrogateescape").replace("\r\n", "\n").split("\n")
        for row, number in zip(bad, where, strict=True):
            start = row[2] if row[2] is not None else ",".join([row[3] or "", row[4] or ""])
            assert sources._readable(lines[number - 1]).startswith(start.replace("\r\n", "\n").split("\n")[0]), case


def test_the_check_notices_a_lost_row(tmp_path, monkeypatch) -> None:
    """Rows are lost on purpose, at each place where it could happen."""
    asset = define(tmp_path / "a", b"id,day,note\n1,2026-01-01,a\n2,x,b\n3,2026-01-03\n4,2026-01-04,d\n")
    for number, (table, place) in enumerate([("raw", "load"), ("malformed", "load"), ("judged", "judge"),
                                             ("rejected", "set_aside")]):
        module = sources if place == "load" else refinery.judging
        original = getattr(module, place)

        def lossy(db, *rest, _original=original, _table=table, **options):
            found = _original(db, *rest, **options)
            db.execute(f"DELETE FROM {_table} WHERE rowid = (SELECT min(rowid) FROM {_table})")
            return found

        monkeypatch.setattr(module, place, lossy)
        with pytest.raises(Refused, match="rows were lost"):
            build(asset, Catalog(tmp_path / f"l{number}"))
        monkeypatch.setattr(module, place, original)


TRACED = [
    ("SELECT id, day, note FROM raw r WHERE note <> 'b' ORDER BY id DESC", 1),
    ("WITH x AS (FROM raw) SELECT * FROM x -- the end", 0),
    (("WITH x AS (SELECT * FROM raw WHERE id <> '1'), y AS (SELECT z.*, 1 AS more FROM x z) "
     "SELECT id, day, note FROM y WHERE note <> 'b'"), 2),
    ("SELECT id, day, upper(note) AS note FROM (SELECT * FROM raw WHERE note <> 'b')", 1),
    ("SELECT * FROM raw ORDER BY day LIMIT 4", 0),
]
UNSEEN = [
    "SELECT DISTINCT * FROM raw", "SELECT id, day, any_value(note) AS note FROM raw GROUP BY ALL",
    "SELECT max(id) AS id, max(day) AS day, 'n' AS note FROM raw",
    "SELECT a.* FROM raw a JOIN raw b USING (id)", "SELECT * FROM raw WHERE id IN (SELECT id FROM raw) UNION ALL FROM raw",
    "WITH x AS (SELECT * FROM raw WHERE note <> 'b') SELECT x.id, x.day, x.note FROM x, (SELECT 1)",
    "FROM raw EXCEPT SELECT * FROM raw WHERE id = '2'",
]
FOUR = b"id,day,note\n1,2026-01-01,a\n2,2026-01-02,b\n3,2026-01-03,c\n4,bad,d\n"
WHY = 'may_leave_out = "a remark"\n'


@pytest.mark.parametrize(("sql", "left_out"), TRACED)
def test_rows_the_sql_leaves_out_are_counted_and_need_a_reason(tmp_path, sql, left_out) -> None:
    asset = define(tmp_path / "a", FOUR, sql)
    receipt, good, bad = run(asset, Catalog(tmp_path / "l"))
    assert receipt["source"]["left_out_by_transform"] == left_out
    assert [row[1] for row in bad] == ["line 5"]
    assert receipt["checks"]["left_out"]["passed"] == (left_out == 0) == (good is not None)
    receipt, good, _ = run(define(tmp_path / "a", FOUR, sql, more=WHY), Catalog(tmp_path / "m"))
    assert good is not None and receipt["source"]["left_out_by_transform"] == left_out
    assert receipt["source"]["may_leave_out"] == "a remark"


@pytest.mark.parametrize("sql", UNSEEN)
def test_sql_that_may_lose_rows_nobody_can_count_needs_a_reason(tmp_path, sql) -> None:
    receipt, good, _ = run(define(tmp_path / "a", FOUR, sql), Catalog(tmp_path / "l"))
    assert good is None and "cannot be counted" in " ".join(receipt["problems"])
    assert "left_out_by_transform" not in receipt["source"]
    receipt, _, _ = run(define(tmp_path / "a", FOUR, sql, more=WHY), Catalog(tmp_path / "m"))
    assert receipt["checks"]["left_out"]["passed"]


def test_untraced_sql_without_a_way_to_lose_rows_needs_no_reason(tmp_path) -> None:
    sql = "SELECT id, day, note FROM raw UNION ALL SELECT id || '0', day, note FROM raw"
    _receipt, good, bad = run(define(tmp_path / "a", FOUR, sql), Catalog(tmp_path / "l"))
    assert good is not None and "of the result of transform.sql" in bad[0][1]


def test_a_query_that_would_see_the_row_number_is_not_traced(tmp_path) -> None:
    sql = "WITH x AS (FROM raw) SELECT id, day, CAST(x AS VARCHAR) AS note FROM x"
    receipt, good, _ = run(define(tmp_path / "a", FOUR, sql), Catalog(tmp_path / "l"))
    assert all("row no" not in row[2] for row in good) and "left_out_by_transform" not in receipt["source"]


def test_the_locator_holds_in_a_large_file(tmp_path) -> None:
    rows = [f"{n},2026-01-01,x" for n in range(300_000)]
    rows[250_123] = "wrong,2026-01-01,x"
    rows[7] = "7,2026-01-01"
    receipt, _, bad = run(define(tmp_path / "a", "\n".join(["id,day,note", *rows]).encode()), Catalog(tmp_path / "l"))
    assert [row[1] for row in bad] == ["line 9", "line 250125"] and receipt["rows"] == 299_998


def test_json_rows_are_found_by_number(tmp_path) -> None:
    data = b'{"id": 1, "day": "2026-01-01", "note": "a"}\n{"id": 2, "day": "soon", "note": "b"}\n'
    _, _, bad = run(define(tmp_path / "a", data, form="json"), Catalog(tmp_path / "l"))
    assert [row[:2] for row in bad] == [("day:not_date", "row 2")]


def test_a_missing_column_sets_every_row_aside(tmp_path) -> None:
    receipt, good, bad = run(define(tmp_path / "a", b"id,day\n1,2026-01-01\n2,2026-01-02\n"), Catalog(tmp_path / "l"))
    assert good is None and receipt["rules"] == {"note:no_such_column": 2} and len(bad) == 2


@pytest.mark.parametrize(("sql", "more", "noted"), [
    ("SELECT * FROM raw", "", False),
    ("SELECT * FROM raw WHERE id <> '0'", "", True),  # it leaves out nothing yet
    ("SELECT DISTINCT * FROM raw", "", True),
    ("SELECT DISTINCT * FROM raw", 'may_leave_out = "the source repeats lines"\n', False),
])
def test_doctor_names_a_table_before_its_build_is_refused(tmp_path, capsys, sql, more, noted):
    define(tmp_path / "a", b"id,day,note\n1,2026-01-01,x\n", sql, more=more)
    arguments = ["--assets", str(tmp_path), "--root", str(tmp_path / "lake")]
    published = main([*arguments, "build"]) == 0
    assert published == (not noted or "DISTINCT" not in sql)
    assert main([*arguments, "doctor"]) == 0 or not published  # a note is no problem
    assert ("note: demo: its SQL can leave out rows" in capsys.readouterr().out) == noted


def test_title_lines_above_the_header(tmp_path) -> None:
    data = "\ufeffResults of 2026;;\n\nid,day,note\n1,2026-01-01,a\n2,2026-01-02\n".encode()
    asset = define(tmp_path / "a", data)
    toml = (tmp_path / "a/asset.toml").read_text()
    (tmp_path / "a/asset.toml").write_text(toml.replace('format = "csv"', 'format = "csv"\nheader = "id,day"'))
    receipt, good, bad = run(load(tmp_path / "a"), Catalog(tmp_path / "l"))
    assert [row[0] for row in good] == [1] and receipt["source"]["title_lines"] == 2
    assert [row[:2] for row in bad] == [("row:too_few_fields", "line 5")]
    (tmp_path / "a/data").write_bytes(b"id;day;note\n1;2026-01-01;a\n")
    with pytest.raises(ContractError, match="starts with 'id,day'"):
        build(load(tmp_path / "a"), Catalog(tmp_path / "l"))
    assert asset.source.get("header") is None
