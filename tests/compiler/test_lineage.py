"""Column lineage of single queries: by expectation, against DuckDB, and by experiment."""

import random
from collections import Counter

import duckdb
import pytest

from metron.compiler.lineage import Broken, describe, lineage

TABLES = {
    "a": {"k": "BIGINT", "v": "BIGINT", "w": "BIGINT", "s": "VARCHAR", "l": "BIGINT[]"},
    "b": {"k": "BIGINT", "x": "BIGINT", "y": "BIGINT"},
}

# query: {output: (direct, influence)}, rows. Origins are words; the inputs as such are left out of rows.
EXACT = [
    ("SELECT k, v + w AS z FROM a WHERE s <> 'q'", {"k": ("a.k", ""), "z": ("a.v a.w", "")}, "a.s"),
    (
        "WITH c AS (SELECT k, v * 2 AS d, w FROM a), e AS (SELECT * FROM c WHERE w > 3) SELECT k, d FROM e",
        {"k": ("a.k", ""), "d": ("a.v", "")},
        "a.w",
    ),
    (
        "SELECT a.k, a.v, b.x FROM a JOIN b ON a.k = b.k",
        {"k": ("a.k", ""), "v": ("a.v", ""), "x": ("b.x", "")},
        "a.k b.k",
    ),
    ("SELECT a.v, b.x FROM a LEFT JOIN b USING (k)", {"v": ("a.v", ""), "x": ("b.x", "")}, "a.k b.k"),
    ("SELECT a.v FROM a ASOF JOIN b ON a.k = b.k AND a.w >= b.y", {"v": ("a.v", "")}, "a.k a.w b.k b.y"),
    ("SELECT v FROM a UNION ALL SELECT x FROM b", {"v": ("a.v b.x", "")}, ""),
    (
        "SELECT k, v FROM a UNION SELECT k, x FROM b",
        {"k": ("a.k b.k", ""), "v": ("a.v b.x", "")},
        "a.k a.v b.k b.x",
    ),
    (
        "SELECT k, v FROM a UNION ALL BY NAME SELECT y AS v, k FROM b",
        {"k": ("a.k b.k", ""), "v": ("a.v b.y", "")},
        "",
    ),
    ("SELECT k FROM a EXCEPT ALL SELECT x FROM b", {"k": ("a.k b.x", "")}, "a.k b.x"),
    (
        "SELECT v, sum(w) OVER (PARTITION BY k ORDER BY v) AS r FROM a",
        {"v": ("a.v", ""), "r": ("a.w", "a.k a.v")},
        "",
    ),
    (
        "SELECT s, last_value(v IGNORE NULLS) OVER q AS r FROM a WINDOW q AS (PARTITION BY k ORDER BY w)",
        {"s": ("a.s", ""), "r": ("a.v", "a.k a.w")},
        "",
    ),
    (
        "SELECT * EXCLUDE (s, l) REPLACE (v + w AS v) FROM a",
        {"k": ("a.k", ""), "v": ("a.v a.w", ""), "w": ("a.w", "")},
        "",
    ),
    (
        "SELECT a.*, b.y FROM a, b WHERE a.k = b.x",
        {
            "k": ("a.k", ""),
            "v": ("a.v", ""),
            "w": ("a.w", ""),
            "s": ("a.s", ""),
            "l": ("a.l", ""),
            "y": ("b.y", ""),
        },
        "a.k b.x",
    ),
    ("FROM b", {"k": ("b.k", ""), "x": ("b.x", ""), "y": ("b.y", "")}, ""),
    ("SELECT k, u.e FROM a, unnest(a.l) AS u(e)", {"k": ("a.k", ""), "e": ("a.l", "")}, "a.l"),
    ("SELECT k, unnest(l) AS e FROM a", {"k": ("a.k", ""), "e": ("a.l", "")}, "a.l"),
    (
        "SELECT k, count(*) AS n, sum(v) AS t FROM a GROUP BY 1 HAVING max(w) > 2 ORDER BY t",
        {"k": ("a.k", ""), "n": ("", ""), "t": ("a.v", "")},
        "a.k a.v a.w",
    ),
    ("SELECT k, sum(v) AS t FROM a GROUP BY ALL", {"k": ("a.k", ""), "t": ("a.v", "")}, "a.k"),
    ("SELECT count(*) FILTER (WHERE v > 3) AS n FROM a", {"n": ("a.v", "")}, ""),
    ("SELECT DISTINCT k FROM a", {"k": ("a.k", "")}, "a.k"),
    ("SELECT DISTINCT ON (k) k, v FROM a ORDER BY w", {"k": ("a.k", ""), "v": ("a.v", "")}, "a.k a.w"),
    (
        "SELECT v FROM a QUALIFY row_number() OVER (PARTITION BY k ORDER BY w) = 1",
        {"v": ("a.v", "")},
        "a.k a.w",
    ),
    ("SELECT v FROM a ORDER BY w, s LIMIT 3", {"v": ("a.v", "")}, "a.s a.w"),
    (
        "SELECT v, (SELECT max(x) FROM b WHERE b.k = a.k) AS m FROM a",
        {"v": ("a.v", ""), "m": ("b.x", "a.k b.k")},
        "",
    ),
    ("SELECT v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k)", {"v": ("a.v", "")}, "a.k b.k"),
    ("SELECT v FROM a WHERE k IN (SELECT x FROM b WHERE y > 4)", {"v": ("a.v", "")}, "a.k b.x b.y"),
    (
        "SELECT a.v, c.t FROM a, LATERAL (SELECT sum(x) AS t FROM b WHERE b.k = a.k) c",
        {"v": ("a.v", ""), "t": ("b.x", "")},
        "a.k b.k",
    ),
    ("SELECT v + 1 AS p, p * w AS q FROM a WHERE p > 2", {"p": ("a.v", ""), "q": ("a.v a.w", "")}, "a.v"),
    ("SELECT k AS v, v AS k FROM a ORDER BY v LIMIT 4", {"v": ("a.k", ""), "k": ("a.v", "")}, "a.k"),
    ("SELECT CASE WHEN w > 4 THEN v ELSE k END AS c FROM a", {"c": ("a.k a.v a.w", "")}, ""),
    ("SELECT list_transform(l, lambda e: e + w) AS c FROM a", {"c": ("a.l a.w", "")}, ""),
    ("SELECT {'p': v, 'q': w}.p AS c, s FROM a", {"c": ("a.v a.w", ""), "s": ("a.s", "")}, ""),
    (
        "WITH RECURSIVE r(n) AS (SELECT k FROM a UNION ALL SELECT n + 1 FROM r WHERE n < 5) SELECT n FROM r",
        {"n": ("a.k", "")},
        "a.k",
    ),
    ('SELECT K AS "Mixed" FROM A', {"Mixed": ("a.k", "")}, ""),
    (
        "SELECT s, string_agg(v::VARCHAR, ',' ORDER BY v, w) AS g FROM a GROUP BY s",
        {"s": ("a.s", ""), "g": ("a.v a.w", "")},
        "a.s",
    ),
]


def words(sources):
    return " ".join(sorted(f"{t}.{c}" for t, c in sources if c != "*"))


@pytest.mark.parametrize(("sql", "columns", "rows"), EXACT)
def test_lineage_is_exact(sql, columns, rows):
    found = lineage(sql, TABLES)
    assert not found.unknown
    assert list(found.columns) == describe(sql, TABLES)
    assert {n: (words(o.direct), words(o.influence)) for n, o in found.columns.items()} == columns
    assert words(found.rows) == rows


def table(name, dice):
    kinds = {
        "BIGINT": lambda: dice.choice([None, 1, 2, 3, 4, 5, 6, 7]),
        "VARCHAR": lambda: dice.choice("pqr"),
        "BIGINT[]": lambda: [dice.randint(1, 5) for _ in range(dice.randint(0, 3))],
    }
    return {column: [kinds[kind]() for _ in range(12)] for column, kind in TABLES[name].items()}


def run(sql, data):
    with duckdb.connect() as db:
        db.execute("SET threads=1")
        for name, columns in data.items():
            db.execute(f"CREATE TABLE {name} ({', '.join(f'{c} {t}' for c, t in TABLES[name].items())})")
            rows = ", ".join(
                "(" + ", ".join("NULL" if v is None else repr(v) for v in row) + ")"
                for row in zip(*columns.values(), strict=True)
            )
            db.execute(f"INSERT INTO {name} VALUES {rows}")
        rows = db.execute(sql).fetchall()
        return {d[0]: Counter(str(row[i]) for row in rows) for i, d in enumerate(db.description)}


OPAQUE = [
    "SELECT COLUMNS('k|v') FROM a",
    "SELECT * FROM a PIVOT (sum(v) FOR k IN (1, 2))",
    "SELECT a FROM a",
    "SELECT u FROM a, unnest(l) u",
    "SELECT a.v FROM a JOIN (b JOIN a c ON b.k = c.k) ON a.k = b.k",
]
ORDER_MATTERS = [
    "SELECT v FROM a LIMIT 3",
    "SELECT s, first(v) AS f FROM a GROUP BY s",
    "SELECT list(v) AS g FROM a",
    "SELECT lag(v) OVER () AS p, k FROM a",
    "SELECT v, sum(v) OVER (ROWS 2 PRECEDING) AS t FROM a",
]


@pytest.mark.parametrize("sql", [e[0] for e in EXACT] + OPAQUE + ORDER_MATTERS)
def test_every_column_that_changes_in_an_experiment_is_in_the_lineage(sql):
    found = lineage(sql, TABLES)
    for seed in range(4):
        dice = random.Random(seed)
        data = {name: table(name, dice) for name in TABLES}
        before = run(sql, data)
        for name, columns in TABLES.items():
            for column in columns:
                after = run(sql, {**data, name: {**data[name], column: table(name, dice)[column]}})
                for output in before.keys() | after.keys():
                    if before.get(output) != after.get(output):
                        reach = found.columns[output].all() | found.rows
                        assert (name, column) in reach, f"{output} changed with {name}.{column}"


@pytest.mark.parametrize("sql", OPAQUE)
def test_what_cannot_be_followed_is_unknown_and_depends_on_everything(sql):
    found = lineage(sql, TABLES)
    assert found.unknown
    assert list(found.columns) == describe(sql, TABLES)
    everything = {(t, c) for t, columns in TABLES.items() for c in columns}
    assert all(origin.influence >= everything for origin in found.columns.values())


def test_a_file_is_not_opened_and_is_unknown():
    found = lineage("SELECT k FROM a JOIN read_csv('other.csv') USING (k)", TABLES)
    assert "other.csv" in found.unknown
    assert ("a", "v") in found.rows


def test_when_sqlglot_and_duckdb_disagree_the_lineage_is_unknown(monkeypatch):
    monkeypatch.setattr("metron.compiler.lineage.describe", lambda *_: ["k", "other"])
    assert "DuckDB" in lineage("SELECT k, v FROM a", TABLES).unknown


def test_a_query_that_cannot_run_is_refused():
    with pytest.raises(Broken, match='"nope"'):
        lineage("SELECT nope FROM a", TABLES)
