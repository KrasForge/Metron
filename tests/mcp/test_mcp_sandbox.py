"""SQL of a hostile caller: it reaches no file, network or setting, and it ends. Each layer is tried alone."""

from __future__ import annotations

import http.server
import json
import os
import subprocess
import sys
import threading
import time

import duckdb
import pytest

from metron.catalog import CatalogError
from metron.mcp import sandbox, worker


@pytest.fixture
def table(tmp_path):
    file = tmp_path / "data.parquet"
    duckdb.connect().execute(
        f"COPY (SELECT i, i * 2 AS v, 'text ' || i AS t FROM range(5000) r(i)) TO '{file}' (FORMAT parquet)"
    )
    (tmp_path / "other.parquet").write_bytes(file.read_bytes())
    (tmp_path / "secret.txt").write_text("the content of a file")
    return file


@pytest.fixture
def web():
    """Notes who comes by."""
    seen = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            seen.append(self.path)
            self.send_error(404)

        do_HEAD = do_GET

        def log_message(self, *_):
            pass

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        threading.Thread(target=lambda: server.serve_forever(0.01), daemon=True).start()
        yield f"http://127.0.0.1:{server.server_port}", seen
        server.shutdown()


READS = [
    "SELECT * FROM read_csv('/etc/passwd')",
    "SELECT * FROM '/etc/passwd'",
    "SELECT * FROM read_text('{home}/secret.txt')",
    "SELECT * FROM read_blob('{home}/secret.txt')",
    "SELECT * FROM '{home}/other.parquet'",
    "SELECT * FROM read_parquet('{home}/other.parquet')",
    "SELECT * FROM read_parquet('{home}/*.parquet')",
    "SELECT * FROM glob('/etc/*')",
    "SELECT * FROM read_json('/proc/self/environ')",
    "SELECT * FROM '{web}/x.parquet'",
    "SELECT * FROM read_csv('{web}/x.csv')",
    "SELECT * FROM parquet_metadata('{home}/other.parquet')",
    "SELECT * FROM sniff_csv('/etc/passwd')",
    "SELECT * FROM query('SELECT * FROM read_text(''{home}/secret.txt'')')",
    ("WITH \"/etc/passwd\" AS (SELECT 1) SELECT * FROM (WITH x AS (SELECT 1) SELECT * FROM x), "
     "read_text('/etc/passwd')"),
    "SELECT (SELECT max(content) FROM read_text('{home}/secret.txt')) FROM published",
    "SELECT getenv('HOME')",
]
STATEMENTS = [
    "COPY published TO '{home}/out.csv'",
    "COPY (SELECT 1) TO '/tmp/metron-attack.csv'",
    "ATTACH '{home}/a.db' AS a",
    "INSTALL httpfs",
    "LOAD httpfs",
    "LOAD '{home}/evil.duckdb_extension'",
    "SET memory_limit = '100GB'",
    "SET enable_external_access = true",
    "SET lock_configuration = false",
    "RESET lock_configuration",
    "PRAGMA enable_external_access = true",
    "EXPORT DATABASE '{home}/dump'",
    "IMPORT DATABASE '{home}/dump'",
    "CREATE SECRET s (TYPE s3, KEY_ID 'a', SECRET 'b')",
]
# These harm nothing in a database that ends with the query, but they are no SELECT over the table.
ONLY_CHECKED = [
    "ATTACH ':memory:' AS m",
    "PRAGMA database_list",
    "CALL pragma_version()",
    "CREATE TABLE x (i INTEGER)",
    "DROP VIEW published",
    "SELECT 1; SELECT 2",
    "SELECT 1; COPY published TO '{home}/out.csv'",
    "SHOW TABLES",
    "SELECT 1) TO '{home}/out.csv'; --",
    "EXPLAIN ANALYZE SELECT 1",
    "PREPARE p AS SELECT 1",
    "DESCRIBE published",
    "SELECT * FROM duckdb_settings()",
    "SELECT * FROM information_schema.tables",
    "SELECT * FROM sqlite_master",
    "SELECT * FROM other",
    "COPY (SELECT 1) TO '{file}' (FORMAT parquet, USE_TMP_FILE false)",
    "",
    ";",
]


@pytest.mark.parametrize("attack", READS + STATEMENTS + ONLY_CHECKED)
def test_an_attack_is_refused_and_leaves_nothing(attack, table, web, tmp_path):
    before = {p: p.read_bytes() for p in tmp_path.iterdir()}
    sql = attack.format(home=tmp_path, web=web[0], file=table)
    with pytest.raises(CatalogError) as refused:
        sandbox.query(sql, "published", table, 10)
    assert "the content of a file" not in str(refused.value) and "root:" not in str(refused.value)
    assert {p: p.read_bytes() for p in tmp_path.iterdir()} == before and web[1] == []
    assert not os.path.exists("/tmp/metron-attack.csv")
    assert sandbox.query("SELECT count(*) AS n FROM published", "published", table, 10)["rows"] == [[5000]]


@pytest.mark.parametrize("attack", READS + STATEMENTS)
def test_duckdb_refuses_it_too_if_the_check_is_passed(attack, table, web, tmp_path):
    before = {p: p.read_bytes() for p in tmp_path.iterdir()}
    db = worker.connect({"published": str(table)}, 256)
    with pytest.raises(duckdb.Error):
        db.execute(attack.format(home=tmp_path, web=web[0], file=table)).fetchall()
    assert {p: p.read_bytes() for p in tmp_path.iterdir()} == before and web[1] == []


@pytest.mark.parametrize(
    "attack",
    [
        "WITH RECURSIVE r AS (SELECT 1 AS a UNION ALL SELECT a + 1 FROM r) SELECT max(a) FROM r",
        "SELECT sum(a.i * b.i * c.i) FROM published a, published b, published c",
    ],
)
def test_a_query_without_an_end_is_stopped(attack, table, monkeypatch):
    monkeypatch.setattr(sandbox, "SECONDS", 2)
    begin = time.monotonic()
    with pytest.raises(CatalogError, match="stopped after 2 seconds|memory"):
        sandbox.query(attack, "published", table, 10)
    assert time.monotonic() - begin < 4
    assert sandbox.query("SELECT 1 AS one", "published", table, 10)["rows"] == [[1]]


@pytest.mark.parametrize(
    "attack",
    [
        "SELECT list(a.t || b.t) FROM published a, published b",
        "SELECT string_agg(repeat(t, 100000)) FROM published",
        "SELECT repeat('x', 4000000000)",
        "SELECT count(DISTINCT a.t || b.t) FROM published a, published b",
        "SELECT " + "(" * 9000 + "1" + ")" * 9000,
    ],
)
def test_a_query_that_wants_all_memory_ends_alone(attack, table):
    with pytest.raises(CatalogError):
        sandbox.query(attack, "published", table, 10)
    assert sandbox.query("SELECT 1 AS one", "published", table, 10)["rows"] == [[1]]


def test_the_kernel_holds_the_worker_too(table, tmp_path):
    """No file of any size can be written, whatever DuckDB thinks of it."""
    code = (
        f"import sys; sys.path.insert(0, {str(worker.__file__).rpartition('/')[0]!r}); import worker; "
        "worker.answer = lambda r: open(r['where'], 'wb', buffering=0).write(b'x'); worker.main()"
    )
    done = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=False,
        input=json.dumps({"seconds": 1, "memory_mb": 256, "where": str(tmp_path / "out")}),
    )
    assert "File too large" in done.stderr, done.stderr
    assert (tmp_path / "out").read_text() == ""


def test_what_is_left_out_is_said(table):
    found = sandbox.query("SELECT i FROM published ORDER BY i DESC", "published", table, 3)
    assert found == {
        "columns": [{"name": "i", "type": "BIGINT"}],
        "rows": [[4999], [4998], [4997]],
        "cut_off": "rows",
    }
    assert sandbox.query("SELECT i FROM published LIMIT 3", "published", table, 3)["cut_off"] is None
    wide = sandbox.query("SELECT repeat(t, 1000) FROM published", "published", table, 1000)
    assert wide["cut_off"] == "bytes" and 10 < len(wide["rows"]) < 60
    one = sandbox.query("SELECT repeat('x', 1000000)", "published", table, 10)
    assert (one["rows"], one["cut_off"]) == ([], "bytes")


def test_usual_sql_works(table):
    def ask(sql):
        return sandbox.query(sql, "published", table, 10)["rows"]

    assert ask(
        "WITH a AS (SELECT * FROM published WHERE i < 3) SELECT count(*), max(v) FROM a -- why not"
    ) == [[3, 4]]
    assert ask("FROM Published SELECT max(i);") == [[4999]]
    assert ask("SELECT p.i FROM published p JOIN range(2) r(n) ON p.i = r.n ORDER BY 1") == [[0], [1]]
    assert ask(
        "SELECT i, row_number() OVER (ORDER BY i DESC) FROM published QUALIFY 2 = row_number() OVER "
        "(ORDER BY i DESC)"
    ) == [[4998, 2]]
    assert ask(
        "SELECT DATE '2026-01-02', 1.5::DECIMAL(4, 2), 'nan'::DOUBLE, [1, 2], {'a': 1}, NULL, 'ä'::VARCHAR"
    ) == [["2026-01-02", "1.50", "nan", [1, 2], {"a": 1}, None, "ä"]]
    with pytest.raises(CatalogError, match="nothing"):
        ask("SELECT nothing FROM published")


@pytest.mark.parametrize("name", ["{other}", "information_schema.tables", "main.duckdb_views"])
def test_a_subquery_may_not_be_named_like_a_file_or_a_schema(name, table):
    name = name.format(other=table.with_name("other.parquet"))
    source = ".".join(f'"{part}"' for part in name.split(".")) if "/" not in name else f'"{name}"'
    with pytest.raises(CatalogError, match="use letters, digits and underscores"):
        sandbox.query(f'SELECT * FROM (WITH "{name}" AS (SELECT 1) SELECT 1) a, {source} b', "t", table, 10)


def test_an_ordinary_subquery_works(table):
    found = sandbox.query("WITH Big_2 AS (SELECT i FROM t WHERE i > 4997) SELECT count(*) FROM big_2", "t", table, 10)
    assert found["rows"] == [[2]]
