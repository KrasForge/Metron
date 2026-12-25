"""The rules each row has to keep, as SQL.

Every row gets at most one rule: the first it breaks, in the order of ``rules``. The table ``typed`` holds a row
twice: its texts as they came (``"text amount"``) and the values made of them (``amount``). The blank in the name
keeps the two apart, since a column name has none.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterator, Mapping
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb

from ..contract import TYPES, WIDER, Asset, Column, ContractError
from . import hygiene

ROW = '"row no"'  # position in ``raw`` if that is known, else in the result of transform.sql; from 0
LEI_PATTERN = r"^[A-Z0-9]{18}[0-9]{2}$"
_LEI_RE = re.compile(LEI_PATTERN)


def valid_lei(value: str) -> bool:
    """Whether ``value`` is a valid 20-character ISO 17442 LEI with ISO 7064 MOD-97-10 checksum."""
    if not isinstance(value, str) or not _LEI_RE.fullmatch(value):
        return False
    expanded = "".join(str(int(ch, 36)) for ch in value)
    return int(expanded) % 97 == 1


def _invalid_lei_sql(value: str) -> str:
    """SQL predicate that is true when ``value`` is non-null and fails ISO 17442 format or MOD-97-10 checksum."""
    expanded = (
        f"array_to_string(list_transform(string_split({value}, ''), "
        "lambda c: CASE WHEN ascii(c) BETWEEN 65 AND 90 THEN CAST(ascii(c) - 55 AS VARCHAR) ELSE c END), '')"
    )
    return (
        f"CASE WHEN {value} IS NULL THEN FALSE "
        f"WHEN NOT regexp_full_match({value}, {literal(LEI_PATTERN)}) THEN TRUE "
        f"ELSE coalesce(TRY_CAST({expanded} AS HUGEINT) % 97 <> 1, TRUE) END"
    )


def quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def literal(text: object) -> str:
    return "'" + str(text).replace("'", "''") + "'"


def text_of(column: str) -> str:
    return quote("text " + column)


def session(memory: str, threads: int, spill: Path) -> duckdb.DuckDBPyConnection:
    db = duckdb.connect()
    db.execute(f"SET memory_limit={literal(memory)}; SET threads={int(threads)}; SET TimeZone='UTC'")
    db.execute(f"SET temp_directory={literal(spill)}")
    # Lines of the source that are no rows; sources.load() fills it.
    db.execute("CREATE TEMP TABLE malformed (line BIGINT, rule VARCHAR, source_text VARCHAR)")
    return db


def shape(db: duckdb.DuckDBPyConnection, transform: str, *, trace: bool) -> bool:
    """Run ``transform`` into the table ``shaped``. True if each row of it knows the row of ``raw`` it came from.

    That is so for a plain ``SELECT ... FROM raw``, also through CTEs and subqueries that are plain themselves: the
    row number is added to their columns. A query that groups, joins or removes duplicates runs as it is.
    """
    traced = _with_row(db, transform) if trace else None
    query = traced or f"SELECT *, row_number() OVER () - 1 AS {ROW} FROM ({transform.strip().rstrip(';')}\n)"
    db.execute(f"CREATE TEMP TABLE shaped AS {query}")
    return traced is not None


def _parse(db: duckdb.DuckDBPyConnection, sql: str) -> Any:
    return json.loads(db.execute("SELECT json_serialize_sql(?::VARCHAR)", [sql]).fetchall()[0][0])


def _nodes(tree: Any) -> Iterator[dict[str, Any]]:
    """Every object of a parsed query."""
    if isinstance(tree, dict):
        yield tree
    for item in tree.values() if isinstance(tree, dict) else tree if isinstance(tree, list) else ():
        yield from _nodes(item)


def may_drop(db: duckdb.DuckDBPyConnection, transform: str) -> bool:
    """Whether a query that cannot be traced has a part that can lose rows. In doubt it has.

    Not seen: ``unnest`` of an empty list, which leaves no row.
    """
    tree = _parse(db, transform)
    if tree["error"]:
        return True
    aggregates = {name for (name,) in db.execute(
        "SELECT DISTINCT function_name FROM duckdb_functions() WHERE function_type = 'aggregate'").fetchall()}
    for node in _nodes(tree):
        if any(node.get(part) for part in ("where_clause", "having", "qualify", "sample", "group_expressions")):
            return True
        if node.get("type") in ("DISTINCT_MODIFIER", "LIMIT_MODIFIER", "LIMIT_PERCENT_MODIFIER", "JOIN"):
            return True
        if node.get("type") == "SET_OPERATION_NODE" and not (node["setop_type"] == "UNION" and node["setop_all"]):
            return True
        if node.get("class") == "FUNCTION" and node.get("function_name") in aggregates:
            return True
    return False


def _with_row(db: duckdb.DuckDBPyConnection, transform: str) -> str | None:
    tree = _parse(db, transform)
    if tree.get("error") or len(tree["statements"]) != 1:
        return None
    number, carried = (_parse(db, f"SELECT {what}")["statements"][0]["node"]["select_list"]
                       for what in (f"rowid AS {ROW}", ROW))
    if not _follow(tree["statements"][0]["node"], {}, number, carried):
        return None
    query: str = db.execute("SELECT json_deserialize_sql(?::JSON)", [json.dumps(tree)]).fetchall()[0][0]
    try:
        db.execute(f"EXPLAIN {query}")
    except duckdb.Error:  # an aggregate without GROUP BY has no single row either
        return None
    return query


def _follow(node: dict[str, Any], above: Mapping[str, Any], number: list[Any], carried: list[Any]) -> bool:
    """Add the row number to a plain SELECT and to those it reads from. False: it is not plain."""
    if (node["type"] != "SELECT_NODE" or node["group_expressions"] or node["aggregate_handling"] != "STANDARD_HANDLING"
            or any(m["type"] == "DISTINCT_MODIFIER" for m in node["modifiers"])):
        return False
    source, known = node.get("from_table") or {}, dict(above)
    for one in node["cte_map"]["map"]:  # a CTE sees those before it
        known[one["key"].lower()] = (one["value"], dict(known))
    name = source.get("table_name", "").lower()
    if source.get("type") == "BASE_TABLE" and name == "raw" and name not in known:
        node["select_list"] += number
        return True
    if source.get("type") == "BASE_TABLE" and name in known:
        cte, seen = known[name]
        below = cte.get("query_node") or (cte.get("query") or {}).get("node")  # the second: before DuckDB 2
        aliases = cte["aliases"]
    elif source.get("type") == "SUBQUERY":
        below, seen, aliases = source["subquery"]["node"], known, source["column_name_alias"]
    else:
        return False
    if below is None or aliases or source.get("column_name_alias"):
        return False
    # The query must not notice the column that is added below it.
    stars = [item for item in node["select_list"] if item["class"] == "STAR"]
    names = {name, source.get("alias", "").lower()}
    for found in _nodes([node["select_list"], node["modifiers"], node["where_clause"], node["qualify"]]):
        if found.get("class") == "STAR" and (found["columns"] or not any(found is star for star in stars)):
            return False
        if found.get("class") == "COLUMN_REF" and [n.lower() for n in found["column_names"]][-1] in names:
            return False  # the whole row as one value
        if "subquery_type" in found or found.get("function_name") == "unnest":
            return False
    if any(f.get("function_name") == "unnest" for f in _nodes(below.get("select_list"))):
        return False  # one row of the source becomes many: its number would name none of them
    if not stars:
        node["select_list"] += carried
    return len(stars) < 2 and _follow(below, seen, number, carried)


def type_rows(db: duckdb.DuckDBPyConnection, asset: Asset) -> list[str]:
    """Make ``typed`` from ``shaped``. Returns the columns of the contract ``shaped`` does not have."""
    have = {row[0] for row in db.execute("DESCRIBE shaped").fetchall()}
    # An empty text is no value.
    texts = ", ".join(f"nullif(CAST({quote(c.name) if c.name in have else 'NULL'} AS VARCHAR), '') "
                      f"AS {text_of(c.name)}" for c in asset.columns)
    values = ", ".join(f"{_value(c)} AS {quote(c.name)}" for c in asset.columns)
    db.execute(f"CREATE TEMP TABLE typed AS SELECT *, {values} FROM (SELECT {ROW}, {texts} FROM shaped)")
    return [c.name for c in asset.columns if c.name not in have]


def _value(column: Column) -> str:
    """No value where the text is not of the type. A wrong one could look like the key of another row."""
    text = text_of(column.name)
    number = f"TRY_CAST({text} AS DOUBLE)"
    if column.type == "integer":  # 1.0 is one; a cast would make 1.5 to 2
        return f"CASE WHEN {number} = round({number}) THEN TRY_CAST({text} AS BIGINT) END"
    if column.type == "number":  # NaN would be a missing value in disguise
        return f"CASE WHEN isfinite({number}) THEN {number} END"
    if column.type == "timestamp":  # a cast to TIMESTAMP would ignore +02:00
        return f"TRY_CAST({text} AS TIMESTAMPTZ) AT TIME ZONE 'UTC'"
    return f"TRY_CAST({text} AS {TYPES[column.type]})"


def published(db: duckdb.DuckDBPyConnection, asset: Asset, file: Path) -> None:
    """Make ``typed`` from a table that is already written, to judge it again."""
    columns = ", ".join(f"CAST({quote(c.name)} AS VARCHAR) AS {text_of(c.name)}, {quote(c.name)}"
                        for c in asset.columns)
    db.execute(f"CREATE TEMP TABLE typed AS SELECT row_number() OVER () - 1 AS {ROW}, {columns} "
               f"FROM read_parquet({literal(file)})")


def references(db: duckdb.DuckDBPyConnection, asset: Asset, pins: Mapping[str, tuple[Path, dict[str, Any]]]) -> None:
    """Load the keys that foreign keys point to. ``pins``: asset id -> (its Parquet file, its schema)."""
    types = {c.name: c.type for c in asset.columns}
    for number, key in enumerate(asset.foreign_keys):
        file, schema = pins[key.asset]
        there = {c["name"]: c["type"] for c in schema["columns"]}
        for column, reference in zip(key.columns, key.references, strict=True):
            pair = (types[column], there.get(reference))
            if pair[0] != pair[1] and pair not in WIDER and pair[::-1] not in WIDER:
                raise ContractError(f"{asset.id}: {column} ({pair[0]}) cannot refer to {key.asset}.{reference} "
                                    f"({pair[1] or 'no such column'})")
        names = ", ".join(map(quote, key.references))
        db.execute(f"CREATE TEMP TABLE \"key {number}\" AS SELECT DISTINCT {names} "
                   f"FROM read_parquet({literal(file)})")


def find_secrets(db: duckdb.DuckDBPyConnection, asset: Asset) -> None:
    """Make ``hits``: each text with a secret or personal data in it. It stays in memory."""
    db.execute('CREATE TEMP TABLE hits ("column" VARCHAR, value VARCHAR, rule VARCHAR)')
    for column in asset.columns:
        allowed = {*asset.may_contain, *column.may_contain}
        # A number that is one holds no secret; a text that should have been one may.
        other = "" if column.type == "text" else f"AND {quote(column.name)} IS NULL"
        found = db.execute(f"SELECT DISTINCT {text_of(column.name)} FROM typed WHERE "
                           f"regexp_matches({text_of(column.name)}, ?) {other}", [hygiene.SUSPECT])
        _judge_texts(db, found.fetchall(), column.name, allowed)


def find_secrets_in_malformed(db: duckdb.DuckDBPyConnection, asset: Asset) -> None:
    """The same for lines that are no rows. What any column may hold can stand in them."""
    allowed = set(asset.may_contain).union(*(c.may_contain for c in asset.columns))
    found = db.execute("SELECT DISTINCT source_text FROM malformed WHERE regexp_matches(source_text, ?)",
                       [hygiene.SUSPECT]).fetchall()
    _judge_texts(db, found, "", allowed)


def _judge_texts(db: duckdb.DuckDBPyConnection, texts: list[tuple[str]], column: str, allowed: set[str]) -> None:
    hits = [(column, text, f"{column or 'row'}:{rule}") for (text,) in texts if (rule := hygiene.found_in(text, allowed))]
    if hits:
        db.executemany("INSERT INTO hits VALUES (?, ?, ?)", hits)


def rules(asset: Asset, now: datetime, missing: list[str], hits: list[tuple[str, str]]) -> list[tuple[str, str]]:
    """(rule, SQL that is true for a row that breaks it)."""
    found = [(f"{name}:no_such_column", "true") for name in missing]
    found += [(rule, f"{text_of(column)} IN (SELECT value FROM hits WHERE rule = {literal(rule)})")
              for column, rule in hits]
    for column in asset.columns:
        text, value = text_of(column.name), quote(column.name)
        found.append((f"{column.name}:not_{column.type}", f"{text} IS NOT NULL AND {value} IS NULL"))
        if column.required or column.name in asset.key:
            found.append((f"{column.name}:missing", f"{text} IS NULL"))
        if column.pattern is not None:
            found.append((f"{column.name}:invalid_format",
                          f"{value} IS NOT NULL AND NOT regexp_full_match({value}, {literal(column.pattern)})"))
        if column.checksum == "iso_17442_lei":
            found.append((f"{column.name}:invalid_lei", _invalid_lei_sql(value)))
    if asset.event_time:
        found.append((f"{asset.event_time}:in_the_future",
                      f"{quote(asset.event_time)} > TIMESTAMP '{now:%Y-%m-%d %H:%M:%S}'"))
    if asset.partitions:
        found.append((f"{asset.partitions.column}:outside_partitions", f"NOT ({asset.partitions.known(now)})"))
    for number, key in enumerate(asset.foreign_keys):
        same = " AND ".join(f"k.{quote(there)} = typed.{quote(here)}"
                            for here, there in zip(key.columns, key.references, strict=True))
        given = " AND ".join(f"{quote(name)} IS NOT NULL" for name in key.columns)
        found.append((f"{'+'.join(key.columns)}:not_in_{key.asset}",
                      f'{given} AND NOT EXISTS (SELECT 1 FROM "key {number}" k WHERE {same})'))
    keys = ", ".join(quote(k) for k in asset.key)
    found.append(("key:repeated", f"count(*) OVER (PARTITION BY {keys}) > 1"))
    for column in asset.columns:
        if column.unique:
            value = quote(column.name)
            found.append((f"{column.name}:repeated",
                          f"{value} IS NOT NULL AND count(*) OVER (PARTITION BY {value}) > 1"))
    return found


def judge(db: duckdb.DuckDBPyConnection, asset: Asset, now: datetime, missing: list[str]) -> None:
    """Make ``judged``: ``typed`` with the rule each row breaks, or none."""
    find_secrets(db, asset)
    hits = db.execute('SELECT DISTINCT "column", rule FROM hits ORDER BY 1, 2').fetchall()
    cases = " ".join(f"WHEN {sql} THEN {literal(rule)}" for rule, sql in rules(asset, now, missing, hits))
    db.execute(f"CREATE TEMP TABLE judged AS SELECT *, CASE {cases} END AS violated_rule_id FROM typed")


def set_aside(db: duckdb.DuckDBPyConnection, asset: Asset, traced: bool, lines: bool) -> dict[str, int]:
    """Make ``rejected``: what goes to the quarantine file. Returns the rows by the rule they broke.

    ``source_locator`` is ``line 17`` of a CSV file, ``row 17`` of any other source, or, if transform.sql mixes
    rows, the row of its result.
    """
    find_secrets_in_malformed(db, asset)
    where = ("'line ' || (SELECT line FROM lines WHERE lines.rowid = " + ROW + ")") if traced and lines else (
        f"'row ' || ({ROW} + 1)" + ("" if traced else " || ' of the result of transform.sql'"))
    texts = ", ".join(
        f"CASE WHEN {text_of(c.name)} IN (SELECT value FROM hits WHERE \"column\" = {literal(c.name)}) "
        f"THEN {literal(hygiene.REMOVED)} ELSE {text_of(c.name)} END AS {quote(c.name)}" for c in asset.columns)
    none = ", ".join(f"NULL::VARCHAR AS {quote(c.name)}" for c in asset.columns)
    db.execute(f"""CREATE TEMP TABLE rejected AS
        SELECT 0 AS part, line AS "at",
               coalesce((SELECT any_value(h.rule) FROM hits h WHERE h."column" = '' AND h.value = source_text),
                        rule) AS violated_rule_id,
               'line ' || line AS source_locator,
               CASE WHEN source_text IN (SELECT value FROM hits WHERE "column" = '')
                    THEN {literal(hygiene.REMOVED)} ELSE source_text END AS source_text, {none} FROM malformed
        UNION ALL
        SELECT 1, {ROW}, violated_rule_id, {where}, NULL, {texts} FROM judged WHERE violated_rule_id IS NOT NULL""")
    return dict(db.execute("SELECT violated_rule_id, count(*) FROM rejected GROUP BY 1 ORDER BY 1").fetchall())


def content_sha256(db: duckdb.DuckDBPyConnection, asset: Asset, table: str) -> str:
    """The content of a table, not of its file: a Parquet file differs between library versions."""
    found: str = db.execute(f"SELECT {_digest(asset)} FROM {table}").fetchall()[0][0]
    return found


def by_partition(db: duckdb.DuckDBPyConnection, asset: Asset, table: str) -> dict[str, dict[str, Any]]:
    """The rows and the content of each partition that has rows."""
    assert asset.partitions
    return {key: {"rows": rows, "sha256": digest} for key, rows, digest in db.execute(
        f"SELECT {asset.partitions.sql()}, count(*), {_digest(asset)} FROM {table} GROUP BY 1 ORDER BY 1").fetchall()}


def _digest(asset: Asset) -> str:
    line = " || '|' || ".join(f"coalesce('=' || CAST({quote(c.name)} AS VARCHAR), '-')" for c in asset.columns)
    order = ", ".join(quote(k) for k in asset.key)
    return f"sha256(coalesce(string_agg(sha256({line}), '' ORDER BY {order}), ''))"
