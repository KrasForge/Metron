"""A process that runs one query of somebody who is not trusted, and then ends. See ``sandbox.py``.

It imports DuckDB and the standard library only, and is started with an empty environment. A request comes as
JSON on stdin, the answer goes to stdout. Three things stand between the query and the machine, each enough by
itself for most attacks:

    check()     one SELECT that names only the tables it was given; anything else is refused before it runs
    connect()   DuckDB may open only the files of these tables, load nothing, and its settings are locked
    main()      limits of the kernel for memory, processor time and size of files; the parent kills it in time
"""

from __future__ import annotations

import json
import math
import resource
import sys
from typing import Any

import duckdb

FUNCTIONS = {
    "range",
    "generate_series",
    "unnest",
}  # in FROM; the others read files, settings or SQL in a text
ROOM = 2**28  # for Python, and for what DuckDB does not count itself


class Refused(Exception):
    pass


def connect(
    tables: dict[str, str], memory_mb: int, sample: int | None = None, output: str | None = None
) -> duckdb.DuckDBPyConnection:
    db = duckdb.connect()
    allowed = ", ".join(map(text, [*tables.values(), *([output] if output else [])]))
    db.execute(
        f"SET memory_limit = '{int(memory_mb)}MB'; SET threads = 2; SET temp_directory = ''; "
        f"SET TimeZone = 'UTC'; SET python_enable_replacements = false; SET allowed_paths = [{allowed}]; "
        "SET autoinstall_known_extensions = false; SET autoload_known_extensions = false; "
        "SET enable_external_access = false; SET lock_configuration = true"
    )
    for name, file in tables.items():
        first = f" LIMIT {int(sample)}" if sample else ""
        db.execute(f"CREATE VIEW {quote(name)} AS SELECT * FROM read_parquet({text(file)}){first}")
    return db


def check(db: duckdb.DuckDBPyConnection, sql: str, tables: set[str]) -> str:
    """The query, if it is one SELECT over these tables. DuckDB's own parser says what it is."""
    parsed = db.execute("SELECT json_serialize_sql(?::VARCHAR)", [sql]).fetchall()[0][0]
    tree = json.loads(parsed)
    if tree["error"]:
        raise Refused(f"only a SELECT may run here: {tree['error_message']}")
    if len(tree["statements"]) != 1:
        raise Refused("one statement at a time")
    names, functions, left = set(), set(), [tree["statements"]]
    known = {name.lower() for name in tables}
    while left:
        node = left.pop()
        if isinstance(node, list):
            left += node
            continue
        if not isinstance(node, dict):
            continue
        left += node.values()
        if isinstance(node.get("cte_map"), dict):
            named = {entry["key"].lower() for entry in node["cte_map"]["map"]}
            # A name counts everywhere here, not only where it is visible: it may not pass for a file or a schema.
            if wrong := sorted(name for name in named if not name.replace("_", "a").isalnum()):
                raise Refused(f"WITH {', '.join(wrong)}: use letters, digits and underscores")
            known |= named
        if node.get("type") == "SHOW_REF":
            raise Refused("only a SELECT may run here")
        if node.get("type") == "BASE_TABLE":
            names.add(
                ".".join(
                    filter(None, (node["catalog_name"], node["schema_name"], node["table_name"]))
                ).lower()
            )
        if node.get("type") == "TABLE_FUNCTION":
            functions.add(node["function"]["function_name"].lower())
    if wrong := sorted(functions - FUNCTIONS):
        raise Refused(f"{', '.join(wrong)} may not be used in FROM, only {', '.join(sorted(FUNCTIONS))}")
    if wrong := sorted(names - known):
        raise Refused(f"there is no table {', '.join(wrong)} here, only {', '.join(sorted(tables))}")
    # What runs is written from what was checked, without comments, and as a part of another query.
    return (
        str(db.execute("SELECT json_deserialize_sql(?::JSON)", [parsed]).fetchall()[0][0])
        .rstrip()
        .rstrip(";")
    )


def answer(request: dict[str, Any]) -> dict[str, Any]:
    tables, rows = request["tables"], int(request["rows"])
    db = connect(tables, request["memory_mb"], request.get("sample"), request.get("output"))
    query = f"SELECT * FROM (\n{check(db, request['sql'], set(tables))}\n) LIMIT {rows + 1}"
    if output := request.get("output"):
        # As texts, which is what a build makes of them first. Parquet has no type for some numbers.
        written = db.execute(
            f"COPY (SELECT CAST(COLUMNS(*) AS VARCHAR) FROM ({query}) LIMIT {rows}) TO {text(output)} "
            "(FORMAT parquet, USE_TMP_FILE false)"
        ).fetchall()[0][0]
        return {"rows": written, "cut_off": "rows" if written == rows else None}
    found: list[list[Any]] = []
    size, cut = 0, None
    result = db.execute(query)
    columns = [{"name": c[0], "type": str(c[1])} for c in result.description or []]
    while cut is None and (batch := result.fetchmany(64)):
        for row in batch:
            values = [plain(value) for value in row]
            size += len(json.dumps(values, ensure_ascii=False).encode("utf-8", "replace"))
            cut = "rows" if len(found) == rows else "bytes" if size > request["bytes"] else None
            if cut:
                break
            found.append(values)
    return {"columns": columns, "rows": found, "cut_off": cut}


def plain(value: Any) -> Any:
    """What JSON can say; everything else as text."""
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if value is None or isinstance(value, bool | int | str):
        return value
    if isinstance(value, list | tuple):
        return [plain(item) for item in value]
    if isinstance(value, dict):
        return {str(key): plain(item) for key, item in value.items()}
    return str(value)


def quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def text(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def main() -> None:
    request = json.load(sys.stdin)
    seconds, most = int(request["seconds"]), request["memory_mb"] * 2**20 + ROOM
    for what, limit in (
        (resource.RLIMIT_DATA, most),
        (resource.RLIMIT_CPU, 2 * seconds + 2),
        (resource.RLIMIT_CORE, 0),
        (resource.RLIMIT_FSIZE, 2**26 if request.get("output") else 0),
    ):
        resource.setrlimit(what, (limit, limit))
    try:
        found = answer(request)
    except (duckdb.OutOfMemoryException, MemoryError, RecursionError):
        found = {"error": "the query needs more memory than it may have"}
    except (Refused, duckdb.Error) as error:
        found = {"error": str(error)[:2000]}
    json.dump(found, sys.stdout)


if __name__ == "__main__":
    main()
