"""The schema registry: what each version of a table looked like, and how to get from one version to the next.

Schemas are recorded when they are published on main, and never change. ``demo@2.1`` is revision 1 of version 2. A
revision only adds to the one before; a change that could break a reader needs a new version and a crosswalk
(METRON-INV-04). The crosswalk lies beside ``asset.toml`` as ``crosswalks/<from>-<to>.toml``:

    reason = "the source reports in thousands now"
    lossy = ["flag"]                  # columns of the old version that cannot be brought back
    [forward]                         # column of the new version = SQL over the columns of the old one
    amount = "amount / 1000"
    [reverse]                         # and back
    amount = "amount * 1000"

Snapshots never change, so a migration does not touch them: ``convert`` writes a snapshot as another version, up or
down, into a new file. To go back is to read the original.
"""

from __future__ import annotations

import json
import tomllib
from collections.abc import Iterator
from contextlib import contextmanager
from itertools import pairwise
from pathlib import Path
from typing import Any

import duckdb

from ..catalog import Catalog, CatalogError, canonical, transaction, utc
from ..contract import TYPES, Asset, breaking_changes

Schema = dict[str, Any]


class RegistryError(CatalogError):
    pass


class Registry:
    def __init__(self, catalog: Catalog) -> None:
        self.catalog = catalog

    def schemas(self, asset: str) -> list[dict[str, Any]]:
        """Every published schema, oldest first: ``{"id", "recorded_at", "schema"}``."""
        with self.catalog.database() as db:
            return [{"id": f"{asset}@{version}.{revision}", "recorded_at": at, "schema": json.loads(schema)}
                    for version, revision, schema, at in db.execute(
                        "SELECT version, revision, schema, recorded_at FROM schemas WHERE asset = ? "
                        "ORDER BY version, revision", [asset])]

    def schema(self, asset: str, version: int | None = None) -> Schema:
        """The newest revision of a version (default: of the newest version)."""
        found = [s["schema"] for s in self.schemas(asset) if version in (None, s["schema"]["version"])]
        if not found:
            raise RegistryError(f"{asset} has no published schema" + (f" of version {version}" if version else ""))
        last: Schema = found[-1]
        return last

    def crosswalks(self, asset: str) -> dict[tuple[int, int], dict[str, Any]]:
        with self.catalog.database() as db:
            return {(a, b): json.loads(body) for a, b, body in db.execute(
                "SELECT from_version, to_version, body FROM crosswalks WHERE asset = ? ORDER BY 1, 2", [asset])}

    def problems(self, asset: Asset, before: dict[str, Any] | None, *, register: bool = True) -> list[str]:
        """Why the schema of ``asset`` may not follow the current one in the manifest ``before``. Empty: it may.

        A crosswalk that passes is registered, so that the publication that follows is accepted. Until then it
        can still be replaced; afterwards it never changes.
        """
        if not before:
            return []
        old, new = before["history"][-1]["schema"], asset.schema()
        if new["version"] < old["version"]:
            return [f"the version goes back from {old['version']} to {new['version']}"]
        broken = breaking_changes(old, new)
        if not broken:
            return []
        name = f"crosswalks/{old['version']}-{new['version']}.toml"
        if new["version"] == old["version"]:
            return [f"{change}; raise the version and add a crosswalk to publish it" for change in broken]
        path = asset.directory / name
        if not path.is_file():
            return [f"{change}; {name} is missing" for change in broken]
        try:
            crosswalk = tomllib.loads(path.read_text(encoding="utf-8"))
        except (OSError, tomllib.TOMLDecodeError) as error:
            return [f"{name}: {error}"]
        found = check(crosswalk, old, new) or \
            rehearse(crosswalk, old, new, self.catalog.directory(asset.id) / before["data"])
        if found:
            return [f"{name}: {problem}" for problem in found]
        if register:
            with self.catalog.database(write=True) as db, transaction(db):
                db.execute(
                    "INSERT INTO crosswalks VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT DO UPDATE SET "
                    "to_schema = excluded.to_schema, body = excluded.body, recorded_at = excluded.recorded_at",
                    [asset.id, old["version"], new["version"], canonical(new), canonical(crosswalk), utc()])
        return []

    def convert(self, asset: str, target: Path, *, version: int | None = None, as_of: str | None = None) -> int:
        """Write a snapshot as ``version`` (default: the newest) to a new Parquet file. Returns the number of rows."""
        entry = self.catalog.snapshot(asset, as_of)
        goal = self.schema(asset, version)
        versions = sorted({s["schema"]["version"] for s in self.schemas(asset)})
        start, end = versions.index(entry["schema"]["version"]), versions.index(goal["version"])
        route = versions[start:end + 1] if end >= start else versions[end:start + 1][::-1]
        crosswalks = self.crosswalks(asset)
        source = self.catalog.directory(asset) / "snapshots" / entry["snapshot_id"] / "data.parquet"
        with _workshop() as db:
            db.execute(f"CREATE VIEW step AS SELECT * FROM read_parquet({_text(source)})")
            here = self.schema(asset, route[0])
            query = _select({}, entry["schema"], here, "step")
            for a, b in pairwise(route):
                there = self.schema(asset, b)
                crosswalk = crosswalks.get((min(a, b), max(a, b)))
                if crosswalk is None and breaking_changes(*((here, there) if a < b else (there, here))):
                    raise RegistryError(f"{asset}: no crosswalk leads from version {a} to {b}")
                expressions = (crosswalk or {}).get("forward" if a < b else "reverse", {})
                query = _select(expressions, here, there, f"({query})")
                here = there
            try:
                db.execute(f"CREATE TEMP TABLE result AS {query}")
                _judge(db, here, f"{asset} as version {here['version']}")
                order = ", ".join(_name(key) for key in here["key"])
                partial = target.with_name(f".{target.name}.partial")
                db.execute(f"COPY (FROM result ORDER BY {order}) TO {_text(partial)} (FORMAT parquet, COMPRESSION zstd)")
            except duckdb.Error as error:
                raise RegistryError(f"{asset} cannot be converted: {error}") from error
            partial.replace(target)
            return _number(db, "SELECT count(*) FROM result")


def check(crosswalk: dict[str, Any], old: Schema, new: Schema) -> list[str]:
    """What is wrong with a crosswalk, without looking at any data."""
    was, now = _columns(old), _columns(new)
    forward, reverse, lossy = crosswalk.get("forward", {}), crosswalk.get("reverse", {}), crosswalk.get("lossy", [])
    found = [f"unknown entry {key}" for key in sorted(set(crosswalk) - {"reason", "forward", "reverse", "lossy"})]
    if not isinstance(crosswalk.get("reason"), str) or not crosswalk["reason"].strip():
        found.append("a reason is needed")
    if not all(isinstance(part, dict) and all(isinstance(sql, str) for sql in part.values()) for part in (forward, reverse)):
        return [*found, "forward and reverse are column = \"SQL\""]
    if not isinstance(lossy, list):
        return [*found, "lossy is a list of columns"]
    found += [f"version {new['version']} has no column {name}" for name in sorted(set(forward) - set(now))]
    found += [f"version {old['version']} has no column {name}" for name in sorted({*reverse, *lossy} - set(was))]
    changed = {n for n in was.keys() & now.keys() if (was[n]["type"], was[n]["unit"]) != (now[n]["type"], now[n]["unit"])}
    needed = changed | {n for n in now.keys() - was.keys() if now[n].get("required") or n in new["key"]}
    found += [f"forward does not say how to get {name}" for name in sorted(needed - set(forward))]
    back = changed | (was.keys() - now.keys())
    found += [f"reverse does not say how to get {name} back, and it is not lossy"
              for name in sorted(back - {*reverse, *lossy})]
    if found:
        return found
    with _workshop() as db:
        for part, source, target in ((forward, old, new), (reverse, new, old)):
            empty = ", ".join(f"CAST(NULL AS {TYPES[c['type']]}) AS {_name(c['name'])}" for c in source["columns"])
            try:
                db.execute("EXPLAIN " + _select(part, source, target, f"(SELECT {empty})"))
            except duckdb.Error as error:
                found.append(f"{'forward' if part is forward else 'reverse'}: {error}")
    return found


def rehearse(crosswalk: dict[str, Any], old: Schema, new: Schema, data: Path) -> list[str]:
    """Take the current table to the new version and back. What was not called lossy must be as it was."""
    there = _expressions(crosswalk.get("forward", {}), old, new)
    back = _expressions(crosswalk.get("reverse", {}), new, old)
    needed = [name for name, column in _columns(new).items() if column.get("required") or name in new["key"]]
    kept = [column for column in old["columns"] if column["name"] not in crosswalk.get("lossy", [])]
    tests = {f"rows get no {name}": f"count(*) FILTER ({_name(name)} IS NULL)" for name in needed}
    returns = {f"rows do not get their {c['name']} back": f"count(*) FILTER ({_differs(c)})" for c in kept}
    with _workshop() as db:
        # Names with a hyphen: no column can be called that.
        db.execute(f'CREATE VIEW "-old" AS SELECT * FROM read_parquet({_text(data)})')
        db.execute(f'CREATE VIEW there AS SELECT {", ".join(there)}, "-old" AS "-was" FROM "-old"')
        db.execute(f'CREATE VIEW back AS SELECT {", ".join(back)}, "-was" FROM there')
        found = []
        try:
            for view, questions in (("there", tests), ("back", returns)):
                if questions:
                    counts = db.execute(f"SELECT {', '.join(questions.values())} FROM {view}").fetchall()[0]
                    found += [f"{count} {words}" for words, count in zip(questions, counts, strict=True) if count]
        except duckdb.Error as error:
            found.append(f"it fails on the current table: {error}")
    return found


def _differs(column: dict[str, Any]) -> str:
    was, now = f'"-was".{_name(column["name"])}', _name(column["name"])
    if column["type"] != "number":
        return f"{was} IS DISTINCT FROM {now}"
    # Arithmetic on floating-point numbers may change the last digits.
    return (f"({was} IS NULL) <> ({now} IS NULL) OR "
            f"({was} IS DISTINCT FROM {now} AND abs({was} - {now}) > 1e-9 * greatest(abs({was}), abs({now})))")


def _judge(db: duckdb.DuckDBPyConnection, schema: Schema, what: str) -> None:
    for name, column in _columns(schema).items():
        if (column.get("required") or name in schema["key"]) and (
                empty := _number(db, f"SELECT count(*) FROM result WHERE {_name(name)} IS NULL")):
            raise RegistryError(f"{what}: {empty} rows have no {name}")
    keys = ", ".join(_name(key) for key in schema["key"])
    if twice := _number(db, f"SELECT count(*) FROM (SELECT 1 FROM result GROUP BY {keys} HAVING count(*) > 1)"):
        raise RegistryError(f"{what}: {twice} keys appear more than once")


def _expressions(given: dict[str, str], source: Schema, target: Schema) -> list[str]:
    """For each column of ``target``: the given SQL, or the column of the same name, or no value."""
    have = _columns(source)
    return [f"CAST(({given.get(c['name'], _name(c['name']) if c['name'] in have else 'NULL')}) "
            f"AS {TYPES[c['type']]}) AS {_name(c['name'])}" for c in target["columns"]]


def _select(given: dict[str, str], source: Schema, target: Schema, table: str) -> str:
    return f"SELECT {', '.join(_expressions(given, source, target))} FROM {table}"


def _columns(schema: Schema) -> dict[str, dict[str, Any]]:
    return {column["name"]: column for column in schema["columns"]}


def _name(name: str) -> str:
    return f'"{name}"'


def _text(value: Path) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _number(db: duckdb.DuckDBPyConnection, sql: str) -> int:
    return int(db.execute(sql).fetchall()[0][0])


@contextmanager
def _workshop() -> Iterator[duckdb.DuckDBPyConnection]:
    with duckdb.connect() as db:
        db.execute("SET memory_limit = '1GB'; SET threads = 2; SET TimeZone = 'UTC'")
        yield db
