"""Where each output column of a query comes from.

sqlglot parses the query and resolves its names; DuckDB, which will run it, says which columns it returns.
Where the two disagree, or a construct is not understood, the lineage is *unknown*: every output is then
reported as depending on everything the query reads.

Three kinds of origin:
    direct      the value is computed from it
    influence   it chooses, orders or groups what this one column is computed from (OVER, a subquery's WHERE)
    rows        it decides which rows there are (WHERE, JOIN, GROUP BY, ORDER BY ...), so it influences all

``(input, "*")`` in ``rows`` stands for the rows of an input as such: ``count(*)`` reads no column of it.
Lineage describes the SQL. It does not cover the gate after it (a bad value quarantines its whole row), nor
which of two rows wins when an ORDER BY leaves them equal.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field

import duckdb

from ..contract import TYPES, Asset, ContractError

try:
    import sqlglot
    from sqlglot import exp
    from sqlglot.errors import SqlglotError
    from sqlglot.optimizer.qualify import qualify
except ImportError as error:
    raise ContractError("column lineage needs sqlglot: pip install 'metron[lineage]'") from error

ROWS = "*"
Source = tuple[str, str]  # (input, column)
Sources = frozenset[Source]
Tables = Mapping[str, Mapping[str, str]]  # input -> column -> DuckDB type
NONE: Sources = frozenset()
MISSING = re.compile(
    r'column "([^"]+)" (?:not found|does not exist)|column named "([^"]+)"'
    r'|column "([^"]+)" in \w+ list not found',
    re.IGNORECASE,
)
#: DuckDB says this when only the build can tell: an extension to load, or PIVOT columns taken from the rows.
UNDECIDED = re.compile("extension|SELECT list is empty")
#: Their result depends on the order of the rows, unless an ORDER BY fixes it.
ORDERED = (
    exp.ArrayAgg,
    exp.GroupConcat,
    exp.First,
    exp.Last,
    exp.AnyValue,
    exp.FirstValue,
    exp.LastValue,
    exp.NthValue,
    exp.Lag,
    exp.Lead,
    exp.RowNumber,
    exp.Ntile,
)


class Broken(ContractError):
    """DuckDB refuses the query over these tables."""


class _Unresolved(Exception):
    pass


@dataclass(frozen=True)
class Origin:
    direct: Sources = NONE
    influence: Sources = NONE

    def __or__(self, other: Origin) -> Origin:
        return Origin(self.direct | other.direct, self.influence | other.influence)

    def all(self) -> Sources:
        return self.direct | self.influence


@dataclass(frozen=True)
class Lineage:
    columns: dict[str, Origin]
    rows: Sources = NONE
    unknown: str = ""  # why the origins could not be found; they then name everything


@dataclass(frozen=True)
class _Relation:
    columns: dict[str, Origin]
    rows: Sources = NONE


@dataclass
class _Scope:
    parent: _Scope | None
    ctes: dict[str, _Relation]
    tables: dict[str, _Relation] = field(default_factory=dict)
    aliases: dict[str, Origin] = field(default_factory=dict)
    windows: Origin = Origin()
    windows_ordered: bool = False

    def everything(self) -> Sources:
        return _union(o.all() for r in self.tables.values() for o in r.columns.values())


def _union(parts: Iterable[Sources]) -> Sources:
    return frozenset().union(*parts)


def describe(sql: str, tables: Tables) -> list[str]:
    """The columns the query returns, according to DuckDB. Nothing is read and nothing runs."""
    with duckdb.connect(config={"enable_external_access": "false"}) as db:
        for name, columns in tables.items():
            shape = ", ".join(f'"{column}" {kind}' for column, kind in columns.items())
            db.execute(f'CREATE TABLE "{name}" ({shape})')
        return [row[0] for row in db.execute("DESCRIBE " + sql.strip().rstrip(";")).fetchall()]


def lineage(sql: str, tables: Tables) -> Lineage:
    """The origins of each output column. Raises ``Broken`` when the query cannot run over ``tables``."""
    try:
        names = describe(sql, tables)
    except (duckdb.BinderException, duckdb.CatalogException, duckdb.ParserException) as error:
        first = str(error).splitlines()[0]
        if not UNDECIDED.search(first):
            raise Broken(first) from None
        return _unknown([], tables, first)
    except duckdb.Error as error:  # for example a file, which is not opened here
        return _unknown([], tables, str(error).splitlines()[0])
    try:
        found = _resolve(sql, tables)
    except (_Unresolved, SqlglotError, RecursionError) as error:
        return _unknown(names, tables, (str(error) or type(error).__name__).splitlines()[0])
    ours = list(found.columns)
    if len(ours) != len(names) or any(
        a != b.lower() and not a.startswith("_col_") for a, b in zip(ours, names, strict=True)
    ):
        return _unknown(names, tables, f"sqlglot finds the columns {ours}, DuckDB {names}")
    # sqlglot writes every name in lower case; DuckDB does not care, but a reader of the report does.
    real = {(t.lower(), c.lower()): (t, c) for t, columns in tables.items() for c in (*columns, ROWS)}

    def named(sources: Sources) -> Sources:
        return frozenset(real[s] for s in sources)

    return Lineage(
        {
            name: Origin(named(o.direct), named(o.influence))
            for name, o in zip(names, found.columns.values(), strict=True)
        },
        named(found.rows),
    )


def source_lineage(asset: Asset) -> Lineage:
    """The lineage of an asset that reads ``raw``, whose columns nobody declares: the query says them."""
    try:
        stars = sqlglot.parse_one(asset.transform, dialect="duckdb").find_all(exp.Star)
        star = any(not isinstance(s.parent, exp.Count) for s in stars)
    except SqlglotError as error:
        return _unknown([], {"raw": {}}, str(error).splitlines()[0])
    raw = dict.fromkeys([c.name for c in asset.columns], "VARCHAR") if star else {}
    for _ in range(1000):
        try:
            return lineage(asset.transform, {"raw": raw or {"_": "VARCHAR"}})
        except Broken as error:
            hit = MISSING.search(str(error))
            name = next((n for n in hit.groups() if n), "") if hit else ""
            if not name or name in raw:
                return _unknown([], {"raw": {}}, f"the columns of raw are not known here: {error}")
            raw[name] = "VARCHAR"
    return _unknown([], {"raw": {}}, "the columns of raw are not known here")


def declared(columns: Iterable[Mapping[str, str]]) -> dict[str, str]:
    """The columns of a schema (``Asset.schema()["columns"]``) with their DuckDB types."""
    return {c["name"]: TYPES.get(c["type"], "VARCHAR") for c in columns}


def _unknown(names: list[str], tables: Tables, why: str) -> Lineage:
    everything = frozenset((t, c) for t, columns in tables.items() for c in (*columns, ROWS))
    return Lineage({name: Origin(NONE, everything) for name in names}, everything, why)


def _resolve(sql: str, tables: Tables) -> _Relation:
    parsed = sqlglot.parse_one(sql, dialect="duckdb")
    schema: dict[str, object] = {name: dict(columns) for name, columns in tables.items()}
    tree = qualify(parsed, schema=schema, dialect="duckdb", quote_identifiers=False)
    inputs = {
        name.lower(): _Relation(
            {c.lower(): Origin(frozenset({(name.lower(), c.lower())})) for c in columns},
            frozenset({(name.lower(), ROWS)}),
        )
        for name, columns in tables.items()
    }
    return _query(tree, None, inputs)


def _query(node: exp.Expr, parent: _Scope | None, ctes: dict[str, _Relation]) -> _Relation:
    """The columns and the row influences of a SELECT, a UNION or a query in parentheses."""
    ctes = dict(ctes)
    if clause := node.args.get("with_"):
        for cte in clause.expressions:
            if clause.args.get("recursive"):
                _recursive(cte, parent, ctes)
            else:
                ctes[cte.alias] = _renamed(_query(cte.this, parent, ctes), cte)
    if isinstance(node, exp.Subquery):
        if node.args.get("pivots") or node.args.get("sample"):
            raise _Unresolved("PIVOT or SAMPLE of a subquery is not followed")
        inner, scope = _query(node.this, parent, ctes), _Scope(parent, ctes)
    elif isinstance(node, exp.SetOperation):
        inner, scope = _set_operation(node, parent, ctes), _Scope(parent, ctes)
    elif isinstance(node, exp.Select):
        return _select(node, parent, ctes)
    else:
        raise _Unresolved(f"{node.key} is not followed")
    scope.aliases = inner.columns
    scope.tables[""] = inner
    return _Relation(inner.columns, inner.rows | _ending(node, scope))


def _recursive(cte: exp.Expr, parent: _Scope | None, ctes: dict[str, _Relation]) -> None:
    """A recursive CTE reads itself: repeat until nothing is added."""
    body = cte.this
    first = (
        _query(body.this, parent, ctes) if isinstance(body, exp.SetOperation) else _query(body, parent, ctes)
    )
    ctes[cte.alias] = _renamed(first, cte)
    while True:
        found = _renamed(_query(body, parent, ctes), cte)
        if found == ctes[cte.alias]:
            return
        ctes[cte.alias] = found


def _renamed(relation: _Relation, node: exp.Expr) -> _Relation:
    """``AS name(a, b)`` renames the first columns."""
    alias = node.args.get("alias")
    names = [c.name for c in alias.args.get("columns") or []] if isinstance(alias, exp.TableAlias) else []
    old = list(relation.columns)
    return _Relation(
        dict(zip(names + old[len(names) :], relation.columns.values(), strict=True)), relation.rows
    )


def _set_operation(node: exp.SetOperation, parent: _Scope | None, ctes: dict[str, _Relation]) -> _Relation:
    left, right = _query(node.left, parent, ctes), _query(node.right, parent, ctes)
    if node.args.get("by_name"):
        names = list(dict.fromkeys([*left.columns, *right.columns]))
        columns = {n: left.columns.get(n, Origin()) | right.columns.get(n, Origin()) for n in names}
    else:
        columns = {n: a | b for (n, a), b in zip(left.columns.items(), right.columns.values(), strict=True)}
    rows = left.rows | right.rows
    if node.args.get("distinct") or not isinstance(node, exp.Union):  # whole rows are compared
        rows |= _union(o.all() for o in columns.values())
    return _Relation(columns, rows)


def _select(node: exp.Select, parent: _Scope | None, ctes: dict[str, _Relation]) -> _Relation:
    scope, rows = _Scope(parent, ctes), NONE
    joins = node.args.get("joins") or []
    start = node.args.get("from_")
    for item in [*([start.this] if start else []), *joins, *(node.args.get("laterals") or [])]:
        table = item.this if isinstance(item, exp.Join) else item
        for nested in table.args.get("joins") or []:
            raise _Unresolved(f"a join in parentheses is not followed: {nested.sql('duckdb')}")
        relation = _table(table, scope)
        scope.tables[table.alias_or_name] = relation
        rows |= relation.rows
        if isinstance(item, exp.Join):
            if item.args.get("using") or item.method in ("POSITIONAL", "NATURAL"):
                raise _Unresolved(f"this join is not followed: {item.sql('duckdb')}")
            if condition := item.args.get("on"):
                rows |= _origin(condition, scope).all()
        if table.args.get("sample"):
            rows |= scope.everything()
    for window in node.args.get("windows") or []:
        scope.windows |= _parts(window, scope)
        scope.windows_ordered |= bool(window.args.get("order"))
    columns: dict[str, Origin] = {}
    for item in node.expressions:
        name = item.alias_or_name
        if name in columns:
            raise _Unresolved(f"two columns are called {name}")
        columns[name] = _origin(item, scope)
        if item.find(exp.Explode, exp.Unnest):  # one row for each element
            rows |= columns[name].all()
    scope.aliases = columns
    for part in ("where", "having", "qualify"):
        if clause := node.args.get(part):
            rows |= _origin(clause, scope).all()
    if group := node.args.get("group"):
        rows |= _origin(group, scope).all()
        if group.args.get("all"):
            rows |= _union(
                o.all()
                for e, o in zip(node.expressions, columns.values(), strict=True)
                if not e.find(exp.AggFunc)
            )
    if distinct := node.args.get("distinct"):
        chosen = distinct.args.get("on")
        rows |= _origin(chosen, scope).all() if chosen else _union(o.all() for o in columns.values())
        if chosen and not node.args.get("order"):
            rows |= scope.everything()
    return _Relation(columns, rows | _ending(node, scope))


def _ending(node: exp.Expr, scope: _Scope) -> Sources:
    """ORDER BY, LIMIT, OFFSET and SAMPLE."""
    rows, order = NONE, node.args.get("order")
    for item in order.expressions if order else []:
        key = item.this
        if isinstance(key, exp.Var) and key.name.upper() == "ALL":
            rows |= _union(o.all() for o in scope.aliases.values())
        elif isinstance(key, exp.Literal) and not key.is_string:
            rows |= list(scope.aliases.values())[int(key.name) - 1].all()
        else:
            rows |= _origin(item, scope).all()
    limits = [node.args[part] for part in ("limit", "offset") if node.args.get(part)]
    rows |= _union(_origin(part, scope).all() for part in limits)
    if node.args.get("sample") or (
        limits and not order
    ):  # which rows are kept depends on the order they come in
        rows |= scope.everything()
    return rows


def _table(node: exp.Expr, scope: _Scope) -> _Relation:
    if node.args.get("pivots"):
        raise _Unresolved("PIVOT is not followed")
    if isinstance(node, exp.Table) and isinstance(node.this, exp.Identifier):
        if node.name not in scope.ctes:
            raise _Unresolved(f"{node.name} is not an input")
        return _renamed(scope.ctes[node.name], node)
    if isinstance(node, exp.Subquery):
        return _renamed(_query(node, scope, scope.ctes), node)
    if isinstance(node, exp.Lateral) and isinstance(node.this, exp.Subquery):
        return _renamed(_query(node.this, scope, scope.ctes), node)
    made = node.this if isinstance(node, exp.Table) else node
    if not isinstance(made, (exp.Values, exp.Unnest, exp.GenerateSeries)):
        raise _Unresolved(f"not a table that can be followed: {node.sql('duckdb')}")
    alias = node.args.get("alias")
    names = [c.name for c in alias.args.get("columns") or []] if alias else []
    if not names:
        raise _Unresolved(f"its columns have no names: {node.sql('duckdb')}")
    origin = _union(
        _origin(e, scope).all() for e in made.iter_expressions() if not isinstance(e, exp.TableAlias)
    )
    return _Relation(dict.fromkeys(names, Origin(origin)), origin)


def _origin(node: exp.Expr, scope: _Scope) -> Origin:
    """What the value of an expression is computed from."""
    if isinstance(node, exp.Column):
        return _column(node, scope)
    if isinstance(node, exp.Query):
        inner = _query(node, scope, scope.ctes)
        values = Origin()
        for origin in inner.columns.values():
            values |= origin
        return values | Origin(NONE, inner.rows)
    if isinstance(node, exp.Window):
        order = node.args.get("order") or (node.args.get("alias") and scope.windows_ordered)
        around = _parts(node, scope).all() | (scope.windows.all() if node.args.get("alias") else NONE)
        if not order and (node.args.get("spec") or node.this.find(*ORDERED)):
            around |= scope.everything()
        inside, function = Origin(), node.this
        while isinstance(function, (exp.Filter, exp.IgnoreNulls, exp.RespectNulls)):
            for part in function.iter_expressions():
                inside |= _origin(part, scope) if part is not function.this else Origin()
            function = function.this
        return inside | _parts(function, scope) | Origin(NONE, around)
    if isinstance(node, (exp.Columns, exp.TableColumn)) or (
        isinstance(node, exp.Star) and not isinstance(node.parent, exp.Count)
    ):
        raise _Unresolved(f"{(node.parent or node).sql('duckdb')} is not followed")
    found = _parts(node, scope)
    if (
        isinstance(node, ORDERED)
        and not node.find(exp.Order)
        and not isinstance(node.parent, exp.WithinGroup)
    ):
        found |= Origin(NONE, scope.everything())
    return found


def _parts(node: exp.Expr, scope: _Scope) -> Origin:
    found = Origin()
    for part in node.iter_expressions():
        if not (isinstance(node, exp.Window) and part is node.this):
            found |= _origin(part, scope)
    return found


def _column(node: exp.Column, scope: _Scope) -> Origin:
    at: _Scope | None = scope
    while at:
        if node.table and node.table in at.tables:
            if node.name in at.tables[node.table].columns:
                return at.tables[node.table].columns[node.name]
            break
        if not node.table and node.name in at.aliases:
            return at.aliases[node.name]
        at = at.parent
    raise _Unresolved(f"{node.sql('duckdb')} is not a column that can be followed")
