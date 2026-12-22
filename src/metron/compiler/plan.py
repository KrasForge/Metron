"""What a change of the definitions does to the tables below them and to the programs that read them.

The definitions in the working tree are compared with what is published. Each difference is a *cause*; it is
carried along the column lineage, and every column it reaches is named with one effect:

    breaks      a column it is computed from, or filtered by, is gone or has another meaning; or its SQL fails
    widened     a column it is computed from has a wider type (integer to number, date to timestamp)
    recompute   its values may differ, its meaning does not
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass, field, replace
from typing import Any

from ..catalog import Catalog
from ..contract import WIDER, Asset, Column
from ..registry import Registry
from .consumers import Consumer
from .graph import code_digest, code_sha256, order
from .lineage import NONE, ROWS, Broken, Lineage, Origin, Source, Tables, declared, lineage, source_lineage

EFFECTS = ("recompute", "widened", "breaks")  # the last one wins
HOWS = ("unknown", "influence", "direct")


@dataclass(frozen=True, order=True)
class Cause:
    asset: str
    column: str  # "*" for the table as a whole
    what: str


@dataclass(frozen=True)
class Reach:
    effect: str
    how: str


@dataclass(frozen=True)
class Change:
    """A definition differs from what is published. ``effect`` is empty if no reader notices it."""

    asset: str
    column: str
    what: str
    effect: str = ""


@dataclass(frozen=True)
class Impact:
    name: str  # an asset or a consumer
    asset: str
    column: str
    effect: str
    how: str
    because: tuple[Cause, ...]


@dataclass
class Plan:
    order: list[str]
    graph: dict[str, Lineage]  # origins are (asset or "raw", column)
    new: list[str] = field(default_factory=list)  # never published
    changed: list[Change] = field(default_factory=list)
    affected: list[Impact] = field(default_factory=list)
    consumers: list[Impact] = field(default_factory=list)
    problems: list[tuple[str, str]] = field(default_factory=list)  # (asset, why its build would fail)

    @property
    def breaks(self) -> bool:
        return bool(self.problems) or any(i.effect == "breaks" for i in (*self.affected, *self.consumers))

    @property
    def stale(self) -> list[str]:
        """The smallest set of assets to build after this change, in the order to build them."""
        found = {*self.new, *(c.asset for c in self.changed if c.effect), *(i.asset for i in self.affected)}
        return [key for key in self.order if key in found]

    def to_json(self) -> dict[str, Any]:
        def origins(found: Iterable[Source]) -> list[list[str]]:
            return [list(source) for source in sorted(found)]

        return {
            "contract": "metron-plan-v1",
            "breaks": self.breaks,
            "stale": self.stale,
            "new": self.new,
            "assets": [
                {
                    "asset": key,
                    "unknown": self.graph[key].unknown,
                    "rows": origins(self.graph[key].rows),
                    "columns": {
                        name: {"direct": origins(o.direct), "influence": origins(o.influence)}
                        for name, o in self.graph[key].columns.items()
                    },
                }
                for key in self.order
            ],
            "changed": [asdict(c) for c in self.changed],
            "affected": [asdict(i) for i in self.affected],
            "consumers": [asdict(i) for i in self.consumers],
            "problems": [{"asset": key, "what": what} for key, what in self.problems],
        }


Reached = dict[Cause, Reach]


def compile_assets(assets: Mapping[str, Asset]) -> dict[str, Lineage]:
    """The lineage of every asset over the schemas the definitions declare, in topological order."""
    found = {}
    for key in order(assets):
        tables = {name: declared(assets[i].schema()["columns"]) for name, i in assets[key].inputs.items()}
        found[key] = _attempt(assets[key], tables)[0]
    return found


def plan(assets: Mapping[str, Asset], catalog: Catalog, consumers: Iterable[Consumer] = ()) -> Plan:
    ordered, published = order(assets), {key: _published(catalog, key) for key in assets}
    result, registry = Plan(ordered, {}), Registry(catalog)
    reached: dict[Source, Reached] = {}
    for key in ordered:
        asset, last = assets[key], published[key]
        for change in _changes(asset, last) if last else []:
            result.changed.append(change)
            if change.effect:
                cause = Cause(key, change.column, change.what)
                names = [c.name for c in asset.columns] + [ROWS] if change.column == ROWS else [change.column]
                for name in names:
                    _add(reached, (key, name), cause, Reach(change.effect, "direct"))
        if last is None:
            result.new.append(key)
        for problem in registry.problems(asset, catalog.manifest(key), register=False):
            result.problems.append((key, f"would be refused: {problem}"))
        _follow(asset, assets, published, reached, result)
    result.consumers = [impact for consumer in consumers for impact in _consumer(consumer, assets, reached)]
    return result


def select(whole: Plan, ids: set[str]) -> Plan:
    """The part of a plan that is about ``ids``. The causes may lie outside."""
    return Plan(
        [k for k in whole.order if k in ids],
        {k: v for k, v in whole.graph.items() if k in ids},
        [k for k in whole.new if k in ids],
        [c for c in whole.changed if c.asset in ids],
        [i for i in whole.affected if i.asset in ids],
        [i for i in whole.consumers if i.asset in ids],
        [p for p in whole.problems if p[0] in ids],
    )


def _published(catalog: Catalog, key: str) -> dict[str, Any] | None:
    """The schema and the definition behind the current snapshot."""
    manifest = catalog.manifest(key)
    if manifest is None:
        return None
    last = manifest["history"][-1]
    path = catalog.directory(key) / "snapshots" / last["snapshot_id"] / "receipt.json"
    receipt = json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}
    return {
        "schema": last["schema"],
        "definition": receipt.get("definition"),
        "digest": receipt.get("asset_sha256"),
    }


def _changes(asset: Asset, last: Mapping[str, Any]) -> list[Change]:
    was, now = ({c["name"]: c for c in s["columns"]} for s in (last["schema"], asset.schema()))
    gone, added = [n for n in was if n not in now], [n for n in now if n not in was]
    found = []
    for name in gone:
        like = [
            n for n in added if (now[n]["type"], now[n]["unit"]) == (was[name]["type"], was[name].get("unit"))
        ]
        renamed = f" (renamed to {like[0]}?)" if len(like) == 1 and len(gone) == 1 else ""
        found.append(Change(asset.id, name, "is gone" + renamed, "breaks"))
    for name in (n for n in was if n in now):
        old, new = was[name], now[name]
        if old["type"] != new["type"]:
            found.append(
                Change(
                    asset.id,
                    name,
                    f"changes from {old['type']} to {new['type']}",
                    "widened" if (old["type"], new["type"]) in WIDER else "breaks",
                )
            )
        if old.get("unit") != new["unit"]:
            found.append(
                Change(asset.id, name, f"changes its unit from {old.get('unit')} to {new['unit']}", "breaks")
            )
        if old.get("required") and not new["required"]:
            found.append(Change(asset.id, name, "may be empty now", "recompute"))
    found += [Change(asset.id, name, "is new") for name in added]
    # A key column that is gone is already named above.
    if set(last["schema"]["key"]) - set(gone) != set(asset.key) - set(added):
        found.append(Change(asset.id, ROWS, "the key changes", "breaks"))
    return found + [Change(asset.id, ROWS, what, "recompute") for what in _code_changes(asset, last)]


def _code_changes(asset: Asset, last: Mapping[str, Any]) -> list[str]:
    if definition := last["definition"]:
        same_code = code_sha256(asset) == code_digest(definition["transform"], definition["inputs"])
        return [
            *([] if same_code else ["the SQL changes"]),
            *([] if asset.source == definition["source"] else ["the source changes"]),
        ]
    # A receipt from before the definition was kept has a digest only: does it fit, with the published schema?
    schema = last["schema"]
    columns = tuple(
        Column(c["name"], c["type"], c.get("required", False), c.get("unit")) for c in schema["columns"]
    )
    then = replace(asset, version=schema["version"], key=tuple(schema["key"]), columns=columns)
    return [] if then.digest() == last["digest"] else ["the SQL or the source changes"]


def _attempt(asset: Asset, tables: Tables) -> tuple[Lineage, str]:
    """The lineage and, if DuckDB refuses the query, why."""
    if not asset.inputs:
        return source_lineage(asset), ""
    try:
        return lineage(asset.transform, tables), ""
    except Broken as error:
        everything = frozenset((t, c) for t, columns in tables.items() for c in (*columns, ROWS))
        return Lineage({}, everything, str(error)), str(error)


def _follow(
    asset: Asset,
    assets: Mapping[str, Asset],
    published: Mapping[str, dict[str, Any] | None],
    reached: dict[Source, Reached],
    result: Plan,
) -> None:
    """Carry what reached the inputs of ``asset`` on to its columns."""
    key, now, then = asset.id, {}, {}
    for name, i in asset.inputs.items():
        last = published[i]
        now[name] = declared(assets[i].schema()["columns"])
        then[name] = declared(last["schema"]["columns"]) if last else now[name]
    current, error = _attempt(asset, now)
    views, explained = [current], not error
    if now != then:
        # A column that is gone shows only in the lineage over the tables as they are published.
        before, failed = _attempt(asset, then)
        if error:
            both = {name: {**now[name], **then[name]} for name in now}
            middle, still = _attempt(asset, both)
            explained = not still
            before, failed = (middle, still) if failed else (before, failed)
        if not failed:
            views = [before] if error else [current, before]
    result.graph[key] = _of_assets(views[0], asset)
    own = []
    for name in [c.name for c in asset.columns]:
        for view in views:
            origin = view.columns.get(name) or Origin(NONE, view.rows if view.unknown else NONE)
            if view.unknown:
                origin = Origin(NONE, origin.all())
            _carry(reached, asset, name, origin.direct, "direct")
            _carry(
                reached, asset, name, origin.influence | view.rows, "unknown" if view.unknown else "influence"
            )
        if not error and not current.unknown and name not in current.columns:
            own.append((name, "its SQL does not return this column"))
    for view in views:
        _carry(reached, asset, ROWS, view.rows, "unknown" if view.unknown else "influence")
    if error:
        result.problems.append((key, f"cannot be built: {error}"))
        named = [c.name for c in asset.columns if _worst(reached.get((key, c.name), {}), but=key) == "breaks"]
        if not explained or not named:
            own += [(c.name, f"its SQL fails: {error}") for c in asset.columns] + [
                (ROWS, f"its SQL fails: {error}")
            ]
    failures = set()
    for name, what in own:
        cause = Cause(key, name, what)
        failures.add(cause)
        _add(reached, (key, name), cause, Reach("breaks", "direct" if not error else "unknown"))
    for name in [c.name for c in asset.columns]:
        causes = {c: r for c, r in reached.get((key, name), {}).items() if c.asset != key or c in failures}
        if causes:
            result.affected.append(_impact(key, key, name, causes))


def _of_assets(found: Lineage, asset: Asset) -> Lineage:
    def named(sources: Iterable[Source]) -> frozenset[Source]:
        return frozenset((asset.inputs.get(name, name), column) for name, column in sources)

    return Lineage(
        {n: Origin(named(o.direct), named(o.influence)) for n, o in found.columns.items()},
        named(found.rows),
        found.unknown,
    )


def _carry(
    reached: dict[Source, Reached], asset: Asset, name: str, sources: Iterable[Source], how: str
) -> None:
    for table, column in sources:
        for cause, reach in reached.get((asset.inputs.get(table, ""), column), {}).items():
            # A wider column that only filters or orders does not make this one wider.
            effect = "recompute" if reach.effect == "widened" and how != "direct" else reach.effect
            _add(reached, (asset.id, name), cause, Reach(effect, min(how, reach.how, key=HOWS.index)))


def _add(reached: dict[Source, Reached], at: Source, cause: Cause, reach: Reach) -> None:
    known = reached.setdefault(at, {})
    old = known.get(cause, reach)
    known[cause] = Reach(
        max(old.effect, reach.effect, key=EFFECTS.index), max(old.how, reach.how, key=HOWS.index)
    )


def _worst(causes: Reached, but: str = "") -> str:
    return max((r.effect for c, r in causes.items() if c.asset != but), key=EFFECTS.index, default="")


def _impact(name: str, asset: str, column: str, causes: Reached) -> Impact:
    effect = _worst(causes)
    how = max((r.how for r in causes.values() if r.effect == effect), key=HOWS.index)
    return Impact(name, asset, column, effect, how, tuple(sorted(causes)))


def _consumer(
    consumer: Consumer, assets: Mapping[str, Asset], reached: Mapping[Source, Reached]
) -> list[Impact]:
    found = []
    for need in consumer.needs:
        causes = dict(reached.get((need.asset, need.column), {}))
        asset = assets.get(need.asset)
        column = next((c for c in asset.columns if c.name == need.column), None) if asset else None
        problems = []
        if asset is None:
            problems.append(("no definition describes this table", "breaks"))
        elif column is None:
            if _worst(causes) != "breaks":
                problems.append(("the table has no such column", "breaks"))
        else:
            # A reader of numbers can read integers: only the other direction needs care.
            if need.type and need.type != column.type and (column.type, need.type) not in WIDER:
                problems.append(
                    (
                        f"the consumer expects {need.type}, the table has {column.type}",
                        "widened" if (need.type, column.type) in WIDER else "breaks",
                    )
                )
            if need.unit and need.unit != column.unit:
                problems.append(
                    (f"the consumer expects the unit {need.unit}, the table has {column.unit}", "breaks")
                )
        for what, effect in problems:
            causes[Cause(need.asset, need.column, what)] = Reach(effect, "direct")
        if causes:
            found.append(_impact(consumer.name, need.asset, need.column, causes))
    return found
