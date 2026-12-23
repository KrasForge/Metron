"""The checks a table passes as a whole before it is published. Changes of its schema are the registry's part.

Drift. Two rules compare a snapshot with the one before it:

- numbers, by the Kolmogorov-Smirnov distance: the largest gap between the two quantile curves, from 0 to 1. A
  z-score of the mean was the alternative. One outlier moves a mean, and prices and counts are full of them; the
  distance asks nothing of the shape. It must pass two bounds. ``max_drift`` is how much matters: rows added to a
  table move the distance by no more than their share, so a table may grow by 40 % whatever is added. The other
  is what chance does to tables this small (one false alarm in a million for independent rows). It lies above 1,
  which nothing reaches, below 15 rows on both sides: **a small table never raises an alarm**, and is not protected
  either. Set ``min_rows``, ``max_null_ratio`` and row rules there.
- missing values, by the rise of their share: more than 10 points, and four standard errors.

Key columns and the event time move by nature and are not compared. A new version of the asset says that the meaning
changed, so nothing is compared then.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import duckdb

from ..contract import Asset
from ..partitions import among
from .rows import literal, quote

NUMBERS = {"integer", "number"}
CHANCE = 2.7  # sqrt(-ln(1e-6 / 2) / 2)
NULL_RISE, NULL_ERRORS = 0.1, 4.0
GROWTH, GROWTH_FROM = 9.0, 1000


@dataclass(frozen=True)
class Check:
    id: str
    problem: str | None = None  # in words, without a value of the table
    value: float | None = None
    limit: float | None = None

    def record(self) -> dict[str, Any]:
        return {"passed": self.problem is None} | {k: v for k, v in asdict(self).items() if v is not None}


@dataclass(frozen=True)
class Previous:
    """The snapshot a table is compared with."""

    snapshot_id: str
    rows: int
    schema: dict[str, Any]
    file: Path


def rows_kept(asset: Asset, rows_in: int, rows: int, rejected: int, rules: dict[str, int],
              carried: int = 0) -> list[Check]:
    """``rows`` and ``rejected`` are counted in the files written, ``rows_in`` where the rows came in.

    ``carried`` rows of ``rows`` are of partitions that were not built; they come from the snapshot before.
    """
    lost = rows_in + carried - rows - rejected
    share = rejected / rows_in if rows_in else 0.0
    named = ", ".join(f"{rule} ({count})" for rule, count in rules.items())
    found = [Check("conservation", f"{lost} rows were lost between the source and the table" if lost else None, lost, 0)]
    if asset.on_row_violation == "fail_closed":
        problem = f"{rejected} rows break the contract and the asset fails closed: {named}" if rejected else None
    else:
        problem = (f"{share:.1%} of the rows break the contract, {asset.max_quarantine_ratio:.1%} are allowed: {named}"
                   if share > asset.max_quarantine_ratio else None)
    return [*found, Check("rejected_rows", problem, share, asset.max_quarantine_ratio)]


def left_out(asset: Asset, count: int, unseen: bool) -> Check:
    """Rows of the source the SQL does not pass on. ``unseen``: it may do so, and nobody can count them."""
    problem = None
    if not asset.may_leave_out and count:
        problem = f"the SQL leaves out {count} rows of the source"
    elif not asset.may_leave_out and unseen:
        problem = "the SQL can leave out rows of the source, and they cannot be counted"
    return Check("left_out", f"{problem}. If that is right, say why in [checks] may_leave_out" if problem else None,
                 None if unseen else count, None if asset.may_leave_out else 0)


def own(db: duckdb.DuckDBPyConnection, asset: Asset, file: Path) -> list[Check]:
    """The queries of ``40_audits.sql``. Each reads ``gold``, the written table, and finds the rows that are wrong."""
    if not asset.audits:
        return []
    db.execute(f"CREATE OR REPLACE TEMP VIEW gold AS SELECT * FROM read_parquet({literal(file)})")
    found = []
    for number, one in enumerate(db.extract_statements(asset.audits), 1):
        sql = one.query.strip().rstrip(";")
        rows = db.execute(f"SELECT count(*) FROM ({sql}\n)").fetchall()[0][0]
        found.append(Check(f"audit:{number}", f"audit {number} finds {rows} wrong rows: {' '.join(sql.split())[:120]}"
                           if rows else None, rows, 0))
    return found


def hygiene(rules: dict[str, int], first: dict[str, str]) -> list[Check]:
    """A secret in the source is a leak somebody has to look at, so no quarantine ratio allows it."""
    bad = {rule: count for rule, count in rules.items() if ":secret_" in rule}
    words = [f"{rule.partition(':')[0]} holds what looks like a secret ({rule.partition(':secret_')[2]}, {count} rows, "
             f"first at {first[rule]})" for rule, count in bad.items()]
    hint = '; if it is none, allow it with may_contain'
    return [Check("secrets", "; ".join(words) + hint if words else None, sum(bad.values()), 0)]


def table(db: duckdb.DuckDBPyConnection, asset: Asset, file: Path, before: Previous | None, *,
          complete: bool = True, added: Sequence[str] = ()) -> list[Check]:
    """The checks over a written table, staged or published.

    ``complete``: no partition is missing. Before that a table may well have fewer rows than ``min_rows``.
    ``added``: the partitions ``before`` did not have. A backfill makes a table grow and moves its values, so only
    the partitions both have are compared.
    """
    names = [c.name for c in asset.columns]
    whole = f"read_parquet({literal(file)})"
    rows, nulls = _count(db, whole, names)
    few = complete and rows < asset.min_rows
    found = [Check("min_rows", f"{rows} rows, fewer than {asset.min_rows}" if few else None, rows, asset.min_rows)]
    for column in asset.columns:
        if column.max_null_ratio is not None:
            share = nulls[column.name] / rows if rows else 0.0
            found.append(Check(f"nulls:{column.name}", f"{share:.1%} of {column.name} is missing, "
                               f"{column.max_null_ratio:.1%} are allowed" if share > column.max_null_ratio else None,
                               share, column.max_null_ratio))
    found += own(db, asset, file)
    if before is None:
        return found
    if added and asset.partitions:
        whole = f"(FROM {whole} WHERE NOT ({among(asset.partitions.sql(), added)}))"
        rows, nulls = _count(db, whole, names)
    found += _size(asset, rows, before.rows)
    if asset.version > before.schema["version"]:
        return found
    if not before.file.is_file():
        return found  # expired since; happens only when an old snapshot is audited again
    types = {c["name"]: c["type"] for c in before.schema["columns"]}
    same = [c for c in asset.columns if c.name in types and c.name not in (*asset.key, asset.event_time)]
    earlier = f"read_parquet({literal(before.file)})"
    rows_before, nulls_before = _count(db, earlier, [c.name for c in same])
    for column in same:
        if column.max_null_ratio is None and not column.required:
            found.append(_null_rise(column.name, nulls[column.name], rows, nulls_before[column.name], rows_before))
        if {column.type, types[column.name]} <= NUMBERS and asset.max_drift < 1:
            found.append(_drift(db, asset, column.name, whole, earlier))
    return found


def _count(db: duckdb.DuckDBPyConnection, table: str, names: list[str]) -> tuple[int, dict[str, int]]:
    counts = "".join(f", count(*) - count({quote(n)})" for n in names)
    rows, *nulls = db.execute(f"SELECT count(*){counts} FROM {table}").fetchall()[0]
    return rows, dict(zip(names, nulls, strict=True))


def _size(asset: Asset, rows: int, before: int) -> list[Check]:
    least = before * (1 - asset.max_shrink_ratio)
    most = before * (1 + (GROWTH if asset.max_growth_ratio is None else asset.max_growth_ratio))
    grown = before > 0 and rows > most and (asset.max_growth_ratio is not None or rows >= GROWTH_FROM)
    return [Check("shrink", f"the table shrinks from {before} to {rows} rows" if rows < least else None, rows, least),
            Check("growth", f"the table grows from {before} to {rows} rows" if grown else None, rows, most)]


def _null_rise(name: str, now: int, rows: int, was: int, rows_before: int) -> Check:
    share, share_before = now / rows if rows else 0.0, was / rows_before if rows_before else 0.0
    rise, limit = share - share_before, NULL_RISE
    if rows and rows_before:
        pooled = (now + was) / (rows + rows_before)
        limit = max(limit, NULL_ERRORS * math.sqrt(pooled * (1 - pooled) * (1 / rows + 1 / rows_before)))
    return Check(f"null_rise:{name}", f"missing values of {name} rise from {share_before:.1%} to {share:.1%}"
                 if rise > limit else None, rise, limit)


def _drift(db: duckdb.DuckDBPyConnection, asset: Asset, name: str, now: str, before: str) -> Check:
    def values(table: str, new: int) -> str:
        return (f"SELECT CAST({quote(name)} AS DOUBLE) AS v, {new} AS new, {1 - new} AS old "
                f"FROM {table} WHERE {quote(name)} IS NOT NULL")

    gap, n, m = db.execute(f"""
        SELECT max(abs(a / nullif(n, 0) - b / nullif(m, 0))), any_value(n), any_value(m) FROM (
            SELECT sum(sum(new)) OVER (ORDER BY v) AS a, sum(sum(old)) OVER (ORDER BY v) AS b,
                   sum(sum(new)) OVER () AS n, sum(sum(old)) OVER () AS m
            FROM ({values(now, 1)} UNION ALL {values(before, 0)}) GROUP BY v)""").fetchall()[0]
    if gap is None:  # no values on one side: the share of missing values tells
        return Check(f"drift:{name}")
    limit = max(asset.max_drift, CHANCE * math.sqrt((n + m) / (n * m)))
    return Check(f"drift:{name}", f"the values of {name} moved by {gap:.2f} since the last snapshot, {limit:.2f} is "
                 "allowed (0: same distribution, 1: no overlap)" if gap > limit else None, gap, limit)
