"""Parts of a table that are built, checked and explained one by one.

[partitions]
column = "month"          # a column of the table
by = "month"              # day, month or year of it ...
start = "2015-01"         # ... from this one to the current one
values = ["DE", "FR"]     # or, in place of by and start: a fixed list of its values
same = ["prices"]         # names in [inputs]: partition p reads only partition p of them
lookback = 2              # a source with {from}: read so many partitions before the newest one again

Every snapshot still is one ``data.parquet`` with the whole table (docs/architecture/0003-partitions.md). A run that
builds some partitions copies the others from the snapshot before. A table without ``[partitions]`` has one, ``*``.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any

WHOLE = "*"
FORMS = {"day": "%Y-%m-%d", "month": "%Y-%m", "year": "%Y"}


class PartitionError(ValueError):
    """There is no such partition."""


@dataclass(frozen=True)
class Partitions:
    column: str
    by: str = ""
    start: str = ""
    values: tuple[str, ...] = ()
    same: tuple[str, ...] = ()
    lookback: int = 0

    def __post_init__(self) -> None:
        if not isinstance(self.start, str):
            raise TypeError('start is a text, for example "2015-01"')
        if bool(self.by) == bool(self.values):
            raise ValueError("partitions have either by and start, or values")
        if self.by and (self.by not in FORMS or not self.start):
            raise ValueError(f"partitions go by {', '.join(FORMS)}, and have a start")
        if self.by:
            self.period(self.start)
        if len(set(self.values)) != len(self.values) or not all(isinstance(v, str) and v for v in self.values):
            raise ValueError("the values of partitions are different texts")
        if type(self.lookback) is not int or self.lookback < 0:
            raise ValueError("lookback is a number of partitions, 0 or more")

    def period(self, key: str) -> tuple[date, date]:
        """The first day of a partition, and the first day after it."""
        try:
            first = datetime.strptime(key, FORMS[self.by]).date()
        except ValueError:
            first = date.min
        if first.strftime(FORMS[self.by]) != key:
            raise PartitionError(f"{key!r} is not a {self.by} like {date(2026, 1, 31).strftime(FORMS[self.by])}")
        if self.by == "day":
            return first, first + timedelta(days=1)
        # 32 days after the first of a month is always in the next one.
        after = first.replace(year=first.year + 1) if self.by == "year" else (first + timedelta(days=32)).replace(day=1)
        return first, after

    def keys(self, now: datetime) -> list[str]:
        """Every partition there should be at ``now``, in order."""
        if self.values:
            return list(self.values)
        found, (day, after) = [], self.period(self.start)
        while day <= now.date():
            found.append(day.strftime(FORMS[self.by]))
            day, after = after, self.period(after.strftime(FORMS[self.by]))[1]
        return found

    def sql(self) -> str:
        """The partition a row belongs to."""
        return f"strftime(\"{self.column}\", '{FORMS[self.by]}')" if self.by else f'CAST("{self.column}" AS VARCHAR)'

    def known(self, now: datetime) -> str:
        """SQL: the row is in one of the partitions there should be at ``now``."""
        if self.values:
            return among(self.sql(), self.values)
        last = self.keys(now)[-1:] or [self.start]
        return (f"\"{self.column}\" >= DATE '{self.period(self.start)[0]}' AND "
                f"\"{self.column}\" < DATE '{self.period(last[0])[1]}'")

    def shape(self) -> dict[str, Any]:
        """What decides which rows a partition has. Two tables with the same ``by`` and ``values`` fit together."""
        return {"column": self.column, "by": self.by, "values": list(self.values)}


def among(partitioned: str, keys: Iterable[str]) -> str:
    """SQL: the row is in one of these partitions."""
    listed = ", ".join("'" + key.replace("'", "''") + "'" for key in keys)
    return f"{partitioned} IN ({listed})" if listed else "false"


def within(spec: Partitions | None, keys: Sequence[str], text: str) -> list[str]:
    """The partitions a range names: ``2024-01..2024-06``, ``2024-01..``, ``..``, one key, or keys with commas.

    A range over time may be given in another unit than the partitions: 2024..2024 is every month of 2024.
    """
    if spec is None:
        return list(keys)
    if ".." not in text:
        wanted = [part.strip() for part in text.split(",")]
        if spec.values:
            if unknown := sorted(set(wanted) - set(keys)):
                raise PartitionError(f"no partition is called {', '.join(unknown)}")
            return [key for key in keys if key in wanted]
        return [key for key in keys if any(_overlap(spec, key, part, part) for part in wanted)]
    first, last = (part.strip() for part in text.split("..", 1))
    if spec.values:
        if unknown := sorted({first, last} - {""} - set(keys)):
            raise PartitionError(f"no partition is called {', '.join(unknown)}")
        begin, end = keys.index(first) if first else 0, keys.index(last) if last else len(keys) - 1
        return list(keys[begin:end + 1])
    return [key for key in keys if _overlap(spec, key, first, last)]


def _overlap(spec: Partitions, key: str, first: str, last: str) -> bool:
    begin, after = spec.period(key)
    return (not first or after > _any(first)[0]) and (not last or begin < _any(last)[1])


def _any(key: str) -> tuple[date, date]:
    for by in FORMS:
        try:
            return Partitions("x", by=by, start=key).period(key)
        except ValueError:
            continue
    raise PartitionError(f"{key!r} is not a day, a month or a year, for example 2026-01-31, 2026-01 or 2026")
