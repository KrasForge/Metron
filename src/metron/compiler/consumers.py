"""Programs outside Metron that read its tables, one file each: ``consumers/<name>.toml``.

    title = "What it is"
    [[reads]]
    asset = "eurostat_unemployment"
    [[reads.columns]]
    name = "rate"
    type = "number"                       # optional, like the unit: left out, the reader does not rely on it
    unit = "percent of the labour force"
"""

from __future__ import annotations

import tomllib
from dataclasses import dataclass
from pathlib import Path

from ..contract import TYPES, ContractError


@dataclass(frozen=True)
class Need:
    asset: str
    column: str
    type: str | None = None
    unit: str | None = None


@dataclass(frozen=True)
class Consumer:
    name: str
    title: str
    needs: tuple[Need, ...]


def load_all(directory: Path) -> list[Consumer]:
    return [load(path) for path in sorted(directory.glob("*.toml"))]


def load(path: Path) -> Consumer:
    try:
        raw = tomllib.loads(path.read_text(encoding="utf-8"))
        needs = []
        for read in raw["reads"]:
            if not read["columns"] or set(read) - {"asset", "columns"}:
                raise ValueError("a read is an asset and its columns")
            for column in read["columns"]:
                if set(column) - {"name", "type", "unit"} or column.get("type", "text") not in TYPES:
                    raise ValueError(f"a column is a name, and a type of {sorted(TYPES)} or a unit: {column}")
                needs.append(Need(read["asset"], column["name"], column.get("type"), column.get("unit")))
        if not needs or set(raw) - {"title", "reads"}:
            raise ValueError("a consumer has a title and [[reads]]")
        return Consumer(path.stem, raw["title"], tuple(needs))
    except (OSError, KeyError, TypeError, AttributeError, ValueError) as error:
        raise ContractError(f"{path}: {type(error).__name__}: {error}") from error
