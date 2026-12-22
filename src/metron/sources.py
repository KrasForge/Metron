"""Where raw rows come from: a file beside the asset, or one HTTPS download.

CSV is read here and not by DuckDB. Its reader guesses, and a wrong guess loses rows without a word: it takes a
line that starts with ``#`` for a comment, and lines before the first one that looks regular for a title. One bad
line in a large file stops it as a whole. Here each line is counted, and one that is no proper row is kept with its
number and what is wrong with it.
"""

from __future__ import annotations

import csv
import gzip
import re
import shutil
import urllib.request
from collections.abc import Iterator
from pathlib import Path
from typing import IO, Any

import duckdb

from .contract import Asset, ContractError

AGENT = "metron/0.1 (data refinery)"
MAX_BYTES = 500_000_000
READERS = {
    "csv": "",  # see load()
    "json": "read_json(?, format='auto', sample_size=-1)",  # all of it: a late column is a column too
    "parquet": "read_parquet(?)",
}
UNDECODED = re.compile("[\udc80-\udcff]")


def fetch(asset: Asset, target: Path) -> dict[str, Any]:
    """Put the raw file at ``target`` and say where it came from."""
    source = asset.source
    if source.get("format") not in READERS:
        raise ContractError(f"{asset.id}: source.format is one of {sorted(READERS)}")
    if "path" in source:
        path = (asset.directory / source["path"]).resolve()
        shutil.copyfile(path, target)
        return {"path": source["path"]}
    url = source.get("url", "")
    if not url.startswith("https://"):
        raise ContractError(f"{asset.id}: a source is a path beside the asset or an https address")
    request = urllib.request.Request(url, headers={"User-Agent": AGENT, "Accept-Encoding": "gzip"})
    with urllib.request.urlopen(request, timeout=float(source.get("timeout_s", 120))) as response:
        body = response.read(MAX_BYTES + 1)
        if len(body) > MAX_BYTES:
            raise ContractError(f"{asset.id}: the download is larger than {MAX_BYTES} bytes")
        if response.headers.get("Content-Encoding") == "gzip":
            body = gzip.decompress(body)
        found = {"url": response.url, "status": response.status, "last_modified": response.headers.get("Last-Modified")}
    target.write_bytes(body)
    return found


class _Lines:
    """The lines of a file, and which of them the CSV reader took for its last row."""

    def __init__(self, stream: IO[str]) -> None:
        self.stream, self.number, self.taken = stream, 0, list[str]()

    def __iter__(self) -> Iterator[str]:
        for line in self.stream:
            self.number += 1
            self.taken.append(line)
            yield line


def rows(stream: IO[str], delimiter: str) -> Iterator[tuple[int, str, list[str] | None]]:
    """(first line, its text, its fields) of each row. No fields: the quotes are wrong.

    Nobody can say where a row ends when its quotes are wrong, so each line the reader took for it counts alone.
    A quote that is never closed takes every line after it.
    """
    lines = _Lines(stream)
    reader = csv.reader(lines, delimiter=delimiter, strict=True)
    while True:
        lines.taken.clear()
        first = lines.number + 1
        try:
            fields = next(reader)
            yield first, "".join(lines.taken), fields
        except StopIteration:
            return
        except csv.Error:
            for offset, line in enumerate(lines.taken):
                yield first + offset, line, None


def _names(header: list[str]) -> list[str]:
    """Column names as DuckDB would give them: no empty one, none twice (it ignores case)."""
    names: list[str] = []
    for position, name in enumerate(header):
        name = base = _readable(name) or f"column{position}"
        repeated = 0
        while name.lower() in (n.lower() for n in names):
            repeated += 1
            name = f"{base}_{repeated}"
        names.append(name)
    return names


def _readable(text: str) -> str:
    """Bytes that are no UTF-8 are written as \\xe9."""
    return text.encode("utf-8", "surrogateescape").decode("utf-8", "backslashreplace")


def load(db: duckdb.DuckDBPyConnection, asset: Asset, file: Path) -> dict[str, int]:
    """Make the tables ``raw`` (all rows) and, for CSV, ``lines`` (where each stood); fill ``malformed``."""
    if asset.source["format"] != "csv":
        db.execute(f"CREATE TEMP TABLE raw AS SELECT * FROM {READERS[asset.source['format']]}", [str(file)])
        return {"read": db.execute("SELECT count(*) FROM raw").fetchall()[0][0], "malformed": 0}
    delimiter = str(asset.source.get("delimiter", ","))
    if len(delimiter) != 1:
        raise ContractError(f"{asset.id}: a delimiter is one character")
    csv.field_size_limit(MAX_BYTES)
    clean, broken = file.with_name("clean.csv"), file.with_name("broken.csv")
    read = bad = blank = 0
    names: list[str] = []
    with (open(file, encoding="utf-8-sig", errors="surrogateescape", newline="") as stream,
          open(clean, "w", encoding="utf-8", newline="") as good_file,
          open(broken, "w", encoding="utf-8", newline="") as bad_file):
        good, wrong = (csv.writer(f, quoting=csv.QUOTE_ALL, lineterminator="\n") for f in (good_file, bad_file))
        for line, text, fields in rows(stream, delimiter):
            if fields == [] and len(names) != 1:
                blank += 1  # an empty line holds nothing; in a table of one column it is a row without a value
                continue
            if not names:
                if fields is None:
                    raise ContractError(f"{asset.id}: the quotes in the header of the source are wrong")
                names = _names(fields)
                continue
            read += 1
            rule = ("broken_quotes" if fields is None else "not_utf8" if UNDECODED.search(text)
                    else "too_many_fields" if len(fields) > len(names)
                    else "too_few_fields" if len(fields or [""]) < len(names) else None)
            if rule or fields is None:
                bad += 1
                wrong.writerow([line, f"row:{rule}", _readable(text.rstrip("\r\n"))])
            else:
                good.writerow([line, *(fields or [""])])
    if not names:
        raise ContractError(f"{asset.id}: the source is empty")
    ids = [f"c{n}" for n in range(len(names))]
    known = ("read_csv(?, auto_detect=false, header=false, delim=',', quote='\"', escape='\"', comment='', "
             "new_line='\\n', columns={%s})")
    source = known % ", ".join(["'line': 'BIGINT'", *(f"'{i}': 'VARCHAR'" for i in ids)])
    named = ", ".join(f"{i} AS " + '"' + name.replace('"', '""') + '"' for i, name in zip(ids, names, strict=True))
    # Row n of ``raw`` is row n of ``lines``: DuckDB keeps the order of a file.
    db.execute(f"CREATE TEMP TABLE raw AS SELECT {named} FROM {source}", [str(clean)])
    db.execute(f"CREATE TEMP TABLE lines AS SELECT line FROM {source}", [str(clean)])
    if bad:
        db.execute("INSERT INTO malformed SELECT * FROM "
                   + known % "'line': 'BIGINT', 'rule': 'VARCHAR', 'source_text': 'VARCHAR'", [str(broken)])
    clean.unlink()
    broken.unlink()
    return {"read": read, "malformed": bad, "blank_lines": blank}
