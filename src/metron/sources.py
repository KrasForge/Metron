"""Where raw rows come from: a file beside the asset, or one HTTPS download.

CSV is read here and not by DuckDB. Its reader guesses, and a wrong guess loses rows without a word: it takes a
line that starts with ``#`` for a comment, and lines before the first one that looks regular for a title. One bad
line in a large file stops it as a whole. Here each line is counted, and one that is no proper row is kept with its
number and what is wrong with it.

Some publishers write a title or a licence above the header. ``header = "Year,Jan"`` in [source] says how the header
starts; the lines above it are counted in the receipt as ``title_lines``.

OFX, the file a bank gives for a statement, is read here too: DuckDB has no reader for it. Each ``<STMTTRN>`` is one
row; the account and the currency of its statement are added to it.
"""

from __future__ import annotations

import csv
import gzip
import html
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
MOST_TITLE_LINES = 50
READERS = {
    "csv": "",  # see load()
    "ofx": "",  # see _load_ofx()
    "json": "read_json(?, format='auto', sample_size=-1)",  # all of it: a late column is a column too
    "parquet": "read_parquet(?)",
}
UNDECODED = re.compile("[\udc80-\udcff]")
#: What a transaction in OFX can say, without the rare parts. PAYEE has a NAME of its own, further in.
OFX_COLUMNS = ("TRNTYPE", "DTPOSTED", "DTUSER", "DTAVAIL", "TRNAMT", "FITID", "CHECKNUM", "REFNUM", "NAME", "MEMO")
OFX_PARTS = re.compile(r"<CURDEF>(?P<currency>[^<\r\n]*)|<(?P<of>(?:BANK|CC)ACCTFROM)>(?P<account>.*?)</(?P=of)>"
                       r"|<STMTTRN>(?P<row>(?:(?!</?STMTTRN>).)*)(?P<end></STMTTRN>)?", re.DOTALL)


def fetch(asset: Asset, target: Path) -> dict[str, Any]:
    """Put the raw file at ``target`` and say where it came from."""
    source = asset.source
    if source.get("format") not in READERS:
        raise ContractError(f"{asset.id}: source.format is one of {sorted(READERS)}")
    if "path" in source:
        path = (asset.directory / source["path"]).resolve()
        shutil.copyfile(path, target)
        return {"path": source["path"]}
    if "connector" in source:
        from .packs import code

        code.fetch((asset.directory / source["connector"]).resolve(),
                   {k: v for k, v in source.items() if k not in ("connector", "connector_sha256", "env")}, target,
                   float(source.get("timeout_s", 120)), source.get("env", ()))
        return {"connector": source["connector"], "connector_sha256": source["connector_sha256"]}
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


def _title(asset: Asset, stream: IO[str], header: str) -> int:
    """Go to the header, and say how many lines stand above it. Somebody wrote down how it starts: no guess."""
    for above in range(MOST_TITLE_LINES + 1):
        place, line = stream.tell(), stream.readline()
        if line.startswith(header):
            stream.seek(place)
            return above
    raise ContractError(f"{asset.id}: none of the first {MOST_TITLE_LINES + 1} lines starts with {header!r} (source.header)")


def rows(stream: IO[str], delimiter: str, above: int = 0) -> Iterator[tuple[int, str, list[str] | None]]:
    """(first line, its text, its fields) of each row. No fields: the quotes are wrong.

    Nobody can say where a row ends when its quotes are wrong, so each line the reader took for it counts alone.
    A quote that is never closed takes every line after it.
    """
    lines = _Lines(stream)
    lines.number = above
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
    if asset.source["format"] == "ofx":
        return _load_ofx(db, asset, file)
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
        above = _title(asset, stream, asset.source["header"]) if asset.source.get("header") else 0
        for line, text, fields in rows(stream, delimiter, above):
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
    return {"read": read, "malformed": bad, "blank_lines": blank, **({"title_lines": above} if above else {})}


def _load_ofx(db: duckdb.DuckDBPyConnection, asset: Asset, file: Path) -> dict[str, int]:
    """OFX 1 is SGML, where a value ends with its line; OFX 2 is XML. Blocks have an end tag in both."""
    body = file.read_bytes()
    try:
        text = body.decode("utf-8-sig")
    except UnicodeDecodeError:  # OFX 1 is written in the Western code page of Windows
        text = body.decode("cp1252", "backslashreplace")
    if "<OFX>" not in text or "</OFX>" not in text:
        raise ContractError(f"{asset.id}: the source is no OFX file, or its end is missing")
    names = ("ACCTID", "CURDEF", *OFX_COLUMNS)
    db.execute(f"CREATE TEMP TABLE raw ({', '.join(name + ' VARCHAR' for name in names)})")
    good, broken = list[tuple[str | None, ...]](), list[tuple[int, str, str]]()
    account = currency = None
    for part in OFX_PARTS.finditer(text):
        if part["currency"] is not None:
            currency = part["currency"].strip()
        elif part["account"] is not None:
            account = _ofx_value(part["account"], "ACCTID")
        elif part["end"]:
            row = part["row"]
            # Amounts are in the currency of the statement, unless the transaction names another one.
            own = re.search(r"<CURRENCY>.*?<CURSYM>\s*([A-Z]{3})", row, re.DOTALL)
            good.append((account, own[1] if own else currency, *(_ofx_value(row, name) for name in OFX_COLUMNS)))
        else:
            broken.append((text.count("\n", 0, part.start()) + 1, "row:no_end_tag", part["row"].strip()))
    if good:
        db.executemany(f"INSERT INTO raw VALUES ({', '.join('?' * len(names))})", good)
    if broken:
        db.executemany("INSERT INTO malformed VALUES (?, ?, ?)", broken)
    if text.count("<STMTTRN>") != len(good) + len(broken):
        raise ContractError(f"{asset.id}: not every transaction of the source could be read")
    return {"read": len(good) + len(broken), "malformed": len(broken)}


def _ofx_value(block: str, name: str) -> str | None:
    found = re.search(rf"<{name}>([^<\r\n]*)", block)
    return html.unescape(found[1]).strip() or None if found else None
