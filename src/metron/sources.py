"""Where raw rows come from: a file beside the asset, or one HTTPS download."""

from __future__ import annotations

import gzip
import shutil
import urllib.request
from pathlib import Path
from typing import Any

from .contract import Asset, ContractError

AGENT = "metron/0.1 (data refinery)"
MAX_BYTES = 500_000_000
READERS = {
    "csv": "read_csv(?, all_varchar=true, header=true, delim={delimiter})",
    "json": "read_json(?, format='auto')",
    "parquet": "read_parquet(?)",
}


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


def reader(asset: Asset) -> str:
    delimiter = str(asset.source.get("delimiter", ",")).replace("'", "''")
    return READERS[asset.source["format"]].format(delimiter=f"'{delimiter}'")
