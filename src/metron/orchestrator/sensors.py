"""Sensors: a cheap look that says whether a source has something new, so nobody downloads it to find out.

[sensor]                          # in asset.toml, beside [source]
kind = "http"                     # the ETag of a page, or its Last-Modified. Default: the address of the source
url = "https://example.org/data.csv"
kind = "s3"                       # the names and ETags below a prefix, with the AWS variables of the deliveries
bucket = "drop"
prefix = "prices/"
kind = "nats"                     # the newest message of a JetStream subject, at $METRON_NATS_URL
stream = "SOURCES"
subject = "prices.new"
every_seconds = 60                # between two looks
burst_seconds = 60                # wait this long after the first change, so a burst of them is one run

A look gives a cursor, an opaque text. It is kept in ``orchestrator.db`` until the run it caused has ended, so a
crash repeats that run and loses nothing. The run is named ``metron:<asset>:<sha256 of the cursor>``.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import urllib.error
import urllib.request
from collections.abc import Callable
from typing import Any

from ..contract import Asset, ContractError
from ..sources import AGENT
from .ledger import Ledger

FIELDS = {"http": {"url"}, "s3": {"bucket", "prefix"}, "nats": {"stream", "subject"}}
TIMING = {"every_seconds", "burst_seconds"}


def http(options: dict[str, Any], before: str) -> str:
    """Ask with If-None-Match. A server without ETag and Last-Modified cannot be watched."""
    headers = {"User-Agent": AGENT}
    kind, _, mark = before.partition(" ")
    if mark:
        headers["If-None-Match" if kind == "etag" else "If-Modified-Since"] = mark
    request = urllib.request.Request(options["url"], headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=30) as response:  # the body is not read
            if etag := response.headers.get("ETag"):
                return f"etag {etag}"
            if changed := response.headers.get("Last-Modified"):
                return f"changed {changed}"
    except urllib.error.HTTPError as error:
        if error.code == 304:
            return before
        raise
    raise OSError(f"{options['url']} sends neither ETag nor Last-Modified")


def s3(options: dict[str, Any], before: str, client: Any = None) -> str:
    if client is None:
        from ..delivery import Bucket

        client = Bucket(options["bucket"], os.environ.get("METRON_S3_ENDPOINT"),
                        os.environ.get("AWS_REGION", "us-east-1")).client
    found = hashlib.sha256()
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=options["bucket"], Prefix=options["prefix"]):
        for item in page.get("Contents", []):
            found.update(f"{item['Key']}\0{item['ETag']}\n".encode())
    return found.hexdigest()


def nats(options: dict[str, Any], before: str) -> str:
    from nats.js.errors import NotFoundError

    from ..delivery import Events

    events = Events(os.environ.get("METRON_NATS_URL", ""))

    async def last() -> str:
        client = await events.nats.connect(events.url, connect_timeout=events.timeout, allow_reconnect=False)
        try:
            message = await client.jetstream(timeout=events.timeout).get_last_msg(options["stream"], options["subject"])
            return str(message.seq)
        except NotFoundError:
            return before  # no message yet
        finally:
            await client.close()

    return asyncio.run(asyncio.wait_for(last(), events.timeout * 3))


KINDS: dict[str, Callable[[dict[str, Any], str], str]] = {"http": http, "s3": s3, "nats": nats}


def options(asset: Asset) -> dict[str, Any]:
    """The sensor of an asset, with its defaults."""
    found = {"every_seconds": 60, "burst_seconds": 60, **asset.sensor}
    kind = found.pop("kind", None)
    if kind == "http" and "url" in asset.source:
        found.setdefault("url", asset.source["url"])
    if kind not in KINDS or set(found) != FIELDS[kind] | TIMING:
        raise ContractError(f"{asset.id}: a sensor has a kind of {sorted(KINDS)}, and " + "; ".join(
            f"{k}: {', '.join(sorted(v))}" for k, v in FIELDS.items()) + f"; {' and '.join(sorted(TIMING))} may be set")
    if any(type(found[name]) not in (int, float) or found[name] < 0 for name in TIMING):
        raise ContractError(f"{asset.id}: {' and '.join(sorted(TIMING))} are numbers of seconds")
    if kind == "http" and not str(found["url"]).startswith("https://"):
        raise ContractError(f"{asset.id}: a sensor asks an https address")
    return found | {"kind": kind}


def look(asset: Asset, ledger: Ledger, now: float) -> None:
    """Ask the sensor if it is time to, and keep what it says."""
    wanted, row = options(asset), ledger.cursors().get(asset.id)
    if row and now - row["last_tick_at"] < wanted["every_seconds"]:
        return
    before = row["opaque_cursor"] if row and row["kind"] == wanted["kind"] else ""
    cursor = before
    try:
        cursor = KINDS[wanted["kind"]](wanted, before)
    finally:  # after an error too: the next look is not before its time
        ledger.sensed(asset.id, wanted["kind"], cursor, now, wanted["burst_seconds"])


def pending(asset: Asset, ledger: Ledger, now: float) -> tuple[str, str] | None:
    """(idempotency key, cursor) of the run a sensor asks for, once its burst is over."""
    row = ledger.cursors().get(asset.id)
    if row is None or not row["pending_burst_count"] or now < row["coalesce_until_at"]:
        return None
    return f"metron:{asset.id}:{hashlib.sha256(row['opaque_cursor'].encode()).hexdigest()}", row["opaque_cursor"]
