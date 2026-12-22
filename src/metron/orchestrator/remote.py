"""Waves that run on a Praxis host, followed through its client.

What is to be sent is written down before it is sent, and named by the wave, so a repeated submission is answered
with the process that is there already. The last event that was seen is kept after each one. After a crash the same
wave goes on from there.
"""

from __future__ import annotations

import asyncio
import json
import os
import shlex
import time
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from ..catalog import Catalog
from ..contract import Asset
from . import wave
from .ledger import Ledger

#: Give up a wave when the host has not answered for this long. It can be resumed.
SILENCE_SECONDS = 600.0


class Praxis:
    def __init__(self, catalog: Catalog, ledger: Ledger, url: str, token: str, *, program: Sequence[str] = ("metron",),
                 silence_seconds: float = SILENCE_SECONDS) -> None:
        from ..compiler import praxis

        self.compiler, self.catalog, self.ledger = praxis, catalog, ledger
        self.url, self.token, self.program, self.silence = url, token, program, silence_seconds

    @classmethod
    def from_environment(cls, catalog: Catalog, ledger: Ledger, environ: Mapping[str, str] = os.environ) -> Praxis | None:
        """With METRON_PRAXIS_URL and METRON_PRAXIS_TOKEN waves run there, else in this process."""
        url = environ.get("METRON_PRAXIS_URL")
        return cls(catalog, ledger, url, environ.get("METRON_PRAXIS_TOKEN", ""),
                   program=shlex.split(environ.get("METRON_PRAXIS_PROGRAM", "metron"))) if url else None

    def run(self, assets: Mapping[str, Asset], key: str, chosen: wave.Cells, *, row: str, memory: str, threads: int,
            beat: Callable[[], None]) -> dict[str, dict[str, Any]]:
        """Build a wave there and publish it here. ``row``: its key in the ledger; ``key`` counts attempts too."""
        wave.prepare(assets, self.catalog, key, chosen, datetime.now(UTC).replace(tzinfo=None), memory=memory,
                     threads=threads)
        approved: dict[str, str] = {}
        for name, spec in self.compiler.specs(self.catalog, key, self.program).items():
            digest, problem = asyncio.run(self._follow(f"{key}:{name}", row, spec, beat))
            if problem:
                refused = wave.reject(self.catalog, key, name)
                raise wave.WaveError(f"{name} was not published: "
                                     + ("; ".join(refused["problems"]) if refused else problem),
                                     {name: refused} if refused else {})
            approved[name] = digest
        return wave.adopt(self.catalog, key, approved)

    async def _follow(self, key: str, row: str, spec: Any, beat: Callable[[], None]) -> tuple[str, str | None]:
        """The digest of the receipt that was approved, or why there is none."""
        from praxis.client import Client, ClientAPIError
        from praxis.client.http import ClientHTTPTransport
        from praxis.transport.http import TransportError

        client = Client(ClientHTTPTransport(self.url, headers={"Authorization": f"Bearer {self.token}"}, timeout=30))
        known = self.ledger.submission(key, row)
        process, cursor, heard, pause = known["process_id"], known["cursor"], time.monotonic(), 0.2
        while True:
            try:
                if process is None:
                    process = (await client.submit(spec, idempotency_key=key)).process_id
                    self.ledger.follow(key, process, cursor)
                async for entry in client.events(process, after=cursor):
                    cursor, heard, pause = entry.cursor, time.monotonic(), 0.2
                    self.ledger.follow(key, process, cursor)
                    beat()
                view = await client.inspect(process)
                heard = time.monotonic()
                beat()
                if view.result is not None:
                    return _verdict(view.result)
                if view.state.value in ("completed", "failed", "cancelled"):
                    return "", "Praxis has lost the result of the process"
            except ClientAPIError as error:
                return "", f"Praxis refused the request: {error.status} {error.code}"
            except TransportError as error:  # also a quiet stream that timed out
                if time.monotonic() - heard > self.silence:
                    return "", f"Praxis has not answered for {self.silence:.0f} s: {error}"
            await asyncio.sleep(pause)
            pause = min(pause * 2, 10)


def _verdict(result: Any) -> tuple[str, str | None]:
    report = result.verification
    if result.state.value != "completed" or report is None or not report.approved:
        found = "; ".join(r.reason for r in report.results if r.status.value != "pass") if report else ""
        return "", f"Praxis did not approve it: {found or result.outcome.reason}"
    try:
        return str(json.loads(result.outcome.stdout)["receipt_sha256"]), None
    except (ValueError, KeyError, TypeError):
        return "", "the process did not say what it built"
