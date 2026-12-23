"""Answers that are too large for the context of a model: the caller gets a digest, and the rest as a resource.

They are kept in the memory of the server, for an hour and up to a limit. So nothing of a table is written to a
second place, and a server that may only read the lakehouse can do it too. After a restart the tool is called again.
"""

from __future__ import annotations

import hashlib
import json
import secrets
import threading
import time
from collections import OrderedDict
from typing import Any

from .access import Caller, Denied

SCHEME = "metron://answers/"
SECONDS, MOST_BYTES = 3600, 64 * 2**20
ONE = 200  # a value of an answer up to this size is repeated in the digest


class Answers:
    def __init__(self) -> None:
        self._kept: OrderedDict[str, tuple[str, float, str]] = OrderedDict()  # id -> caller, until, text
        self._lock = threading.Lock()

    def fit(self, caller: Caller, answer: dict[str, Any], limit: int) -> dict[str, Any]:
        """``answer``, or its digest if it is larger than ``limit`` bytes as the library writes it."""
        size = _size(answer)
        if not limit or size <= limit:
            return answer
        text = json.dumps(answer, default=str)
        name = secrets.token_urlsafe(24)
        with self._lock:
            self._kept[name] = (caller.id, time.monotonic() + SECONDS, text)
            while len(self._kept) > 1 and (sum(len(kept[2]) for kept in self._kept.values()) > MOST_BYTES
                                           or next(iter(self._kept.values()))[1] < time.monotonic()):
                self._kept.popitem(last=False)
        left_out: dict[str, str] = {}
        spilled = {"uri": SCHEME + name, "bytes": len(text.encode()), "sha256": hashlib.sha256(text.encode()).hexdigest(),
                   "how": "read this resource for the whole answer, or ask for less", "left_out": left_out}
        shown: dict[str, Any] = {"spilled": spilled}
        for key, value in answer.items():  # what is short stays, for example a plan_token
            if _size(value) <= ONE and _size(shown | {key: value}) <= limit:
                shown[key] = value
        for key, value in answer.items():
            if key not in shown:
                left_out[key] = f"{len(value)} entries" if isinstance(value, list | dict) else f"{_size(value)} bytes"
                if _size(shown) > limit:
                    del left_out[key]
        return shown

    def get(self, caller: Caller, uri: str) -> str:
        with self._lock:
            owner, until, text = self._kept.get(uri.removeprefix(SCHEME), ("", 0.0, ""))
        if owner != caller.id or until < time.monotonic():
            raise Denied("there is no such answer for you: it is too old, or the server has restarted. Call the tool again")
        return text


def _size(value: Any) -> int:
    return len(json.dumps(value, default=str, indent=2).encode())
