"""Escalation and review-item routing to Modulo Reviewer Inbox and Noesis.

Metron never opens Noesis or Modulo databases directly (METRON-INV-06). Instead, when configured via
environment variables or injected callbacks, it emits:

- Structured (and optionally HMAC-signed) Modulo Reviewer Inbox cards for tripped schema-drift
  circuit breakers and held large backfills.
- Structured Noesis alerts for tripped circuit breakers.
- Structured Noesis ``review_items`` payloads for entity-matcher review-band candidates.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from .catalog import write_json
from .contract import Asset
from .wap import receipts

MODULO_URL_ENV = "METRON_MODULO_INBOX_URL"
MODULO_TOKEN_ENV = "METRON_MODULO_TOKEN"
MODULO_DIR_ENV = "METRON_MODULO_INBOX_DIR"

NOESIS_URL_ENV = "METRON_NOESIS_URL"
NOESIS_REVIEW_URL_ENV = "METRON_NOESIS_REVIEW_URL"
NOESIS_ALERTS_URL_ENV = "METRON_NOESIS_ALERTS_URL"
NOESIS_TOKEN_ENV = "METRON_NOESIS_TOKEN"
NOESIS_DIR_ENV = "METRON_NOESIS_OUTBOX_DIR"

CARD_CONTRACT = "modulo.inbox-card-v1"
NOESIS_REVIEW_CONTRACT = "noesis.review-items-v1"
NOESIS_ALERT_CONTRACT = "noesis.alert-v1"

SAFE_FILE = re.compile(r"[^A-Za-z0-9._-]+")


def artifact_digest(artifact: Mapping[str, Any]) -> str:
    """Canonical SHA-256 hex digest of a card artifact (matches Modulo's PraxisEvidence.digest)."""
    encoded = json.dumps(artifact, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _fit(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[: max(0, limit - 1)] + "…"


def circuit_card(
    assets: Mapping[str, Asset],
    row: Mapping[str, Any],
    stopped: Sequence[str],
    *,
    signing_key: bytes | None = None,
) -> dict[str, Any]:
    """Build a Modulo Reviewer Inbox card for a tripped circuit breaker."""
    asset = str(row["asset_id"])
    pack = assets[asset].pack if asset in assets else None
    problem = str(row["reason"])
    artifact: dict[str, Any] = {
        "asset": asset,
        "problem": problem,
        "at": str(row["tripped_at"]),
        "changes": list(row["diff"]),
        "stopped": list(stopped),
    }
    if pack:
        artifact["pack"] = pack
    title = f"Circuit of {asset} (pack {pack}) is open" if pack else f"Circuit of {asset} is open"
    card: dict[str, Any] = {
        "contract": CARD_CONTRACT,
        "source": "metron",
        "external_id": f"circuit:{asset}",
        "kind": "circuit_tripped",
        "title": _fit(title, 300),
        "summary": _fit(problem, 4000),
        "subject": _fit(f"circuit:{asset}", 512),
        "artifact_sha256": artifact_digest(artifact),
        "artifact": artifact,
    }
    return receipts.sign(card, signing_key) if signing_key is not None else card


def backfill_card(
    run: Mapping[str, Any],
    *,
    signing_key: bytes | None = None,
) -> dict[str, Any]:
    """Build a Modulo Reviewer Inbox card for a held large backfill."""
    key = str(run["backfill"])
    approval = run.get("approval") or {}
    raw_waves = run.get("waves", [])
    if isinstance(raw_waves, Mapping):
        wave_counts: dict[str, int] = {str(k): int(v) for k, v in raw_waves.items()}
        total_waves = sum(wave_counts.values())
    else:
        wave_counts = {}
        for wave in raw_waves:
            state = str(wave["state"])
            wave_counts[state] = wave_counts.get(state, 0) + 1
        total_waves = len(raw_waves)
    artifact: dict[str, Any] = {
        "backfill": key,
        "assets": list(run["assets"]),
        "range": str(run["range"]),
        "waves": wave_counts,
        "requested_by": approval.get("requested_by"),
        "requested_at": approval.get("requested_at"),
    }
    assets_text = ", ".join(str(a) for a in run["assets"])
    wave_word = "wave" if total_waves == 1 else "waves"
    requested_by = approval.get("requested_by") or "unknown"
    card: dict[str, Any] = {
        "contract": CARD_CONTRACT,
        "source": "metron",
        "external_id": key,
        "kind": "large_backfill",
        "title": _fit(f"Backfill {assets_text}", 300),
        "summary": _fit(
            f"Range {run['range']}, {total_waves} {wave_word}, asked for by {requested_by}",
            4000,
        ),
        "subject": _fit(f"backfill {key}", 512),
        "artifact_sha256": artifact_digest(artifact),
        "artifact": artifact,
    }
    return receipts.sign(card, signing_key) if signing_key is not None else card


def _post_json(url: str, payload: Mapping[str, Any], *, token: str | None = None, method: str = "POST",
               timeout: float = 10.0) -> None:
    body = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(url, data=body, headers=headers, method=method)
    with urllib.request.urlopen(request, timeout=timeout) as response:
        if response.status >= 400:
            raise OSError(f"{url}: HTTP {response.status}")


class ModuloInbox:
    """Emits Reviewer Inbox cards to Modulo over HTTP, to an outbox directory, and/or via callback."""

    def __init__(
        self,
        *,
        url: str | None = None,
        token: str | None = None,
        outbox_dir: Path | None = None,
        callback: Callable[[dict[str, Any]], None] | None = None,
        signing_key: bytes | None = None,
        timeout: float = 10.0,
    ) -> None:
        self.url = url
        self.token = token
        self.outbox_dir = outbox_dir
        self.callback = callback
        self.signing_key = signing_key
        self.timeout = timeout

    @classmethod
    def from_environment(cls, environ: Mapping[str, str] = os.environ) -> ModuloInbox | None:
        url = environ.get(MODULO_URL_ENV, "").strip() or None
        raw_dir = environ.get(MODULO_DIR_ENV, "").strip() or None
        if not url and not raw_dir:
            return None
        return cls(
            url=url,
            token=environ.get(MODULO_TOKEN_ENV, "").strip() or None,
            outbox_dir=Path(raw_dir) if raw_dir else None,
            signing_key=receipts.signing_key(environ),
        )

    def emit(self, card: Mapping[str, Any]) -> dict[str, Any]:
        payload = dict(card)
        if self.signing_key is not None and "signature" not in payload:
            payload = receipts.sign(payload, self.signing_key)
        if self.outbox_dir is not None:
            self.outbox_dir.mkdir(parents=True, exist_ok=True)
            name = SAFE_FILE.sub("_", str(payload.get("external_id", "card")))
            write_json(self.outbox_dir / f"{name}.json", payload)
        if self.url is not None:
            _post_json(self.url, payload, token=self.token, method="PUT", timeout=self.timeout)
        if self.callback is not None:
            self.callback(payload)
        return payload


class NoesisSink:
    """Routes entity-matcher review candidates and circuit-breaker alerts to Noesis."""

    def __init__(
        self,
        *,
        review_url: str | None = None,
        alerts_url: str | None = None,
        token: str | None = None,
        outbox_dir: Path | None = None,
        on_review_items: Callable[[dict[str, Any]], None] | None = None,
        on_alert: Callable[[dict[str, Any]], None] | None = None,
        timeout: float = 10.0,
    ) -> None:
        self.review_url = review_url
        self.alerts_url = alerts_url
        self.token = token
        self.outbox_dir = outbox_dir
        self.on_review_items = on_review_items
        self.on_alert = on_alert
        self.timeout = timeout

    @classmethod
    def from_environment(cls, environ: Mapping[str, str] = os.environ) -> NoesisSink | None:
        base = environ.get(NOESIS_URL_ENV, "").strip().rstrip("/") or None
        review_url = environ.get(NOESIS_REVIEW_URL_ENV, "").strip() or (f"{base}/api/review-items" if base else None)
        alerts_url = environ.get(NOESIS_ALERTS_URL_ENV, "").strip() or (f"{base}/api/alerts" if base else None)
        raw_dir = environ.get(NOESIS_DIR_ENV, "").strip() or None
        if not review_url and not alerts_url and not raw_dir:
            return None
        return cls(
            review_url=review_url,
            alerts_url=alerts_url,
            token=environ.get(NOESIS_TOKEN_ENV, "").strip() or None,
            outbox_dir=Path(raw_dir) if raw_dir else None,
        )

    def push_review_items(
        self,
        matcher_id: str,
        area: str | None,
        items: Sequence[Mapping[str, Any]],
        *,
        snapshot_id: str | None = None,
    ) -> dict[str, Any]:
        envelope: dict[str, Any] = {
            "contract": NOESIS_REVIEW_CONTRACT,
            "kind": "entity_match_review",
            "area": area,
            "matcher_id": matcher_id,
            "complete_prefix": f"{matcher_id}:",
            "snapshot_id": snapshot_id,
            "items": [dict(item) for item in items],
        }
        if self.outbox_dir is not None:
            folder = self.outbox_dir / "review_items"
            folder.mkdir(parents=True, exist_ok=True)
            write_json(folder / f"{SAFE_FILE.sub('_', matcher_id)}.json", envelope)
        if self.review_url is not None:
            _post_json(self.review_url, envelope, token=self.token, method="POST", timeout=self.timeout)
        if self.on_review_items is not None:
            self.on_review_items(envelope)
        return envelope

    def push_alert(self, alert: Mapping[str, Any]) -> dict[str, Any]:
        payload: dict[str, Any] = {"contract": NOESIS_ALERT_CONTRACT, **alert}
        if self.outbox_dir is not None:
            folder = self.outbox_dir / "alerts"
            folder.mkdir(parents=True, exist_ok=True)
            name = SAFE_FILE.sub("_", f"{payload.get('kind', 'alert')}_{payload.get('asset', 'unknown')}")
            write_json(folder / f"{name}.json", payload)
        if self.alerts_url is not None:
            _post_json(self.alerts_url, payload, token=self.token, method="POST", timeout=self.timeout)
        if self.on_alert is not None:
            self.on_alert(payload)
        return payload
