"""What follows a publication: a copy in object storage, and an event that says so.

Both are optional and both are repeated until they worked. ``<root>/<asset>/delivered.json`` remembers the last
snapshot that was fully delivered, so a crash or an outage only delays the rest.

The copy has the layout of the catalog. Its manifest is written last: a reader of the bucket who opens
``<asset>/current_manifest.json`` first never sees a table that is not there completely.
"""

from __future__ import annotations

import asyncio
import json
import mimetypes
import os
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from .catalog import MANIFEST, Catalog, write_json

DELIVERED = "delivered.json"
EVENT = "metron-asset-materialized-v1"
SUBJECT = "metron.asset.materialized"
TRIPPED = "metron-circuit-tripped-v1"
ALERT = "metron-monitor-alert-v1"


class Bucket:
    """An S3 bucket (Garage, MinIO, AWS). Needs ``metron[s3]``; keys come from the usual AWS variables."""

    def __init__(self, bucket: str, endpoint: str | None, region: str, client: Any = None) -> None:
        if client is None:
            try:
                import boto3
                from botocore.config import Config
            except ImportError as error:
                raise RuntimeError("METRON_S3_BUCKET is set: install metron[s3]") from error
            client = boto3.client("s3", endpoint_url=endpoint, region_name=region, config=Config(
                s3={"addressing_style": "path"}, connect_timeout=10, retries={"max_attempts": 3}))
        self.bucket, self.client = bucket, client

    def put(self, key: str, path: Path) -> None:
        kind = "application/json" if path.suffix == ".json" else (
            mimetypes.guess_type(path.name)[0] or "application/octet-stream")
        self.client.upload_file(str(path), self.bucket, key, ExtraArgs={"ContentType": kind})

    def uri(self, key: str) -> str:
        return f"s3://{self.bucket}/{key}"


class Events:
    """JetStream subjects. Needs ``metron[nats]``. The message ID makes a repeated send harmless.

    ``stream`` is the one expected to take ``metron.asset.materialized``. An open circuit is announced on
    ``metron.circuit.tripped`` and an alert of a monitor on ``metron.monitor.alert``, to whichever stream has that
    subject; without one it stays pending.
    """

    def __init__(self, url: str, subject: str = SUBJECT, stream: str | None = None, timeout: float = 10) -> None:
        try:
            import nats
        except ImportError as error:
            raise RuntimeError("METRON_NATS_URL is set: install metron[nats]") from error
        self.nats, self.url, self.subject, self.stream, self.timeout = nats, url, subject, stream, timeout

    def send(self, event: dict[str, Any]) -> None:
        kind = event["contract"]
        ours = kind not in (TRIPPED, ALERT)
        subject = {TRIPPED: "metron.circuit.tripped", ALERT: "metron.monitor.alert"}.get(kind, self.subject)
        name = (event["tripped_by"] if kind == TRIPPED else event["snapshot_id"] if ours else
                f"{event['watched']}/{event['since']}/{event['state']}")

        async def publish() -> None:
            client = await self.nats.connect(self.url, connect_timeout=self.timeout, allow_reconnect=False)
            try:
                await client.jetstream(timeout=self.timeout).publish(
                    subject, json.dumps(event, sort_keys=True).encode(), stream=self.stream if ours else None,
                    headers={"Nats-Msg-Id": f"{event['asset']}/{name}"})
            finally:
                await client.close()

        asyncio.run(asyncio.wait_for(publish(), self.timeout * 3))


class Delivery:
    def __init__(self, catalog: Catalog, bucket: Bucket | None = None,
                 send: Callable[[dict[str, Any]], None] | None = None) -> None:
        self.catalog, self.bucket, self.send = catalog, bucket, send

    @classmethod
    def from_environment(cls, catalog: Catalog, environ: Mapping[str, str] = os.environ) -> Delivery:
        name, url = environ.get("METRON_S3_BUCKET"), environ.get("METRON_NATS_URL")
        bucket = Bucket(name, environ.get("METRON_S3_ENDPOINT"), environ.get("AWS_REGION", "us-east-1")) if name else None
        return cls(catalog, bucket, Events(url, stream=environ.get("METRON_NATS_STREAM")).send if url else None)

    def pending(self, asset: str) -> list[dict[str, Any]]:
        """The published snapshots nobody has heard of yet, oldest first."""
        manifest = self.catalog.manifest(asset)
        path = self.catalog.directory(asset) / DELIVERED
        last = json.loads(path.read_text())["snapshot_id"] if path.is_file() else None
        history = [e for e in manifest["history"] if "expired_at" not in e] if manifest else []
        known = [entry["snapshot_id"] for entry in history]
        return history[known.index(last) + 1:] if last in known else history

    def deliver(self, asset: str) -> int:
        """Deliver what is pending. An error leaves the rest for the next time."""
        if self.bucket is None and self.send is None:
            return 0
        home, waiting = self.catalog.directory(asset), self.pending(asset)
        if self.bucket and waiting:
            for entry in waiting:
                for path in sorted((home / "snapshots" / entry["snapshot_id"]).iterdir()):
                    self.bucket.put(f"{asset}/snapshots/{entry['snapshot_id']}/{path.name}", path)
            # Only now: it names the newest of them.
            self.bucket.put(f"{asset}/{MANIFEST}", home / MANIFEST)
        for entry in waiting:
            file = f"snapshots/{entry['snapshot_id']}/data.parquet"
            if self.send:
                self.send({"contract": EVENT, "asset": asset, "snapshot_id": entry["snapshot_id"],
                           "data": self.bucket.uri(f"{asset}/{file}") if self.bucket else str((home / file).resolve()),
                           "recorded_at": entry["recorded_at"], "rows": entry["rows"],
                           "data_sha256": entry["data_sha256"], "schema_version": entry["schema"]["version"]})
            write_json(home / DELIVERED, {"snapshot_id": entry["snapshot_id"]})
        return len(waiting)
