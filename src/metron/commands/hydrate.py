"""``metron hydrate``: hydrate or verify a ``chora.model-v1`` manifest from published snapshots (ADR-0017)."""

from __future__ import annotations

import argparse
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

from .. import chora_hydrator
from ..catalog import Catalog
from ..contract import Asset
from ..wap import receipts


def add(sub: Any) -> dict[str, Callable[..., int]]:
    parser = sub.add_parser(
        "hydrate",
        help="hydrate chora.model-v1 parameters from Metron snapshots or verify hydrated provenance",
    )
    parser.add_argument("--model", type=Path, required=True, help="path to chora.model-v1 JSON manifest")
    parser.add_argument("--bindings", type=Path, help="path to JSON bindings map (required unless --verify)")
    parser.add_argument("--out", type=Path, help="write hydrated manifest JSON to this path (default: stdout)")
    parser.add_argument("--key-id", help="optional active hmac-sha256 key_id from trusted key ring")
    parser.add_argument("--verify", action="store_true", help="verify an already-hydrated chora.model-v1 manifest")
    parser.add_argument(
        "--require-all-bound",
        action="store_true",
        help="with --verify, fail closed if any parameter remains unbound",
    )
    return {"hydrate": _hydrate}


def _hydrate(
    options: argparse.Namespace,
    assets: dict[str, Asset],
    catalog: Catalog,
    wrong: list[str],
) -> int:
    key = receipts.verification_keys()
    if key is None:
        raise chora_hydrator.HydrationError(
            "no WAP HMAC key configured "
            f"(set {receipts.KEY}, {receipts.KEY_FILE}, or {receipts.TRUSTED_KEYS_FILE})"
        )
    model = json.loads(options.model.read_text(encoding="utf-8"))
    if options.verify:
        result = chora_hydrator.verify_hydrated_model_provenance(
            model,
            catalog,
            hmac_key=key,
            require_all_bound=options.require_all_bound,
        )
        print(
            json.dumps(
                {
                    "valid": result.valid,
                    "input_provenance_merkle_root": result.input_provenance_merkle_root,
                    "verified_parameters": list(result.verified_parameters),
                    "unbound_parameters": list(result.unbound_parameters),
                },
                indent=2,
            )
        )
        return 0

    if options.bindings is None:
        raise chora_hydrator.HydrationError("--bindings is required unless --verify is passed")
    bindings = json.loads(options.bindings.read_text(encoding="utf-8"))
    hydrated = chora_hydrator.hydrate_chora_model(
        model,
        bindings,
        catalog,
        hmac_key=key,
        hmac_key_id=options.key_id,
    )
    rendered = json.dumps(hydrated, indent=2)
    if options.out is not None:
        options.out.write_text(rendered + "\n", encoding="utf-8")
    else:
        print(rendered)
    return 0
