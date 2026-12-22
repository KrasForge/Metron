"""``metron compile --target praxis``: a wave as a Praxis plan, and what a Praxis host needs to run it.

A table is a process. Its contract asks for ``wap_receipt.json`` and for the check ``metron-receipt``, so Praxis
approves it only if ``Receipts`` finds the audit passed and the file to be the audited one. A host without that
validator approves nothing. The processes cannot publish: they see the lakehouse read-only and write to the
directory of the waves. ``metron.orchestrator.wave.adopt`` publishes, with the digests of the approved receipts.

Needs ``metron[praxis]``. The host needs bubblewrap, and Metron installed in ``program``.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ..catalog import Catalog
from ..contract import ContractError
from ..orchestrator import wave

try:
    from praxis.executors.isolation import LinuxIsolation
    from praxis.executors.local import LocalProcessExecutor
    from praxis.kernel.capabilities import Resource
    from praxis.kernel.graph import Dependency
    from praxis.kernel.plan import GrantRequest, Plan
    from praxis.kernel.spec import ProcessSpec
    from praxis.validators.protocol import CheckResult, CheckStatus, ValidationInput
    from praxis.workspaces.local import LocalWorkspaces
except ImportError as error:
    raise ContractError("Praxis is not installed: install metron[praxis]") from error

NAME = "metron"  # of the executor
CHECK = "metron-receipt"  # of the validator
WALL_SECONDS = 3600


def specs(catalog: Catalog, key: str, program: Sequence[str] = ("metron",)) -> dict[str, ProcessSpec]:
    """One process for each table of a prepared wave, in the order of the wave. Always the same for the same wave."""
    root, found = catalog.root.resolve(), {}
    for asset in wave.read(catalog, key)["steps"]:
        order = json.dumps({"root": str(root), "wave": key, "asset": asset}, sort_keys=True)
        found[asset] = ProcessSpec(
            objective=f"Build {asset}", executor=NAME,
            inputs={"argv": [*program, "praxis-step"], "stdin": order, "timeout": WALL_SECONDS},
            contract={"required_outputs": [wave.RECEIPT], "invariants": [
                {"check_id": CHECK, "validator": CHECK, "parameters": {"wave": key, "asset": asset}}]},
            budget={"wall_milliseconds": WALL_SECONDS * 1000}, metadata={"metron.wave": key, "metron.asset": asset})
    return found


def plan(catalog: Catalog, key: str, program: Sequence[str] = ("metron",)) -> Plan:
    """The wave as ``praxis.plan``; ``plan(...).graph()`` is the ProcessGraph."""
    steps, root = wave.read(catalog, key)["steps"], catalog.root.resolve()
    grants = [GrantRequest(asset, Resource.FILESYSTEM, frozenset({action}), str(place)) for asset in steps
              for action, place in (("read", root), ("write", root / wave.HOME / wave.short(key) / "out" / asset))]
    return Plan(nodes=tuple(specs(catalog, key, program).items()), requested_grants=tuple(grants), dependencies=tuple(
        Dependency(before, asset) for asset, step in steps.items() for before in step["reads"]))


@dataclass(frozen=True)
class Isolation(LinuxIsolation):
    """The sandbox of Praxis, and in it the lakehouse: read-only, except for the directory of the waves."""

    lakehouse: Path = Path("/nowhere")

    def command(self, argv: list[str], workspace: Path) -> list[str]:
        found = super().command(argv, workspace)
        root = str(self.lakehouse.resolve())
        waves = str(self.lakehouse.resolve() / wave.HOME)
        at = found.index("--chdir")  # after the mounts, before the program
        return [*found[:at], "--ro-bind", root, root, "--bind", waves, waves, *found[at:]]


def executor(catalog: Catalog, workspaces: LocalWorkspaces, programs: Sequence[Path] = ()) -> LocalProcessExecutor:
    """The executor ``metron`` of a Praxis host. ``programs``: directories the program needs, for example its venv."""
    (catalog.root / wave.HOME).mkdir(parents=True, exist_ok=True)
    roots = (*LinuxIsolation().runtime_roots, *programs)
    return LocalProcessExecutor(workspaces, isolation=Isolation(roots, catalog.root))


class Receipts:
    """The validator ``metron-receipt`` of a Praxis host."""

    protocol_version = 1

    def __init__(self, catalog: Catalog) -> None:
        self.catalog = catalog

    async def validate(self, source: ValidationInput, check: Any) -> CheckResult:
        text = dict(source.files).get(wave.RECEIPT, b"")
        problem = wave.judge(self.catalog, check.parameters["wave"], check.parameters["asset"], text)
        return CheckResult(check.check_id, CheckStatus.FAIL if problem else CheckStatus.PASS, problem or "approved")
