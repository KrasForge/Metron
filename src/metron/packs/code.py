"""Python of a pack, in a process of its own that can do little.

    connector.py    def fetch(settings: dict, target: str) -> None    write what was fetched to ``target``
    hooks.py        def <name>(a: str, b: str) -> float | None        how alike two values are, from 0 to 1

The sandbox is Bubblewrap. The process sees the system's programs, Python and its pack, all read-only, and a directory
for its result. It has an empty environment, except for the variables a source names in ``env``. Only a connector has
a network. Time, memory and the size of files are limited.

Without Bubblewrap the code is not run. A container does not let it mount /proc: ``METRON_PACK_SANDBOX=no-proc`` leaves
that out, and the code has no /proc (deploy/compose). ``METRON_PACK_SANDBOX=none`` runs it with the limits only.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from ..contract import ContractError
from ..wap.hygiene import scrub

RUNNER = Path(__file__).with_name("runner.py")
MEMORY, LARGEST = 2 * 1024**3, 500_000_000
#: What Metron itself is trusted with is not for packs.
OURS = ("METRON_", "AWS_", "LD_", "PYTHON")


def fetch(code: Path, settings: Mapping[str, Any], target: Path, seconds: float, names: Sequence[str] = ()) -> None:
    if wrong := [name for name in names if name.startswith(OURS)]:
        raise ContractError(f"{code}: a connector does not get {', '.join(wrong)}")
    if missing := [name for name in names if name not in os.environ]:
        raise ContractError(f"{code}: the variable {', '.join(missing)} is not set")
    work = target.with_name("connector")
    work.mkdir()
    (work / "in").write_text(json.dumps(dict(settings)), encoding="utf-8")
    run(code, "fetch", work, seconds, network=True, environment={name: os.environ[name] for name in names})
    if not (work / "out").is_file() or (work / "out").is_symlink():
        raise ContractError(f"{code}: fetch() wrote nothing to its target")
    os.replace(work / "out", target)
    shutil.rmtree(work)


def compare(code: Path, function: str, pairs: Iterable[tuple[Any, ...]], work: Path, seconds: float = 600) -> Path:
    """``pairs`` are (number, a, b). Returns a CSV file with (number, how alike they are)."""
    work.mkdir()
    with open(work / "in", "w", encoding="utf-8") as stream:
        stream.writelines(json.dumps(pair) + "\n" for pair in pairs)
    run(code, function, work, seconds, network=False)
    return work / "out"


def run(code: Path, function: str, work: Path, seconds: float, *, network: bool,
        environment: Mapping[str, str] | None = None) -> None:
    given = {"PATH": "/usr/bin:/bin", "HOME": "/tmp", "LANG": "C.UTF-8", **(environment or {})}
    command = [sys.executable, "-I", "-B", str(RUNNER), str(code), function, str(work), str(MEMORY), str(LARGEST),
               str(int(seconds) + 1)]
    how = os.environ.get("METRON_PACK_SANDBOX") or "full"
    if how not in ("full", "no-proc", "none"):
        raise ContractError("METRON_PACK_SANDBOX is full, no-proc or none")
    if how != "none":
        command = [*_walls(code.parent, work, network, proc=how == "full"), *command]
    try:
        done = subprocess.run(command, env=given, cwd=work, capture_output=True, timeout=seconds, check=False,
                              stdin=subprocess.DEVNULL)
    except subprocess.TimeoutExpired:
        raise ContractError(f"{code}: {function}() took longer than {seconds:g} s") from None
    if done.returncode:
        last = done.stderr.decode("utf-8", "replace").strip().splitlines()[-1:] or [f"exit code {done.returncode}"]
        raise ContractError(f"{code}: {function}() failed: {scrub(last[0])[:500]}")


def _walls(pack: Path, work: Path, network: bool, proc: bool) -> list[str]:
    program = shutil.which("bwrap")
    if program is None:
        raise ContractError("the Python code of a pack needs Bubblewrap (bwrap); see metron/packs/code.py")
    found = [program, "--die-with-parent", "--new-session", "--unshare-all", *(["--share-net"] if network else []),
             *(["--proc", "/proc"] if proc else []), "--dev", "/dev", "--tmpfs", "/tmp"]
    for name in ("/usr", "/bin", "/sbin", "/lib", "/lib64"):
        path = Path(name)
        found += ["--symlink", os.readlink(path), name] if path.is_symlink() else ["--ro-bind-try", name, name]
    found += ["--ro-bind-try", "/etc/ld.so.cache", "/etc/ld.so.cache"]  # where the libraries of /usr/local are
    # Names and certificates, for the network.
    for name in ("/etc/ssl", "/etc/pki", "/etc/ca-certificates", "/etc/crypto-policies", "/etc/resolv.conf", "/etc/hosts",
                 "/etc/nsswitch.conf", "/run/systemd/resolve") if network else ():
        found += ["--ro-bind-try", name, name]
    for path in dict.fromkeys(map(Path, (sys.base_prefix, sys.prefix, str(RUNNER.parent), str(pack)))):
        if not path.is_relative_to("/usr"):
            found += ["--ro-bind", str(path), str(path)]
    return [*found, "--bind", str(work), str(work), "--chdir", str(work)]
