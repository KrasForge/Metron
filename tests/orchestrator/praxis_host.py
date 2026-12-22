"""A real Praxis host in a process of its own: its HTTP API, its database, its sandbox. Started by the tests.

Arguments: directory of the host, lakehouse, port. It appends the key of each POST /v1/processes to <directory>/posts.
"""

from __future__ import annotations

import hashlib
import sys
from pathlib import Path

import uvicorn
from praxis.host.app import build_host
from praxis.host.config import ClientConfig, HostConfig
from praxis.workspaces.local import LocalWorkspaces

import metron
from metron.catalog import Catalog
from metron.compiler.praxis import CHECK, NAME, Receipts, executor

TOKEN = "a-token-for-tests"
SOURCE = Path(metron.__file__).parents[1]
#: The code of this tree, whatever Metron the environment has installed. Not sys.executable: Praxis would resolve
#: it to the interpreter outside the environment.
PROGRAM = (f"{sys.prefix}/bin/python3", "-c",
           f"import sys; sys.path.insert(0, {str(SOURCE)!r}); from metron.cli import main; sys.exit(main())")
PROGRAMS = (Path(sys.prefix), SOURCE)


def main() -> None:
    home, lake, port = Path(sys.argv[1]), Catalog(Path(sys.argv[2])), int(sys.argv[3])
    client = ClientConfig("metron", (hashlib.sha256(TOKEN.encode()).hexdigest(),), frozenset({"admin"}))
    host = build_host(HostConfig(data_dir=str(home), clients=(client,)), executors={
        NAME: executor(lake, LocalWorkspaces(home.resolve() / "workspaces"), PROGRAMS)})
    host.kernel.validators[CHECK] = Receipts(lake)

    posts = open(home / "posts", "a", encoding="utf-8")  # noqa: SIM115

    async def counted(scope, receive, send):
        if scope["type"] == "http" and scope["method"] == "POST" and scope["path"] == "/v1/processes":
            key = dict(scope["headers"]).get(b"idempotency-key", b"").decode()
            print(key, file=posts, flush=True)
        await host.app(scope, receive, send)

    uvicorn.run(counted, host="127.0.0.1", port=port, log_level="error")


if __name__ == "__main__":
    main()
