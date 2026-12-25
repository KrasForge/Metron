"""The server as a process with mutual TLS, and the orchestrator beside it, on one lakehouse."""

from __future__ import annotations

import asyncio
import datetime
import json
import os
import signal
import socket
import ssl
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from mcp_lake import (
    PLACES,
    Client,
    answers,
    audit,
    free_port,
    lake_at,
    make,
    orchestrator,
    process,
    wait_for,
    write_rows,
    write_tokens,
)

from metron.cli import main
from metron.mcp import server
from metron.orchestrator import backfill

READER, BUILDER, ADMIN = ("reader-" + "r" * 40, "builder-" + "b" * 40, "admin-" + "a" * 40)
CALLERS = {
    READER: ("reader", ["metron:read", "knowledge:read"]),
    BUILDER: ("builder", ["metron:read", "metron:materialize:shop"]),
    ADMIN: ("admin", ["metron:read", "metron:materialize:*", "metron:promote", "metron:circuit:reset"]),
}


class Authority:
    """A CA that writes certificates to files."""

    def __init__(self, home, name):
        self.home, self.key = home, ec.generate_private_key(ec.SECP256R1())
        self.name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
        self.file = home / f"{name}.pem"
        self.file.write_bytes(self._sign(self.name, self.key, ca=True))

    def _sign(self, name, key, ca=False):
        now = datetime.datetime.now(datetime.UTC)
        may = dict.fromkeys(
            (
                "key_encipherment",
                "content_commitment",
                "data_encipherment",
                "key_agreement",
                "encipher_only",
                "decipher_only",
            ),
            False,
        )
        made = (
            x509.CertificateBuilder()
            .subject_name(name)
            .issuer_name(self.name)
            .public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - datetime.timedelta(minutes=5))
            .not_valid_after(now + datetime.timedelta(days=1))
            .add_extension(x509.BasicConstraints(ca=ca, path_length=None), critical=True)
            .add_extension(
                x509.KeyUsage(digital_signature=True, key_cert_sign=ca, crl_sign=ca, **may), critical=True
            )
            .add_extension(x509.SubjectAlternativeName([x509.DNSName("localhost")]), critical=False)
            .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
            .add_extension(
                x509.AuthorityKeyIdentifier.from_issuer_public_key(self.key.public_key()), critical=False
            )
            .sign(self.key, hashes.SHA256())
        )
        return made.public_bytes(serialization.Encoding.PEM)

    def give(self, name):
        key = ec.generate_private_key(ec.SECP256R1())
        cert, secret = self.home / f"{name}.crt", self.home / f"{name}.key"
        cert.write_bytes(self._sign(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)]), key))
        secret.write_bytes(
            key.private_bytes(
                serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
            )
        )
        return cert, secret


def trusting(authority, own=None):
    context = ssl.create_default_context(cafile=str(authority.file))
    if own:
        context.load_cert_chain(*own)
    return context


@pytest.fixture(scope="module")
def world(tmp_path_factory):
    """The server with TLS and, beside it, the orchestrator."""
    home = tmp_path_factory.mktemp("world")
    make(home)
    assert (
        main(
            [
                "--assets",
                str(home / "assets"),
                "--root",
                str(home / "lake"),
                "build",
                "bronze",
                "silver",
                "total",
            ]
        )
        == 0
    )
    ca = Authority(home, "ca")
    cert, key = ca.give("server")
    write_tokens(home / "tokens.json", CALLERS)
    port, probe = free_port(), free_port()
    env = {
        "METRON_MCP_HTTP_PORT": str(port),
        "METRON_MCP_HEALTH_PORT": str(probe),
        "METRON_MCP_HTTP_HOST": "0.0.0.0",
        "METRON_MCP_AUTH_TOKENS_FILE": str(home / "tokens.json"),
        "METRON_TLS_CERT_FILE": str(cert),
        "METRON_TLS_KEY_FILE": str(key),
        "METRON_TLS_CLIENT_CA_FILE": str(ca.file),
        "METRON_MCP_MAX_PARTITIONS_PER_CALL": "10",
    }
    log = home / "server.log"
    with orchestrator(home, log=home / "daemon.log"), process(home, "serve", "--http", log=log, **env):
        wait_for(lambda: answers(probe), why=log.read_text)
        daemon = (home / "daemon.log").read_text
        wait_for(lambda: "bronze: unchanged" in daemon(), why=daemon)  # its first round is over
        context = trusting(ca, ca.give("client"))

        class World:
            url = f"https://localhost:{port}"

            def client(self, token, using=context):
                return Client(self.url, token, using)

        found = World()
        found.home, found.ca, found.port, found.probe, found.log = home, ca, port, probe, log
        found.context = context
        yield found
    assert "Traceback" not in log.read_text(), log.read_text()


def test_each_caller_sees_what_they_may_use(world):
    assert (
        len(world.client(ADMIN).tools("metron")) == 7 and len(world.client(ADMIN).tools("orchestrator")) == 6
    )
    assert "promote_staged_snapshot" not in world.client(READER).tools("metron")
    assert world.client(BUILDER).tools("orchestrator") == [
        "inspect_partition_matrix",
        "explain_staleness",
        "plan_backfill",
        "execute_backfill",
        "resume_failed_wave",
    ]


def test_a_tool_is_refused_also_if_it_is_called_by_name(world):
    reader = world.client(READER)
    for surface, tool, arguments in (
        ("metron", "promote_staged_snapshot", {"branch": "a", "snapshots": {"bronze": "x"}}),
        ("orchestrator", "execute_backfill", {"plan_token": "x"}),
        ("orchestrator", "resume_failed_wave", {"backfill_id": "x"}),
        ("orchestrator", "reset_circuit_breaker", {"asset": "bronze", "reason": "x"}),
    ):
        assert "reader may not do this: it needs the scope metron:" in reader.call(surface, tool, **arguments)
    assert "there is no tool" in world.client(ADMIN).call("metron", "execute_backfill", plan_token="x")
    refused = [line for line in audit(world.home) if line["caller"] == "reader"]
    assert len(refused) == 4 and {line["outcome"] for line in refused} == {"refused"}


def test_nobody_gets_in_without_certificate_and_token(world):
    body = {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}

    def post(context, **headers):
        accept = {"Accept": "application/json, text/event-stream"}
        return httpx.post(
            f"{world.url}/metron/mcp", json=body, verify=context, headers=accept | headers, trust_env=False
        )

    stranger = Authority(world.home, "stranger")
    for context in (trusting(world.ca), trusting(world.ca, stranger.give("thief"))):
        with pytest.raises(httpx.TransportError):
            post(context, Authorization=f"Bearer {ADMIN}")
    with pytest.raises(httpx.TransportError):  # it does not speak plain HTTP at all
        httpx.post(f"http://localhost:{world.port}/metron/mcp", json=body, trust_env=False)
    for given in (
        {},
        {"Authorization": "Bearer"},
        {"Authorization": "Bearer " + "x" * 48},
        {"Authorization": ADMIN},
        {"Authorization": f"Basic {ADMIN}"},
        {"Authorization": f"Bearer {ADMIN[:-1]}"},
        {"Authorization": b"Bearer \xff\xfe"},
    ):
        answer = post(world.context, **given)
        assert (answer.status_code, answer.content, answer.headers["www-authenticate"]) == (
            401,
            b"",
            "Bearer",
        )
    assert post(world.context, Authorization=f"Bearer {READER}").status_code == 200


def test_health_says_nothing_else(world):
    for url, verify in (
        (f"http://localhost:{world.probe}/health", True),
        (f"{world.url}/health", world.context),
    ):
        answer = httpx.get(url, verify=verify, trust_env=False)
        assert (answer.status_code, answer.json()) == (200, {"status": "ok"})
    assert httpx.post(f"http://localhost:{world.probe}/metron/mcp", trust_env=False).status_code == 404


def test_a_large_request_is_refused(world):
    answer = httpx.post(
        f"{world.url}/metron/mcp",
        content=b"x" * (server.LARGEST_REQUEST + 1),
        verify=world.context,
        headers={"Authorization": f"Bearer {READER}"},
        trust_env=False,
    )
    assert answer.status_code == 413


def test_execute_above_the_limit_builds_nothing_until_it_is_approved(world):
    client = world.client(ADMIN)
    plan = client.call("orchestrator", "plan_backfill", assets="bronze", range="P00..P10")
    assert plan["partitions"] == 11 and plan["max_partitions_per_call"] == 10
    said = client.call("orchestrator", "execute_backfill", plan_token=plan["plan_token"])
    assert said["state"] == "HELD" and f"metron backfill --approve {said['backfill']}" in said["waits_for"]
    assert lake_at(world.home).ledger.next_wave() is None


def test_a_backfill_from_the_plan_to_the_new_table(world):
    write_rows(world.home, dict.fromkeys(PLACES, 7))
    client = world.client(BUILDER)
    plan = client.call("orchestrator", "plan_backfill", assets="bronze", range="P00..P04", chunk_size=2)
    assert "not known" in world.client(ADMIN).call(
        "orchestrator", "execute_backfill", plan_token=plan["plan_token"]
    )
    done = client.call("orchestrator", "execute_backfill", plan_token=plan["plan_token"])
    assert done["orchestrator"].startswith("it builds this")

    def ended():
        runs = client.call("orchestrator", "inspect_partition_matrix")["backfills"]
        return next(r for r in runs if r["backfill"] == done["backfill"])["state"] == "DONE"

    wait_for(ended, 40, why=(world.home / "daemon.log").read_text)
    current = client.call("metron", "list_assets_and_lineage", asset="bronze")["assets"][0]["current"][
        "snapshot_id"
    ]
    rows = client.call(
        "metron",
        "query_published_vintage",
        asset="bronze",
        snapshot_id=current,
        sql="SELECT place, amount FROM bronze WHERE place IN ('P04', 'P05') ORDER BY 1",
    )["rows"]
    assert rows == [["P04", 7], ["P05", 5]]


def test_the_server_survives_hostile_sql(world):
    client = world.client(READER)
    current = client.call("metron", "list_assets_and_lineage", asset="bronze")["assets"][0]["current"][
        "snapshot_id"
    ]

    def ask(sql):
        return client.call("metron", "query_published_vintage", asset="bronze", sql=sql, snapshot_id=current)

    with ThreadPoolExecutor(3) as pool:
        slow = pool.submit(
            ask, "WITH RECURSIVE r AS (SELECT 1 AS a UNION ALL SELECT a + 1 FROM r) SELECT max(a) FROM r"
        )
        others = [
            pool.submit(ask, sql)
            for sql in ("SELECT * FROM read_text('/proc/self/environ')", "SELECT 1 AS one")
        ]
        assert "read_text may not be used" in others[0].result() and others[1].result()["rows"] == [[1]]
        assert (
            not slow.done()
            and httpx.get(f"http://localhost:{world.probe}/health", trust_env=False).status_code == 200
        )
        assert "stopped after 10 seconds" in slow.result()


def test_server_and_orchestrator_do_not_lock_each_other_out(world):
    """The orchestrator builds one wave after the other while many callers read, plan and write."""
    lake, admin = lake_at(world.home), world.client(ADMIN)
    write_rows(world.home, dict.fromkeys(PLACES, 11))
    key = backfill.start(lake.assets, lake.catalog, lake.ledger, "bronze,silver", "..", 3)["backfill"]
    end, slowest, wrong, calls = time.monotonic() + 60, 0.0, [], 0
    lock = threading.Lock()

    def visit(number):
        nonlocal slowest, calls
        while backfill.status(lake.ledger, key)["state"] == "QUEUED" and time.monotonic() < end:
            for surface, tool, arguments in (
                ("metron", "list_assets_and_lineage", {}),
                ("orchestrator", "inspect_partition_matrix", {}),
                (
                    "metron",
                    "query_published_vintage",
                    {"asset": "silver", "sql": "SELECT count(*) FROM silver", "as_of": "2100-01-01"},
                ),
                ("orchestrator", "plan_backfill", {"assets": "total"}),
            ):
                begin = time.monotonic()
                found = admin.call(surface, tool, **arguments)
                with lock:
                    slowest, calls = max(slowest, time.monotonic() - begin), calls + 1
                    if isinstance(found, str):
                        wrong.append(found)

    with ThreadPoolExecutor(3) as pool:
        for done in [pool.submit(visit, n) for n in range(3)]:
            done.result()
    state = backfill.status(lake.ledger, key)
    assert state["state"] == "DONE", [state, (world.home / "daemon.log").read_text()]
    assert wrong == [] and calls >= 12 and slowest < 10
    # And a change by the server while the orchestrator lives. It builds total after the last wave, and a plan
    # made before that has ended is void.
    def built():
        row = admin.call("orchestrator", "inspect_partition_matrix", asset="total")["assets"][0]
        return [run["state"] for run in row["runs"]] == ["VERIFIED"]

    wait_for(built, 40, why=(world.home / "daemon.log").read_text)
    plan = admin.call("orchestrator", "plan_backfill", assets="total")
    started = admin.call("orchestrator", "execute_backfill", plan_token=plan["plan_token"])
    assert isinstance(started, dict), started
    wait_for(lambda: backfill.status(lake.ledger, started["backfill"])["state"] == "DONE", 40)


def test_a_changed_token_file_counts_at_once_and_a_broken_one_lets_nobody_in(world):
    path = world.home / "tokens.json"
    good, new = path.read_text(), "newcomer-" + "n" * 40

    def status(token):
        return httpx.get(
            f"{world.url}/metron/mcp",
            verify=world.context,
            trust_env=False,
            headers={"Authorization": f"Bearer {token}"},
        ).status_code

    assert status(READER) == 405 and status(new) == 401
    path.write_text(json.dumps({new: {"client_id": "new", "scopes": ["metron:read"]}}))
    assert status(READER) == 401 and status(new) == 405
    path.write_text("{")
    assert status(READER) == 401 and status(new) == 401
    path.unlink()
    assert status(new) == 401
    write_tokens(path, CALLERS)
    assert status(READER) == 405 and path.read_text() == good


def test_no_token_is_ever_written_down(world):
    texts = [world.log.read_text(), (world.home / "lake/mcp-audit.jsonl").read_text()]
    assert all(token[8:] not in text for token in CALLERS for text in texts)
    assert (world.home / "lake/mcp-audit.jsonl").stat().st_mode & 0o777 == 0o600
    done = [
        line for line in audit(world.home) if line["tool"] == "execute_backfill" and line["outcome"] == "done"
    ]
    assert done and {"at", "id", "caller", "tool", "arguments", "outcome", "result"} == set(done[0])


def test_a_renewed_certificate_is_used_without_a_restart(tmp_path, monkeypatch):
    monkeypatch.setattr(server, "FOLLOW_SECONDS", 0.05)
    lake, port = make(tmp_path), free_port()
    ca = Authority(tmp_path, "ca")
    cert, key = ca.give("server")
    client = trusting(ca, ca.give("client"))
    write_tokens(tmp_path / "tokens.json", CALLERS)
    tokens = server.Tokens(tmp_path / "tokens.json")
    http = server.Http(tokens, "127.0.0.1", port, server.Tls(cert, key, ca.file))

    def shown():
        with (
            socket.create_connection(("127.0.0.1", port), 5) as plain,
            client.wrap_socket(plain, server_hostname="localhost") as tls,
        ):
            return tls.getpeercert(binary_form=True)

    async def scenario():
        stop = asyncio.Event()
        running = asyncio.create_task(server.serve_http(lake, ["metron"], http, stop))
        await asyncio.to_thread(wait_for, lambda: answers(port))
        first = await asyncio.to_thread(shown)
        old = key.read_bytes()
        renewed = Authority.give(ca, "next")
        os.replace(renewed[0], cert)  # the key comes later: until then the old pair stays
        await asyncio.sleep(0.3)
        assert key.read_bytes() == old and await asyncio.to_thread(shown) == first
        os.replace(renewed[1], key)
        await asyncio.to_thread(wait_for, lambda: shown() != first, 5)
        stop.set()
        await asyncio.wait_for(running, 10)

    asyncio.run(scenario())
    assert not answers(port)


def test_a_rotated_client_ca_is_reloaded_without_a_restart(tmp_path, monkeypatch):
    """Rotating METRON_TLS_CLIENT_CA_FILE swaps the trust store atomically without dropping connections."""
    monkeypatch.setattr(server, "FOLLOW_SECONDS", 0.05)
    lake, port = make(tmp_path), free_port()
    server_ca = Authority(tmp_path, "server-ca")
    cert, key = server_ca.give("server")
    client_ca_a = Authority(tmp_path, "client-ca-a")
    client_ca_b = Authority(tmp_path, "client-ca-b")

    active_ca = tmp_path / "client-ca.pem"
    active_ca.write_bytes(client_ca_a.file.read_bytes())

    client_a = trusting(server_ca, client_ca_a.give("client-a"))
    client_b = trusting(server_ca, client_ca_b.give("client-b"))

    write_tokens(tmp_path / "tokens.json", CALLERS)
    tokens = server.Tokens(tmp_path / "tokens.json")
    http = server.Http(tokens, "127.0.0.1", port, server.Tls(cert, key, active_ca))
    health_url = f"https://localhost:{port}/health"

    def can_connect(ctx: ssl.SSLContext) -> bool:
        try:
            response = httpx.get(health_url, verify=ctx, trust_env=False, timeout=2.0)
            return response.status_code == 200
        except httpx.TransportError:
            return False

    def swap_file(payload: bytes) -> None:
        staged = tmp_path / f"client-ca.{time.monotonic_ns()}.tmp"
        staged.write_bytes(payload)
        os.replace(staged, active_ca)

    async def scenario():
        stop = asyncio.Event()
        running = asyncio.create_task(server.serve_http(lake, ["metron"], http, stop))
        await asyncio.to_thread(wait_for, lambda: can_connect(client_a))
        assert not await asyncio.to_thread(can_connect, client_b)

        # Keep an existing HTTP/1.1 keep-alive TLS connection open across the entire rotation.
        async with httpx.AsyncClient(verify=client_a, trust_env=False, timeout=2.0) as persistent:
            assert (await persistent.get(health_url)).status_code == 200

            # 1. Partial / corrupted client CA file must fail safe without breaking existing or new handshakes.
            swap_file(b"-----BEGIN CERTIFICATE-----\nTRUNCATED")
            await asyncio.sleep(0.25)
            assert await asyncio.to_thread(can_connect, client_a)
            assert not await asyncio.to_thread(can_connect, client_b)
            assert (await persistent.get(health_url)).status_code == 200

            # 2. Dual-CA overlap bundle accepts clients signed by both CA-A and CA-B.
            swap_file(client_ca_a.file.read_bytes() + client_ca_b.file.read_bytes())
            await asyncio.to_thread(wait_for, lambda: can_connect(client_b), 5)
            assert await asyncio.to_thread(can_connect, client_a)

            # 3. Removing CA-A accepts CA-B and rejects new connections signed by removed CA-A,
            #    while the already-established connection remains alive.
            swap_file(client_ca_b.file.read_bytes())
            await asyncio.to_thread(wait_for, lambda: not can_connect(client_a), 5)
            assert await asyncio.to_thread(can_connect, client_b)
            assert (await persistent.get(health_url)).status_code == 200

        # New connections with CA-A remain rejected after reload; CA-B can execute MCP calls.
        assert not await asyncio.to_thread(can_connect, client_a)
        tools = await asyncio.to_thread(lambda: Client(f"https://localhost:{port}", READER, client_b).tools("metron"))
        assert "list_assets_and_lineage" in tools

        stop.set()
        await asyncio.wait_for(running, 10)

    asyncio.run(scenario())
    assert not answers(port)


def test_it_ends_when_it_is_told_to(tmp_path):
    make(tmp_path)
    write_tokens(tmp_path / "tokens.json", CALLERS)
    port, log = free_port(), tmp_path / "log"
    with process(
        tmp_path,
        "serve",
        "--http",
        "--port",
        port,
        "--tokens-file",
        tmp_path / "tokens.json",
        "--surface",
        "orchestrator",
        log=log,
    ) as running:
        wait_for(lambda: answers(port), why=log.read_text)
        client = Client(
            f"http://127.0.0.1:{port}", READER
        )  # on loopback without TLS, but not without a token
        assert "plan_backfill" in client.tools("orchestrator")
        assert httpx.post(f"http://127.0.0.1:{port}/metron/mcp", trust_env=False).status_code == 404
        assert httpx.post(f"http://127.0.0.1:{port}/orchestrator/mcp", trust_env=False).status_code == 401
        running.send_signal(signal.SIGTERM)
        assert running.wait(10) == 0
