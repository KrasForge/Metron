"""``metron serve --http`` does not start without good credentials: nothing ever listens."""

from __future__ import annotations

import json
import subprocess

import pytest
from mcp_lake import answers, command, environment, free_port, make, write_tokens

TOKEN = "t" * 40


@pytest.fixture
def home(tmp_path):
    make(tmp_path)
    return tmp_path


def start(home, *arguments, **env):
    """Start it, expecting that it ends by itself."""
    port = free_port()
    done = subprocess.run(
        command(home, "serve", "--http", "--port", port, *arguments),
        capture_output=True,
        text=True,
        env=environment(**env),
        cwd=home,
        timeout=20,
        check=False,
    )
    assert done.returncode == 2 and not answers(port), done.stderr
    assert TOKEN not in done.stderr + done.stdout and "Traceback" not in done.stderr
    return done.stderr


def test_not_without_a_token_file(home):
    assert "HTTP needs a token file" in start(home)
    assert "HTTP needs a token file" in start(home, METRON_MCP_AUTH_TOKENS_FILE="")
    assert "cannot be read" in start(home, "--tokens-file", home / "nothing.json")
    assert "only its owner" in start(home, "--tokens-file", home)


def test_not_with_a_scope_in_place_of_a_token(home):
    good = write_tokens(home / "tokens.json", {TOKEN: ("a", ["metron:read"])})
    assert "--scope is for stdio" in start(home, "--tokens-file", good, "--scope", "metron:read")


@pytest.mark.parametrize(
    ("text", "why"),
    [
        ("", "not JSON"),
        ("{}", "names no caller"),
        ("[]", "names no caller"),
        ('{"' + TOKEN, "not JSON"),
        (TOKEN, "not JSON"),
        (json.dumps({"short": {"client_id": "a", "scopes": ["metron:read"]}}), "32 characters"),
        (json.dumps({" " * 40: {"client_id": "a", "scopes": ["metron:read"]}}), "32 characters"),
        (json.dumps({TOKEN: "a"}), "client_id and scopes"),
        (json.dumps({TOKEN: {"client_id": "a"}}), "client_id and scopes"),
        (json.dumps({TOKEN: {"client_id": "a", "scopes": []}}), "list of texts"),
        (json.dumps({TOKEN: {"client_id": "", "scopes": ["metron:read"]}}), "of its own"),
        (json.dumps({TOKEN + n: {"client_id": "a", "scopes": ["metron:read"]} for n in "12"}), "of its own"),
        (
            json.dumps({TOKEN: {"client_id": "a", "scopes": ["metron:admin"]}}),
            "there is no scope metron:admin",
        ),
    ],
)
def test_not_with_a_wrong_token_file(home, text, why):
    path = home / "tokens.json"
    path.touch(mode=0o600)
    path.write_text(text)
    assert why in start(home, "--tokens-file", path)


@pytest.mark.parametrize("mode", [0o644, 0o604, 0o620])
def test_not_with_a_token_file_that_others_read_or_write(home, mode):
    path = write_tokens(home / "tokens.json", {TOKEN: ("a", ["metron:read"])})
    path.chmod(mode)
    assert "only its owner may write" in start(home, "--tokens-file", path)


def test_not_with_half_of_tls_nor_on_the_network_without_it(home):
    path = write_tokens(home / "tokens.json", {TOKEN: ("a", ["metron:read"])})
    empty = home / "empty.pem"
    empty.touch()
    assert "three files" in start(home, "--tokens-file", path, "--tls-cert", empty, "--tls-key", empty)
    assert "three files" in start(home, "--tokens-file", path, METRON_TLS_CLIENT_CA_FILE=str(empty))
    for host in ("0.0.0.0", "::", "metron.example"):
        assert "clear text" in start(home, "--tokens-file", path, "--host", host)
    assert "TLS files" in start(
        home, "--tokens-file", path, "--tls-cert", empty, "--tls-key", empty, "--tls-client-ca", empty
    )
