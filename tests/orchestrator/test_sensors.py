"""A change is seen once, a burst is one run, and a crash repeats a run and forgets none."""

from __future__ import annotations

import base64
import hashlib
import json
import socketserver
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
from conftest import FILE, KEYS, MONTHS

from metron.contract import ContractError
from metron.delivery import Events
from metron.orchestrator import Ledger, sensors
from metron.orchestrator import loop as loops

SENSOR = '[sensor]\nkind = "http"\nurl = "https://example.org/rows"\nevery_seconds = 10\nburst_seconds = 60\n'


@pytest.fixture
def watched(lake, monkeypatch):
    lake.mark, lake.looks = "etag a", 0

    def look(options, before):
        lake.looks += 1
        if isinstance(lake.mark, Exception):
            raise lake.mark
        return lake.mark
    monkeypatch.setitem(sensors.KINDS, "http", look)
    lake.define("bronze", FILE, more=MONTHS + SENSOR)
    for name in ("silver", "monthly", "total"):
        lake.remove(name)
    lake.tick()
    lake.now += 60
    lake.tick()  # the first cursor is news too
    return lake


def test_a_source_with_a_sensor_is_asked_only_after_a_change(watched):
    watched.now += 100_000
    assert watched.tick() == ({}, [])
    watched.mark = "etag b"
    watched.now += 10
    assert watched.tick()[1] == []  # the burst is open
    watched.now += 60
    assert watched.tick()[1] == [("bronze", KEYS)] and watched.tick()[1] == []


def test_a_burst_is_one_run_named_by_the_last_cursor(watched, monkeypatch):
    names, begin = [], Ledger.begin
    monkeypatch.setattr(Ledger, "begin", lambda self, key, cells: (names.append(key), begin(self, key, cells)))
    for number in range(6):
        watched.mark = f"etag {number}"
        watched.now += 10
        assert watched.tick()[1] == []
        row = Ledger(watched.catalog.root).cursors()["bronze"]
        assert row["pending_burst_count"] == number + 1
    watched.now += 10  # 60 s after the first, though it still goes on
    assert watched.tick()[1] == [("bronze", KEYS)]
    assert names == [f"metron:bronze:{hashlib.sha256(b'etag 5').hexdigest()}"]


def test_a_crash_repeats_the_run_under_the_same_name(watched, monkeypatch):
    names, begin = [], Ledger.begin
    monkeypatch.setattr(Ledger, "begin", lambda self, key, cells: (names.append(key), begin(self, key, cells)))
    watched.mark = "etag b"
    watched.now += 10
    watched.tick()
    watched.now += 60
    with monkeypatch.context() as patch:
        patch.setattr(loops, "build", lambda *_, **__: (_ for _ in ()).throw(KeyboardInterrupt))
        with pytest.raises(KeyboardInterrupt):
            watched.tick()
    Ledger(watched.catalog.root).recover()
    assert watched.tick()[1] == [("bronze", KEYS)] and len(names) == 2 and names[0] == names[1]


def test_what_comes_during_a_run_is_not_lost(watched):
    ledger = Ledger(watched.catalog.root)
    watched.mark = "etag b"
    watched.now += 10
    watched.tick()
    ledger.sensed("bronze", "http", "etag c", watched.now, 60)
    ledger.handled("bronze", "etag b")
    assert ledger.cursors()["bronze"]["pending_burst_count"] == 2


def test_a_sensor_that_fails_is_reported_and_asked_again_in_time(watched):
    watched.mark, watched.looks = OSError("down"), 0
    watched.now += 10
    assert watched.tick()[0] == {"bronze": "its sensor failed: down"}
    watched.now += 5
    assert watched.tick()[0] == {} and watched.looks == 1
    watched.mark = "etag b"
    watched.now += 5
    watched.tick()
    watched.now += 60
    assert watched.tick()[1] == [("bronze", KEYS)]


def test_http_asks_with_the_etag(tmp_path):
    asked = []

    class Page(BaseHTTPRequestHandler):
        def do_GET(self):
            asked.append(self.headers.get("If-None-Match") or self.headers.get("If-Modified-Since"))
            same = asked[-1] and asked[-1] in self.headers_out.values()
            self.send_response(304 if same else 200)
            for name, value in self.headers_out.items():
                self.send_header(name, value)
            self.end_headers()

        def log_message(self, *_):
            pass
    Page.headers_out = {"ETag": '"v1"'}
    server = HTTPServer(("127.0.0.1", 0), Page)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        page = {"url": f"http://127.0.0.1:{server.server_port}/"}
        assert sensors.http(page, "") == sensors.http(page, 'etag "v1"') == 'etag "v1"'
        Page.headers_out = {"Last-Modified": "Tue, 22 Dec 2026 10:00:00 GMT"}
        found = sensors.http(page, 'etag "v1"')
        assert found == "changed Tue, 22 Dec 2026 10:00:00 GMT" == sensors.http(page, found)
        Page.headers_out = {}
        with pytest.raises(OSError, match="neither"):
            sensors.http(page, "")
    finally:
        server.shutdown()
        server.server_close()
    assert asked == [None, '"v1"', '"v1"', "Tue, 22 Dec 2026 10:00:00 GMT", None]


def test_s3_sees_new_and_changed_objects():
    class Store:
        def get_paginator(self, name):
            assert name == "list_objects_v2"
            return self

        def paginate(self, Bucket, Prefix):
            assert (Bucket, Prefix) == ("drop", "p/")
            return [{"Contents": page} if page else {} for page in self.pages]
    store, seen, first = Store(), [], [{"Key": "p/a", "ETag": "1"}]
    for pages in ([first, [{"Key": "p/b", "ETag": "2"}]], [first], [first, [{"Key": "p/b", "ETag": "3"}]], [[]]):
        store.pages = pages
        seen.append(sensors.s3({"bucket": "drop", "prefix": "p/"}, "", store))
    assert len(set(seen)) == 4


class Broker(socketserver.StreamRequestHandler):
    """As much of the NATS protocol as a publication and the question for the last message need."""

    last, published = None, []

    def handle(self):
        self.wfile.write(b'INFO {"server_id":"x","version":"2.10.0","proto":1,"headers":true,"max_payload":1048576}\r\n')
        inbox = {}
        while line := self.rfile.readline():
            word, *rest = line.decode().split()
            if word == "PING":
                self.wfile.write(b"PONG\r\n")
            elif word == "SUB":
                inbox[rest[0].rstrip("*").rstrip(".")] = rest[-1]
            elif word in ("PUB", "HPUB"):
                body = self.rfile.read(int(rest[-1]) + 2)[:-2]
                subject, reply = rest[0], rest[1]
                if subject.startswith("$JS.API.STREAM.MSG.GET."):
                    assert json.loads(body) == {"last_by_subj": "prices.new"} and subject.endswith(".SOURCES")
                    answer = {"error": {"code": 404, "err_code": 10037, "description": "no message found"}} \
                        if self.last is None else {"message": {"subject": "prices.new", "seq": self.last, "data":
                                                               base64.b64encode(b"x").decode(), "time": "2026-12-22T10:00:00Z"}}
                else:
                    head = int(rest[2]) if word == "HPUB" else 0
                    self.published.append((subject, body[:head].decode(), json.loads(body[head:])))
                    answer = {"stream": "S", "seq": 1}
                number = next(n for prefix, n in inbox.items() if reply.startswith(prefix))
                data = json.dumps(answer).encode()
                self.wfile.write(f"MSG {reply} {number} {len(data)}\r\n".encode() + data + b"\r\n")


@pytest.fixture
def broker(monkeypatch):
    class Server(socketserver.ThreadingTCPServer):
        daemon_threads = True
    Broker.last, Broker.published = None, []
    with Server(("127.0.0.1", 0), Broker) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        monkeypatch.setenv("METRON_NATS_URL", f"nats://127.0.0.1:{server.server_address[1]}")
        yield Broker
        server.shutdown()


def test_nats_gives_the_number_of_the_newest_message(broker):
    place = {"stream": "SOURCES", "subject": "prices.new"}
    assert sensors.nats(place, "") == ""
    broker.last = 7
    assert sensors.nats(place, "") == "7"


def test_events_go_to_their_subjects(broker, monkeypatch):
    import os

    events = Events(os.environ["METRON_NATS_URL"], stream="METRON_ASSET")
    events.send({"contract": "metron-asset-materialized-v1", "asset": "a", "snapshot_id": "s"})
    events.send({"contract": "metron-circuit-tripped-v1", "asset": "a", "tripped_by": "r"})
    [(first, head, _), (second, other, event)] = broker.published
    assert (first, second) == ("metron.asset.materialized", "metron.circuit.tripped") and event["tripped_by"] == "r"
    assert "Nats-Msg-Id: a/s" in head and "Nats-Expected-Stream: METRON_ASSET" in head
    assert "Nats-Msg-Id: a/r" in other and "Expected-Stream" not in other


@pytest.mark.parametrize("wrong", [
    'kind = "ftp"', 'kind = "http"', 'kind = "http"\nurl = "http://example.org"', 'kind = "s3"\nbucket = "b"',
    'kind = "nats"\nstream = "s"\nsubject = "x"\nburst = 3', 'kind = "s3"\nbucket = "b"\nprefix = ""\nevery_seconds = -1'])
def test_wrong_sensors(lake, wrong):
    lake.define("bronze", FILE, more=f"[sensor]\n{wrong}\n")
    with pytest.raises(ContractError):
        lake.assets  # noqa: B018


def test_an_asset_with_inputs_has_no_sensor(lake):
    lake.define("silver", '[inputs]\nups = "bronze"', "FROM ups", more=SENSOR)
    with pytest.raises(ContractError, match="follows them"):
        lake.assets  # noqa: B018


def test_a_run_that_failed_is_repeated_without_a_new_change(watched, monkeypatch):
    watched.mark = "etag b"
    watched.now += 10
    watched.tick()
    watched.now += 60
    with monkeypatch.context() as patch:
        patch.setattr(loops, "build", lambda *_, **__: (_ for _ in ()).throw(OSError("no network")))
        assert watched.tick()[0] == {"bronze": "failed: no network"}
    watched.now += 3599
    assert watched.tick()[1] == []
    watched.now += 1
    assert watched.tick()[1] == [("bronze", KEYS)]
    watched.now += 100_000
    assert watched.tick()[1] == []
