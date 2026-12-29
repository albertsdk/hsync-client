# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""A client with a group key uses only a master that proves it, over real TLS.

Each test connects the slave path to a listener on loopback presenting its own
certificate, the one its discovery record advertises.
"""

from __future__ import annotations

import json
import ssl
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

import pytest
import requests
from cryptography import x509
from cryptography.x509.oid import NameOID
from hsync_common.protocol.tls_trust import TrustPolicy
from hsync_common.ssl_utils import load_or_create_service_identity

from hsync_client.p2p import handler
from hsync_client.p2p.peers import Peer
from hsync_client.runtime.identity import load_or_create_device_identity

KEY = "0123456789abcdef" * 4
CLIENT = "TestClientX1234567890"
MASTER = "TestMasterX1234567890"

# path, JSON body -> response JSON
Answer = Callable[[str, dict], dict]


class _Log:
    def __getattr__(self, name):
        return lambda *args, **kwargs: None


@contextmanager
def _rogue(tmp_path: Path, answer: Answer) -> Iterator[tuple[int, str, list]]:
    """An HTTPS listener with its own identity; records every request."""
    identity = load_or_create_service_identity(
        tmp_path / "rogue.pem",
        tmp_path / "rogue.key",
        subject_attrs=[x509.NameAttribute(NameOID.COMMON_NAME, "rogue")],
        san_list=[x509.DNSName("localhost")],
        validity_days=1,
        subject="rogue",
    )
    seen: list[tuple[str, str | None]] = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            seen.append((self.path, self.headers.get("Authorization")))
            payload = json.dumps(answer(self.path, body)).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(identity.cert_file, identity.key_file)
    server.socket = context.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server.server_address[1], identity.fingerprint, seen
    finally:
        server.shutdown()
        server.server_close()


def _config(tmp_path: Path) -> dict:
    return {
        "CID": CLIENT,
        "REMOTE_BUCKET": "shared",
        "LOCAL_BUCKET": str(tmp_path),
        "P2P_KEY": KEY,
        "P2P_GROUP": None,
        "P2P_TRUST": TrustPolicy.accept_new,
        "P2P_SERVE_BLOCKS": False,
        "P2P_FETCH_FROM_PEERS": False,
        "HTTP_TIMEOUT": 5,
        "REQUEST_HEADERS": {"X-Client-Id": CLIENT},
        "API": {"buckets": "", "events": ""},
        "SYNC_DIRECTION": "bidirectional",
        "AUTOTUNE_MANAGED_KEYS": [],
    }


def _connect(tmp_path: Path, monkeypatch, port: int, fingerprint: str) -> tuple[object, dict]:
    """Run the slave's connection to the master advertised on *port*."""
    monkeypatch.setenv("HSYNC_P2P_PIN_FILE", str(tmp_path / "pins.json"))
    monkeypatch.setattr(handler, "set_config", lambda *a, **k: None)
    monkeypatch.setattr(handler, "emit_event", lambda *a, **k: None)
    monkeypatch.setattr(handler, "_endpoint_retry_delay", lambda config: 0.0)
    monkeypatch.setattr(
        "hsync_client.net.timesync.start_authority_clock_offset_probe", lambda *a, **k: None
    )
    config = _config(tmp_path)
    master = Peer(
        cid=MASTER,
        bucket="shared",
        address="127.0.0.1",
        port=port,
        use_https=True,
        cert_fingerprint=fingerprint,
        server_ready=True,
    )
    outcome = handler._connect_to_master(
        config,
        _Log(),
        master,
        None,
        None,
        one_shot=True,
        wait_indefinitely_for_peer=False,
        notified={},
    )
    return outcome, config


def _assert_refused(tmp_path: Path, outcome: object, config: dict) -> None:
    assert not isinstance(outcome, handler._SlaveMasterConn)
    assert "Authorization" not in config["REQUEST_HEADERS"]
    assert not (tmp_path / "pins.json").exists(), "an unproven master must not be pinned"


def test_a_master_that_has_no_group_key_is_refused(tmp_path, monkeypatch):
    with _rogue(tmp_path, lambda path, body: {}) as (port, fingerprint, seen):
        outcome, config = _connect(tmp_path, monkeypatch, port, fingerprint)

    _assert_refused(tmp_path, outcome, config)
    assert all(authorization is None for _path, authorization in seen)


def test_a_master_that_asks_for_authentication_and_accepts_anything_is_refused(
    tmp_path, monkeypatch
):
    def answer(path: str, body: dict) -> dict:
        if path.endswith("/challenge"):
            return {
                "protocol_version": body["protocol_version"],
                "cid": MASTER,
                "server_nonce": "22" * 32,
                "state": {
                    "server_ready": True,
                    "epoch": 9,
                    "prefer_master": True,
                    "never_master": False,
                    "inbound": True,
                    "sync_direction": "bidirectional",
                },
                "proof": "33" * 32,
            }
        return {"protocol_version": body["protocol_version"], "session_token": "44" * 32}

    with _rogue(tmp_path, answer) as (port, fingerprint, seen):
        outcome, config = _connect(tmp_path, monkeypatch, port, fingerprint)

    _assert_refused(tmp_path, outcome, config)
    assert [path for path, _ in seen] == ["/api/v1/auth/challenge"], "no proof may be sent"


@contextmanager
def _genuine_master(tmp_path: Path) -> Iterator[tuple[int, str]]:
    """The real listener, holding the group key."""
    from hsync_common.protocol.peer_auth import ElectionState

    from hsync_client.p2p.peer_session import authority
    from hsync_client.p2p.server import P2PServer

    cert = load_or_create_device_identity().cert_info
    server = P2PServer(port=0, use_https=True, cert_file=cert.cert_file, key_file=cert.key_file)
    values = {
        "CID": MASTER,
        "REMOTE_BUCKET": "shared",
        "LOCAL_BUCKET": str(tmp_path),
        "P2P_KEY": KEY,
        "P2P_GROUP": None,
    }
    state = ElectionState(True, 1, False, False, False, "bidirectional")
    with patch("hsync_client.p2p.endpoints.core.CONFIG", values):
        server.start()
        authority.set_state_provider(lambda: state)
        try:
            yield server.port, cert.fingerprint
        finally:
            server.stop()


def test_the_genuine_master_is_accepted(tmp_path, monkeypatch):
    with _genuine_master(tmp_path) as (port, fingerprint):
        outcome, config = _connect(tmp_path, monkeypatch, port, fingerprint)
        authorized = requests.get(
            f"https://127.0.0.1:{port}/api/v1/health",
            headers=config["REQUEST_HEADERS"],
            verify=False,
            timeout=5,
        )

    assert isinstance(outcome, handler._SlaveMasterConn)
    assert authorized.status_code == 200


def test_a_master_confirmed_after_its_challenge_lapsed_is_accepted(tmp_path, monkeypatch):
    """Comparing a fingerprint takes the user longer than a challenge lives."""
    from hsync_client.p2p.peer_session import authority

    now = [1000.0]

    def slow_confirmation(*_args, **_kwargs) -> bool:
        now[0] += 120.0
        return True

    monkeypatch.setattr(authority, "_clock", lambda: now[0])
    monkeypatch.setattr(handler, "monotonic", lambda: now[0])
    monkeypatch.setattr(handler, "_evaluate_master_pin", slow_confirmation)
    with _genuine_master(tmp_path) as (port, fingerprint):
        outcome, _config = _connect(tmp_path, monkeypatch, port, fingerprint)

    assert isinstance(outcome, handler._SlaveMasterConn)


def test_a_rogue_that_relays_the_challenge_to_the_genuine_master_is_refused(tmp_path, monkeypatch):
    """The genuine proof names the genuine certificate, not the rogue's."""
    with _genuine_master(tmp_path) as (genuine_port, _):

        def relay(path: str, body: dict) -> dict:
            return requests.post(
                f"https://127.0.0.1:{genuine_port}{path}", json=body, verify=False, timeout=5
            ).json()

        with _rogue(tmp_path, relay) as (port, fingerprint, seen):
            outcome, config = _connect(tmp_path, monkeypatch, port, fingerprint)

    _assert_refused(tmp_path, outcome, config)
    assert [path for path, _ in seen] == ["/api/v1/auth/challenge"], "no proof may be sent"


@pytest.fixture(autouse=True)
def _quiet_insecure_warnings():
    import urllib3

    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
