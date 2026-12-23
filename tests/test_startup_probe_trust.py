# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The startup probes apply the TLS trust the run was started with.

Every probe talks to a real TLS server with a self-signed certificate, so the
outcome is the handshake's, not a mock's.
"""

import ipaddress
import ssl
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest.mock import MagicMock

import pytest
from cryptography import x509
from cryptography.x509.oid import NameOID
from hsync_common.ssl_utils import create_service_identity

from hsync_client import main_logic
from hsync_client.cli.run_options import SafetyOptions
from hsync_client.config import runtime_resolvers as resolvers
from hsync_client.config.model import CONFIG
from hsync_client.utils.http import get_ssl_verify


class _Health(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *args):
        pass


class _QuietServer(HTTPServer):
    def handle_error(self, request, client_address):
        """A client that refuses the certificate is an expected outcome here."""


def _self_signed(folder, name):
    cert, key = folder / f"{name}.crt", folder / f"{name}.key"
    create_service_identity(
        cert,
        key,
        subject_attrs=[x509.NameAttribute(NameOID.COMMON_NAME, "hsync-test")],
        san_list=[x509.IPAddress(ipaddress.ip_address("127.0.0.1"))],
    )
    return cert, key


@pytest.fixture(scope="module")
def certificates(tmp_path_factory):
    folder = tmp_path_factory.mktemp("tls")
    return {name: _self_signed(folder, name) for name in ("server", "other")}


@pytest.fixture
def ca_file(certificates):
    return str(certificates["server"][0])


@pytest.fixture
def server_url(certificates):
    cert, key = certificates["server"]
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert, key)
    server = _QuietServer(("127.0.0.1", 0), _Health)
    server.socket = context.wrap_socket(server.socket, server_side=True)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"https://127.0.0.1:{server.server_address[1]}"
    server.shutdown()
    server.server_close()


@pytest.fixture(autouse=True)
def _single_attempt(monkeypatch):
    monkeypatch.setitem(CONFIG, "CONNECTIVITY_RETRY_ATTEMPTS", 1)
    for key in ("NO_VERIFY_SSL", "SERVER_CERT_FINGERPRINT", "MASTER_CERT_FINGERPRINT", "CA_CERT"):
        monkeypatch.setitem(CONFIG, key, None)


def _reachable(server_url) -> bool:
    return main_logic._check_server_connectivity(
        server_url=server_url, timeout=5, verify=get_ssl_verify(), logger=MagicMock()
    )


def _options(**safety):
    return MagicMock(safety=SafetyOptions(**({"verify_ssl": True, "ca_cert": None} | safety)))


def test_the_connectivity_check_trusts_the_given_ca(monkeypatch, server_url, ca_file):
    monkeypatch.setitem(CONFIG, "CA_CERT", ca_file)
    assert _reachable(server_url)


def test_the_connectivity_check_refuses_an_unknown_issuer(monkeypatch, server_url, certificates):
    assert not _reachable(server_url)
    monkeypatch.setitem(CONFIG, "CA_CERT", str(certificates["other"][0]))
    assert not _reachable(server_url)


@pytest.mark.parametrize(
    ("safety", "answers"),
    [
        ({}, False),
        ({"server_trust": "ask"}, True),
        ({"server_trust": "auto"}, True),
        ({"server_tofu": True}, True),
        ({"server_fingerprints": ("a" * 64,)}, True),
        ({"verify_ssl": False}, True),
    ],
    ids=["chain", "ask", "auto", "tofu", "fingerprint", "insecure"],
)
def test_a_self_signed_server_answers_the_port_probe_unless_the_chain_decides(
    server_url, safety, answers
):
    verify = resolvers._port_probe_verify(_options(**safety), MagicMock())
    assert resolvers._probe_server_health(server_url, verify=verify, timeout=5) is answers


def test_the_port_probe_trusts_the_given_ca(server_url, ca_file):
    verify = resolvers._port_probe_verify(_options(ca_cert=ca_file), MagicMock())
    assert verify == ca_file
    assert resolvers._probe_server_health(server_url, verify=verify, timeout=5)


def test_a_private_ca_server_is_not_left_for_the_fallback_port(monkeypatch, server_url, ca_file):
    """Another service on 443 must not take over from a server that answers."""
    monkeypatch.setattr(resolvers, "server_fallback_url", lambda _url: "https://fallback:443")
    monkeypatch.setattr(resolvers, "emit_event", lambda *a, **k: None)
    options = _options(ca_cert=ca_file)
    options.p2p.p2p_mode = False
    options.endpoints.server_url = server_url
    assert resolvers._resolve_endpoints(options, MagicMock())[0] == server_url


@pytest.mark.parametrize("content", [None, "not a certificate"], ids=["missing", "invalid"])
def test_an_unusable_ca_file_ends_the_startup(tmp_path, content):
    path = tmp_path / "ca.crt"
    if content is not None:
        path.write_text(content)
    log = MagicMock()
    with pytest.raises(SystemExit) as stopped:
        resolvers._port_probe_verify(_options(ca_cert=str(path)), log)
    assert stopped.value.code == 1
    assert str(path) in log.error.call_args.args[0]
