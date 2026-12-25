# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The slave's HTTPS presence poll reaches a pinned, self-signed master."""

import http.server
import json
import ssl
import threading
import time
from pathlib import Path

from cryptography import x509
from hsync_common.protocol.handshake import PROTOCOL_VERSION_P2P
from hsync_common.ssl_utils import compute_cert_fingerprint
from loguru import logger

from hsync_client.config.model import CONFIG, set_config
from hsync_client.p2p import handler as p2p_handler
from hsync_client.p2p.presence import clear_active

from .conftest import _self_signed_cert


def test_presence_poll_reaches_a_pinned_self_signed_master(tmp_path):
    # Regression: the poll omitted ``verify=``, so requests re-enabled chain
    # validation on the pinned session and every poll failed the TLS handshake.
    cert_path, key_path = _self_signed_cert(tmp_path)
    fingerprint = compute_cert_fingerprint(
        x509.load_pem_x509_certificate(Path(cert_path).read_bytes())
    )
    seen: list[str] = []

    class _Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            seen.append(self.path)
            body = json.dumps({"protocol_version": PROTOCOL_VERSION_P2P}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), _Handler)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert_path, key_path)
    server.socket = context.wrap_socket(server.socket, server_side=True)
    serve = threading.Thread(target=server.serve_forever, daemon=True)
    serve.start()
    original = CONFIG.copy()
    try:
        port = server.server_address[1]
        CONFIG["API"] = {"buckets": f"https://127.0.0.1:{port}/api/v1/buckets"}
        CONFIG["CID"] = "slave-cid"
        CONFIG["DEVICE_NAME"] = "slave-device"
        CONFIG["MASTER_CERT_FINGERPRINT"] = fingerprint
        p2p_handler._start_presence_bootstrap(logger, publishes_index=False)
        deadline = time.monotonic() + 10
        while not seen and time.monotonic() < deadline:
            time.sleep(0.05)
        assert seen and seen[0].startswith("/api/v1/presence?")
        assert "label=slave-device" in seen[0]
    finally:
        p2p_handler.stop_presence_bootstrap()
        clear_active()
        server.shutdown()
        server.server_close()
        set_config(original)
