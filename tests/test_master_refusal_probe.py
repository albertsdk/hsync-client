# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Only an actively refused connection proves the master process is gone."""

import socket
from unittest.mock import patch

from hsync_client.p2p.handler import _master_refuses_connections as probe


def test_a_listening_master_is_not_refusing():
    with socket.create_server(("127.0.0.1", 0)) as server:
        assert probe("127.0.0.1", server.getsockname()[1]) is False


def test_a_closed_port_is_a_refusal():
    with socket.create_server(("127.0.0.1", 0)) as server:
        port = server.getsockname()[1]
    assert probe("127.0.0.1", port) is True


def test_a_timeout_is_not_proof():
    with patch("socket.create_connection", side_effect=TimeoutError("link blip")):
        assert probe("192.0.2.1", 9) is False


def test_an_unreachable_host_is_not_proof():
    with patch("socket.create_connection", side_effect=OSError(113, "No route to host")):
        assert probe("192.0.2.1", 9) is False
