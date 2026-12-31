# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Ephemeral port allocation for tests that start a real server."""

import socket


def get_free_port() -> int:
    """Reserve and release an ephemeral TCP port.

    The probe binds ``0.0.0.0``, what the servers bind by default, not loopback:
    an ephemeral port free on ``127.0.0.1`` can already be taken on another
    local address, in which case a wildcard bind fails.
    """
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("0.0.0.0", 0))
        return sock.getsockname()[1]
