# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Tests for the P2P peer-module defaults."""

from hsync_client.p2p.peers import HSYNC_P2P_LISTEN_PORT


def test_default_p2p_listen_port_is_zero():
    """The default 0 means "use a random available port"."""
    assert HSYNC_P2P_LISTEN_PORT == 0
