# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Peer-token helpers for tests that talk to this process's p2p serving stack.

The serving side verifies the token against the device certificate
(``hsync_client.runtime.identity.verify_presented_peer_token``); each test gets
an isolated device directory, so the token is derived from that test's identity.
"""

from hsync_common.protocol.peer_auth import derive_peer_token

from hsync_client.runtime.identity import load_or_create_device_identity


def device_peer_token(group_key: str) -> str:
    """The token *group_key* presents to this process's own certificate."""
    return derive_peer_token(group_key, load_or_create_device_identity().cert_info.fingerprint)


def device_peer_auth(group_key: str) -> dict[str, str]:
    """``Authorization`` header carrying :func:`device_peer_token`."""
    return {"Authorization": f"Bearer {device_peer_token(group_key)}"}
