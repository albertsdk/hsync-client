# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Regression: an authenticated P2P request must resolve the peer's IP.

Splitting the P2P endpoints into mixins left ``_presence_client_ip`` as an
abstract hook on ``_UploadEndpointBase`` *and* as a concrete implementation on
``_AuxEndpointsMixin``. Because the upload base comes first in the MRO of the
composed transport, the hook won: every authenticated request carrying a ``cid``
(every peer download, upload and presence poll) raised ``NotImplementedError``
inside ``_check_auth``, the handler answered HTTP 500, and a master served no
file to any peer.
"""

from types import SimpleNamespace
from unittest.mock import patch

from aiohttp import HttpVersion

from hsync_client.p2p.endpoints.transport import _AiohttpTransport
from tests.peer_token import device_peer_auth

_PEER_IP = "192.168.1.102"
_PEER_CID = "2Sj6kGCTEYxRKUjlX1opB"


class _FakeCoordinator:
    """Just the master-side surface ``_touch_presence_session`` uses."""

    role = "master"

    def __init__(self) -> None:
        self.touched: list[tuple[str, str | None]] = []

    def touch_session(
        self, cid: str, *, lease_s: float | None = None, client_ip: str | None = None
    ) -> bool:
        self.touched.append((cid, client_ip))
        return True


def _transport(path: str) -> _AiohttpTransport:
    request = SimpleNamespace(
        method="GET",
        version=HttpVersion(1, 1),
        rel_url=SimpleNamespace(raw_path_qs=path),
        headers=device_peer_auth("shared-secret"),
        remote=_PEER_IP,
    )
    return _AiohttpTransport(request, None, SimpleNamespace())


def test_the_peer_ip_comes_from_the_transport():
    assert _transport("/api/v1/health")._presence_client_ip() == _PEER_IP


def test_an_authenticated_request_renews_the_presence_session_with_the_peer_ip():
    """The exact path that answered 500: auth ok -> touch_session(client_ip)."""
    coordinator = _FakeCoordinator()
    transport = _transport(f"/api/v1/buckets/bucket/files?cid={_PEER_CID}")

    with (
        patch("hsync_client.p2p.endpoints.core.CONFIG", {"P2P_KEY": "shared-secret"}),
        patch("hsync_client.p2p.presence.get_active", return_value=coordinator),
    ):
        assert transport._check_auth() is True

    assert coordinator.touched == [(_PEER_CID, _PEER_IP)]
