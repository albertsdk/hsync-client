# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The listener's admission refusals tell the requester when to come back.

A refusal without ``Retry-After`` spends one of the requester's retry attempts,
so a write burst exhausted a file's budget against the per-peer in-flight cap
and left the file to the next periodic cycle (minutes later). The admission
refusals now name a ``Retry-After``; a role retirement (not serving) does not,
because waiting for it is pointless.
"""

import http.client
from unittest.mock import patch

import pytest
from hsync_common.protocol.p2p import P2P_ADMISSION_RETRY_AFTER_S

from hsync_client.p2p.endpoints.core import P2P_MAX_INFLIGHT_PER_IP
from hsync_client.p2p.peers import get_free_port
from hsync_client.p2p.server import P2PServer

_CONFIG = {"LOCAL_BUCKET": "/tmp", "P2P_KEY": None, "REMOTE_BUCKET": "b"}


@pytest.fixture
def server():
    srv = P2PServer(port=get_free_port())
    srv.start()
    yield srv
    srv.stop()


def _health(port: int) -> http.client.HTTPResponse:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request("GET", "/api/v1/health")
        response = conn.getresponse()
        response.read()
        return response
    finally:
        conn.close()


class _Deny:
    def allow(self, _key) -> bool:
        return False


def test_inflight_cap_refusal_names_a_retry_after(server):
    for _ in range(P2P_MAX_INFLIGHT_PER_IP):
        server._ip_inflight.acquire("127.0.0.1")
    with patch("hsync_client.p2p.endpoints.core.CONFIG", _CONFIG):
        response = _health(server.port)
    assert response.status == 503
    assert response.getheader("Retry-After") == str(P2P_ADMISSION_RETRY_AFTER_S)


def test_rate_limit_refusal_names_a_retry_after(server):
    server._request_limiter = _Deny()
    with patch("hsync_client.p2p.endpoints.core.CONFIG", _CONFIG):
        response = _health(server.port)
    assert response.status == 429
    assert response.getheader("Retry-After") == str(P2P_ADMISSION_RETRY_AFTER_S)


def test_a_retired_role_is_refused_without_retry_after(server):
    server.stop_serving()
    with patch("hsync_client.p2p.endpoints.core.CONFIG", _CONFIG):
        response = _health(server.port)
    assert response.status == 503
    assert response.getheader("Retry-After") is None
