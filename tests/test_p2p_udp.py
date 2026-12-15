# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The direct data plane's UDP socket and its STUN observation (real loopback).

A tiny loopback node answers binding requests the way the rendezvous does, so the
tests pin the contract the client depends on: the port it learns is the port its
own socket is mapped to, a stray datagram does not derail the exchange, and a
silent node degrades to "no udp candidate" instead of blocking the publication.
"""

from __future__ import annotations

import socket
import struct
import threading
from ipaddress import IPv4Address

from hsync_client.net.stun import ObservedAddress
from hsync_client.p2p.transport.udp import P2pUdpSocket

MAGIC = 0x2112A442
COOKIE = MAGIC.to_bytes(4, "big")


class _StunNode:
    """A loopback node answering binding requests from the sender's endpoint."""

    def __init__(self) -> None:
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.settimeout(5.0)
        self.requests = 0

    @property
    def port(self) -> int:
        return int(self._sock.getsockname()[1])

    def serve(self, answers: int, *, junk_first: bool = False, wrong_txid: bool = False) -> None:
        """Answer *answers* requests, then return (run in a thread)."""
        while self.requests < answers:
            data, addr = self._sock.recvfrom(2048)
            self.requests += 1
            if junk_first:
                self._sock.sendto(b"\x40" + b"\x00" * 10, addr)
            txid = data[8:20]
            if wrong_txid:
                self._sock.sendto(_answer(data, addr, txid=b"\x00" * 12), addr)
            self._sock.sendto(_answer(data, addr, txid=txid), addr)

    def close(self) -> None:
        self._sock.close()


def _answer(request: bytes, addr: tuple[str, int], *, txid: bytes) -> bytes:
    """A binding success for the endpoint the request came from."""
    x_port = addr[1] ^ (MAGIC >> 16)
    x_address = (int(IPv4Address(addr[0])) ^ MAGIC).to_bytes(4, "big")
    value = struct.pack("!BBH", 0, 0x01, x_port) + x_address
    attribute = struct.pack("!HH", 0x0020, len(value)) + value
    return struct.pack("!HH", 0x0101, len(attribute)) + COOKIE + txid + attribute


def _serve_in_background(node: _StunNode, answers: int, **kwargs) -> threading.Thread:
    thread = threading.Thread(target=node.serve, args=(answers,), kwargs=kwargs, daemon=True)
    thread.start()
    return thread


def test_observe_learns_the_sockets_own_public_endpoint():
    node = _StunNode()
    thread = _serve_in_background(node, 1)
    udp = P2pUdpSocket(timeout_s=5.0, retries=1)
    try:
        observed = udp.observe("127.0.0.1", node.port)
        assert observed == ObservedAddress(host="127.0.0.1", port=udp.port)
    finally:
        udp.close()
        node.close()
        thread.join(timeout=5.0)


def test_the_observation_is_cached_across_publications():
    node = _StunNode()
    thread = _serve_in_background(node, 1)
    udp = P2pUdpSocket(timeout_s=5.0, retries=1)
    try:
        assert udp.observe("127.0.0.1", node.port) is not None
        assert udp.observe("127.0.0.1", node.port) == udp.external
        assert node.requests == 1
    finally:
        udp.close()
        node.close()
        thread.join(timeout=5.0)


def test_a_network_change_forces_a_new_probe():
    node = _StunNode()
    thread = _serve_in_background(node, 2)
    udp = P2pUdpSocket(timeout_s=5.0, retries=1)
    try:
        assert udp.observe("127.0.0.1", node.port) is not None
        udp.reset_observation()
        assert udp.external is None
        assert udp.observe("127.0.0.1", node.port) is not None
        assert node.requests == 2
    finally:
        udp.close()
        node.close()
        thread.join(timeout=5.0)


def test_a_stray_datagram_before_the_answer_is_ignored():
    """A punch or an unrelated datagram must not be mistaken for the answer."""
    node = _StunNode()
    thread = _serve_in_background(node, 1, junk_first=True)
    udp = P2pUdpSocket(timeout_s=5.0, retries=1)
    try:
        assert udp.observe("127.0.0.1", node.port) is not None
    finally:
        udp.close()
        node.close()
        thread.join(timeout=5.0)


def test_an_answer_with_another_transaction_id_is_not_accepted():
    node = _StunNode()
    thread = _serve_in_background(node, 1, wrong_txid=True)
    udp = P2pUdpSocket(timeout_s=5.0, retries=1)
    try:
        assert udp.observe("127.0.0.1", node.port) is not None
    finally:
        udp.close()
        node.close()
        thread.join(timeout=5.0)


def test_a_silent_node_leaves_the_endpoint_unknown():
    """The probe is bounded: an unanswered request publishes no udp candidate."""
    node = _StunNode()  # bound, but nobody reads from it
    udp = P2pUdpSocket(timeout_s=0.1, retries=1)
    try:
        assert udp.observe("127.0.0.1", node.port) is None
        assert udp.external is None
        assert udp.port is not None, "the socket stays bound for the LAN candidate"
    finally:
        udp.close()
        node.close()


def test_ensure_open_binds_one_free_port_and_close_releases_it():
    udp = P2pUdpSocket()
    try:
        assert udp.port is None
        assert udp.ensure_open() is True
        first = udp.port
        assert first and udp.ensure_open() is True
        assert udp.port == first, "the port must not change while the tier is live"
    finally:
        udp.close()
    assert udp.port is None
    assert udp.ensure_open() is True
    udp.close()


def test_a_handed_over_socket_keeps_the_published_port():
    """The consumer serves the published port, so the manager must not rebind."""
    udp = P2pUdpSocket()
    try:
        assert udp.ensure_open() is True
        published = udp.port
        sock = udp.take_socket()
        assert sock is not None
        try:
            assert udp.port == published, "the owner still serves the published port"
            assert udp.ensure_open() is False, "binding here would advertise a dead port"
            assert udp.take_socket() is None
        finally:
            sock.close()
        udp.released(published)
        assert udp.port is None
        assert udp.ensure_open() is True, "a new role binds a new port"
    finally:
        udp.close()


def test_a_release_for_another_port_does_not_forget_the_current_one():
    """Only the consumer that adopted the current socket may release it."""
    udp = P2pUdpSocket()
    try:
        assert udp.ensure_open() is True
        published = udp.port
        udp.released((published or 0) + 1)
        assert udp.port == published
    finally:
        udp.close()
