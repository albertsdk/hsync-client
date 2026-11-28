# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""STUN (RFC 5389) for the p2p data plane's own UDP socket.

The rendezvous echoes the source endpoint it observed on the *rendezvous*
connection (``ack.observed_endpoint``), which is a different socket than the one
the direct data plane uses. The node therefore also answers a STUN binding
request on its QUIC/UDP port, and this module is the client half: a request
builder and a strict response parser. Holding the socket, the retry budget and
the target choice lives in ``hsync_client.p2p_udp``.

The transaction id is carried together with the request (:class:`BindingRequest`)
because the answer must echo it: matching a response against the wrong id would
accept a datagram an off-path attacker could have sent.

Consumers: ``hsync-client`` (p2p_udp, nat_traversal), tests.
"""

from __future__ import annotations

import os
import struct
from dataclasses import dataclass
from ipaddress import IPv4Address, IPv6Address

from hsync_common.protocol.rendezvous import RdvAck

__all__ = [
    "STUN_HEADER_BYTES",
    "BindingRequest",
    "ObservedAddress",
    "binding_request",
    "observed_address",
    "parse_xor_mapped_address",
]

STUN_HEADER_BYTES = 20
STUN_MAGIC_COOKIE = 0x2112A442
_TRANSACTION_ID_BYTES = 12
_BINDING_REQUEST = 0x0001
_BINDING_SUCCESS = 0x0101
_ATTR_XOR_MAPPED_ADDRESS = 0x0020
_ATTR_HEADER_BYTES = 4
_ATTR_ALIGN = 4
_FAMILY_IPV4 = 0x01
_FAMILY_IPV6 = 0x02


@dataclass(frozen=True, slots=True)
class ObservedAddress:
    """A server-reflexive (public) ``host:port``."""

    host: str
    port: int


def observed_address(ack: RdvAck) -> ObservedAddress:
    """Public (server-reflexive) ``ip:port`` carried by a validated ``ack``."""
    endpoint = ack["observed_endpoint"]
    return ObservedAddress(host=endpoint["ip"], port=endpoint["port"])


@dataclass(frozen=True, slots=True)
class BindingRequest:
    """One binding request and the transaction id its answer must echo."""

    transaction_id: bytes
    payload: bytes


def binding_request(transaction_id: bytes | None = None) -> BindingRequest:
    """A 20-byte binding request with a fresh (or supplied) transaction id."""
    txid = transaction_id if transaction_id is not None else os.urandom(_TRANSACTION_ID_BYTES)
    if len(txid) != _TRANSACTION_ID_BYTES:
        raise ValueError("a STUN transaction id is 12 bytes")
    payload = struct.pack("!HH", _BINDING_REQUEST, 0) + STUN_MAGIC_COOKIE.to_bytes(4, "big") + txid
    return BindingRequest(transaction_id=txid, payload=payload)


def parse_xor_mapped_address(response: bytes, transaction_id: bytes) -> ObservedAddress | None:
    """The ``XOR-MAPPED-ADDRESS`` of a binding success, or ``None``.

    Strict on purpose: the message type, the magic cookie, the echoed
    transaction id, the declared length and every attribute bound are checked
    before a value is decoded, so a stray datagram is never mistaken for the
    node's answer.
    """
    if len(response) < STUN_HEADER_BYTES:
        return None
    if int.from_bytes(response[0:2], "big") != _BINDING_SUCCESS:
        return None
    if int.from_bytes(response[4:8], "big") != STUN_MAGIC_COOKIE:
        return None
    if response[8:STUN_HEADER_BYTES] != transaction_id:
        return None
    declared = int.from_bytes(response[2:4], "big")
    end = STUN_HEADER_BYTES + declared
    if len(response) != end:
        return None
    offset = STUN_HEADER_BYTES
    while offset + _ATTR_HEADER_BYTES <= end:
        attr_type = int.from_bytes(response[offset : offset + 2], "big")
        length = int.from_bytes(response[offset + 2 : offset + 4], "big")
        value_start = offset + _ATTR_HEADER_BYTES
        value_end = value_start + length
        if value_end > end:
            return None
        if attr_type == _ATTR_XOR_MAPPED_ADDRESS:
            return _decode_xor_address(response[value_start:value_end], transaction_id)
        offset = value_start + length + (-length % _ATTR_ALIGN)
    return None


def _decode_xor_address(value: bytes, transaction_id: bytes) -> ObservedAddress | None:
    """Decode one ``XOR-MAPPED-ADDRESS`` value (RFC 5389 §15.2)."""
    if len(value) < 4:
        return None
    family = value[1]
    port = int.from_bytes(value[2:4], "big") ^ (STUN_MAGIC_COOKIE >> 16)
    if not 0 < port <= 65535:
        return None
    if family == _FAMILY_IPV4 and len(value) >= 8:
        host = str(IPv4Address(int.from_bytes(value[4:8], "big") ^ STUN_MAGIC_COOKIE))
    elif family == _FAMILY_IPV6 and len(value) >= 20:
        key = STUN_MAGIC_COOKIE.to_bytes(4, "big") + transaction_id
        host = str(IPv6Address(bytes(b ^ m for b, m in zip(value[4:20], key, strict=True))))
    else:
        return None
    return ObservedAddress(host=host, port=port)
