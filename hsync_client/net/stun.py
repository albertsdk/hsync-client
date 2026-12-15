# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""STUN (RFC 5389) for the p2p data plane's own UDP socket.

The rendezvous echoes the source endpoint it observed on the *rendezvous*
connection (``ack.observed_endpoint``), which is a different socket than the one
the direct data plane uses. The node therefore also answers a STUN binding
request on its QUIC/UDP port, and this module is the client half: a request
builder and a strict response parser. Holding the socket, the retry budget and
the target choice lives in ``hsync_client.p2p.transport.udp``.

The transaction id is carried together with the request (:class:`BindingRequest`)
because the answer must echo it: matching a response against the wrong id would
accept a datagram an off-path attacker could have sent.

Consumers: ``hsync-client`` (p2p_udp, nat_traversal), tests.
"""

from __future__ import annotations

from dataclasses import dataclass

from hsync_common.protocol.rendezvous import RdvAck
from hsync_common.stun import (
    STUN_HEADER_BYTES,
    build_binding_request,
    new_transaction_id,
    parse_binding_response,
)

__all__ = [
    "STUN_HEADER_BYTES",
    "BindingRequest",
    "ObservedAddress",
    "binding_request",
    "observed_address",
    "parse_xor_mapped_address",
]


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
    txid = transaction_id if transaction_id is not None else new_transaction_id()
    return BindingRequest(transaction_id=txid, payload=build_binding_request(txid))


def parse_xor_mapped_address(response: bytes, transaction_id: bytes) -> ObservedAddress | None:
    """The ``XOR-MAPPED-ADDRESS`` of a binding success, or ``None``.

    The strict wire rules (type, cookie, echoed transaction id, attribute bounds)
    are the shared ``hsync_common.stun`` codec; this returns the client's own
    model so the callers keep one address type.
    """
    mapped = parse_binding_response(response, transaction_id)
    return None if mapped is None else ObservedAddress(host=mapped.host, port=mapped.port)
