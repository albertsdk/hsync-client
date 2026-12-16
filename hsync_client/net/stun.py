# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""STUN (RFC 5389) for the p2p data plane's own UDP socket.

The rendezvous echoes the source endpoint it observed on the *rendezvous*
connection (``ack.observed_endpoint``), which is a different socket than the one
the direct data plane uses. The node therefore also answers a STUN binding
request on its QUIC/UDP port, and this module is the client half of the request;
the answer is decoded by the shared ``hsync_common.stun.parse_binding_response``
into a ``MappedAddress``, the one public-address type of the client. Holding the
socket, the retry budget and the target choice lives in
``hsync_client.p2p.transport.udp``.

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
    MappedAddress,
    build_binding_request,
    new_transaction_id,
)

__all__ = [
    "STUN_HEADER_BYTES",
    "BindingRequest",
    "binding_request",
    "observed_address",
]


def observed_address(ack: RdvAck) -> MappedAddress:
    """Public (server-reflexive) ``ip:port`` carried by a validated ``ack``."""
    endpoint = ack["observed_endpoint"]
    return MappedAddress(host=endpoint["ip"], port=endpoint["port"])


@dataclass(frozen=True, slots=True)
class BindingRequest:
    """One binding request and the transaction id its answer must echo."""

    transaction_id: bytes
    payload: bytes


def binding_request(transaction_id: bytes | None = None) -> BindingRequest:
    """A 20-byte binding request with a fresh (or supplied) transaction id."""
    txid = transaction_id if transaction_id is not None else new_transaction_id()
    return BindingRequest(transaction_id=txid, payload=build_binding_request(txid))
